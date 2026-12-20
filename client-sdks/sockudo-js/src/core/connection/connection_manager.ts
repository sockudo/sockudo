import { default as EventsDispatcher } from "../events/dispatcher";
import { OneOffTimer as Timer } from "../utils/timers";
import Logger from "../logger";
import HandshakePayload from "./handshake/handshake_payload";
import Connection from "./connection";
import Strategy from "../strategies/strategy";
import StrategyRunner from "../strategies/strategy_runner";
import * as Collections from "../utils/collections";
import Timeline from "../timeline/timeline";
import ConnectionManagerOptions from "./connection_manager_options";
import Runtime from "runtime";

import { ErrorCallbacks, HandshakeCallbacks, ConnectionCallbacks } from "./callbacks";
import Action from "./protocol/action";
import { prefixedEvent } from "../protocol_prefix";

type DisconnectReason = "manual" | "refused" | "exhausted";

/** Manages connection to Sockudo.
 *
 * Uses a strategy (currently only default), timers and network availability
 * info to establish a connection and export its state. In case of failures,
 * manages reconnection attempts.
 *
 * Exports state changes as following events:
 * - "state_change", { previous: p, current: state }
 * - state
 *
 * States:
 * - initialized - initial state, never transitioned to
 * - connecting - connection is being established
 * - reconnecting - a connection retry is being established
 * - connected - connection has been fully established
 * - disconnected - on requested disconnection
 * - unavailable - after connection timeout or when there's no network
 * - failed - when the connection strategy is not supported
 *
 * Options:
 * - unavailableTimeout - time to transition to unavailable state
 * - activityTimeout - time after which ping message should be sent
 * - pongTimeout - time for server to respond with pong before reconnecting
 * - maxReconnectAttempts - maximum retries before disconnecting; null is unlimited
 * - maxReconnectGapInSeconds - cap for quadratic reconnect delay
 * - reconnectJitter - fraction of the delay to randomize, 0 (off) to 1 (full jitter)
 * - retryJitterMs - max random delay before an immediate protocol retry, 0 (off)
 *
 * @param {String} key application key
 * @param {Object} options
 */
export default class ConnectionManager extends EventsDispatcher {
  key: string;
  options: ConnectionManagerOptions;
  state: string;
  connection: Connection;
  usingTLS: boolean;
  timeline: Timeline;
  socket_id: string;
  unavailableTimer: Timer;
  activityTimer: Timer;
  retryTimer: Timer;
  activityTimeout: number;
  strategy: Strategy;
  runner: StrategyRunner;
  errorCallbacks: ErrorCallbacks;
  handshakeCallbacks: HandshakeCallbacks;
  connectionCallbacks: ConnectionCallbacks;
  private reconnectAttempts: number;
  private preparingConnection: boolean;
  private connectionGeneration: number;
  private stateTransitionId: number;
  private disconnectReason?: DisconnectReason;
  private pendingRetryDelay: number | null;
  private boundConnectionCallbacks: Record<string, (...args: any[]) => any> | null;

  constructor(key: string, options: ConnectionManagerOptions) {
    super();
    this.state = "initialized";
    this.connection = null;
    this.runner = null;

    this.key = key;
    this.options = options;
    this.timeline = this.options.timeline;
    this.usingTLS = this.options.useTLS;
    this.reconnectAttempts = 0;
    this.preparingConnection = false;
    this.connectionGeneration = 0;
    this.stateTransitionId = 0;
    this.disconnectReason = undefined;
    this.pendingRetryDelay = null;
    this.boundConnectionCallbacks = null;

    this.errorCallbacks = this.buildErrorCallbacks();
    this.connectionCallbacks = this.buildConnectionCallbacks(this.errorCallbacks);
    this.handshakeCallbacks = this.buildHandshakeCallbacks(this.errorCallbacks);

    const Network = Runtime.getNetwork();

    Network.bind("online", () => {
      this.timeline.info({ netinfo: "online" });
      this.handleOnline();
    });
    Network.bind("offline", () => {
      this.timeline.info({ netinfo: "offline" });
      if (this.connection) {
        this.sendActivityCheck();
      }
    });

    this.updateStrategy();
  }

  /** Establishes a connection to Sockudo.
   *
   * Does nothing when connection is already established. See top-level doc
   * to find events emitted on connection attempts.
   */
  connect() {
    this.disconnectReason = undefined;
    this.connectWithState("connecting", true);
  }

  private connectWithState(state: "connecting" | "reconnecting", resetAttempts: boolean) {
    if (this.connection || this.runner || this.preparingConnection) {
      return;
    }
    this.clearRetryTimer();
    this.clearUnavailableTimer();
    if (!this.strategy.isSupported()) {
      this.updateState("failed");
      return;
    }
    if (resetAttempts) {
      this.reconnectAttempts = 0;
    }
    const generation = ++this.connectionGeneration;
    const isReconnect = state === "reconnecting";
    this.updateState(state);
    if (!this.isCurrentAttempt(generation)) {
      return;
    }

    this.setUnavailableTimer(generation);

    const beforeConnect = this.options.beforeConnect;
    if (!beforeConnect) {
      this.startConnecting(generation);
      return;
    }

    this.preparingConnection = true;
    let preparation: void | Promise<void>;
    try {
      preparation = beforeConnect(isReconnect ? "reconnect" : "initial");
    } catch (error) {
      this.handleConnectionPreparationError(error, generation, isReconnect);
      return;
    }
    if (!this.isCurrentAttempt(generation) || !this.preparingConnection) {
      if (preparation && typeof (preparation as Promise<void>).then === "function") {
        Promise.resolve(preparation).then(
          () => {},
          () => {},
        );
      }
      return;
    }
    if (!preparation || typeof (preparation as Promise<void>).then !== "function") {
      this.preparingConnection = false;
      this.startConnecting(generation);
      return;
    }

    Promise.resolve(preparation).then(
      () => {
        if (!this.isCurrentAttempt(generation) || !this.preparingConnection) {
          return;
        }
        this.preparingConnection = false;
        this.startConnecting(generation);
      },
      (error) => this.handleConnectionPreparationError(error, generation, isReconnect),
    );
  }

  /** Sends raw data.
   *
   * @param {String} data
   */
  send(data) {
    if (this.connection) {
      return this.connection.send(data);
    } else {
      return false;
    }
  }

  /** Sends an event.
   *
   * @param {String} name
   * @param {String} data
   * @param {String} [channel]
   * @returns {Boolean} whether message was sent or not
   */
  send_event(name: string, data: any, channel?: string) {
    if (this.connection) {
      return this.connection.send_event(name, data, channel);
    } else {
      return false;
    }
  }

  /** Closes the connection. */
  disconnect() {
    this.terminateConnection("manual");
  }

  private terminateConnection(reason: DisconnectReason) {
    this.disconnectReason = reason;
    if (reason !== "exhausted") {
      this.reconnectAttempts = 0;
    }
    const generation = this.invalidateAttempt(
      reason === "manual" ? this.options.onDisconnect : undefined,
    );
    if (this.isCurrentAttempt(generation)) {
      this.updateState("disconnected");
    }
  }

  isUsingTLS() {
    return this.usingTLS;
  }

  private startConnecting(generation: number) {
    let finished = false;
    let runnerSeq = 0;

    const launchRunner = () => {
      const seq = ++runnerSeq;
      const runner = this.strategy.connect(0, (error, handshake) => {
        if (!this.isCurrentAttempt(generation) || seq !== runnerSeq || finished) {
          if (!error && handshake?.action === "connected" && handshake.connection) {
            handshake.connection.close();
          }
          return;
        }
        if (error) {
          launchRunner();
        } else if (handshake.action === "error") {
          this.emit("error", {
            type: "HandshakeError",
            error: handshake.error,
          });
          this.timeline.error({ handshakeError: handshake.error });
        } else {
          finished = true;
          this.abortConnecting(); // we don't support switching connections yet
          this.handshakeCallbacks[handshake.action](handshake);
        }
      });

      if (!this.isCurrentAttempt(generation) || finished) {
        runner?.abort();
        return;
      }
      if (seq !== runnerSeq) {
        return;
      }
      this.runner = runner;
    };

    launchRunner();
  }

  private abortConnecting() {
    if (this.runner) {
      this.runner.abort();
      this.runner = null;
    }
  }

  private invalidateAttempt(onDetached?: () => void): number {
    this.connectionGeneration += 1;
    return this.cleanupAttempt(onDetached);
  }

  private cleanupAttempt(onDetached?: () => void): number {
    const generation = this.connectionGeneration;
    const wasPreparing = this.preparingConnection;
    const runner = this.runner;
    this.preparingConnection = false;
    this.runner = null;
    const connection = this.abandonConnection();
    this.clearRetryTimer();
    this.clearUnavailableTimer();

    // Detach first so reentrant listeners can only affect the replacement attempt.
    // Manual cleanup owns token/timeline invalidation; other cleanups only abort preparation.
    try {
      if (onDetached) {
        onDetached();
      } else if (wasPreparing) {
        this.options.onBeforeConnectAborted?.();
      }
    } finally {
      runner?.abort();
      connection?.close();
    }
    return generation;
  }

  private handleConnectionPreparationError(
    error: unknown,
    generation: number,
    isReconnect: boolean,
  ) {
    if (!this.isCurrentAttempt(generation)) {
      return;
    }
    this.preparingConnection = false;
    this.clearUnavailableTimer();
    this.emit("error", error);
    if (!this.isCurrentAttempt(generation)) {
      return;
    }
    if (isReconnect) {
      this.retryIn(this.reconnectDelay("backoff"));
    } else {
      this.updateState("failed");
    }
  }

  private updateStrategy() {
    this.strategy = this.options.getStrategy({
      key: this.key,
      timeline: this.timeline,
      useTLS: this.usingTLS,
    });
  }

  private retryIn(delay: number) {
    if (
      this.options.maxReconnectAttempts !== null &&
      this.reconnectAttempts >= this.options.maxReconnectAttempts
    ) {
      this.terminateConnection("exhausted");
      return;
    }
    this.reconnectAttempts += 1;
    const retryGeneration = this.invalidateAttempt();
    if (!this.isCurrentAttempt(retryGeneration)) {
      return;
    }
    this.timeline.info({ action: "retry", delay: delay });
    if (delay > 0) {
      this.emit("connecting_in", Math.round(delay / 1000));
      if (!this.isCurrentAttempt(retryGeneration)) {
        return;
      }
    }
    const normalizedDelay = delay || 0;
    this.pendingRetryDelay = normalizedDelay;
    this.retryTimer = new Timer(normalizedDelay, () => {
      this.retryTimer = null;
      this.pendingRetryDelay = null;
      if (!this.isCurrentAttempt(retryGeneration)) {
        return;
      }
      this.cleanupAttempt();
      if (this.isCurrentAttempt(retryGeneration)) {
        this.connectWithState("reconnecting", false);
      }
    });
  }

  private reconnectDelay(action?: "tls_only" | "backoff" | "retry"): number {
    if (action === "tls_only") {
      return 0;
    }
    if (action === "retry") {
      // Spread immediate retries (e.g. 4200 server shutdown) so a whole
      // node's clients do not reconnect onto the remaining nodes at once.
      const retryJitterMs = this.options.retryJitterMs ?? 0;
      return retryJitterMs > 0 ? Runtime.randomInt(retryJitterMs + 1) : 0;
    }
    const intervalSeconds = this.reconnectAttempts * this.reconnectAttempts;
    const delay = Math.min(intervalSeconds, this.options.maxReconnectGapInSeconds) * 1000;
    // Spread retries so clients dropped by one event do not return in lockstep.
    const jitter = this.options.reconnectJitter;
    if (!jitter || delay <= 0) {
      return delay;
    }
    return delay - Runtime.randomInt(Math.round(delay * jitter) + 1);
  }

  private clearRetryTimer() {
    if (this.retryTimer) {
      this.retryTimer.ensureAborted();
      this.retryTimer = null;
    }
    this.pendingRetryDelay = null;
  }

  private setUnavailableTimer(generation: number) {
    this.clearUnavailableTimer();
    this.unavailableTimer = new Timer(this.options.unavailableTimeout, () => {
      this.unavailableTimer = null;
      if (!this.isCurrentAttempt(generation) || this.connection) {
        return;
      }
      const expiredGeneration = this.invalidateAttempt();
      if (!this.isCurrentAttempt(expiredGeneration)) {
        return;
      }
      this.updateState("unavailable");
      if (
        !this.isCurrentAttempt(expiredGeneration) ||
        this.disconnectReason === "manual" ||
        this.disconnectReason === "refused" ||
        this.connection ||
        this.runner ||
        this.preparingConnection ||
        this.retryTimer
      ) {
        return;
      }
      this.retryIn(this.reconnectDelay("backoff"));
    });
  }

  private clearUnavailableTimer() {
    if (this.unavailableTimer) {
      this.unavailableTimer.ensureAborted();
      this.unavailableTimer = null;
    }
  }

  private sendActivityCheck() {
    this.stopActivityCheck();
    const connection = this.connection;
    const generation = this.connectionGeneration;
    this.connection.ping();
    // wait for pong response
    this.activityTimer = new Timer(this.options.pongTimeout, () => {
      this.activityTimer = null;
      if (this.connection !== connection || !this.isCurrentAttempt(generation)) {
        return;
      }
      this.timeline.error({ pong_timed_out: this.options.pongTimeout });
      this.retryIn(0);
    });
  }

  private resetActivityCheck() {
    this.stopActivityCheck();
    // send ping after inactivity
    if (this.connection && !this.connection.handlesActivityChecks()) {
      this.activityTimer = new Timer(this.activityTimeout, () => {
        this.sendActivityCheck();
      });
    }
  }

  private stopActivityCheck() {
    if (this.activityTimer) {
      this.activityTimer.ensureAborted();
      this.activityTimer = null;
    }
  }

  private buildConnectionCallbacks(errorCallbacks: ErrorCallbacks): ConnectionCallbacks {
    return Collections.extend<ConnectionCallbacks>({}, errorCallbacks, {
      message: (message) => {
        // includes pong messages from server
        this.resetActivityCheck();
        this.emit("message", message);
      },
      ping: () => {
        this.send_event(prefixedEvent("pong"), {});
      },
      activity: () => {
        this.resetActivityCheck();
      },
      error: (error) => {
        // just emit error to user - socket will already be closed by browser
        this.emit("error", error);
      },
      closed: () => {
        const closedConnection = this.abandonConnection();
        if (!closedConnection) {
          return;
        }
        if (this.shouldRetry() && !this.retryTimer) {
          this.retryIn(this.reconnectDelay());
        }
      },
    });
  }

  private buildHandshakeCallbacks(errorCallbacks: ErrorCallbacks): HandshakeCallbacks {
    return Collections.extend<HandshakeCallbacks>({}, errorCallbacks, {
      connected: (handshake: HandshakePayload) => {
        this.activityTimeout = Math.min(
          this.options.activityTimeout,
          handshake.activityTimeout,
          handshake.connection.activityTimeout || Infinity,
        );
        this.clearUnavailableTimer();
        this.reconnectAttempts = 0;
        this.disconnectReason = undefined;
        this.setConnection(handshake.connection);
        this.socket_id = this.connection.id;
        this.updateState("connected", { socket_id: this.socket_id });
      },
    });
  }

  private buildErrorCallbacks(): ErrorCallbacks {
    const withErrorEmitted = (callback) => {
      return (result: Action | HandshakePayload) => {
        const generation = this.connectionGeneration;
        if (result.error) {
          this.emit("error", { type: "WebSocketError", error: result.error });
          if (!this.isCurrentAttempt(generation)) {
            return;
          }
        }
        callback(result);
      };
    };

    return {
      tls_only: withErrorEmitted(() => {
        this.usingTLS = true;
        this.updateStrategy();
        this.retryIn(this.reconnectDelay("tls_only"));
      }),
      refused: withErrorEmitted(() => {
        this.terminateConnection("refused");
      }),
      backoff: withErrorEmitted(() => {
        this.retryIn(this.reconnectDelay("backoff"));
      }),
      retry: withErrorEmitted(() => {
        this.retryIn(this.reconnectDelay("retry"));
      }),
    };
  }

  private setConnection(connection) {
    this.connection = connection;
    const bound: Record<string, (...args: any[]) => any> = {};
    for (const event in this.connectionCallbacks) {
      const handler = this.connectionCallbacks[event];
      bound[event] = (...args: any[]) => {
        if (this.connection !== connection) {
          return;
        }
        handler(...args);
      };
      this.connection.bind(event, bound[event]);
    }
    this.boundConnectionCallbacks = bound;
    this.resetActivityCheck();
  }

  private abandonConnection() {
    if (!this.connection) {
      return;
    }
    this.stopActivityCheck();
    const callbacks = this.boundConnectionCallbacks || this.connectionCallbacks;
    for (const event in callbacks) {
      this.connection.unbind(event, callbacks[event]);
    }
    this.boundConnectionCallbacks = null;
    const connection = this.connection;
    this.connection = null;
    return connection;
  }

  private updateState(newState: string, data?: any) {
    const previousState = this.state;
    this.state = newState;
    if (previousState !== newState) {
      const transitionId = ++this.stateTransitionId;
      let newStateDescription = newState;
      if (newStateDescription === "connected") {
        newStateDescription += " with new socket ID " + data.socket_id;
      }
      Logger.debug("State changed", previousState + " -> " + newStateDescription);
      this.timeline.info({ state: newState, params: data });
      this.emit("state_change", { previous: previousState, current: newState });
      if (this.stateTransitionId !== transitionId) {
        return;
      }
      this.emit(newState, data);
    }
  }

  private isCurrentAttempt(generation: number): boolean {
    return generation === this.connectionGeneration;
  }

  private handleOnline() {
    if (
      this.disconnectReason === "manual" ||
      this.disconnectReason === "refused" ||
      this.state === "initialized" ||
      this.state === "failed" ||
      (this.options.maxReconnectAttempts !== null && this.options.maxReconnectAttempts <= 0)
    ) {
      return;
    }
    if (this.runner || this.preparingConnection) {
      this.reconnectAttempts = 0;
      return;
    }
    if (this.retryTimer) {
      if ((this.pendingRetryDelay ?? 0) > 0) {
        this.resumeImmediatelyOnOnline();
      }
      return;
    }
    if (this.connection) {
      return;
    }
    if (
      (this.state === "disconnected" && this.disconnectReason === "exhausted") ||
      this.state === "unavailable" ||
      this.state === "connected"
    ) {
      this.resumeImmediatelyOnOnline();
    }
  }

  private resumeImmediatelyOnOnline() {
    this.disconnectReason = undefined;
    this.reconnectAttempts = 0;
    this.retryIn(0);
  }

  private shouldRetry(): boolean {
    return (
      this.state === "connecting" || this.state === "reconnecting" || this.state === "connected"
    );
  }
}
