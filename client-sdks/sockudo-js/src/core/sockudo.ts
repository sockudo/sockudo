import AbstractRuntime from "../runtimes/interface";
import Runtime from "runtime";
import * as Collections from "./utils/collections";
import Channels from "./channels/channels";
import Channel from "./channels/channel";
import type { ChannelSubscriptionOptions } from "./channels/channel";
import { default as EventsDispatcher } from "./events/dispatcher";
import Timeline from "./timeline/timeline";
import TimelineSender from "./timeline/timeline_sender";
import TimelineLevel from "./timeline/level";
import { defineTransport } from "./strategies/strategy_builder";
import ConnectionManager from "./connection/connection_manager";
import { OneOffTimer, PeriodicTimer } from "./utils/timers";
import Defaults from "./defaults";
import Logger, { setLoggerConfig } from "./logger";
import Factory from "./utils/factory";
import {
  CapabilityTokenAuthData,
  CapabilityTokenExpiredData,
  Options,
  validateOptions,
} from "./options";
import { Config, getConfig } from "./config";
import StrategyOptions from "./strategies/strategy_options";
import UserFacade from "./user";
import DeltaCompressionManager from "./delta/manager";
import { DeltaStats } from "./delta/types";
import MessageDeduplicator from "./message_dedup";
import { Filter, validateFilter, FilterExamples } from "./channels/filter";
import type { FilterNode } from "./channels/filter";
import type {
  RecoveryPosition,
  ResumeFailedChannel,
  ResumeSuccessData,
  RewindCompleteData,
} from "./connection/protocol/message-types";
import {
  setProtocolVersion,
  prefixedEvent,
  isInternalEvent,
  isPlatformEvent,
} from "./protocol_prefix";
import { setWireFormat } from "./wire_format";
import { isWireSerial, normalizeWireSerial } from "./serial";
import {
  authTokenRefreshDelay,
  NormalizedAuthToken,
  normalizeAuthToken,
  requestAuthToken,
  TokenAuthError,
  TokenExpiredError,
  TokenRevokedError,
} from "./token_auth";

interface CapabilityTokenRequest {
  readonly controller?: AbortController;
  readonly promise: Promise<void>;
}

// Re-export filter types and utilities for easy access
export { Filter, validateFilter, FilterExamples };
export type { FilterNode };
export { MessageDeduplicator };

export default class Sockudo {
  /*  STATIC PROPERTIES */
  static instances: Sockudo[] = [];
  static isReady: boolean = false;

  private static _logToConsole: boolean = false;
  private static _log: ((message: any) => void) | undefined;

  static get logToConsole(): boolean {
    return this._logToConsole;
  }

  static set logToConsole(value: boolean) {
    this._logToConsole = value;
    setLoggerConfig({ logToConsole: value, log: this._log });
  }

  static get log(): ((message: any) => void) | undefined {
    return this._log;
  }

  static set log(fn: ((message: any) => void) | undefined) {
    this._log = fn;
    setLoggerConfig({ logToConsole: this._logToConsole, log: fn });
  }

  static Runtime: AbstractRuntime = Runtime;

  static ready() {
    Sockudo.isReady = true;
    for (let i = 0, l = Sockudo.instances.length; i < l; i++) {
      Sockudo.instances[i].connect();
    }
  }

  private static getClientFeatures(): string[] {
    return Collections.keys(
      Collections.filterObject({ ws: Runtime.Transports.ws }, function (t) {
        return t.isSupported({});
      }),
    );
  }

  /* INSTANCE PROPERTIES */
  key: string;
  config: Config;
  channels: Channels;
  global_emitter: EventsDispatcher;
  sessionID: number;
  timeline: Timeline;
  timelineSender: TimelineSender;
  connection: ConnectionManager;
  timelineSenderTimer: PeriodicTimer;
  user: UserFacade;
  deltaCompression: DeltaCompressionManager;
  messageDedup: MessageDeduplicator | null;
  capabilityTokenAuth?: CapabilityTokenAuthData;
  lastCapabilityTokenExpired?: CapabilityTokenExpiredData;
  private channelPositions: Map<string, RecoveryPosition> = new Map();
  private connectionRecoveryEnabled: boolean = false;
  private readonly authOptions: Pick<Options, "authCallback" | "authUrl" | "token">;
  private normalizedAuthToken?: NormalizedAuthToken;
  private authTokenRequest?: CapabilityTokenRequest;
  private authTokenRequestGeneration = 0;
  private authRefreshTimer?: OneOffTimer;
  private initialAuthTokenUsed = false;
  /** The protocol version this client negotiates: 2 for Sockudo-native, 7 for Pusher-compatible. */
  readonly protocolVersion: number;
  constructor(app_key: string, options: Options) {
    checkAppKey(app_key);
    validateOptions(options);
    this.protocolVersion = options.protocolVersion ?? 7;
    setProtocolVersion(this.protocolVersion);
    setWireFormat(options.wireFormat);
    this.key = app_key;
    this.authOptions = {
      authCallback: options.authCallback,
      authUrl: options.authUrl,
      token: options.token,
    };
    this.config = getConfig(options, this);
    if (options.token) {
      this.normalizedAuthToken = normalizeAuthToken(options.token);
    }

    this.channels = Factory.createChannels();
    this.global_emitter = new EventsDispatcher();
    this.sessionID = Runtime.randomInt(1000000000);

    this.timeline = new Timeline(this.key, this.sessionID, {
      cluster: this.config.cluster,
      features: Sockudo.getClientFeatures(),
      params: this.config.timelineParams || {},
      limit: 50,
      level: TimelineLevel.INFO,
      version: Defaults.VERSION,
    });
    if (this.config.enableStats) {
      this.timelineSender = Factory.createTimelineSender(this.timeline, {
        host: this.config.statsHost,
        path: "/timeline/v2/" + Runtime.TimelineTransport.name,
      });
    }

    const getStrategy = (options: StrategyOptions) => {
      return Runtime.getDefaultStrategy(this.config, options, defineTransport);
    };

    this.connection = Factory.createConnectionManager(this.key, {
      getStrategy: getStrategy,
      timeline: this.timeline,
      activityTimeout: this.config.activityTimeout,
      pongTimeout: this.config.pongTimeout,
      unavailableTimeout: this.config.unavailableTimeout,
      useTLS: Boolean(this.config.useTLS),
      maxReconnectAttempts: this.config.maxReconnectAttempts,
      maxReconnectGapInSeconds: this.config.maxReconnectGapInSeconds,
      reconnectJitter: this.config.reconnectJitter,
      retryJitterMs: this.config.retryJitterMs,
      beforeConnect:
        options.authCallback || options.authUrl
          ? (reason) => this.prepareCapabilityToken(reason)
          : undefined,
      onBeforeConnectAborted:
        options.authCallback || options.authUrl
          ? () => this.invalidateCapabilityTokenRequest()
          : undefined,
      onDisconnect: () => {
        this.timelineSenderTimer?.ensureAborted();
        this.timelineSenderTimer = null;
        this.invalidateCapabilityTokenRequest();
      },
    });

    // Initialize message deduplication (enabled by default)
    const dedupEnabled = options.messageDeduplication !== false;
    this.messageDedup = dedupEnabled
      ? new MessageDeduplicator(options.messageDeduplicationCapacity || 1000)
      : null;

    this.connectionRecoveryEnabled = options.connectionRecovery === true;

    // Initialize delta compression manager if configured
    // Note: We always create the manager if deltaCompression option is present,
    // but only enable it automatically if enabled: true
    if (options.deltaCompression !== undefined) {
      this.deltaCompression = new DeltaCompressionManager(
        options.deltaCompression || {},
        (event: string, data: any) => this.send_event(event, data),
      );
    }

    this.connection.bind("connected", () => {
      this.scheduleCapabilityTokenRefresh();
      this.subscribeAll();
      if (this.connectionRecoveryEnabled && this.channelPositions.size > 0) {
        const channelPositions: Record<string, RecoveryPosition> = {};
        this.channelPositions.forEach((position, channel) => {
          channelPositions[channel] = { ...position };
        });
        this.send_event(
          prefixedEvent("resume"),
          JSON.stringify({ channel_positions: channelPositions }),
        );
      }
      if (this.timelineSender) {
        this.timelineSender.send(this.connection.isUsingTLS());
      }
      // Enable delta compression after connection only if explicitly enabled
      if (this.deltaCompression && options.deltaCompression?.enabled === true) {
        this.deltaCompression.enable();
      }
    });

    this.connection.bind("message", (event) => {
      // Deduplicate messages using the server-provided message_id
      if (this.messageDedup && event.message_id) {
        if (this.messageDedup.isDuplicate(event.message_id)) {
          return;
        }
        this.messageDedup.track(event.message_id);
      }

      const eventName = event.event;
      if (typeof eventName !== "string" || eventName.length === 0) {
        Logger.debug("Dropping decoded frame without an event name", event);
        return;
      }
      const internal = isInternalEvent(eventName);

      if (eventName === prefixedEvent("auth_success")) {
        this.capabilityTokenAuth = normalizeCapabilityTokenAuthData(event.data);
        this.global_emitter.emit(eventName, this.capabilityTokenAuth);
        return;
      }
      if (eventName === prefixedEvent("token_expired")) {
        const expired = normalizeCapabilityTokenExpiredData(event.data);
        this.lastCapabilityTokenExpired = expired;
        this.global_emitter.emit(eventName, expired);
        if (expired.code === 40142) {
          if (this.hasAuthTokenProvider()) {
            void this.refreshCapabilityToken("expired").catch((error) => {
              this.global_emitter.emit("error", error);
            });
          } else {
            this.global_emitter.emit("error", new TokenExpiredError(expired.reason));
          }
        } else if (expired.code === 40160) {
          this.abortAuthRefreshTimer();
          this.global_emitter.emit("error", new TokenRevokedError(expired.reason));
        }
        return;
      }

      // Track serial per channel for connection recovery
      if (this.connectionRecoveryEnabled && event.channel && isWireSerial((event as any).serial)) {
        this.channelPositions.set(event.channel, {
          stream_id: event.stream_id,
          serial: event.serial,
          last_message_id: event.message_id,
        });
      }

      // Handle connection recovery protocol events
      if (eventName === prefixedEvent("resume_success")) {
        const resumeData = normalizeResumeSuccessData(event.data);
        for (const recovered of resumeData.recovered) {
          if (recovered.channel && recovered.position) {
            this.channelPositions.set(recovered.channel, recovered.position);
          }
        }
        Logger.debug("Connection recovery succeeded", resumeData);
        this.global_emitter.emit(eventName, resumeData);
        return;
      }
      if (eventName === prefixedEvent("resume_failed")) {
        const failData = normalizeResumeFailedData(event.data);
        Logger.warn("Connection recovery failed for channel", failData);
        if (failData && failData.channel) {
          this.channelPositions.delete(failData.channel);
          const failedChannel = this.channel(failData.channel);
          if (failedChannel) {
            failedChannel.subscribe();
          }
        }
        this.global_emitter.emit(eventName, failData);
        return;
      }

      if (eventName === prefixedEvent("rewind_complete")) {
        event.data = normalizeRewindCompleteData(event.data);
      }

      // Handle delta compression protocol events
      if (this.deltaCompression) {
        if (eventName === prefixedEvent("delta_compression_enabled")) {
          this.deltaCompression.handleEnabled(event.data);
          // Don't return - let it emit to global listeners
        } else if (eventName === prefixedEvent("delta_cache_sync") && event.channel) {
          this.deltaCompression.handleCacheSync(event.channel, event.data);
          return;
        } else if (eventName === prefixedEvent("delta") && event.channel) {
          // Check if channel still exists before processing delta
          // This prevents errors from in-flight delta messages after unsubscribe
          const channel = this.channel(event.channel);
          if (!channel) {
            // Channel was unsubscribed, silently ignore delta message
            return;
          }

          // Decode delta and emit reconstructed event
          const reconstructedEvent = this.deltaCompression.handleDeltaMessage(
            event.channel,
            event.data,
          );
          if (reconstructedEvent) {
            // Route to channel
            if (channel) {
              channel.handleEvent(reconstructedEvent);
            }
            // Emit globally
            this.global_emitter.emit(reconstructedEvent.event, reconstructedEvent.data);
          }
          return;
        }
      }

      if (event.channel) {
        const channel = this.channel(event.channel);
        if (channel) {
          channel.handleEvent(event);
        }

        // Store full messages for delta compression
        if (
          this.deltaCompression &&
          event.event &&
          !isPlatformEvent(event.event) &&
          !isInternalEvent(event.event)
        ) {
          // Extract sequence number from message level (not from data)
          let sequence: number | undefined;
          if (typeof (event as any).sequence === "number") {
            sequence = (event as any).sequence;
          }

          // Extract conflation_key before we delete it
          let conflationKey: string | undefined;
          if (typeof (event as any).conflation_key === "string") {
            conflationKey = (event as any).conflation_key;
          }

          // Use RAW message and strip metadata fields using REGEX
          // This preserves exact byte representation (including float precision)
          // We MUST NOT use JSON.parse/stringify as it can change float representations
          let fullMessage = event.rawMessage || "";

          if (fullMessage && sequence !== undefined) {
            // Strip metadata fields using regex to preserve exact bytes
            // Pattern matches: ,"__delta_seq":NUMBER or "__delta_seq":NUMBER, at start
            fullMessage = fullMessage.replace(/,"__delta_seq":\d+/g, "");
            fullMessage = fullMessage.replace(/"__delta_seq":\d+,/g, "");
            // Pattern matches: ,"__conflation_key":"..." or "__conflation_key":"...", at start
            fullMessage = fullMessage.replace(/,"__conflation_key":"[^"]*"/g, "");
            fullMessage = fullMessage.replace(/"__conflation_key":"[^"]*",/g, "");
          }

          this.deltaCompression.handleFullMessage(
            event.channel,
            fullMessage,
            sequence,
            conflationKey,
            event.event,
          );
        }
      }
      // Emit globally [deprecated]
      if (!internal) {
        this.global_emitter.emit(event.event, event.data);
      }
    });
    const disconnectChannels = () => {
      this.channels.disconnect();
    };
    this.connection.bind("connecting", disconnectChannels);
    this.connection.bind("reconnecting", disconnectChannels);
    this.connection.bind("disconnected", () => {
      this.channels.disconnect();
    });
    this.connection.bind("error", (err) => {
      Logger.warn(err);
    });

    Sockudo.instances.push(this);
    this.timeline.info({ instances: Sockudo.instances.length });

    this.user = new UserFacade(this);

    if (Sockudo.isReady) {
      this.connect();
    }
  }

  channel(name: string): Channel {
    return this.channels.find(name);
  }

  allChannels(): Channel[] {
    return this.channels.all();
  }

  connect() {
    this.connection.connect();

    if (this.timelineSender) {
      if (!this.timelineSenderTimer) {
        const usingTLS = this.connection.isUsingTLS();
        const timelineSender = this.timelineSender;
        this.timelineSenderTimer = new PeriodicTimer(60000, function () {
          timelineSender.send(usingTLS);
        });
      }
    }
  }

  disconnect() {
    this.connection.disconnect();
  }

  private hasAuthTokenProvider(): boolean {
    return Boolean(this.authOptions.authCallback || this.authOptions.authUrl);
  }

  private async prepareCapabilityToken(reason: "initial" | "reconnect"): Promise<void> {
    if (!this.initialAuthTokenUsed && this.authOptions.token) {
      this.initialAuthTokenUsed = true;
      this.normalizedAuthToken = normalizeAuthToken(this.authOptions.token);
      this.config.authToken = this.normalizedAuthToken.token;
      return;
    }
    await this.refreshCapabilityToken(reason, false);
  }

  private invalidateCapabilityTokenRequest(): void {
    this.authTokenRequestGeneration += 1;
    const request = this.authTokenRequest;
    this.authTokenRequest = undefined;
    this.abortAuthRefreshTimer();
    request?.controller?.abort();
  }

  private refreshCapabilityToken(
    reason: "initial" | "reconnect" | "refresh" | "expired",
    sendRefreshFrame = true,
  ): Promise<void> {
    if (!this.hasAuthTokenProvider()) {
      return Promise.reject(new TokenAuthError("No capability-token provider is configured"));
    }
    if (this.authTokenRequest) {
      return this.authTokenRequest.promise;
    }

    const generation = this.authTokenRequestGeneration;
    const controller = typeof AbortController !== "undefined" ? new AbortController() : undefined;
    const rawRequest = requestAuthToken(this.authOptions, {
      socketId: this.connection?.socket_id,
      reason,
      signal: controller?.signal,
    });
    if (generation !== this.authTokenRequestGeneration) {
      controller?.abort();
      void rawRequest.then(
        () => {},
        () => {},
      );
      return Promise.resolve();
    }

    const request: CapabilityTokenRequest = {
      controller,
      promise: rawRequest
        .then((token) => {
          if (!this.isCurrentCapabilityTokenRequest(request)) {
            return;
          }
          this.normalizedAuthToken = token;
          this.config.authToken = token.token;
          if (sendRefreshFrame && this.connection.state === "connected") {
            const sent = this.send_event(prefixedEvent("auth"), { token: token.token });
            if (!sent) {
              throw new TokenAuthError("Unable to send the capability-token refresh frame");
            }
          }
          if (this.isCurrentCapabilityTokenRequest(request)) {
            this.scheduleCapabilityTokenRefresh();
          }
        })
        .catch((error) => {
          if (this.isCurrentCapabilityTokenRequest(request)) {
            throw error;
          }
        })
        .finally(() => {
          if (this.authTokenRequest === request) {
            this.authTokenRequest = undefined;
          }
        }),
    };
    this.authTokenRequest = request;
    return request.promise;
  }

  private isCurrentCapabilityTokenRequest(request: CapabilityTokenRequest): boolean {
    return this.authTokenRequest === request;
  }

  private scheduleCapabilityTokenRefresh(): void {
    this.abortAuthRefreshTimer();
    if (!this.hasAuthTokenProvider() || !this.normalizedAuthToken) {
      return;
    }
    const delay = authTokenRefreshDelay(this.normalizedAuthToken);
    if (delay === undefined) {
      return;
    }
    this.authRefreshTimer = new OneOffTimer(delay, () => {
      this.authRefreshTimer = undefined;
      void this.refreshCapabilityToken("refresh", this.connection.state === "connected").catch(
        (error) => this.global_emitter.emit("error", error),
      );
    });
  }

  private abortAuthRefreshTimer(): void {
    this.authRefreshTimer?.ensureAborted();
    this.authRefreshTimer = undefined;
  }

  bind(event_name: string, callback: (...args: any[]) => any, context?: any): Sockudo {
    this.global_emitter.bind(event_name, callback, context);
    return this;
  }

  unbind(event_name?: string, callback?: (...args: any[]) => any, context?: any): Sockudo {
    this.global_emitter.unbind(event_name, callback, context);
    return this;
  }

  bind_global(callback: (...args: any[]) => any): Sockudo {
    this.global_emitter.bind_global(callback);
    return this;
  }

  unbind_global(callback?: (...args: any[]) => any): Sockudo {
    this.global_emitter.unbind_global(callback);
    return this;
  }

  unbind_all(_callback?: (...args: any[]) => any): Sockudo {
    this.global_emitter.unbind_all();
    return this;
  }

  subscribeAll() {
    let channelName;
    for (channelName in this.channels.channels) {
      if (this.channels.channels.hasOwnProperty(channelName)) {
        this.subscribe(channelName);
      }
    }
  }

  /**
   * Subscribe to a channel with optional filters and delta compression settings
   *
   * @param channel_name - The name of the channel to subscribe to
   * @param options - Optional subscription options:
   *   - If a FilterNode: Used as tags filter (backward compatible)
   *   - If an object: { filter?: FilterNode, delta?: ChannelDeltaSettings }
   *
   * @example
   * // Simple subscription
   * sockudo.subscribe('my-channel');
   *
   * @example
   * // Subscription with tags filter (backward compatible)
   * sockudo.subscribe('my-channel', Filter.eq('type', 'important'));
   *
   * @example
   * // Subscription with delta compression
   * sockudo.subscribe('my-channel', { delta: { enabled: true, algorithm: 'fossil' } });
   *
   * @example
   * // Subscription with both filter and delta settings
   * sockudo.subscribe('my-channel', {
   *   filter: Filter.eq('type', 'important'),
   *   delta: { enabled: true, algorithm: 'xdelta3' }
   * });
   *
   * @example
   * // Disable delta compression for a specific channel
   * sockudo.subscribe('my-channel', { delta: { enabled: false } });
   *
   * @example
   * // Opt into raw annotation.create / annotation.delete events.
   * // This sends modes: ["SUBSCRIBE", "ANNOTATION_SUBSCRIBE"] because explicit
   * // modes replace defaults on the server.
   * sockudo.subscribe('my-channel', { annotationSubscribe: true });
   */
  subscribe(channel_name: string, options?: any | ChannelSubscriptionOptions) {
    const channel = this.channels.add(channel_name, this);

    if (options) {
      if (
        typeof options === "object" &&
        ("filter" in options ||
          "expression" in options ||
          "delta" in options ||
          "events" in options ||
          "rewind" in options ||
          "annotationSubscribe" in options)
      ) {
        if (options.filter) {
          channel.tagsFilter = options.filter;
        }
        if (options.delta) {
          channel.setDeltaSettings(options.delta);
        }
        if (options.events) {
          channel.eventsFilter = options.events;
        }
        if (options.expression) {
          channel.expressionFilter = options.expression;
        }
        if ("rewind" in options) {
          channel.rewind = options.rewind ?? null;
        }
        if ("annotationSubscribe" in options) {
          channel.annotationSubscribe = !!options.annotationSubscribe;
        }
      } else {
        channel.tagsFilter = options;
      }
    }

    if (channel.subscriptionPending && channel.subscriptionCancelled) {
      channel.reinstateSubscription();
    } else if (!channel.subscriptionPending && this.connection.state === "connected") {
      channel.subscribe();
    }
    return channel;
  }

  unsubscribe(channel_name: string) {
    let channel = this.channels.find(channel_name);
    if (channel && channel.subscriptionPending) {
      channel.cancelSubscription();
    } else {
      channel = this.channels.remove(channel_name);
      if (channel && channel.subscribed) {
        channel.unsubscribe();
      } else channel?.disconnect();
    }

    this.channelPositions.delete(channel_name);

    // Clear delta compression state for this channel to prevent stale base messages
    // on resubscribe. The server also clears its state, so both sides start fresh.
    if (this.deltaCompression) {
      this.deltaCompression.clearChannelState(channel_name);
    }
  }

  send_event(event_name: string, data: any, channel?: string) {
    return this.connection.send_event(event_name, data, channel);
  }

  shouldUseTLS(): boolean {
    return this.config.useTLS;
  }

  signin() {
    this.user.signin();
  }

  /**
   * Get delta compression statistics
   * @returns {DeltaStats} Statistics about delta compression bandwidth savings
   */
  getDeltaStats(): DeltaStats | null {
    if (!this.deltaCompression) {
      return null;
    }
    return this.deltaCompression.getStats();
  }

  /**
   * Reset delta compression statistics
   */
  resetDeltaStats(): void {
    if (this.deltaCompression) {
      this.deltaCompression.resetStats();
    }
  }

  getRecoveryPosition(channelName: string): RecoveryPosition | null {
    const position = this.channelPositions.get(channelName);
    return position ? { ...position } : null;
  }

  getRecoveryPositions(): Record<string, RecoveryPosition> {
    return Object.fromEntries(
      Array.from(this.channelPositions.entries()).map(([channel, position]) => [
        channel,
        { ...position },
      ]),
    );
  }

  setRecoveryPosition(channelName: string, position: RecoveryPosition | null): void {
    if (position == null) {
      this.channelPositions.delete(channelName);
      return;
    }
    this.channelPositions.set(channelName, { ...position });
  }

  setRecoveryPositions(positions: Record<string, RecoveryPosition>): void {
    this.channelPositions.clear();
    Object.entries(positions).forEach(([channel, position]) => {
      this.channelPositions.set(channel, { ...position });
    });
  }
}

function normalizeResumeRecoveredChannel(value: any) {
  return {
    channel: value?.channel ?? "",
    source: value?.source ?? "",
    replayed: typeof value?.replayed === "number" ? value.replayed : 0,
    position:
      value?.position && isWireSerial(value.position.serial)
        ? {
            stream_id: value.position.stream_id,
            serial: value.position.serial,
            last_message_id: value.position.last_message_id,
          }
        : undefined,
  };
}

function normalizeResumeFailedData(data: any): ResumeFailedChannel {
  const value = typeof data === "string" ? JSON.parse(data) : (data ?? {});
  return {
    channel: value.channel ?? "",
    code: value.code ?? "",
    reason: value.reason ?? "",
    expected_stream_id: value.expected_stream_id ?? undefined,
    current_stream_id: value.current_stream_id ?? undefined,
    oldest_available_serial: normalizeWireSerial(value.oldest_available_serial),
    newest_available_serial: normalizeWireSerial(value.newest_available_serial),
  };
}

function normalizeResumeSuccessData(data: any): ResumeSuccessData {
  const value = typeof data === "string" ? JSON.parse(data) : (data ?? {});
  return {
    recovered: Array.isArray(value.recovered)
      ? value.recovered.map(normalizeResumeRecoveredChannel)
      : [],
    failed: Array.isArray(value.failed)
      ? value.failed.map((entry: any) => normalizeResumeFailedData(entry))
      : [],
  };
}

function normalizeRewindCompleteData(data: any): RewindCompleteData {
  const value = typeof data === "string" ? JSON.parse(data) : (data ?? {});
  return {
    historical_count: typeof value.historical_count === "number" ? value.historical_count : 0,
    live_count: typeof value.live_count === "number" ? value.live_count : 0,
    complete: Boolean(value.complete),
    truncated_by_retention: Boolean(value.truncated_by_retention),
    truncated_by_limit: Boolean(value.truncated_by_limit),
  };
}

function normalizeCapabilityTokenAuthData(data: any): CapabilityTokenAuthData {
  const value = typeof data === "string" ? JSON.parse(data) : (data ?? {});
  return {
    clientId: typeof value.client_id === "string" ? value.client_id : undefined,
    jti: typeof value.jti === "string" ? value.jti : undefined,
    exp: typeof value.exp === "number" ? value.exp : undefined,
  };
}

function normalizeCapabilityTokenExpiredData(data: any): CapabilityTokenExpiredData {
  const value = typeof data === "string" ? JSON.parse(data) : (data ?? {});
  return {
    code: typeof value.code === "number" ? value.code : undefined,
    reason: typeof value.reason === "string" ? value.reason : undefined,
  };
}

function checkAppKey(key) {
  if (key === null || key === undefined) {
    throw "You must pass your app key when you instantiate Sockudo.";
  }
}

Runtime.setup(Sockudo);
