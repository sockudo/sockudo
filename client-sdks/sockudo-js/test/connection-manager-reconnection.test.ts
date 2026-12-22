import { afterEach, describe, expect, it, vi } from "vitest";
import Runtime from "runtime";
import { getConfig } from "../src/core/config";
import { validateOptions } from "../src/core/options";
import Connection from "../src/core/connection/connection";
import ConnectionManager from "../src/core/connection/connection_manager";
import EventsDispatcher from "../src/core/events/dispatcher";
import SequentialStrategy from "../src/core/strategies/sequential_strategy";
import type Reachability from "../src/core/reachability";
import type Strategy from "../src/core/strategies/strategy";
import type Timeline from "../src/core/timeline/timeline";
import type TransportConnection from "../src/core/transports/transport_connection";
import { createDeferred, fakeConnection, flushMicrotasks, retryCount } from "./reconnect-helpers";

const createdManagers: ConnectionManager[] = [];

describe("connection manager reconnection", () => {
  afterEach(() => {
    for (const manager of createdManagers.splice(0)) {
      manager.disconnect();
    }
    vi.useRealTimers();
    vi.restoreAllMocks();
  });

  it("uses parity defaults and preserves null as unlimited", () => {
    const defaults = getConfig({ cluster: "local" }, {});
    const unlimited = getConfig({ cluster: "local", maxReconnectAttempts: null }, {});

    expect(defaults.maxReconnectAttempts).toBe(6);
    expect(defaults.maxReconnectGapInSeconds).toBe(120);
    expect(defaults.reconnectJitter).toBe(0);
    expect(defaults.retryJitterMs).toBe(0);
    expect(getConfig({ cluster: "local", retryJitterMs: -5 }, {}).retryJitterMs).toBe(0);
    expect(getConfig({ cluster: "local", retryJitterMs: 2500.4 }, {}).retryJitterMs).toBe(2500);
    expect(unlimited.maxReconnectAttempts).toBeNull();
  });

  it("emits reconnecting and stops at the configured attempt limit", async () => {
    vi.useFakeTimers();
    const { callbacks, manager } = createManager({ maxReconnectAttempts: 1 });
    const states: string[] = [];
    manager.bind("state_change", ({ current }) => states.push(current));

    manager.connect();
    callbacks[0](null, { action: "backoff" });
    await vi.advanceTimersByTimeAsync(0);

    expect(states).toEqual(["connecting", "reconnecting"]);

    callbacks[1](null, { action: "backoff" });

    expect(manager.state).toBe("disconnected");
    expect(states.at(-1)).toBe("disconnected");
  });

  it("uses quadratic capped delays and resets attempts after success", async () => {
    vi.useFakeTimers();
    const { callbacks, manager, timeline } = createManager({
      maxReconnectAttempts: null,
      maxReconnectGapInSeconds: 5,
    });
    const internals = manager as unknown as { reconnectAttempts: number };
    internals.reconnectAttempts = 3;

    manager.errorCallbacks.backoff({ action: "backoff" });

    expect(timeline.info).toHaveBeenLastCalledWith({ action: "retry", delay: 5000 });

    await vi.advanceTimersByTimeAsync(5000);
    const connection = fakeConnection();
    callbacks[0](null, {
      action: "connected",
      activityTimeout: 120_000,
      connection,
    });

    expect(manager.state).toBe("connected");
    expect(internals.reconnectAttempts).toBe(0);

    timeline.info.mockClear();
    manager.errorCallbacks.retry({ action: "retry" });
    manager.connectionCallbacks.closed();

    expect(timeline.info).toHaveBeenCalledTimes(1);
    expect(timeline.info).toHaveBeenLastCalledWith({ action: "retry", delay: 0 });

    manager.disconnect();
    internals.reconnectAttempts = 4;
    manager.connect();

    expect(internals.reconnectAttempts).toBe(0);
  });

  it("prepares a fresh token before initial and reconnect attempts", async () => {
    vi.useFakeTimers();
    const reasons: string[] = [];
    const { callbacks, manager } = createManager({
      beforeConnect: async (reason) => {
        reasons.push(reason);
      },
    });

    manager.connect();
    await vi.runAllTicks();
    callbacks[0](null, { action: "backoff" });
    await vi.advanceTimersByTimeAsync(0);

    expect(reasons).toEqual(["initial", "reconnect"]);
  });

  it("keeps delays exact when jitter is not configured", () => {
    const { manager, timeline } = createManager({ maxReconnectAttempts: null });
    const internals = manager as unknown as { reconnectAttempts: number };
    internals.reconnectAttempts = 3;
    manager.errorCallbacks.backoff({ action: "backoff" });

    expect(timeline.info).toHaveBeenLastCalledWith({ action: "retry", delay: 9000 });
  });

  it("randomizes the delay downwards within the configured fraction", () => {
    const { manager, timeline } = createManager({
      maxReconnectAttempts: null,
      reconnectJitter: 0.5,
    });
    const internals = manager as unknown as { reconnectAttempts: number };

    // Half of the 9s delay is randomized away, so delays land in [4500, 9000].
    const delays = new Set<number>();
    for (let i = 0; i < 200; i++) {
      internals.reconnectAttempts = 3;
      manager.errorCallbacks.backoff({ action: "backoff" });
      const delay = lastRetryDelay(timeline);
      expect(delay).toBeGreaterThanOrEqual(4500);
      expect(delay).toBeLessThanOrEqual(9000);
      delays.add(delay);
    }

    expect(delays.size).toBeGreaterThan(1);
  });

  it("never jitters past the cap or below zero at full jitter", () => {
    const { manager, timeline } = createManager({
      maxReconnectAttempts: null,
      maxReconnectGapInSeconds: 5,
      reconnectJitter: 1,
    });
    const internals = manager as unknown as { reconnectAttempts: number };

    for (let i = 0; i < 200; i++) {
      internals.reconnectAttempts = 10;
      manager.errorCallbacks.backoff({ action: "backoff" });
      const delay = lastRetryDelay(timeline);
      expect(delay).toBeGreaterThanOrEqual(0);
      expect(delay).toBeLessThanOrEqual(5000);
    }
  });

  it("clamps out-of-range jitter values", () => {
    expect(getConfig({ cluster: "local", reconnectJitter: 5 }, {}).reconnectJitter).toBe(1);
    expect(getConfig({ cluster: "local", reconnectJitter: -1 }, {}).reconnectJitter).toBe(0);
    expect(getConfig({ cluster: "local", reconnectJitter: NaN }, {}).reconnectJitter).toBe(0);
  });

  it("leaves immediate retry and TLS-upgrade paths un-jittered", () => {
    const { manager, timeline } = createManager({
      maxReconnectAttempts: null,
      reconnectJitter: 1,
    });
    const internals = manager as unknown as { reconnectAttempts: number };
    internals.reconnectAttempts = 10;

    manager.errorCallbacks.retry({ action: "retry" });
    expect(timeline.info).toHaveBeenLastCalledWith({ action: "retry", delay: 0 });

    manager.errorCallbacks.tls_only({ action: "tls_only" });
    expect(timeline.info).toHaveBeenLastCalledWith({ action: "retry", delay: 0 });
  });

  it("spreads immediate retries over retryJitterMs but keeps TLS upgrades immediate", () => {
    const { manager, timeline } = createManager({
      maxReconnectAttempts: null,
      retryJitterMs: 3000,
    });

    const delays = new Set<number>();
    for (let i = 0; i < 200; i++) {
      manager.errorCallbacks.retry({ action: "retry" });
      const delay = lastRetryDelay(timeline);
      expect(delay).toBeGreaterThanOrEqual(0);
      expect(delay).toBeLessThanOrEqual(3000);
      delays.add(delay);
    }
    expect(delays.size).toBeGreaterThan(1);

    manager.errorCallbacks.tls_only({ action: "tls_only" });
    expect(timeline.info).toHaveBeenLastCalledWith({ action: "retry", delay: 0 });
  });

  it("cancels delayed backoff from public close paths and resets attempts on online", async () => {
    vi.useFakeTimers();

    // Public close code 4200 with retryJitterMs leaves state stale "connected" with no live
    // connection while a delayed retry timer is pending.
    vi.spyOn(Runtime, "randomInt").mockReturnValue(2500);
    const staleConnected = createManager({
      maxReconnectAttempts: 4,
      retryJitterMs: 3000,
    });
    staleConnected.manager.connect();
    const { connection: conn1, transport: transport1 } = realConnection("1.1");
    staleConnected.callbacks[0](null, {
      action: "connected",
      activityTimeout: 120_000,
      connection: conn1,
    });

    transport1.emit("closed", { code: 4200, reason: "Server restarting" });

    expect(staleConnected.manager.state).toBe("connected");
    expect(staleConnected.manager.connection).toBeNull();
    expect(lastRetryDelay(staleConnected.timeline)).toBe(2500);

    // Offline remains probe-only: does not force unavailable or cancel retries.
    staleConnected.network.emit("offline");
    expect(staleConnected.manager.state).toBe("connected");

    // Coming online cancels the 2500ms retry delay, resets attempts, and retries immediately.
    staleConnected.network.emit("online");
    expect(lastRetryDelay(staleConnected.timeline)).toBe(0);

    await vi.advanceTimersByTimeAsync(0);
    expect(staleConnected.manager.state).toBe("reconnecting");
    expect(staleConnected.callbacks).toHaveLength(2);

    // Public close code 4100 followed by repeated backoff actions builds up quadratic delay
    // (0s -> 1s -> 4s); online cancels the 4s delay, resets attempts, and keeps the new runner.
    const backoffPath = createManager({ maxReconnectAttempts: 4 });
    backoffPath.manager.connect();
    const { connection: conn2, transport: transport2 } = realConnection("2.1");
    backoffPath.callbacks[0](null, {
      action: "connected",
      activityTimeout: 120_000,
      connection: conn2,
    });

    transport2.emit("closed", { code: 4100, reason: "Over capacity" });
    expect(lastRetryDelay(backoffPath.timeline)).toBe(0);
    await vi.advanceTimersByTimeAsync(0); // attempt 1 -> reconnecting
    backoffPath.callbacks[1](null, { action: "backoff" });
    expect(lastRetryDelay(backoffPath.timeline)).toBe(1000);
    await vi.advanceTimersByTimeAsync(1000); // attempt 2 -> reconnecting
    backoffPath.callbacks[2](null, { action: "backoff" });
    expect(lastRetryDelay(backoffPath.timeline)).toBe(4000);

    backoffPath.network.emit("online");
    expect(lastRetryDelay(backoffPath.timeline)).toBe(0);
    await vi.advanceTimersByTimeAsync(0);
    expect(backoffPath.manager.state).toBe("reconnecting");
    expect(backoffPath.callbacks).toHaveLength(4);

    // Next backoff uses the reset counter (1s instead of 9s).
    backoffPath.callbacks[3](null, { action: "backoff" });
    expect(lastRetryDelay(backoffPath.timeline)).toBe(1000);
  });

  it("resumes from budget-exhausted disconnected on online and resets attempts", async () => {
    vi.useFakeTimers();
    const onDisconnect = vi.fn();
    const onAttemptInvalidated = vi.fn();
    const { callbacks, manager, network, timeline } = createManager({
      maxReconnectAttempts: 1,
      onDisconnect,
      onAttemptInvalidated,
    });

    manager.connect();
    callbacks[0](null, { action: "backoff" });
    await vi.advanceTimersByTimeAsync(0);
    callbacks[1](null, { action: "backoff" });

    expect(manager.state).toBe("disconnected");
    expect(callbacks).toHaveLength(2);
    // Budget exhaustion invalidates token/attempt work without running terminal onDisconnect.
    expect(onDisconnect).not.toHaveBeenCalled();
    expect(onAttemptInvalidated).toHaveBeenCalled();

    timeline.info.mockClear();
    network.emit("online");
    await vi.advanceTimersByTimeAsync(0);

    expect(manager.state).toBe("reconnecting");
    expect(callbacks).toHaveLength(3);
    expect(retryCount(timeline)).toBe(1);

    // Budget was reset on online, so one more backoff exhausts again.
    callbacks[2](null, { action: "backoff" });
    expect(manager.state).toBe("disconnected");

    // Also verify recovery after offline watchdog expiries exhaust default maxReconnectAttempts.
    const offline = createManager({ maxReconnectAttempts: 2, unavailableTimeout: 1000 });
    offline.manager.connect();
    await vi.advanceTimersByTimeAsync(1000); // attempt 0 -> unavailable -> 0ms retry (attempt 1)
    await vi.advanceTimersToNextTimerAsync();
    await vi.advanceTimersByTimeAsync(1000); // attempt 1 -> unavailable -> 1s retry (attempt 2)
    await vi.advanceTimersByTimeAsync(1000);
    await vi.advanceTimersByTimeAsync(1000); // attempt 2 -> unavailable -> exhausted
    expect(offline.manager.state).toBe("disconnected");
    expect(offline.callbacks).toHaveLength(3);

    offline.network.emit("online");
    await vi.advanceTimersByTimeAsync(0);
    expect(offline.manager.state).toBe("reconnecting");
    expect(offline.callbacks).toHaveLength(4);
  });

  it("aborts stalled initial and reconnect strategy runners on online and retries immediately", async () => {
    vi.useFakeTimers();

    // Active initial attempt stalled on dead interface
    const initial = createManager({ maxReconnectAttempts: null });
    initial.manager.connect();
    expect(initial.callbacks).toHaveLength(1);

    initial.network.emit("online");
    expect(initial.runners[0].abort).toHaveBeenCalledTimes(1);
    await vi.advanceTimersByTimeAsync(0);

    expect(initial.manager.state).toBe("reconnecting");
    expect(initial.callbacks).toHaveLength(2);

    // Active reconnect attempt: aborts stalled runner, retries immediately, and resets attempt budget
    const reconnect = createManager({ maxReconnectAttempts: 2 });
    reconnect.manager.connect();
    reconnect.callbacks[0](null, { action: "backoff" });
    await vi.advanceTimersByTimeAsync(0);
    expect(reconnect.manager.state).toBe("reconnecting");
    expect(reconnect.callbacks).toHaveLength(2);

    reconnect.network.emit("online");
    expect(reconnect.runners[1].abort).toHaveBeenCalledTimes(1);
    await vi.advanceTimersByTimeAsync(0);

    expect(reconnect.manager.state).toBe("reconnecting");
    expect(reconnect.callbacks).toHaveLength(3);

    // Budget was reset to 0 before retryIn(0) consumed attempt 1, so next backoff is 1s (still within max=2).
    reconnect.callbacks[2](null, { action: "backoff" });
    expect(lastRetryDelay(reconnect.timeline)).toBe(1000);
  });

  it("aborts a hung async beforeConnect on online and retries immediately", async () => {
    vi.useFakeTimers();
    const first = createDeferred<void>();
    const second = createDeferred<void>();
    let calls = 0;
    const beforeConnect = vi.fn(() => {
      calls += 1;
      return calls === 1 ? first.promise : second.promise;
    });
    const onAttemptInvalidated = vi.fn();

    const { callbacks, manager, network } = createManager({
      beforeConnect,
      onAttemptInvalidated,
    });
    manager.connect();
    expect(beforeConnect).toHaveBeenCalledTimes(1);

    network.emit("online");
    expect(onAttemptInvalidated).toHaveBeenCalledTimes(1);
    await vi.advanceTimersByTimeAsync(0);
    expect(beforeConnect).toHaveBeenCalledTimes(2);
    expect(manager.state).toBe("reconnecting");

    // Stale preparation resolution must not launch an extra socket.
    first.resolve();
    await flushMicrotasks();
    expect(callbacks).toHaveLength(0);

    second.resolve();
    await flushMicrotasks();
    expect(callbacks).toHaveLength(1);
    expect(manager.state).toBe("reconnecting");
  });

  it("deduplicates repeated online events while an immediate retry is already pending", async () => {
    vi.useFakeTimers();
    const { callbacks, manager, network, timeline } = createManager({ maxReconnectAttempts: 3 });

    manager.connect();
    callbacks[0](null, { action: "backoff" });
    await vi.advanceTimersByTimeAsync(0);
    callbacks[1](null, { action: "backoff" });
    await vi.advanceTimersByTimeAsync(1000);
    callbacks[2](null, { action: "backoff" });
    expect(manager.state).toBe("reconnecting");

    timeline.info.mockClear();
    network.emit("online");
    network.emit("online");
    network.emit("online");

    expect(retryCount(timeline)).toBe(1);

    await vi.advanceTimersByTimeAsync(0);
    expect(callbacks).toHaveLength(4);
    expect(manager.state).toBe("reconnecting");

    // The immediate retry consumed one attempt, so the next backoff is delayed.
    callbacks[3](null, { action: "backoff" });
    expect(lastRetryDelay(timeline)).toBe(1000);
  });

  it("aborts a stalled attempt on online before expiry and retries immediately during unavailable backoff", async () => {
    vi.useFakeTimers();

    // Active attempt before watchdog expiry: online aborts the stalled runner immediately.
    const active = createManager({ maxReconnectAttempts: null, unavailableTimeout: 10_000 });
    active.manager.connect();
    await vi.advanceTimersByTimeAsync(5000);
    active.network.emit("online");
    expect(active.runners[0].abort).toHaveBeenCalledTimes(1);
    await vi.advanceTimersByTimeAsync(0);
    expect(active.callbacks).toHaveLength(2);
    expect(active.manager.state).toBe("reconnecting");

    // After two watchdog expiries, the attempt is waiting in a 1s unavailable backoff:
    // online cancels that backoff and retries immediately without waiting 1s.
    await vi.advanceTimersByTimeAsync(10_000); // attempt 2 expires -> unavailable + 1s backoff
    expect(active.manager.state).toBe("unavailable");
    expect(lastRetryDelay(active.timeline)).toBe(1000);

    active.network.emit("online");
    expect(lastRetryDelay(active.timeline)).toBe(0);
    await vi.advanceTimersByTimeAsync(0);
    expect(active.manager.state).toBe("reconnecting");
    expect(active.callbacks).toHaveLength(3);

    // Unavailable without active work or timer still resumes on online.
    const withoutWork = createManager({ maxReconnectAttempts: null });
    withoutWork.manager.state = "unavailable";
    withoutWork.network.emit("online");
    await vi.advanceTimersByTimeAsync(0);
    expect(withoutWork.callbacks).toHaveLength(1);
    expect(withoutWork.manager.state).toBe("reconnecting");
  });

  it("keeps maxReconnectAttempts=0 disconnected on online without looping or re-emitting", async () => {
    vi.useFakeTimers();
    const { callbacks, manager, network, timeline } = createManager({ maxReconnectAttempts: 0 });
    const stateChanges: string[] = [];
    manager.bind("state_change", ({ current }) => stateChanges.push(current));

    manager.connect();
    callbacks[0](null, { action: "backoff" });
    expect(manager.state).toBe("disconnected");
    expect(stateChanges).toEqual(["connecting", "disconnected"]);

    timeline.info.mockClear();
    network.emit("online");
    await vi.advanceTimersByTimeAsync(10_000);

    expect(manager.state).toBe("disconnected");
    expect(callbacks).toHaveLength(1);
    expect(stateChanges).toEqual(["connecting", "disconnected"]);
    expect(retryCount(timeline)).toBe(0);
  });

  it("does not auto-resume initialized, failed, explicit disconnect, or server refusal on online", async () => {
    vi.useFakeTimers();

    // initialized
    const init = createManager();
    init.network.emit("online");
    await vi.advanceTimersByTimeAsync(0);
    expect(init.manager.state).toBe("initialized");
    expect(init.callbacks).toHaveLength(0);

    // failed (initial beforeConnect failure)
    const failed = createManager({
      beforeConnect: () => {
        throw new Error("initial auth failed");
      },
    });
    failed.manager.connect();
    expect(failed.manager.state).toBe("failed");
    failed.network.emit("online");
    await vi.advanceTimersByTimeAsync(0);
    expect(failed.manager.state).toBe("failed");
    expect(failed.callbacks).toHaveLength(0);

    // explicit disconnect
    const manual = createManager({ maxReconnectAttempts: 1 });
    manual.manager.connect();
    manual.manager.disconnect();
    expect(manual.manager.state).toBe("disconnected");
    manual.network.emit("online");
    await vi.advanceTimersByTimeAsync(0);
    expect(manual.manager.state).toBe("disconnected");
    expect(manual.callbacks).toHaveLength(1);

    // explicit disconnect even after budget exhaustion must stay disconnected
    const exhaustedThenManual = createManager({ maxReconnectAttempts: 1 });
    exhaustedThenManual.manager.connect();
    exhaustedThenManual.callbacks[0](null, { action: "backoff" });
    await vi.advanceTimersByTimeAsync(0);
    exhaustedThenManual.callbacks[1](null, { action: "backoff" });
    expect(exhaustedThenManual.manager.state).toBe("disconnected");
    exhaustedThenManual.manager.disconnect();
    exhaustedThenManual.network.emit("online");
    await vi.advanceTimersByTimeAsync(0);
    expect(exhaustedThenManual.manager.state).toBe("disconnected");
    expect(exhaustedThenManual.callbacks).toHaveLength(2);

    // server refusal
    const refused = createManager();
    refused.manager.connect();
    refused.callbacks[0](null, { action: "refused", error: { code: 4001 } });
    expect(refused.manager.state).toBe("disconnected");
    refused.network.emit("online");
    await vi.advanceTimersByTimeAsync(0);
    expect(refused.manager.state).toBe("disconnected");
    expect(refused.callbacks).toHaveLength(1);
  });

  it("cancels a pending backoff timer on explicit connect", async () => {
    vi.useFakeTimers();
    const { callbacks, manager, runners, timeline } = createManager({ maxReconnectAttempts: null });

    manager.connect();
    const { connection, transport } = realConnection("3.1");
    callbacks[0](null, { action: "connected", activityTimeout: 120_000, connection });

    // Reach a real 1s delayed backoff via public close code 4100 + reconnect backoff.
    transport.emit("closed", { code: 4100, reason: "Over capacity" });
    await vi.advanceTimersByTimeAsync(0);
    callbacks[1](null, { action: "backoff" });
    expect(lastRetryDelay(timeline)).toBe(1000);

    manager.connect();
    expect(manager.state).toBe("connecting");
    expect(callbacks).toHaveLength(3);

    // Advancing past the old 1s backoff must not abort or replace the new attempt.
    await vi.advanceTimersByTimeAsync(1000);
    expect(runners[2].abort).not.toHaveBeenCalled();
    expect(callbacks).toHaveLength(3);
    expect(manager.state).toBe("connecting");
  });

  it("keeps initial beforeConnect sync throws and async rejections terminal failed", async () => {
    vi.useFakeTimers();
    const syncErrors: unknown[] = [];
    const syncCase = createManager({
      beforeConnect: () => {
        throw new Error("sync boom");
      },
    });
    syncCase.manager.bind("error", (err) => syncErrors.push(err));
    syncCase.manager.connect();

    expect(syncCase.manager.state).toBe("failed");
    expect(syncErrors).toHaveLength(1);
    expect(syncCase.callbacks).toHaveLength(0);

    const asyncErrors: unknown[] = [];
    const deferred = createDeferred<void>();
    const asyncCase = createManager({
      beforeConnect: () => deferred.promise,
    });
    asyncCase.manager.bind("error", (err) => asyncErrors.push(err));
    asyncCase.manager.connect();
    expect(asyncCase.manager.state).toBe("connecting");

    deferred.reject(new Error("async boom"));
    await flushMicrotasks();

    expect(asyncCase.manager.state).toBe("failed");
    expect(asyncErrors).toHaveLength(1);
    expect(asyncCase.callbacks).toHaveLength(0);
  });

  it("retries reconnect beforeConnect sync throws and async rejections within budget", async () => {
    vi.useFakeTimers();
    const reasons: string[] = [];
    const errors: unknown[] = [];
    let call = 0;

    const { callbacks, manager, timeline } = createManager({
      maxReconnectAttempts: 3,
      beforeConnect: (reason) => {
        reasons.push(reason);
        call += 1;
        if (call === 1) {
          return Promise.resolve();
        }
        if (call === 2) {
          throw new Error("reconnect sync fail");
        }
        if (call === 3) {
          return Promise.reject(new Error("reconnect async fail"));
        }
        return Promise.resolve();
      },
    });
    manager.bind("error", (err) => errors.push(err));

    manager.connect();
    await flushMicrotasks();
    expect(callbacks).toHaveLength(1);

    // Drop triggers reconnect attempt 1 -> sync throw -> schedules 1s backoff (attempt 2).
    callbacks[0](null, { action: "backoff" });
    await vi.advanceTimersByTimeAsync(0);
    expect(manager.state).toBe("reconnecting");
    expect(errors).toHaveLength(1);
    expect(lastRetryDelay(timeline)).toBe(1000);

    // Attempt 2 -> async rejection -> schedules 4s backoff (attempt 3).
    await vi.advanceTimersByTimeAsync(1000);
    await flushMicrotasks();
    expect(manager.state).toBe("reconnecting");
    expect(errors).toHaveLength(2);
    expect(lastRetryDelay(timeline)).toBe(4000);

    // Attempt 3 succeeds beforeConnect and opens strategy.
    await vi.advanceTimersByTimeAsync(4000);
    await flushMicrotasks();
    expect(reasons).toEqual(["initial", "reconnect", "reconnect", "reconnect"]);
    expect(callbacks).toHaveLength(2);

    // Exhausting budget after attempt 3 stops in disconnected, not failed.
    callbacks[1](null, { action: "backoff" });
    expect(manager.state).toBe("disconnected");
  });

  it("ignores stale beforeConnect resolution and rejection after replacement attempt", async () => {
    vi.useFakeTimers();
    const first = createDeferred<void>();
    const second = createDeferred<void>();
    let call = 0;
    const errors: unknown[] = [];

    const { callbacks, manager } = createManager({
      beforeConnect: () => {
        call += 1;
        return call === 1 ? first.promise : second.promise;
      },
    });
    manager.bind("error", (err) => errors.push(err));

    manager.connect();
    manager.disconnect();
    manager.connect();

    first.resolve();
    await flushMicrotasks();
    expect(callbacks).toHaveLength(0);
    expect(manager.state).toBe("connecting");

    // Stale rejection on a separate replacement pair must not fail or emit.
    const third = createDeferred<void>();
    const fourth = createDeferred<void>();
    let rejectCall = 0;
    const rejectErrors: unknown[] = [];
    const rejectCase = createManager({
      beforeConnect: () => {
        rejectCall += 1;
        return rejectCall === 1 ? third.promise : fourth.promise;
      },
    });
    rejectCase.manager.bind("error", (err) => rejectErrors.push(err));

    rejectCase.manager.connect();
    rejectCase.manager.disconnect();
    rejectCase.manager.connect();

    third.reject(new Error("stale failure"));
    await flushMicrotasks();
    expect(rejectCase.manager.state).toBe("connecting");
    expect(rejectErrors).toHaveLength(0);
    expect(rejectCase.callbacks).toHaveLength(0);

    fourth.resolve();
    await flushMicrotasks();
    expect(rejectCase.callbacks).toHaveLength(1);
  });

  it("preserves newer lifecycle decisions from error, state_change, and connecting_in listeners", async () => {
    vi.useFakeTimers();

    // state_change calling disconnect() prevents runner start, timer, and stale connecting event
    const stateCase = createManager();
    const emittedEvents: string[] = [];
    stateCase.manager.bind("state_change", ({ current }) => {
      emittedEvents.push(`state_change:${current}`);
      if (current === "connecting") {
        stateCase.manager.disconnect();
      }
    });
    stateCase.manager.bind("connecting", () => emittedEvents.push("connecting"));
    stateCase.manager.bind("disconnected", () => emittedEvents.push("disconnected"));

    stateCase.manager.connect();
    expect(stateCase.manager.state).toBe("disconnected");
    expect(stateCase.callbacks).toHaveLength(0);
    expect(emittedEvents).toEqual([
      "state_change:connecting",
      "state_change:disconnected",
      "disconnected",
    ]);
    await vi.advanceTimersByTimeAsync(15_000);
    expect(stateCase.manager.state).toBe("disconnected");

    // state-specific connecting listener calling disconnect() prevents runner start and timer
    const connectingEventCase = createManager();
    connectingEventCase.manager.bind("connecting", () => {
      connectingEventCase.manager.disconnect();
    });
    connectingEventCase.manager.connect();
    expect(connectingEventCase.manager.state).toBe("disconnected");
    expect(connectingEventCase.callbacks).toHaveLength(0);
    await vi.advanceTimersByTimeAsync(15_000);
    expect(connectingEventCase.manager.state).toBe("disconnected");

    // connecting_in calling disconnect() leaves no pending retry timer
    const connectingInCase = createManager({ maxReconnectAttempts: null });
    const internals = connectingInCase.manager as unknown as { reconnectAttempts: number };
    connectingInCase.manager.bind("connecting_in", () => {
      connectingInCase.manager.disconnect();
    });
    internals.reconnectAttempts = 2;
    connectingInCase.manager.errorCallbacks.backoff({ action: "backoff" });
    expect(connectingInCase.manager.state).toBe("disconnected");
    await vi.advanceTimersByTimeAsync(10_000);
    expect(connectingInCase.callbacks).toHaveLength(0);
    expect(connectingInCase.manager.state).toBe("disconnected");

    // error listener on beforeConnect failure calling disconnect() retains disconnected
    const prepErrorCase = createManager({
      beforeConnect: () => {
        throw new Error("prep fail");
      },
    });
    prepErrorCase.manager.bind("error", () => {
      prepErrorCase.manager.disconnect();
    });
    prepErrorCase.manager.connect();
    expect(prepErrorCase.manager.state).toBe("disconnected");

    // error listener calling disconnect() + connect() retains replacement attempt
    const errorCase = createManager({ maxReconnectAttempts: null });
    let handled = false;
    errorCase.manager.bind("error", () => {
      if (!handled) {
        handled = true;
        errorCase.manager.disconnect();
        errorCase.manager.connect();
      }
    });
    errorCase.manager.connect();
    errorCase.callbacks[0](null, { action: "refused", error: { code: 4001 } });
    expect(errorCase.manager.state).toBe("connecting");
    expect(errorCase.callbacks).toHaveLength(2);

    // Stale callback from attempt 1 cannot disconnect or reschedule attempt 2
    errorCase.callbacks[0](null, { action: "backoff" });
    expect(errorCase.manager.state).toBe("connecting");
    await vi.advanceTimersByTimeAsync(5000);
    expect(errorCase.callbacks).toHaveLength(2);
  });

  it("handles beforeConnect synchronously calling disconnect before returning a promise", async () => {
    vi.useFakeTimers();
    const resolvedDeferred = createDeferred<void>();
    const rejectedDeferred = createDeferred<void>();
    let calls = 0;
    const holder: { manager?: ConnectionManager } = {};

    const { callbacks, manager } = createManager({
      beforeConnect: () => {
        calls += 1;
        if (calls === 1) {
          holder.manager?.disconnect();
          return resolvedDeferred.promise;
        }
        if (calls === 2) {
          holder.manager?.disconnect();
          return rejectedDeferred.promise;
        }
        return Promise.resolve();
      },
    });
    holder.manager = manager;

    manager.connect();
    expect(manager.state).toBe("disconnected");

    // Resolving the orphaned promise must not start a stale socket.
    resolvedDeferred.resolve();
    await flushMicrotasks();
    expect(callbacks).toHaveLength(0);
    expect(manager.state).toBe("disconnected");

    // Rejecting an orphaned promise must not fail or cause an unhandled rejection.
    manager.connect();
    expect(manager.state).toBe("disconnected");
    rejectedDeferred.reject(new Error("orphaned rejection"));
    await flushMicrotasks();
    expect(callbacks).toHaveLength(0);
    expect(manager.state).toBe("disconnected");

    // preparingConnection must not be stuck: a fresh connect() succeeds.
    manager.connect();
    await flushMicrotasks();
    expect(manager.state).toBe("connecting");
    expect(callbacks).toHaveLength(1);
  });

  it("preserves newest runner ownership across synchronous strategy errors, handshakes, and listener reentrancy", () => {
    vi.useFakeTimers();

    // 1) Multi-depth synchronous failure: newest runner is tracked, stale callbacks ignored,
    //    and disconnect() aborts only the active newest runner.
    const runners: Array<{
      abort: ReturnType<typeof vi.fn>;
      forceMinPriority: ReturnType<typeof vi.fn>;
    }> = [];
    const callbacks: Array<(error: unknown, handshake: unknown) => void> = [];
    let calls = 0;
    const syncFailStrategy: Strategy = {
      isSupported: () => true,
      connect: (_priority, callback) => {
        calls += 1;
        callbacks.push(callback);
        const runner = { abort: vi.fn(), forceMinPriority: vi.fn() };
        runners.push(runner);
        if (calls < 3) {
          callback(true, undefined);
        }
        return runner;
      },
    };
    const { manager } = createManager({
      maxReconnectAttempts: null,
      strategy: syncFailStrategy,
    });

    manager.connect();
    expect(calls).toBe(3);
    expect(manager.state).toBe("connecting");
    expect(manager.runner).toBe(runners[2]);
    expect(runners[0].abort).not.toHaveBeenCalled();
    expect(runners[1].abort).not.toHaveBeenCalled();
    expect(runners[2].abort).not.toHaveBeenCalled();

    // A late callback from superseded runner 0 must be ignored and close any stray connection.
    const strayConn = fakeConnection();
    callbacks[0](null, {
      action: "connected",
      activityTimeout: 120_000,
      connection: strayConn,
    });
    expect(strayConn.close).toHaveBeenCalledTimes(1);
    expect(manager.runner).toBe(runners[2]);
    expect(manager.state).toBe("connecting");

    manager.disconnect();
    expect(runners[0].abort).not.toHaveBeenCalled();
    expect(runners[1].abort).not.toHaveBeenCalled();
    expect(runners[2].abort).toHaveBeenCalledTimes(1);
    expect(manager.runner).toBeNull();

    // 2) Synchronous connected handshake: cleans up returned runner and stays connected.
    const syncConn = fakeConnection();
    const syncConnRunner = { abort: vi.fn(), forceMinPriority: vi.fn() };
    const syncConnectCase = createManager({
      maxReconnectAttempts: null,
      strategy: {
        isSupported: () => true,
        connect: (_priority, callback) => {
          callback(null, {
            action: "connected",
            activityTimeout: 120_000,
            connection: syncConn,
          });
          return syncConnRunner;
        },
      },
    });
    syncConnectCase.manager.connect();
    expect(syncConnectCase.manager.state).toBe("connected");
    expect(syncConnectCase.manager.connection).toBe(syncConn);
    expect(syncConnectCase.manager.runner).toBeNull();
    expect(syncConnRunner.abort).toHaveBeenCalledTimes(1);

    // 3) Synchronous HandshakeError whose error listener calls disconnect() + connect():
    //    outer stale runner is aborted and replacement runner stays owned.
    const reentrantRunners: Array<{
      abort: ReturnType<typeof vi.fn>;
      forceMinPriority: ReturnType<typeof vi.fn>;
    }> = [];
    let reentrantCalls = 0;
    const reentrantCase = createManager({
      maxReconnectAttempts: null,
      strategy: {
        isSupported: () => true,
        connect: (_priority, callback) => {
          reentrantCalls += 1;
          const runner = { abort: vi.fn(), forceMinPriority: vi.fn() };
          reentrantRunners.push(runner);
          if (reentrantCalls === 1) {
            callback(null, { action: "error", error: { message: "sync handshake error" } });
          }
          return runner;
        },
      },
    });
    let replaced = false;
    reentrantCase.manager.bind("error", () => {
      if (!replaced) {
        replaced = true;
        reentrantCase.manager.disconnect();
        reentrantCase.manager.connect();
      }
    });

    reentrantCase.manager.connect();
    expect(reentrantCalls).toBe(2);
    expect(reentrantCase.manager.state).toBe("connecting");
    expect(reentrantCase.manager.runner).toBe(reentrantRunners[1]);
    expect(reentrantRunners[0].abort).toHaveBeenCalledTimes(1);
    expect(reentrantRunners[1].abort).not.toHaveBeenCalled();

    reentrantCase.manager.disconnect();
    expect(reentrantRunners[1].abort).toHaveBeenCalledTimes(1);
    expect(reentrantCase.manager.runner).toBeNull();
  });

  it("enforces one attempt-scoped watchdog across beforeConnect, upgrade, and handshake", async () => {
    vi.useFakeTimers();

    // 1) Hung async beforeConnect expires once, emits unavailable, ignores late resolve/reject,
    //    and schedules one bounded retry.
    const hungPrep1 = createDeferred<void>();
    const hungPrep2 = createDeferred<void>();
    const reasons: string[] = [];
    const errors: unknown[] = [];
    const states: string[] = [];
    let prepCalls = 0;

    const prepCase = createManager({
      unavailableTimeout: 4000,
      maxReconnectAttempts: 2,
      beforeConnect: (reason) => {
        reasons.push(reason);
        prepCalls += 1;
        if (prepCalls === 1) return hungPrep1.promise;
        if (prepCalls === 2) return hungPrep2.promise;
        return Promise.resolve();
      },
    });
    prepCase.manager.bind("error", (err) => errors.push(err));
    prepCase.manager.bind("state_change", ({ current }) => states.push(current));

    prepCase.manager.connect();
    await vi.advanceTimersByTimeAsync(4000); // expires -> unavailable + 0ms retry
    expect(states).toEqual(["connecting", "unavailable"]);
    await vi.advanceTimersToNextTimerAsync(); // flush nested 0ms retry -> reconnecting
    expect(states).toEqual(["connecting", "unavailable", "reconnecting"]);
    expect(reasons).toEqual(["initial", "reconnect"]);
    expect(prepCase.callbacks).toHaveLength(0);

    // Late resolution of expired initial beforeConnect cannot start a socket.
    hungPrep1.resolve();
    await flushMicrotasks();
    expect(prepCase.callbacks).toHaveLength(0);
    expect(prepCase.manager.state).toBe("reconnecting");

    // Reconnect attempt 1 expires -> unavailable + 1s backoff; late rejection of expired prep2 is ignored.
    await vi.advanceTimersByTimeAsync(4000);
    expect(prepCase.manager.state).toBe("unavailable");
    expect(lastRetryDelay(prepCase.timeline)).toBe(1000);

    hungPrep2.reject(new Error("late reconnect prep error"));
    await flushMicrotasks();
    expect(errors).toHaveLength(0);
    expect(prepCase.manager.state).toBe("unavailable");

    // Attempt 2 starts after 1s, resolves immediately, then hangs in upgrade -> exhausts budget to disconnected.
    await vi.advanceTimersByTimeAsync(1000);
    await flushMicrotasks();
    expect(prepCase.callbacks).toHaveLength(1);
    await vi.advanceTimersByTimeAsync(4000);
    expect(prepCase.manager.state).toBe("disconnected");

    // 2) Single shared budget: 2.5s token fetch + hung upgrade expires at 4s total (not 6.5s).
    const slowPrep = createDeferred<void>();
    const sharedBudget = createManager({
      unavailableTimeout: 4000,
      maxReconnectAttempts: 1,
      beforeConnect: () => slowPrep.promise,
    });
    sharedBudget.manager.connect();
    await vi.advanceTimersByTimeAsync(2500);
    slowPrep.resolve();
    await flushMicrotasks();
    expect(sharedBudget.callbacks).toHaveLength(1);

    await vi.advanceTimersByTimeAsync(1500); // 4000ms total since connect()
    expect(sharedBudget.runners[0].abort).toHaveBeenCalledTimes(1);
    expect(sharedBudget.manager.state).toBe("unavailable");
    await vi.advanceTimersToNextTimerAsync();
    expect(sharedBudget.callbacks).toHaveLength(2);
  });

  it("schedules exactly one retry when manager watchdog and SequentialStrategy share timeout", async () => {
    vi.useFakeTimers();
    const transportStarts: number[] = [];
    const transportAborts: number[] = [];
    const hangingTransport: Strategy = {
      isSupported: () => true,
      connect: () => {
        transportStarts.push(Date.now());
        return {
          abort: () => transportAborts.push(Date.now()),
          forceMinPriority: () => {},
        };
      },
    };
    const strategy = new SequentialStrategy([hangingTransport], {
      loop: true,
      timeout: 4000,
      timeoutLimit: 60_000,
      retryDelay: 1000,
      retryDelayLimit: 5000,
    });

    const { manager, timeline } = createManager({
      unavailableTimeout: 4000,
      maxReconnectAttempts: 2,
      strategy,
    });

    manager.connect();
    expect(transportStarts).toHaveLength(1);

    // At 4000ms: manager watchdog fires, aborts SequentialStrategy runner (cancelling its timer),
    // transitions unavailable, and schedules exactly one immediate retry (0ms -> attempt 2).
    await vi.advanceTimersByTimeAsync(4000);
    expect(retryCount(timeline)).toBe(1);
    expect(transportAborts).toHaveLength(1);
    expect(manager.state).toBe("unavailable");
    await vi.advanceTimersToNextTimerAsync();
    expect(transportStarts).toHaveLength(2);
    expect(manager.state).toBe("reconnecting");

    // No competing retry fires before attempt 2's own 4000ms watchdog expiry.
    await vi.advanceTimersByTimeAsync(3999);
    expect(transportStarts).toHaveLength(2);

    // At 4000ms on attempt 2: expires and schedules exactly one 1s backoff retry.
    await vi.advanceTimersByTimeAsync(1);
    expect(retryCount(timeline)).toBe(2);
    expect(lastRetryDelay(timeline)).toBe(1000);
    expect(manager.state).toBe("unavailable");
  });

  it("handles watchdog handshake races, manual disconnect, and unavailable listener reentrancy", async () => {
    vi.useFakeTimers();

    // Handshake arriving just after expiry cannot connect and closes the late socket safely.
    const lateHandshake = createManager({
      unavailableTimeout: 4000,
      maxReconnectAttempts: 0,
    });
    lateHandshake.manager.connect();
    await vi.advanceTimersByTimeAsync(4000);
    expect(lateHandshake.manager.state).toBe("disconnected");

    const lateConn = fakeConnection();
    lateHandshake.callbacks[0](null, {
      action: "connected",
      activityTimeout: 120_000,
      connection: lateConn,
    });
    expect(lateHandshake.manager.state).toBe("disconnected");
    expect(lateHandshake.manager.connection).toBeNull();
    expect(lateConn.close).toHaveBeenCalledTimes(1);

    // Handshake before expiry clears watchdog and remains connected past unavailableTimeout.
    const timely = createManager({ unavailableTimeout: 4000, maxReconnectAttempts: 2 });
    timely.manager.connect();
    await vi.advanceTimersByTimeAsync(2000);
    const liveConn = fakeConnection();
    timely.callbacks[0](null, {
      action: "connected",
      activityTimeout: 120_000,
      connection: liveConn,
    });
    await vi.advanceTimersByTimeAsync(10_000);
    expect(timely.manager.state).toBe("connected");
    expect(timely.manager.connection).toBe(liveConn);
    expect(liveConn.close).not.toHaveBeenCalled();

    // Manual disconnect before expiry prevents unavailable and retry.
    const manual = createManager({ unavailableTimeout: 4000, maxReconnectAttempts: 2 });
    const manualStates: string[] = [];
    manual.manager.bind("state_change", ({ current }) => manualStates.push(current));
    manual.manager.connect();
    await vi.advanceTimersByTimeAsync(2000);
    manual.manager.disconnect();
    await vi.advanceTimersByTimeAsync(10_000);
    expect(manualStates).toEqual(["connecting", "disconnected"]);
    expect(manual.callbacks).toHaveLength(1);

    // unavailable listener calling disconnect() prevents retry scheduling.
    const stopOnUnavailable = createManager({ unavailableTimeout: 4000, maxReconnectAttempts: 2 });
    stopOnUnavailable.manager.bind("unavailable", () => {
      stopOnUnavailable.manager.disconnect();
    });
    stopOnUnavailable.manager.connect();
    await vi.advanceTimersByTimeAsync(4000);
    expect(stopOnUnavailable.manager.state).toBe("disconnected");
    expect(stopOnUnavailable.callbacks).toHaveLength(1);
    await vi.advanceTimersByTimeAsync(10_000);
    expect(stopOnUnavailable.callbacks).toHaveLength(1);

    // unavailable listener calling disconnect() + connect() retains the replacement attempt.
    const restartOnUnavailable = createManager({
      unavailableTimeout: 4000,
      maxReconnectAttempts: 2,
    });
    let restarted = false;
    restartOnUnavailable.manager.bind("unavailable", () => {
      if (!restarted) {
        restarted = true;
        restartOnUnavailable.manager.disconnect();
        restartOnUnavailable.manager.connect();
      }
    });
    restartOnUnavailable.manager.connect();
    await vi.advanceTimersByTimeAsync(4000);
    expect(restartOnUnavailable.manager.state).toBe("connecting");
    expect(restartOnUnavailable.callbacks).toHaveLength(2);
    expect(restartOnUnavailable.runners[1].abort).not.toHaveBeenCalled();
  });

  it("preserves newer lifecycle decisions from synchronous abort listeners", async () => {
    vi.useFakeTimers();

    const disconnectController = new AbortController();
    const disconnectCase = createManager({
      unavailableTimeout: 1000,
      beforeConnect: () => new Promise<void>(() => {}),
      onAttemptInvalidated: () => disconnectController.abort(),
    });
    disconnectController.signal.addEventListener("abort", () =>
      disconnectCase.manager.disconnect(),
    );
    disconnectCase.manager.connect();
    await vi.advanceTimersByTimeAsync(1000);
    expect(disconnectCase.manager.state).toBe("disconnected");
    expect(disconnectCase.callbacks).toHaveLength(0);
    await vi.advanceTimersByTimeAsync(10_000);
    expect(disconnectCase.manager.state).toBe("disconnected");

    const restartController = new AbortController();
    let preparationCalls = 0;
    const restartCase = createManager({
      unavailableTimeout: 1000,
      beforeConnect: () => {
        preparationCalls += 1;
        return preparationCalls === 1 ? new Promise<void>(() => {}) : Promise.resolve();
      },
      onAttemptInvalidated: () => restartController.abort(),
    });
    restartController.signal.addEventListener("abort", () => {
      restartCase.manager.disconnect();
      restartCase.manager.connect();
    });
    restartCase.manager.connect();
    // Keep the original 1s watchdog, but give its replacement a longer budget so this
    // assertion window measures stale cleanup rather than the replacement's own expiry.
    restartCase.manager.options.unavailableTimeout = 60_000;
    await vi.advanceTimersByTimeAsync(1000);
    await flushMicrotasks();
    expect(restartCase.manager.state).toBe("connecting");
    expect(restartCase.callbacks).toHaveLength(1);
    expect(restartCase.runners[0].abort).not.toHaveBeenCalled();
    await vi.advanceTimersByTimeAsync(10_000);
    expect(restartCase.manager.state).toBe("connecting");
    expect(restartCase.callbacks).toHaveLength(1);
  });

  it("validates unavailableTimeout and honors long configured budgets (>60s)", async () => {
    vi.useFakeTimers();

    expect(getConfig({ cluster: "local" }, {}).unavailableTimeout).toBe(10_000);
    expect(getConfig({ cluster: "local", unavailableTimeout: 4000 }, {}).unavailableTimeout).toBe(
      4000,
    );
    expect(getConfig({ cluster: "local", unavailableTimeout: 90_000 }, {}).unavailableTimeout).toBe(
      90_000,
    );

    for (const invalid of [
      0,
      -1,
      Number.NaN,
      Number.POSITIVE_INFINITY,
      Number.NEGATIVE_INFINITY,
      "1000",
      null,
      {},
    ]) {
      expect(() =>
        validateOptions({ cluster: "local", unavailableTimeout: invalid as unknown as number }),
      ).toThrow("unavailableTimeout must be a positive finite number");
      expect(() =>
        getConfig({ cluster: "local", unavailableTimeout: invalid as unknown as number }, {}),
      ).toThrow("unavailableTimeout must be a positive finite number");
    }

    // Manager watchdog honors configured >60s budgets (90s) as the sole attempt timeout.
    const longWatchdog = createManager({
      unavailableTimeout: 90_000,
      maxReconnectAttempts: 1,
    });
    longWatchdog.manager.connect();
    await vi.advanceTimersByTimeAsync(60_000);
    expect(longWatchdog.manager.state).toBe("connecting");
    expect(longWatchdog.runners[0].abort).not.toHaveBeenCalled();

    await vi.advanceTimersByTimeAsync(30_000); // 90s total
    expect(longWatchdog.runners[0].abort).toHaveBeenCalledTimes(1);
    expect(longWatchdog.manager.state).toBe("unavailable");
    await vi.advanceTimersToNextTimerAsync();
    expect(longWatchdog.callbacks).toHaveLength(2);
    expect(longWatchdog.manager.state).toBe("reconnecting");
  });
});

function lastRetryDelay(timeline: { info: ReturnType<typeof vi.fn> }): number {
  const lastCall = timeline.info.mock.lastCall;
  expect(lastCall).toBeDefined();
  return (lastCall as [{ delay: number }])[0].delay;
}

function createManager(
  overrides: Partial<{
    unavailableTimeout: number;
    maxReconnectAttempts: number | null;
    maxReconnectGapInSeconds: number;
    reconnectJitter: number;
    retryJitterMs: number;
    beforeConnect: (reason: "initial" | "reconnect") => void | Promise<void>;
    onAttemptInvalidated: () => void;
    onDisconnect: () => void;
    strategy: Strategy;
  }> = {},
) {
  const network = new EventsDispatcher() as EventsDispatcher & Reachability;
  network.isOnline = () => true;
  vi.spyOn(Runtime, "getNetwork").mockReturnValue(network);

  const callbacks: Array<(error: unknown, handshake: any) => void> = [];
  const runners: Array<{
    abort: ReturnType<typeof vi.fn>;
    forceMinPriority: ReturnType<typeof vi.fn>;
  }> = [];
  const strategy: Strategy = overrides.strategy ?? {
    isSupported: () => true,
    connect: (_priority, callback) => {
      callbacks.push(callback);
      const runner = { abort: vi.fn(), forceMinPriority: vi.fn() };
      runners.push(runner);
      return runner;
    },
  };
  const timeline = {
    info: vi.fn(),
    error: vi.fn(),
  } as unknown as Timeline & { info: ReturnType<typeof vi.fn>; error: ReturnType<typeof vi.fn> };
  const manager = new ConnectionManager("app-key", {
    timeline,
    getStrategy: () => strategy,
    unavailableTimeout: overrides.unavailableTimeout ?? 10_000,
    pongTimeout: 30_000,
    activityTimeout: 120_000,
    useTLS: false,
    maxReconnectAttempts:
      overrides.maxReconnectAttempts === undefined ? 6 : overrides.maxReconnectAttempts,
    maxReconnectGapInSeconds: overrides.maxReconnectGapInSeconds ?? 120,
    reconnectJitter: overrides.reconnectJitter ?? 0,
    retryJitterMs: overrides.retryJitterMs ?? 0,
    beforeConnect: overrides.beforeConnect,
    onAttemptInvalidated: overrides.onAttemptInvalidated,
    onDisconnect: overrides.onDisconnect,
  });
  createdManagers.push(manager);

  return { callbacks, manager, network, runners, timeline };
}

function realConnection(id: string) {
  const transport = Object.assign(new EventsDispatcher(), {
    activityTimeout: 120_000,
    handlesActivityChecks: () => true,
    close: vi.fn(() => true),
    send: vi.fn(() => true),
    supportsPing: () => false,
    ping: vi.fn(() => {}),
  }) as unknown as TransportConnection;

  const connection = new Connection(id, transport);
  return { connection, transport };
}
