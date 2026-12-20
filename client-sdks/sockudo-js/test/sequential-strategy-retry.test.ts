import { afterEach, describe, expect, it, vi } from "vitest";
import type StrategyOptions from "../src/core/strategies/strategy_options";
import { getConfig } from "../src/core/config";
import ConnectionManager from "../src/core/connection/connection_manager";
import SequentialStrategy from "../src/core/strategies/sequential_strategy";
import type Strategy from "../src/core/strategies/strategy";
import type Timeline from "../src/core/timeline/timeline";
import getIsomorphicDefaultStrategy from "../src/runtimes/isomorphic/default_strategy";
import getWebDefaultStrategy from "../src/runtimes/web/default_strategy";
import { retryCount } from "./reconnect-helpers";

function failingStrategy(attemptTimes: number[]): Strategy {
  return {
    isSupported: () => true,
    connect: (_minPriority, callback) => {
      attemptTimes.push(Date.now());
      // Fail on the next tick, like a refused TCP connection.
      setTimeout(() => callback(true), 0);
      return { abort: () => {}, forceMinPriority: () => {} };
    },
  } as Strategy;
}

describe("sequential strategy retry", () => {
  afterEach(() => {
    vi.useRealTimers();
    vi.restoreAllMocks();
  });

  it("waits out the timeout after a fast failure without retryDelay", async () => {
    vi.useFakeTimers();
    const attempts: number[] = [];
    const strategy = new SequentialStrategy([failingStrategy(attempts)], {
      loop: true,
      timeout: 15000,
      timeoutLimit: 60000,
    });

    const runner = strategy.connect(0, () => {});
    await vi.advanceTimersByTimeAsync(14000);
    expect(attempts).toHaveLength(1);
    await vi.advanceTimersByTimeAsync(1000);
    expect(attempts).toHaveLength(2);
    runner.abort();
  });

  it("retries a fast failure after a short jittered backoff", async () => {
    vi.useFakeTimers();
    const attempts: number[] = [];
    const strategy = new SequentialStrategy([failingStrategy(attempts)], {
      loop: true,
      timeout: 15000,
      timeoutLimit: 60000,
      retryDelay: 1000,
      retryDelayLimit: 5000,
    });

    const runner = strategy.connect(0, () => {});
    // Attempt delays are within [delay/2, delay] for 1 s, 2 s, 4 s, then 5 s.
    await vi.advanceTimersByTimeAsync(1000 + 2000 + 4000 + 5000 + 5000);
    expect(attempts.length).toBeGreaterThanOrEqual(6);
    const gaps = attempts.slice(1).map((time, i) => time - attempts[i]);
    expect(gaps[0]).toBeGreaterThanOrEqual(500);
    expect(gaps[0]).toBeLessThanOrEqual(1000);
    for (const gap of gaps) {
      expect(gap).toBeLessThanOrEqual(5000);
    }
    runner.abort();
  });

  it("cancels a pending retry on abort", async () => {
    vi.useFakeTimers();
    const attempts: number[] = [];
    const strategy = new SequentialStrategy([failingStrategy(attempts)], {
      loop: true,
      timeout: 15000,
      retryDelay: 1000,
    });

    const runner = strategy.connect(0, () => {});
    await vi.advanceTimersByTimeAsync(1);
    runner.abort();
    await vi.advanceTimersByTimeAsync(20000);
    expect(attempts).toHaveLength(1);
  });

  it("keeps the base timeout for an attempt that follows fast failures", async () => {
    vi.useFakeTimers();
    const starts: number[] = [];
    const aborts: number[] = [];
    const strategy = new SequentialStrategy(
      [
        {
          isSupported: () => true,
          connect: (_minPriority, callback) => {
            starts.push(Date.now());
            if (starts.length <= 3) {
              setTimeout(() => callback(true), 0);
            }
            return { abort: () => aborts.push(Date.now()), forceMinPriority: () => {} };
          },
        } as Strategy,
      ],
      { loop: true, timeout: 15000, timeoutLimit: 60000, retryDelay: 1000, retryDelayLimit: 5000 },
    );

    const runner = strategy.connect(0, () => {});
    await vi.advanceTimersByTimeAsync(30000);
    expect(starts.length).toBeGreaterThanOrEqual(4);
    expect(aborts[0] - starts[3]).toBe(15000);
    runner.abort();
  });

  it("doubles the timeout after an attempt times out", async () => {
    vi.useFakeTimers();
    const starts: number[] = [];
    const strategy = new SequentialStrategy(
      [
        {
          isSupported: () => true,
          connect: (_minPriority, _callback) => {
            starts.push(Date.now());
            return { abort: () => {}, forceMinPriority: () => {} };
          },
        } as Strategy,
      ],
      { loop: true, timeout: 15000, timeoutLimit: 60000, retryDelay: 1000, retryDelayLimit: 5000 },
    );

    const runner = strategy.connect(0, () => {});
    await vi.advanceTimersByTimeAsync(15000 + 30000 + 60000);
    const gaps = starts.slice(1).map((time, i) => time - starts[i]);
    expect(gaps).toEqual([15000, 30000, 60000]);
    runner.abort();
  });

  it("ignores a failure reported after abort", async () => {
    vi.useFakeTimers();
    const attempts: number[] = [];
    const strategy = new SequentialStrategy([failingStrategy(attempts)], {
      loop: true,
      timeout: 15000,
      retryDelay: 1000,
    });

    const runner = strategy.connect(0, () => {});
    runner.abort();
    await vi.advanceTimersByTimeAsync(60000);
    expect(attempts).toHaveLength(1);
  });

  it("does not create a retry timer for a failure reported after abort", async () => {
    vi.useFakeTimers();
    let reportFailure: () => void;
    const callback = vi.fn();
    const strategy = new SequentialStrategy(
      [
        {
          isSupported: () => true,
          connect: (_priority, attemptCallback) => {
            reportFailure = () => attemptCallback(new Error("late failure"));
            return { abort: vi.fn(), forceMinPriority: vi.fn() };
          },
        } as Strategy,
      ],
      { loop: true, retryDelay: 1000 },
    );

    const runner = strategy.connect(0, callback);
    runner.abort();
    reportFailure();

    expect(vi.getTimerCount()).toBe(0);
    await vi.advanceTimersByTimeAsync(60_000);
    expect(callback).not.toHaveBeenCalled();
  });

  it("retries fast failures with retryDelay even when no strategy timeout is configured", async () => {
    vi.useFakeTimers();
    const attempts: number[] = [];
    const strategy = new SequentialStrategy([failingStrategy(attempts)], {
      loop: true,
      retryDelay: 1000,
      retryDelayLimit: 5000,
    });

    const runner = strategy.connect(0, () => {});
    await vi.advanceTimersByTimeAsync(1000 + 2000 + 4000 + 5000);
    expect(attempts.length).toBeGreaterThanOrEqual(5);
    const gaps = attempts.slice(1).map((time, i) => time - attempts[i]);
    expect(gaps[0]).toBeGreaterThanOrEqual(500);
    expect(gaps[0]).toBeLessThanOrEqual(1000);
    for (const gap of gaps) {
      expect(gap).toBeLessThanOrEqual(5000);
    }
    runner.abort();
  });

  it.each([
    ["web", getWebDefaultStrategy],
    ["isomorphic", getIsomorphicDefaultStrategy],
  ])(
    "integrates ConnectionManager watchdog with %s default strategy without competing strategy timeouts",
    async (_name, getDefaultStrategy) => {
      vi.useFakeTimers();

      const createIntegratedManager = (
        getDefaultStrategy: (
          config: ReturnType<typeof getConfig>,
          options: StrategyOptions,
          defineTransport: () => Strategy,
        ) => Strategy,
        unavailableTimeout: number | undefined,
        maxReconnectAttempts: number,
        transport: () => Strategy,
      ) => {
        const config = getConfig(
          unavailableTimeout === undefined
            ? { cluster: "local" }
            : { cluster: "local", unavailableTimeout },
          {},
        );
        const timeline = { info: vi.fn(), error: vi.fn() } as unknown as Timeline & {
          info: ReturnType<typeof vi.fn>;
        };
        const manager = new ConnectionManager("app-key", {
          timeline,
          getStrategy: (options) =>
            getDefaultStrategy(config, { ...options, useTLS: true }, transport),
          unavailableTimeout: config.unavailableTimeout,
          pongTimeout: config.pongTimeout,
          activityTimeout: config.activityTimeout,
          useTLS: true,
          maxReconnectAttempts,
          maxReconnectGapInSeconds: 120,
          reconnectJitter: 0,
          retryJitterMs: 0,
        });
        return { config, manager, timeline };
      };

      const runHungCase = async (unavailableTimeout?: number, expectedMs = 10_000) => {
        const starts: number[] = [];
        const aborts: number[] = [];
        const { manager, timeline } = createIntegratedManager(
          getDefaultStrategy,
          unavailableTimeout,
          2,
          () => ({
            isSupported: () => true,
            connect: () => {
              starts.push(Date.now());
              return { abort: () => aborts.push(Date.now()), forceMinPriority: () => {} };
            },
          }),
        );

        try {
          manager.connect();
          expect(starts).toHaveLength(1);

          // No competing strategy timer expires before unavailableTimeout (including for >60s budgets).
          await vi.advanceTimersByTimeAsync(expectedMs - 1);
          expect(starts).toHaveLength(1);
          expect(aborts).toHaveLength(0);
          expect(manager.state).toBe("connecting");

          // At unavailableTimeout: manager watchdog aborts the attempt and schedules exactly one retry.
          await vi.advanceTimersByTimeAsync(1);
          expect(aborts).toHaveLength(1);
          expect(manager.state).toBe("unavailable");
          expect(retryCount(timeline)).toBe(1);

          await vi.advanceTimersToNextTimerAsync();
          expect(starts).toHaveLength(2);
          expect(manager.state).toBe("reconnecting");
        } finally {
          manager.disconnect();
        }
      };

      // Omitted option uses default 10s, custom 4s works, and >60s (90s) is honored without a 60s race.
      await runHungCase(undefined, 10_000);
      await runHungCase(4000, 4000);
      await runHungCase(90_000, 90_000);

      // Fast failures retry internally inside the default strategy until manager watchdog expires.
      const fastAttempts: number[] = [];
      const { manager: fastManager } = createIntegratedManager(getDefaultStrategy, 4000, 0, () =>
        failingStrategy(fastAttempts),
      );

      try {
        fastManager.connect();
        await vi.advanceTimersByTimeAsync(3999);
        expect(fastAttempts.length).toBeGreaterThanOrEqual(2);
        expect(fastManager.state).toBe("connecting");

        // At 4000ms: watchdog aborts fast-failure loop and exhausts 0-budget to disconnected.
        await vi.advanceTimersByTimeAsync(1);
        expect(fastManager.state).toBe("disconnected");
        const countAtExpiry = fastAttempts.length;
        await vi.advanceTimersByTimeAsync(10_000);
        expect(fastAttempts).toHaveLength(countAtExpiry);
      } finally {
        fastManager.disconnect();
      }
    },
  );
});
