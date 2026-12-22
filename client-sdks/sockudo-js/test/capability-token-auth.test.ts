import { afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import Runtime from "runtime";
import { validateOptions } from "../src/core/options";
import type { AuthTokenCallback } from "../src/core/options";
import type Reachability from "../src/core/reachability";
import type Strategy from "../src/core/strategies/strategy";
import { createDeferred, fakeConnection, flushMicrotasks } from "./reconnect-helpers";
import EventsDispatcher from "../src/core/events/dispatcher";
import {
  authTokenRefreshDelay,
  normalizeAuthToken,
  TokenRevokedError,
} from "../src/core/token_auth";

let Sockudo: typeof import("../src/core/sockudo").default;
let setProtocolVersion: typeof import("../src/core/protocol_prefix").setProtocolVersion;
let ws: typeof import("../src/core/transports/url_schemes").ws;
const createdClients: Array<InstanceType<typeof Sockudo>> = [];

beforeAll(async () => {
  Object.assign(globalThis, {
    VERSION: "test-version",
    CDN_HTTP: "",
    CDN_HTTPS: "",
    DEPENDENCY_SUFFIX: "",
  });
  ({ default: Sockudo } = await import("../src/core/sockudo"));
  ({ setProtocolVersion } = await import("../src/core/protocol_prefix"));
  ({ ws } = await import("../src/core/transports/url_schemes"));
});

afterEach(() => {
  for (const client of createdClients.splice(0)) {
    client.disconnect();
  }
  vi.useRealTimers();
  vi.restoreAllMocks();
});

describe("Protocol V2 capability-token auth", () => {
  it("fails closed when token auth is configured for Protocol V1", () => {
    expect(() =>
      validateOptions({ cluster: "local", protocolVersion: 7, token: "secret" }),
    ).toThrow("requires protocolVersion: 2");
  });

  it("adds the current encoded token to V2 websocket URLs", () => {
    setProtocolVersion(2);
    let token = "first token/+";
    const params = {
      useTLS: false,
      hostTLS: "ws.example.com",
      hostNonTLS: "ws.example.com",
      httpPath: "",
      getAuthToken: () => token,
    };

    expect(ws.getInitial("app-key", params)).toContain("token=first%20token%2F%2B");
    token = "second-token";
    expect(ws.getInitial("app-key", params)).toContain("token=second-token");
  });

  it("computes proactive refresh at eighty percent of token lifetime", () => {
    const token = normalizeAuthToken({ token: "opaque", iat: 100, exp: 200 });
    expect(authTokenRefreshDelay(token, 150)).toBe(30_000);

    const payload = Buffer.from(JSON.stringify({ iat: 100, exp: 200 })).toString("base64url");
    const jwt = normalizeAuthToken(`header.${payload}.signature`);
    expect(jwt).toMatchObject({ issuedAt: 100, expiresAt: 200 });
  });

  it("refreshes 40142 in place but surfaces 40160 without reauth", async () => {
    const requests: string[] = [];
    const client = new Sockudo("app-key", {
      cluster: "local",
      protocolVersion: 2,
      token: "initial-token",
      authCallback: async (request) => {
        requests.push(request.reason);
        return "fresh-token";
      },
    });
    const send = vi.spyOn(client, "send_event").mockReturnValue(true);
    const errors: unknown[] = [];
    client.bind("error", (error) => errors.push(error));
    (client.connection as unknown as { state: string }).state = "connected";

    client.connection.emit("message", {
      event: "sockudo:token_expired",
      data: { code: 40142, reason: "expired" },
    });
    await vi.waitFor(() =>
      expect(send).toHaveBeenCalledWith("sockudo:auth", { token: "fresh-token" }),
    );
    expect(requests).toEqual(["expired"]);

    send.mockClear();
    client.connection.emit("message", {
      event: "sockudo:token_expired",
      data: { code: 40160, reason: "revoked" },
    });
    expect(send).not.toHaveBeenCalled();
    expect(errors.at(-1)).toBeInstanceOf(TokenRevokedError);
    client.disconnect();
  });

  it("invalidates hung token preparation on watchdog expiry and ignores late resolution/rejection", async () => {
    vi.useFakeTimers();

    const first = createDeferred<string>();
    const second = createDeferred<string>();
    const reasons: string[] = [];
    const signals: AbortSignal[] = [];
    const errors: unknown[] = [];
    let call = 0;

    const { callbacks, client } = createTokenClient({
      unavailableTimeout: 1000,
      maxReconnectAttempts: 2,
      authCallback: (request) => {
        reasons.push(request.reason);
        if (request.signal) signals.push(request.signal);
        call += 1;
        return call === 1 ? first.promise : second.promise;
      },
    });
    const send = vi.spyOn(client, "send_event").mockReturnValue(true);
    client.bind("error", (err) => errors.push(err));

    // Initial provider hangs -> watchdog expires -> reconnect immediately starts a NEW request.
    client.connect();
    expect(reasons).toEqual(["initial"]);
    expect(signals).toHaveLength(1);
    expect(signals[0].aborted).toBe(false);
    await vi.advanceTimersByTimeAsync(1000);
    await vi.advanceTimersToNextTimerAsync();

    expect(client.connection.state).toBe("reconnecting");
    expect(reasons).toEqual(["initial", "reconnect"]);
    expect(signals).toHaveLength(2);
    expect(signals[0].aborted).toBe(true);
    expect(signals[1].aborted).toBe(false);
    expect(callbacks).toHaveLength(0);

    const internals = client as unknown as {
      authTokenRequest?: Promise<void>;
      authRefreshTimer?: unknown;
    };
    const activeRequest = internals.authTokenRequest;
    expect(activeRequest).toBeDefined();

    // Old request resolves after newer request started: must not commit, clear active request,
    // send sockudo:auth, schedule refresh, or start a socket.
    first.resolve(makeJwt("late-token"));
    await flushMicrotasks(8);

    expect(client.config.authToken).toBeUndefined();
    expect(internals.authTokenRequest).toBe(activeRequest);
    expect(internals.authRefreshTimer).toBeUndefined();
    expect(send).not.toHaveBeenCalled();
    expect(callbacks).toHaveLength(0);

    // Newer request resolves and starts the reconnect socket.
    second.resolve("fresh-token");
    await flushMicrotasks(8);

    expect(client.config.authToken).toBe("fresh-token");
    expect(callbacks).toHaveLength(1);
    expect(errors).toHaveLength(0);

    // Late rejection from an expired request causes no unhandled rejection or stale error/state.
    const lateReject = createDeferred<string>();
    const replacement = createDeferred<string>();
    const rejectErrors: unknown[] = [];
    let rejectCall = 0;
    const rejectCase = createTokenClient({
      unavailableTimeout: 1000,
      maxReconnectAttempts: 2,
      authCallback: () => {
        rejectCall += 1;
        return rejectCall === 1 ? lateReject.promise : replacement.promise;
      },
    });
    rejectCase.client.bind("error", (err) => rejectErrors.push(err));
    rejectCase.client.connection.bind("error", (err) => rejectErrors.push(err));

    rejectCase.client.connect();
    await vi.advanceTimersByTimeAsync(1000);
    await vi.advanceTimersToNextTimerAsync();
    expect(rejectCase.client.connection.state).toBe("reconnecting");

    lateReject.reject(new Error("late failure"));
    await flushMicrotasks(8);
    expect(rejectErrors).toHaveLength(0);
    expect(rejectCase.client.connection.state).toBe("reconnecting");
  });

  it("keeps newer token when newer request settles first and protects manual disconnect", async () => {
    vi.useFakeTimers();

    // Newer request resolves first; old request resolving later cannot overwrite newer token.
    const first = createDeferred<string>();
    const second = createDeferred<string>();
    let call = 0;
    const { callbacks, client } = createTokenClient({
      unavailableTimeout: 1000,
      maxReconnectAttempts: 2,
      authCallback: () => {
        call += 1;
        return call === 1 ? first.promise : second.promise;
      },
    });

    client.connect();
    await vi.advanceTimersByTimeAsync(1000);
    await vi.advanceTimersToNextTimerAsync();

    second.resolve("newer-token");
    await flushMicrotasks(8);
    expect(client.config.authToken).toBe("newer-token");
    expect(callbacks).toHaveLength(1);

    first.resolve("older-token");
    await flushMicrotasks(8);
    expect(client.config.authToken).toBe("newer-token");
    expect(callbacks).toHaveLength(1);

    // Manual disconnect invalidates pending preparation; late token cannot commit or schedule refresh.
    const manualDeferred = createDeferred<string>();
    let manualSignal: AbortSignal | undefined;
    const manualCase = createTokenClient({
      unavailableTimeout: 5000,
      authCallback: (request) => {
        manualSignal = request.signal;
        return manualDeferred.promise;
      },
    });
    manualCase.client.connect();
    manualCase.client.disconnect();
    expect(manualSignal?.aborted).toBe(true);

    manualDeferred.resolve(makeJwt("after-disconnect-token"));
    await flushMicrotasks(8);

    const manualInternals = manualCase.client as unknown as {
      authTokenRequest?: Promise<void>;
      authRefreshTimer?: unknown;
    };
    expect(manualCase.client.config.authToken).toBeUndefined();
    expect(manualInternals.authTokenRequest).toBeUndefined();
    expect(manualInternals.authRefreshTimer).toBeUndefined();
    expect(manualCase.callbacks).toHaveLength(0);
  });

  it("invalidates an in-flight refresh on drop and fetches a fresh reconnect token", async () => {
    vi.useFakeTimers();

    const refresh = createDeferred<string>();
    const reconnect = createDeferred<string>();
    const reasons: string[] = [];
    const signals: AbortSignal[] = [];
    let call = 0;
    const { callbacks, client } = createTokenClient({
      token: "initial-token",
      maxReconnectAttempts: 2,
      authCallback: (request) => {
        reasons.push(request.reason);
        if (request.signal) signals.push(request.signal);
        call += 1;
        return call === 1 ? refresh.promise : reconnect.promise;
      },
    });
    const send = vi.spyOn(client, "send_event").mockReturnValue(true);

    client.connect();
    await flushMicrotasks(8);
    expect(callbacks).toHaveLength(1);
    callbacks[0](null, {
      action: "connected",
      activityTimeout: 120_000,
      connection: fakeConnection("token-socket"),
    });
    expect(client.connection.state).toBe("connected");

    client.connection.emit("message", {
      event: "sockudo:token_expired",
      data: { code: 40142, reason: "expired" },
    });
    expect(reasons).toEqual(["expired"]);
    expect(signals).toHaveLength(1);

    client.connection.errorCallbacks.backoff({ action: "backoff" });
    expect(signals[0].aborted).toBe(true);
    await vi.advanceTimersByTimeAsync(0);
    await flushMicrotasks(8);

    expect(reasons).toEqual(["expired", "reconnect"]);
    expect(signals).toHaveLength(2);
    expect(signals[1].aborted).toBe(false);

    refresh.resolve("stale-token");
    await flushMicrotasks(8);
    expect(client.config.authToken).toBe("initial-token");
    expect(send).not.toHaveBeenCalled();

    reconnect.resolve("fresh-token");
    await flushMicrotasks(8);
    expect(client.config.authToken).toBe("fresh-token");
    expect(callbacks).toHaveLength(2);
  });

  it("preserves proactive single-flight refresh and keeps committed tokens across upgrade expiry", async () => {
    vi.useFakeTimers();

    // Proactive single-flight refresh deduplicates concurrent refresh requests and commits normally.
    const refreshDeferred = createDeferred<string>();
    const refreshReasons: string[] = [];
    let refreshSignal: AbortSignal | undefined;
    const { client: refreshClient } = createTokenClient({
      token: "initial-token",
      authCallback: (request) => {
        refreshReasons.push(request.reason);
        refreshSignal = request.signal;
        return refreshDeferred.promise;
      },
    });
    const send = vi.spyOn(refreshClient, "send_event").mockReturnValue(true);
    (refreshClient.connection as unknown as { state: string }).state = "connected";

    refreshClient.connection.emit("message", {
      event: "sockudo:token_expired",
      data: { code: 40142, reason: "expired" },
    });
    refreshClient.connection.emit("message", {
      event: "sockudo:token_expired",
      data: { code: 40142, reason: "expired" },
    });
    expect(refreshReasons).toEqual(["expired"]);

    refreshDeferred.resolve("refreshed-token");
    await flushMicrotasks(8);
    expect(refreshClient.config.authToken).toBe("refreshed-token");
    expect(refreshSignal?.aborted).toBe(false);
    expect(send).toHaveBeenCalledTimes(1);
    expect(send).toHaveBeenCalledWith("sockudo:auth", { token: "refreshed-token" });

    // Watchdog expiry during upgrade after a current token committed does not roll back that token.
    const upgradeReasons: string[] = [];
    const secondToken = createDeferred<string>();
    let upgradeCall = 0;
    const upgradeCase = createTokenClient({
      unavailableTimeout: 1000,
      maxReconnectAttempts: 2,
      authCallback: (request) => {
        upgradeReasons.push(request.reason);
        upgradeCall += 1;
        return upgradeCall === 1 ? Promise.resolve("committed-initial-token") : secondToken.promise;
      },
    });

    upgradeCase.client.connect();
    await flushMicrotasks(8);
    expect(upgradeCase.client.config.authToken).toBe("committed-initial-token");
    expect(upgradeCase.callbacks).toHaveLength(1);

    // Upgrade hangs until watchdog expiry -> committed token stays intact while reconnect fetches next.
    await vi.advanceTimersByTimeAsync(1000);
    expect(upgradeCase.client.config.authToken).toBe("committed-initial-token");
    await vi.advanceTimersToNextTimerAsync();
    expect(upgradeReasons).toEqual(["initial", "reconnect"]);
    expect(upgradeCase.client.config.authToken).toBe("committed-initial-token");
  });

  it("preserves a public restart requested by a synchronous token abort listener", async () => {
    vi.useFakeTimers();
    const first = createDeferred<string>();
    const second = createDeferred<string>();
    const reasons: string[] = [];
    const signals: AbortSignal[] = [];
    let call = 0;

    const created = createTokenClient({
      unavailableTimeout: 60_000,
      authCallback: (request) => {
        call += 1;
        reasons.push(request.reason);
        signals.push(request.signal);
        if (call === 1) {
          request.signal.addEventListener(
            "abort",
            () => {
              created.client.disconnect();
              created.client.connect();
            },
            { once: true },
          );
        }
        return call === 1 ? first.promise : second.promise;
      },
    });
    created.client.connect();
    expect(reasons).toEqual(["initial"]);

    created.client.disconnect();

    expect(reasons).toEqual(["initial", "initial"]);
    expect(created.client.connection.state).toBe("connecting");
    expect(signals[0].aborted).toBe(true);
    expect(signals[1].aborted).toBe(false);

    second.resolve("replacement-token");
    await flushMicrotasks(8);
    expect(created.client.config.authToken).toBe("replacement-token");
    expect(created.callbacks).toHaveLength(1);
  });

  it("aborts authUrl fetches when an attempt is invalidated", async () => {
    vi.useFakeTimers();
    const fetchMock = vi.spyOn(globalThis, "fetch").mockImplementation(
      (_input, init) =>
        new Promise<Response>((_resolve, reject) => {
          init?.signal?.addEventListener(
            "abort",
            () => reject(new DOMException("Aborted", "AbortError")),
            { once: true },
          );
        }),
    );
    const { client } = createTokenClient({
      authUrl: "https://auth.example.com/token",
      unavailableTimeout: 5000,
    });

    client.connect();
    expect(fetchMock).toHaveBeenCalledTimes(1);
    const init = fetchMock.mock.calls[0][1];
    expect(init?.signal?.aborted).toBe(false);

    client.disconnect();
    expect(init?.signal?.aborted).toBe(true);
    await flushMicrotasks(8);
    expect(client.config.authToken).toBeUndefined();
  });

  it("aborts a hung token request on online and immediately fetches a fresh reconnect token", async () => {
    vi.useFakeTimers();
    const network = new EventsDispatcher() as EventsDispatcher & Reachability;
    network.isOnline = () => true;
    vi.spyOn(Runtime, "getNetwork").mockReturnValue(network);

    const first = createDeferred<string>();
    const second = createDeferred<string>();
    const reasons: string[] = [];
    const signals: AbortSignal[] = [];
    let calls = 0;
    const { callbacks, client } = createTokenClient({
      unavailableTimeout: 60_000,
      authCallback: (request) => {
        reasons.push(request.reason);
        if (request.signal) signals.push(request.signal);
        calls += 1;
        return calls === 1 ? first.promise : second.promise;
      },
    });

    client.connect();
    expect(reasons).toEqual(["initial"]);
    expect(signals).toHaveLength(1);
    expect(signals[0].aborted).toBe(false);

    // Network comes back online while initial auth is hung: abort immediately, don't wait 60s.
    network.emit("online");
    expect(signals[0].aborted).toBe(true);
    await vi.advanceTimersByTimeAsync(0);
    await flushMicrotasks(8);

    expect(reasons).toEqual(["initial", "reconnect"]);
    expect(signals).toHaveLength(2);
    expect(signals[1].aborted).toBe(false);

    first.resolve("stale-token");
    await flushMicrotasks(8);
    expect(client.config.authToken).toBeUndefined();
    expect(callbacks).toHaveLength(0);

    second.resolve("fresh-token");
    await flushMicrotasks(8);
    expect(client.config.authToken).toBe("fresh-token");
    expect(callbacks).toHaveLength(1);
  });
});

function makeJwt(sub: string): string {
  const payload = Buffer.from(JSON.stringify({ sub, iat: 100, exp: 200 })).toString("base64url");
  return `header.${payload}.signature`;
}

function createTokenClient(overrides: {
  token?: string;
  unavailableTimeout?: number;
  maxReconnectAttempts?: number | null;
  authCallback?: AuthTokenCallback;
  authUrl?: string;
}) {
  const callbacks: Array<(error: unknown, handshake: unknown) => void> = [];
  const strategy: Strategy = {
    isSupported: () => true,
    connect: (_priority, callback) => {
      callbacks.push(callback);
      return { abort: vi.fn(), forceMinPriority: vi.fn() };
    },
  };
  const client = new Sockudo("app-key", {
    cluster: "local",
    protocolVersion: 2,
    token: overrides.token,
    unavailableTimeout: overrides.unavailableTimeout,
    maxReconnectAttempts: overrides.maxReconnectAttempts,
    authCallback: overrides.authCallback,
    authUrl: overrides.authUrl,
  });
  createdClients.push(client);
  vi.spyOn(client.connection.options, "getStrategy").mockReturnValue(strategy);
  (client.connection as unknown as { updateStrategy: () => void }).updateStrategy();
  return { callbacks, client };
}
