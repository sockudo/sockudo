import { afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import Echo from "laravel-echo";

let Sockudo: typeof import("../src/core/sockudo").default;
let echoModule: typeof import("../src/framework-echo/index");

beforeAll(async () => {
  Object.assign(globalThis, {
    VERSION: "test-version",
    CDN_HTTP: "",
    CDN_HTTPS: "",
    DEPENDENCY_SUFFIX: "",
  });
  ({ default: Sockudo } = await import("../src/core/sockudo"));
  echoModule = await import("../src/framework-echo/index");
});

function makeEcho(options: Record<string, unknown> = {}) {
  return new Echo({
    broadcaster: echoModule.SockudoConnector,
    key: "app-key",
    wsHost: "127.0.0.1",
    wsPort: 6001,
    forceTLS: false,
    Sockudo,
    csrfToken: "csrf-123",
    withoutInterceptors: true,
    ...options,
  } as any);
}

function deliver(echo: any, channel: string, event: Record<string, unknown>) {
  echo.connector.sockudo.channel(channel).handleEvent({ channel, ...event });
}

const disconnect: Array<() => void> = [];

afterEach(() => {
  while (disconnect.length) disconnect.pop()!();
  vi.unstubAllGlobals();
});

function track<T extends { disconnect(): void }>(echo: T): T {
  disconnect.push(() => echo.disconnect());
  return echo;
}

describe("@sockudo/client/echo", () => {
  it("plugs into Laravel Echo as a custom broadcaster speaking Protocol V2", () => {
    const echo = track(makeEcho()) as any;

    expect(echo.connector).toBeInstanceOf(echoModule.SockudoConnector);
    expect(echo.connector.sockudo).toBeInstanceOf(Sockudo);
    expect(echo.connector.pusher).toBe(echo.connector.sockudo);

    const options = echo.connector.sockudoOptions();
    expect(options.protocolVersion).toBe(2);
    expect(options.channelAuthorization).toEqual({
      transport: "ajax",
      endpoint: "/broadcasting/auth",
      headers: { "X-CSRF-TOKEN": "csrf-123" },
    });
    expect(options.userAuthentication).toEqual({
      transport: "ajax",
      endpoint: "/broadcasting/user-auth",
      headers: { "X-CSRF-TOKEN": "csrf-123" },
    });
    expect(options).not.toHaveProperty("Sockudo");
    expect(options).not.toHaveProperty("namespace");
    expect(options).not.toHaveProperty("broadcaster");
  });

  it("adds the bearer token to channel and user auth headers", () => {
    const echo = track(makeEcho({ bearerToken: "abc", csrfToken: null })) as any;
    const options = echo.connector.sockudoOptions();

    expect(options.channelAuthorization.headers).toEqual({ Authorization: "Bearer abc" });
    expect(options.userAuthentication.headers).toEqual({ Authorization: "Bearer abc" });
  });

  it("delivers namespaced Laravel events with V2 envelope metadata", () => {
    const echo = track(makeEcho()) as any;
    const listener = vi.fn();

    echo.private("orders.1").listen("OrderUpdated", listener);
    deliver(echo, "private-orders.1", {
      event: "App\\Events\\OrderUpdated",
      data: { id: 1 },
      message_id: "msg-1",
      stream_id: "stream-a",
      serial: 7,
      extras: { headers: { region: "eu" } },
      tags: { tenant: "42" },
    });

    expect(listener).toHaveBeenCalledWith(
      { id: 1 },
      {
        message_id: "msg-1",
        stream_id: "stream-a",
        serial: 7,
        extras: { headers: { region: "eu" } },
        tags: { tenant: "42" },
      },
    );
  });

  it("uses sockudo: platform events for subscribed and error callbacks", () => {
    const echo = track(makeEcho()) as any;
    const subscribed = vi.fn();
    const error = vi.fn();

    echo.channel("news").subscribed(subscribed).error(error);
    deliver(echo, "news", { event: "sockudo_internal:subscription_succeeded", data: {} });
    echo.connector.sockudo
      .channel("news")
      .emit("sockudo:subscription_error", { type: "AuthError", status: 403 });

    expect(subscribed).toHaveBeenCalledOnce();
    expect(error).toHaveBeenCalledWith({ type: "AuthError", status: 403 });
  });

  it("falls back to pusher: platform events on Protocol V1", () => {
    const echo = track(makeEcho({ protocolVersion: 1 })) as any;
    const subscribed = vi.fn();

    expect(echo.connector.sockudoOptions().protocolVersion).toBe(1);
    echo.channel("news").subscribed(subscribed);
    deliver(echo, "news", { event: "pusher_internal:subscription_succeeded", data: {} });

    expect(subscribed).toHaveBeenCalledOnce();
  });

  it("maps presence membership to here, joining, and leaving", () => {
    const echo = track(makeEcho()) as any;
    const here = vi.fn();
    const joining = vi.fn();
    const leaving = vi.fn();

    echo.join("room.1").here(here).joining(joining).leaving(leaving);
    const subscription = echo.connector.sockudo.channel("presence-room.1");
    subscription.members.setMyID("1");
    deliver(echo, "presence-room.1", {
      event: "sockudo_internal:subscription_succeeded",
      data: { presence: { count: 1, hash: { "1": { name: "Ada" } } } },
    });
    deliver(echo, "presence-room.1", {
      event: "sockudo_internal:member_added",
      data: { user_id: "2", user_info: { name: "Lin" } },
    });
    deliver(echo, "presence-room.1", {
      event: "sockudo_internal:member_removed",
      data: { user_id: "2" },
    });

    expect(here).toHaveBeenCalledWith([{ name: "Ada" }]);
    expect(joining).toHaveBeenCalledWith({ name: "Lin" });
    expect(leaving).toHaveBeenCalledWith({ name: "Lin" });
  });

  it("applies V2 subscription options from the connector config or per call", () => {
    const echo = track(
      makeEcho({
        subscriptionOptions: (name: string) =>
          name === "private-orders.1" ? { rewind: 10, annotationSubscribe: true } : undefined,
      }),
    ) as any;

    echo.private("orders.1");
    const ordered = echo.connector.sockudo.channel("private-orders.1");
    expect(ordered.rewind).toBe(10);
    expect(ordered.annotationSubscribe).toBe(true);

    echo.connector.channel("prices", { filter: { key: "symbol", cmp: "eq", val: "BTC" } });
    expect(echo.connector.sockudo.channel("prices").tagsFilter).toEqual({
      key: "symbol",
      cmp: "eq",
      val: "BTC",
    });
  });

  it("lists every application event once with listenToAll and stops cleanly", () => {
    const echo = track(makeEcho()) as any;
    const all = vi.fn();
    const channel = echo.channel("feed").listenToAll(all);

    deliver(echo, "feed", { event: "sockudo:future_event", data: {} });
    deliver(echo, "feed", { event: "App\\Events\\Posted", data: { id: 1 }, serial: 3 });
    deliver(echo, "feed", { event: "post.created", data: { id: 2 } });

    expect(all.mock.calls).toEqual([
      ["Posted", { id: 1 }, { serial: 3 }],
      [".post.created", { id: 2 }, {}],
    ]);

    channel.stopListeningToAll(all);
    deliver(echo, "feed", { event: "post.created", data: { id: 3 } });
    expect(all).toHaveBeenCalledTimes(2);
  });

  it("folds versioned-message deliveries into the latest state per message", () => {
    const echo = track(makeEcho({ maxTrackedMessages: 1 })) as any;
    const states: any[] = [];
    const errors: Error[] = [];

    echo.channel("chat").listenForVersions(
      (state: any) => states.push(state),
      (error: Error) => errors.push(error),
    );

    const mutation = (action: string, serial: string, data: unknown, history: number) => ({
      event: "message",
      data,
      serial: history,
      extras: {
        headers: {
          sockudo_action: action,
          sockudo_message_serial: serial,
          sockudo_history_serial: history,
        },
      },
    });

    deliver(echo, "chat", mutation("message.create", "m1", "Hel", 1));
    deliver(echo, "chat", mutation("message.append", "m1", "lo", 2));
    deliver(echo, "chat", mutation("message.create", "m2", "Hi", 3));
    // m1 was evicted by the bound of one tracked message, so an append has no base.
    deliver(echo, "chat", mutation("message.append", "m1", "!", 4));
    deliver(echo, "chat", { event: "plain", data: "ignored" });

    expect(states.map((s) => [s.messageSerial, s.action, s.data])).toEqual([
      ["m1", "message.create", "Hel"],
      ["m1", "message.append", "Hello"],
      ["m2", "message.create", "Hi"],
    ]);
    expect(errors).toHaveLength(1);
  });

  it("routes annotations and summaries", () => {
    const echo = track(makeEcho()) as any;
    const annotations = vi.fn();
    const summaries = vi.fn();

    echo.channel("posts").listenForAnnotations(annotations).listenForSummaries(summaries);
    deliver(echo, "posts", {
      event: "sockudo_internal:annotation",
      data: { action: "annotation.create", type: "reaction", messageSerial: "m1" },
    });
    deliver(echo, "posts", {
      event: "sockudo_internal:message",
      data: { action: "message.summary", summary: { "reaction:distinct.v1": {} } },
    });

    expect(annotations).toHaveBeenCalledWith(
      expect.objectContaining({ action: "annotation.create", type: "reaction" }),
      {},
    );
    expect(summaries).toHaveBeenCalledWith(
      expect.objectContaining({ action: "message.summary" }),
      {},
    );
  });

  it("sends capability-token requests with Echo's auth headers", async () => {
    const fetchMock = vi.fn(async () => new Response(JSON.stringify({ token: "jwt" })));
    vi.stubGlobal("fetch", fetchMock);
    const echo = track(makeEcho({ authUrl: "/sockudo/token" })) as any;

    const options = echo.connector.sockudoOptions();
    expect(options).not.toHaveProperty("authUrl");
    await expect(options.authCallback({ socketId: "1.2", reason: "initial" })).resolves.toEqual({
      token: "jwt",
    });

    expect(fetchMock).toHaveBeenCalledWith("/sockudo/token", {
      method: "POST",
      credentials: "same-origin",
      headers: {
        "Content-Type": "application/json",
        Accept: "application/json",
        "X-CSRF-TOKEN": "csrf-123",
      },
      body: JSON.stringify({ socket_id: "1.2", reason: "initial" }),
    });
  });

  it("leaves every variant of a channel", () => {
    const echo = track(makeEcho()) as any;
    const unsubscribe = vi.spyOn(echo.connector.sockudo, "unsubscribe");

    echo.channel("orders");
    echo.private("orders");
    echo.join("orders");
    echo.leave("orders");

    expect(unsubscribe.mock.calls.map(([name]) => name)).toEqual([
      "orders",
      "private-orders",
      "presence-orders",
    ]);
    expect(echo.connector.channels).toEqual({});
  });

  it("exposes encrypted channels through the connector", async () => {
    const { default: SockudoWithEncryption } = await import("../src/core/sockudo-with-encryption");
    const echo = track(makeEcho({ Sockudo: SockudoWithEncryption })) as any;
    const channel = echo.connector.encryptedPrivateChannel("vault");

    expect(channel).toBeInstanceOf(echoModule.SockudoEncryptedPrivateChannel);
    expect(channel.name).toBe("private-encrypted-vault");
  });

  it("follows a reused client's protocol version for platform events", () => {
    const client = new Sockudo("app-key", { wsHost: "127.0.0.1" });
    const echo = track(makeEcho({ client })) as any;
    const subscribed = vi.fn();
    const resumed = vi.fn();

    expect(echo.connector.options.protocolVersion).toBe(7);
    echo.channel("news").subscribed(subscribed);
    echo.connector.onResumed(resumed);
    deliver(echo, "news", { event: "pusher_internal:subscription_succeeded", data: {} });
    (client as any).global_emitter.emit("pusher:resume_success", {});

    expect(subscribed).toHaveBeenCalledOnce();
    expect(resumed).toHaveBeenCalled();
  });

  it("reuses an existing client and reports connection status", () => {
    const client = new Sockudo("app-key", {
      wsHost: "127.0.0.1",
      protocolVersion: 2,
    });
    const echo = track(makeEcho({ client })) as any;

    expect(echo.connector.sockudo).toBe(client);
    echo.disconnect();
    expect(echo.connectionStatus()).toBe("disconnected");
    expect(echo.socketId()).toBeUndefined();
  });
});
