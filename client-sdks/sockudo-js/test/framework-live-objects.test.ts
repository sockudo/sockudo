// @vitest-environment jsdom
import { act, createElement } from "react";
import { createRoot } from "react-dom/client";
import { renderToString } from "react-dom/server";
import { createApp, h, nextTick, ref } from "vue";
import { expect, it, vi } from "vitest";
import Channel from "../src/core/channels/channel";
import type Sockudo from "../src/core/sockudo";
import * as react from "../src/framework-react";
import * as vue from "../src/framework-vue";
import { liveCounter, liveMap, liveObject } from "../src/framework-svelte";

const name = "private-game";
function fixture() {
  const send = vi.fn((_event: string, _frame: { requestId: string }) => true);
  let current: Channel | undefined;
  const unsubscribe = vi.fn(() => {
    current?.disconnect();
    current = undefined;
  });
  const client = {
    protocolVersion: 2,
    send_event: send,
    channel: () => current,
    subscribe: vi.fn(() => (current ??= new Channel(name, client))),
    unsubscribe,
  } as unknown as Sockudo;
  function attach(score: number) {
    current.subscribed = true;
    current.emit("sockudo:subscription_succeeded");
    current.emit("sockudo:object_sync", {
      requestId: send.mock.lastCall[1].requestId,
      ...frame(1, score),
    });
    return current.object.get();
  }
  function frame(serial: number, score?: number, team = "Nova") {
    const data =
      typeof score === "number" ? { counter: { data: { number: score } } } : { number: 7 };
    return {
      serial,
      value: { map: { entries: { score: { data }, team: { data: { string: team } } } } },
    };
  }
  return { client, send, unsubscribe, attach, frame, channel: () => current };
}

it("shares React hooks with useChannel, follows path changes and renders only selected updates", async () => {
  const f = fixture();
  const render = vi.fn();
  const node = document.createElement("div");
  const root = createRoot(node);
  function Score({ path }: { path: string }) {
    const { value } = react.useLiveObject(name, path);
    render(value);
    return String(value);
  }
  function Room() {
    react.useChannel(name);
    react.useLiveMap(name);
    return null;
  }
  const tree = (path: string, room = true) =>
    createElement(
      react.SockudoProvider,
      { client: f.client },
      createElement(Score, { path }),
      room && createElement(Room),
    );
  expect(renderToString(tree("score"))).toContain("undefined");
  expect(f.client.subscribe).not.toHaveBeenCalled();
  await act(async () => root.render(tree("score")));
  await act(async () => {
    await f.attach(0);
  });
  expect(f.send).toHaveBeenCalledTimes(1);
  expect(node.textContent).toBe("0");
  render.mockClear();
  await act(async () => {
    f.channel().emit("sockudo:object", f.frame(2, 0, "Orbit"));
  });
  expect(render).not.toHaveBeenCalled();
  await act(async () => root.render(tree("team")));
  expect(node.textContent).toBe("Orbit");
  await act(async () => root.render(tree("team", false)));
  expect(f.unsubscribe).not.toHaveBeenCalled();
  await act(async () => {
    f.channel().emit("sockudo:object", f.frame(3, 3));
  });
  expect(node.textContent).toBe("Nova");
  await act(async () => root.unmount());
  expect(f.unsubscribe).toHaveBeenCalledOnce();
});

it("keeps Vue handles writable, follows a reactive path and releases on unmount", async () => {
  const f = fixture();
  const path = ref("team");
  const node = document.createElement("div");
  let counter: ReturnType<typeof vue.useLiveCounter>;
  const app = createApp({
    setup() {
      const map = vue.useLiveMap<{ team: string }>(name);
      const selected = vue.useLiveObject(name, path);
      counter = vue.useLiveCounter(name, "score");
      return () =>
        h("span", [map.value.value?.team, selected.value.value, counter.value.value].join("/"));
    },
  }).use(vue.createSockudoPlugin(f.client));
  app.mount(node);
  await f.attach(2);
  await nextTick();
  expect(node.textContent).toBe("Nova/Nova/2");
  path.value = "score";
  await nextTick();
  await nextTick();
  expect(node.textContent).toBe("Nova/2/2");
  const sent = counter.object.value.increment();
  await Promise.resolve();
  expect(f.send.mock.lastCall[1]).toMatchObject({
    operations: [{ path: "score", counterInc: { number: 1 } }],
  });
  f.channel().emit("sockudo:object_ack", { requestId: "2", serial: 2 });
  f.channel().emit("sockudo:object", f.frame(2, 3));
  await sent;
  expect(node.textContent).toBe("Nova/3/3");
  counter.stop();
  expect(f.unsubscribe).not.toHaveBeenCalled();
  app.unmount();
  expect(f.unsubscribe).toHaveBeenCalledOnce();
});

it("exposes a lazy Svelte readable with synchronous snapshots, errors and reconnects", async () => {
  const f = fixture();
  const score = liveCounter(f.client, name, "score");
  const changed = vi.fn();
  expect(f.client.subscribe).not.toHaveBeenCalled();
  const stop = score.subscribe(changed);
  expect(changed).toHaveBeenLastCalledWith({ value: undefined, object: undefined, error: null });
  await f.attach(2);
  const second = vi.fn();
  const stopSecond = score.subscribe(second);
  expect(second.mock.lastCall[0].value).toBe(2);
  expect(f.client.subscribe).toHaveBeenCalledOnce();
  f.channel().emit("sockudo:object", f.frame(2));
  expect(changed.mock.lastCall[0].error).toBeInstanceOf(TypeError);
  f.channel().emit("sockudo:object", f.frame(3, 5));
  expect(changed.mock.lastCall[0]).toMatchObject({ value: 5, error: null });
  stopSecond();
  f.channel().disconnect();
  expect(changed.mock.lastCall[0].object).toBeUndefined();
  await f.attach(9);
  expect(changed.mock.lastCall[0].value).toBe(9);
  stop();
  expect(f.unsubscribe).toHaveBeenCalledOnce();
});

it("preserves external subscriptions and ignores sync completion after cleanup", async () => {
  const f = fixture();
  const channel = f.client.subscribe(name);
  const notify = vi.fn();
  const stop = liveMap(f.client, name).subscribe(notify);
  const pending = f.attach(0);
  stop();
  await pending;
  expect(notify).toHaveBeenCalledOnce();
  const changed = vi.fn();
  const end = liveObject(f.client, name, "team").subscribe(changed);
  await channel.object.get();
  expect(changed.mock.lastCall[0].value).toBe("Nova");
  end();
  expect(f.unsubscribe).not.toHaveBeenCalled();
});

it("reports subscription errors and skips disabled hooks", async () => {
  const f = fixture();
  const opts = { client: f.client, enabled: false };
  const root = createRoot(document.createElement("div"));
  function Disabled() {
    react.useLiveCounter(name, "score", opts);
    return null;
  }
  await act(async () => root.render(createElement(Disabled)));
  expect(f.client.subscribe).not.toHaveBeenCalled();
  await act(async () => root.unmount());
  const counter = vue.useLiveCounter(name, "score", { client: f.client });
  const error = new Error("Access denied");
  f.channel().emit("sockudo:subscription_error", error);
  expect(counter.error.value).toBe(error);
  counter.stop();
});

it("reports invalid transports and sync failures without retaining stale values", async () => {
  const f = fixture();
  const changed = vi.fn();
  const invalid = liveCounter(f.client, "private-encrypted-game", "score").subscribe(changed);
  expect(f.client.subscribe).not.toHaveBeenCalled();
  expect(changed.mock.lastCall[0].error.message).toMatch(/Protocol V2/);
  invalid();
  const stop = liveCounter(f.client, name, "score").subscribe(changed);
  const channel = f.channel();
  channel.subscribed = true;
  channel.emit("sockudo:subscription_succeeded");
  channel.emit("sockudo:object_sync", { requestId: "1", error: { code: 403, message: "denied" } });
  await vi.waitFor(() => expect(changed.mock.lastCall[0].error).toMatchObject({ code: 403 }));
  channel.disconnect();
  await f.attach(0);
  expect(changed.mock.lastCall[0]).toMatchObject({ value: 0, error: null });
  stop();
});
