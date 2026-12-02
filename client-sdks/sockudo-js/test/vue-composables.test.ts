// @vitest-environment jsdom

import { createApp, defineComponent, h, nextTick } from "vue";
import { afterEach, describe, expect, it, vi } from "vitest";
import Dispatcher from "../src/core/events/dispatcher";
import Members from "../src/core/channels/members";
import { prefixedEvent, setProtocolVersion } from "../src/core/protocol_prefix";
import { createSockudoPlugin, useChannel, useSockudoEvent } from "../src/framework-vue/index";

class FakePresenceChannel extends Dispatcher {
  name = "presence-room";
  subscribed = false;
  subscriptionPending = true;
  subscriptionCount: number | null = null;
  members = new Members();
}

class FakeClient extends Dispatcher {
  subscribe = vi.fn();
  unsubscribe = vi.fn();
}

describe("vue composables", () => {
  let app: ReturnType<typeof createApp> | null = null;
  let container: HTMLDivElement | null = null;

  afterEach(() => {
    app?.unmount();
    app = null;
    container?.remove();
    container = null;
  });

  it("subscribes through the plugin and exposes reactive channel state", async () => {
    const client = new FakeClient() as any;
    const channel = new FakePresenceChannel() as any;
    let latest: any = null;

    client.subscribe.mockReturnValue(channel);

    const Root = defineComponent({
      setup() {
        latest = useChannel("presence-room");
        return () => h("div");
      },
    });

    app = createApp(Root);
    app.use(createSockudoPlugin(client));
    container = document.createElement("div");
    app.mount(container);

    expect(client.subscribe).toHaveBeenCalledWith("presence-room", undefined);
    expect(latest.subscriptionPending.value).toBe(true);

    channel.subscribed = true;
    channel.subscriptionPending = false;
    channel.subscriptionCount = 1;
    channel.members.setMyID("u-1");
    channel.members.onSubscription({
      presence: {
        count: 1,
        hash: {
          "u-1": { name: "Ada" },
        },
      },
    });
    channel.emit(prefixedEvent("subscription_succeeded"), channel.members);
    await nextTick();

    expect(latest.subscribed.value).toBe(true);
    expect(latest.membersCount.value).toBe(1);
    expect(latest.me.value).toEqual({ id: "u-1", info: { name: "Ada" } });

    app.unmount();
    expect(client.unsubscribe).toHaveBeenCalledWith("presence-room");
  });

  it("binds client events with useSockudoEvent", async () => {
    const client = new FakeClient() as any;
    const callback = vi.fn();

    const Root = defineComponent({
      setup() {
        useSockudoEvent("sockudo:ready", callback);
        return () => h("div");
      },
    });

    app = createApp(Root);
    app.use(createSockudoPlugin(client));
    container = document.createElement("div");
    app.mount(container);

    client.emit("sockudo:ready", { ok: true });
    await nextTick();

    expect(callback).toHaveBeenCalledWith({ ok: true });
  });

  for (const [version, prefix] of [
    [2, "sockudo:"],
    [7, "pusher:"],
  ] as const) {
    it(`fires subscription and member callbacks for protocol ${version} clients`, async () => {
      Object.assign(globalThis, { CDN_HTTP: "", CDN_HTTPS: "", DEPENDENCY_SUFFIX: "" });
      const { default: Sockudo } = await import("../src/core/sockudo");
      const client = new Sockudo("app-key", { wsHost: "127.0.0.1", protocolVersion: version });
      client.disconnect();
      // The Vue entrypoint bundles its own copy of the prefix state, which never
      // leaves the V1 default. Emulate that copy: the composables must read the client.
      setProtocolVersion(version === 2 ? 7 : 2);

      const succeeded = vi.fn();
      const added = vi.fn();
      const Root = defineComponent({
        setup() {
          useChannel("presence-room", {
            onSubscriptionSucceeded: succeeded,
            onMemberAdded: added,
          });
          return () => h("div");
        },
      });

      app = createApp(Root);
      app.use(createSockudoPlugin(client));
      container = document.createElement("div");
      app.mount(container);

      const channel = client.channel("presence-room") as any;
      channel.emit(`${prefix}subscription_succeeded`, channel.members);
      channel.emit(`${prefix}member_added`, { id: "u-2", info: { name: "Lin" } });
      await nextTick();

      expect(succeeded).toHaveBeenCalledOnce();
      expect(added).toHaveBeenCalledWith({ id: "u-2", info: { name: "Lin" } });
      setProtocolVersion(7);
    });
  }
});
