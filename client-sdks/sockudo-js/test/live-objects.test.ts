import { expect, it, vi } from "vitest";
import Channel from "../src/core/channels/channel";
import { LiveCounter, LiveMap } from "../src/core/channels/live_objects";

it("waits for subscription, batches linked objects and follows paths across reconnects", async () => {
  const send_event = vi.fn(() => true);
  const channel = new Channel("private-game", { protocolVersion: 2, send_event } as any);
  const synced = vi.fn();
  channel.object.on("synced", synced);
  const ready = channel.object.get();
  expect(send_event).not.toHaveBeenCalled();
  channel.subscribed = true;
  channel.emit("sockudo:subscription_succeeded");
  expect(send_event).toHaveBeenCalledWith("sockudo:object_sync", { requestId: "1" }, channel.name);
  const snapshot = (serial: number, number: number) => ({
    serial,
    value: {
      map: {
        entries: { "a.b": { data: { objectId: "counter:1", counter: { data: { number } } } } },
      },
    },
  });
  channel.emit("sockudo:object_sync", { requestId: "1", ...snapshot(1, 0) });
  const root = await ready;
  const score = root.at("a\\.b");
  expect(score.value()).toBe(0);
  expect(synced).toHaveBeenCalledOnce();
  expect([...root.keys()]).toEqual(["a.b"]);
  expect(root.get("*").path()).toBe("\\*");
  expect(root.get("a\\b").path()).toBe("a\\\\b");
  const instance = score.instance();
  expect(instance.id).toBe("counter:1");
  const changed = vi.fn();
  const sub = score.subscribe(changed);
  const write = root.batch((b) => {
    b.get("a.b").increment(3);
    b.set("game", LiveMap.create({ moves: LiveCounter.create(), started: false }));
  });
  await Promise.resolve();
  expect(send_event).toHaveBeenLastCalledWith(
    "sockudo:object",
    {
      requestId: "2",
      operations: [
        { path: "a\\.b", counterInc: { number: 3 } },
        { path: "game", mapCreate: { semantics: 0 } },
        { path: "game.moves", counterCreate: { count: 0 } },
        { path: "game", mapSet: { key: "started", value: { boolean: false } } },
      ],
    },
    channel.name,
  );
  channel.emit("sockudo:object_ack", { requestId: "2", serial: 3 });
  channel.emit("sockudo:object", snapshot(3, 3));
  await write;
  channel.emit("sockudo:object", snapshot(2, 1));
  expect(changed).toHaveBeenCalledTimes(1);
  expect(score.value()).toBe(3);
  expect(instance.value()).toBe(3);
  sub.unsubscribe();
  channel.disconnect();
  channel.subscribed = true;
  channel.emit("sockudo:subscription_succeeded");
  channel.emit("sockudo:object_sync", { requestId: "3", ...snapshot(1, 9) });
  await channel.object.get();
  expect(score.value()).toBe(9);
  expect(changed).toHaveBeenCalledTimes(1);
});

it("fails closed on V1 and propagates operation errors", async () => {
  const channel = new Channel("game", { protocolVersion: 7, send_event: () => true } as any);
  channel.subscribed = true;
  await expect(channel.object.get()).rejects.toThrow("Protocol V2");
  const v2 = new Channel("game", { protocolVersion: 2, send_event: () => true } as any);
  v2.subscribed = true;
  const pending = v2.object.publish({ mapRemove: { key: "score" } });
  v2.emit("sockudo:object_ack", { requestId: "1", error: { message: "denied", code: 403 } });
  await expect(pending).rejects.toMatchObject({ code: 403 });
});
