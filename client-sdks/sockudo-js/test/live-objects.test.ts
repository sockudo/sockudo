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
  expect(send_event).toHaveBeenCalledWith(
    "sockudo:object_sync",
    { requestId: "1", delta: true },
    channel.name,
  );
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

it("applies escaped patches atomically, resyncs gaps once and tracks detached instance deletion", async () => {
  const send_event = vi.fn(() => true);
  const channel = new Channel("private-game", { protocolVersion: 2, send_event } as any);
  channel.subscribed = true;
  const objects = channel.object;
  const states: string[] = [];
  for (const name of ["syncing", "synced"] as const)
    objects.on(name, () => states.push(objects.state));
  const ready = objects.get();
  const counter = (number: number) => ({ objectId: "counter:1", counter: { data: { number } } });
  const snapshot = (number: number) => ({
    objectId: "root",
    map: { entries: { "a/~": { data: counter(number) } } },
  });
  channel.emit("sockudo:object_sync", { requestId: "1", serial: 1, value: snapshot(0) });
  const root = await ready;
  const shallow = vi.fn();
  root.subscribe(shallow, { depth: 1 });
  const path = root.get("a/~");
  const instance = path.instance();
  const iterator = instance.subscribeIterator();
  const events = vi.fn();
  instance.subscribe(events);
  channel.emit("sockudo:object", {
    baseSerial: 1,
    serial: 2,
    patch: [{ op: "replace", path: "/map/entries/a~1~0/data/counter/data/number", value: 7 }],
    operations: [{ action: 4, objectId: instance.id }],
  });
  expect(path.value()).toBe(7);
  expect(shallow).not.toHaveBeenCalled();
  expect((await iterator.next()).value.message.operation.action).toBe("counter.inc");
  channel.emit("sockudo:object", { baseSerial: 1, serial: 2, patch: [] });
  expect(send_event).toHaveBeenCalledTimes(1);
  channel.emit("sockudo:object", {
    baseSerial: 2,
    serial: 3,
    patch: [
      { op: "remove", path: "/map/entries/a~1~0" },
      { op: "add", path: "/__proto__/polluted", value: true },
    ],
  });
  channel.emit("sockudo:object", { baseSerial: 3, serial: 4, patch: [] });
  expect(path.value()).toBe(7);
  expect(send_event).toHaveBeenCalledTimes(2);
  expect({}).not.toHaveProperty("polluted");
  channel.emit("sockudo:object_sync", { requestId: "2", serial: 4, value: snapshot(9) });
  await objects.get();
  expect(states).toEqual(["syncing", "synced", "syncing", "synced"]);
  channel.emit("sockudo:object", {
    baseSerial: 4,
    serial: 5,
    patch: [{ op: "remove", path: "/map/entries/a~1~0" }],
    detached: { "counter:1": counter(9) },
  });
  expect(path.value()).toBeUndefined();
  expect(instance.value()).toBe(9);
  expect(shallow).toHaveBeenCalledOnce();
  channel.emit("sockudo:object", {
    baseSerial: 5,
    serial: 6,
    patch: [],
    detached: { "counter:1": counter(11) },
  });
  expect(instance.value()).toBe(11);
  channel.emit("sockudo:object", {
    baseSerial: 6,
    serial: 7,
    patch: [],
    detached: {},
    deleted: ["counter:1"],
  });
  expect(events.mock.lastCall[0].message.operation).toEqual({
    action: "object.delete",
    objectId: "counter:1",
  });
  expect((await iterator.next()).value.message.operation.action).toBe("object.delete");
  expect((await iterator.next()).done).toBe(true);
  expect(() => instance.value()).toThrow("deleted");
  channel.emit("sockudo:object", { serial: 8, value: snapshot(42) });
  expect(events).toHaveBeenCalledTimes(4);
  expect(path.value()).toBe(42);
});

it("batches relative mutations by instance ID and reuses live references", async () => {
  const send_event = vi.fn(() => true);
  const channel = new Channel("private-x", { protocolVersion: 2, send_event } as any);
  channel.subscribed = true;
  const ready = channel.object.get();
  channel.emit("sockudo:object_sync", {
    requestId: "1",
    serial: 1,
    value: {
      objectId: "root",
      map: { entries: { g: { data: { objectId: "map:1", map: { entries: {} } } } } },
    },
  });
  const root = await ready;
  const map = root.get("g").instance();
  const write = map.batch((b) => {
    b.set("score", LiveCounter.create());
    b.set("active", true);
  });
  await Promise.resolve();
  expect(send_event).toHaveBeenLastCalledWith(
    "sockudo:object",
    {
      requestId: "2",
      operations: [
        { parentId: map.id, path: "score", counterCreate: { count: 0 } },
        { objectId: map.id, mapSet: { key: "active", value: { boolean: true } } },
      ],
    },
    channel.name,
  );
  channel.emit("sockudo:object_ack", { requestId: "2", serial: 1 });
  await write;
  const link = root.set("other", map);
  await Promise.resolve();
  expect(send_event).toHaveBeenLastCalledWith(
    "sockudo:object",
    {
      requestId: "3",
      operations: [{ objectId: "root", mapSet: { key: "other", value: { objectId: map.id } } }],
    },
    channel.name,
  );
  channel.emit("sockudo:object_ack", { requestId: "3", serial: 1 });
  await link;
});

it("reconciles pinned IDs against an authoritative detached dictionary after lag", async () => {
  const channel = new Channel("private-game", {
    protocolVersion: 2,
    send_event: () => true,
  } as any);
  channel.subscribed = true;
  const ready = channel.object.get();
  const data = { objectId: "counter:1", counter: { data: { number: 1 } } };
  channel.emit("sockudo:object_sync", {
    requestId: "1",
    serial: 1,
    detached: {},
    value: { objectId: "root", map: { entries: { score: { data } } } },
  });
  const pinned = (await ready).get("score").instance();
  const events = vi.fn();
  pinned.subscribe(events);
  const empty = { objectId: "root", map: { entries: {} } };
  channel.emit("sockudo:object", { serial: 2, value: empty, detached: { "counter:1": data } });
  expect(events).not.toHaveBeenCalled();
  expect(pinned.value()).toBe(1);
  channel.disconnect();
  channel.subscribed = true;
  channel.emit("sockudo:subscription_succeeded");
  channel.emit("sockudo:object_sync", { requestId: "2", serial: 4, value: empty, detached: {} });
  await channel.object.get();
  expect(events).toHaveBeenCalledOnce();
  expect(events.mock.calls[0][0].message.operation.action).toBe("object.delete");
  expect(() => pinned.increment()).toThrow("deleted");
});

it("keeps pinned cyclic maps complete when aliases are reordered or removed", async () => {
  const channel = new Channel("private-game", {
    protocolVersion: 2,
    send_event: () => true,
  } as any);
  channel.subscribed = true;
  const ready = channel.object.get();
  const map = (objectId: string, label: string, peer: object) => ({
    objectId,
    map: { entries: { label: { data: { string: label } }, peer: { data: peer } } },
  });
  const a = { data: map("map:a", "A", map("map:b", "B", { objectId: "map:a" })) };
  const b = { data: map("map:b", "B", map("map:a", "A", { objectId: "map:b" })) };
  const snapshot = (entries: object) => ({ objectId: "root", map: { entries } });
  channel.emit("sockudo:object_sync", {
    requestId: "1",
    serial: 1,
    value: snapshot({ a, b }),
  });
  const root = await ready;
  const first = root.get("a").instance();
  const second = root.get("b").instance();
  const verify = () => {
    expect(first.compact()).toEqual({ label: "A", peer: { label: "B", peer: undefined } });
    expect(second.compactJson()).toEqual({ label: "B", peer: { label: "A", peer: undefined } });
    expect(first.get("peer").get("peer").get("label").value()).toBe("A");
    expect(root.at("a.peer.peer.label").value()).toBe("A");
  };
  verify();
  channel.emit("sockudo:object", { serial: 2, value: snapshot({ b, a }) });
  verify();
  channel.emit("sockudo:object", {
    serial: 3,
    baseSerial: 2,
    patch: [{ op: "remove", path: "/map/entries/b" }],
  });
  verify();
});

it("cancels queued object calls without losing a pending channel subscription", async () => {
  const send_event = vi.fn(() => true);
  const channel = new Channel("private-game", { protocolVersion: 2, send_event } as any);
  channel.subscriptionPending = true;
  const ready = channel.object.get();
  const write = channel.object.publish({ counterInc: { number: 1 } });
  channel.cancelSubscription();
  expect(channel.object.state).toBe("disconnected");
  expect(channel.subscriptionPending).toBe(true);
  await expect(ready).rejects.toThrow("disconnected");
  await expect(write).rejects.toThrow("disconnected");
  channel.reinstateSubscription();
  channel.subscribed = true;
  channel.emit("sockudo:subscription_succeeded");
  expect(send_event).toHaveBeenCalledOnce();
  expect(send_event).toHaveBeenCalledWith(
    "sockudo:object_sync",
    { requestId: "3", delta: true },
    channel.name,
  );
  channel.emit("sockudo:object_sync", {
    requestId: "3",
    serial: 3,
    value: { objectId: "root", map: { entries: {} } },
  });
  await channel.object.get();
  expect(channel.object.state).toBe("synced");
});
