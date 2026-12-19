import { decode, encode } from "@stablelib/base64";
import type Channel from "./channel";

export type ObjectOperation = Record<string, unknown>;
export type ObjectAck = { requestId: string; objectIds?: string[]; serials?: string[] };
type Node = {
  objectId?: string;
  map?: { entries: Record<string, { data: Node }> };
  counter?: { data: { number: number } };
  number?: number;
  boolean?: boolean;
  string?: string;
  bytes?: string;
  json?: string;
};

type Frame = ObjectAck & {
  serial?: number | string;
  value?: Node;
  error?: { code: number; message: string };
};
export type PathObjectEvent = { object: PathObject; serial: string };
type Listener = (event: PathObjectEvent) => void;

export class LiveCounter {
  private constructor(readonly initialCount: number) {}
  static create(initialCount = 0) {
    return new LiveCounter(initialCount);
  }
}

export class LiveMap {
  private constructor(readonly initial: Record<string, unknown>) {}
  static create(initial: Record<string, unknown> = {}) {
    return new LiveMap(initial);
  }
}

function leaf(value: unknown): Node {
  if (value instanceof Uint8Array) return { bytes: encode(value) };
  switch (typeof value) {
    case "number":
      if (!Number.isFinite(value)) throw new TypeError("Expected a finite number");
      return { number: value };
    case "boolean":
      return { boolean: value };
    case "string":
      return { string: value };
    case "object":
      if (value !== null) return { json: JSON.stringify(value) };
  }
  throw new TypeError("Unsupported LiveObjects value");
}

function compact(node: Node | undefined, asJson: boolean): unknown {
  if (!node) return undefined;
  if (node.map)
    return Object.fromEntries(
      Object.entries(node.map.entries).map(([key, entry]) => [key, compact(entry.data, asJson)]),
    );
  if (node.json != null) return JSON.parse(node.json);
  if (node.bytes != null) return asJson ? node.bytes : decode(node.bytes);
  return node.counter?.data.number ?? node.number ?? node.string ?? node.boolean;
}

function pathString(keys: string[]): string {
  return keys.map((k) => k.replace(/[\\*.]/g, "\\$&")).join(".");
}

function target(keys: string[]) {
  return keys.length ? { path: pathString(keys) } : { objectId: "root" };
}

/** A synchronous writer. The callback's mutations are sent together on return. */
export class BatchContext {
  constructor(
    private keys: string[],
    private operations: ObjectOperation[],
  ) {}
  get(key: string) {
    return new BatchContext([...this.keys, key], this.operations);
  }
  set(key: string, value: unknown): void {
    const child = this.get(key);
    if (value instanceof LiveMap) {
      this.operations.push({ ...target(child.keys), mapCreate: { semantics: 0 } });
      for (const [k, v] of Object.entries(value.initial)) child.set(k, v);
    } else if (value instanceof LiveCounter) {
      this.operations.push({ ...target(child.keys), counterCreate: { count: value.initialCount } });
    } else {
      this.operations.push({ ...target(this.keys), mapSet: { key, value: leaf(value) } });
    }
  }
  remove(key: string) {
    this.operations.push({ ...target(this.keys), mapRemove: { key } });
  }
  increment(amount = 1) {
    this.operations.push({ ...target(this.keys), counterInc: { number: amount } });
  }
  decrement(amount = 1) {
    this.increment(-amount);
  }
}

export class PathObject {
  constructor(
    private owner: RealtimeObject,
    private segments: string[],
  ) {}
  path() {
    return pathString(this.segments);
  }
  get(key: string): PathObject {
    return new PathObject(this.owner, [...this.segments, key]);
  }
  at(path: string): PathObject {
    const segments = [...this.segments];
    let key = "";
    let escaped = false;
    for (const char of path) {
      if (escaped) {
        key += char;
        escaped = false;
      } else if (char === "\\") escaped = true;
      else if (char === ".") {
        segments.push(key);
        key = "";
      } else key += char;
    }
    return new PathObject(this.owner, [...segments, key + (escaped ? "\\" : "")]);
  }
  private node() {
    return this.owner.resolve(this.segments);
  }
  kind(): "map" | "counter" | "value" | undefined {
    const node = this.node();
    if (!node) return undefined;
    if (node.map) return "map";
    return node.counter ? "counter" : "value";
  }
  value() {
    const n = this.node();
    return n?.map ? undefined : compact(n, false);
  }
  compact() {
    return compact(this.node(), false);
  }
  compactJson() {
    return compact(this.node(), true);
  }
  size() {
    const m = this.node()?.map;
    return m && Object.keys(m.entries).length;
  }
  keys() {
    return Object.keys(this.node()?.map?.entries ?? {})[Symbol.iterator]();
  }
  *entries(): IterableIterator<[string, PathObject]> {
    for (const key of this.keys()) yield [key, this.get(key)];
  }
  *values(): IterableIterator<PathObject> {
    for (const key of this.keys()) yield this.get(key);
  }
  instance(): Instance | undefined {
    const node = this.node();
    return node && new Instance(this.owner, node);
  }
  set(key: string, value: unknown) {
    return this.batch((b) => b.set(key, value));
  }
  remove(key: string) {
    return this.batch((b) => b.remove(key));
  }
  increment(amount = 1) {
    return this.batch((b) => b.increment(amount));
  }
  decrement(amount = 1) {
    return this.increment(-amount);
  }
  async batch(fn: (batch: BatchContext) => void | Promise<void>): Promise<void> {
    const operations: ObjectOperation[] = [];
    await fn(new BatchContext(this.segments, operations));
    if (operations.length) await this.owner.publish(operations);
  }
  subscribe(listener: Listener) {
    return this.owner.watch(this, this.segments, listener);
  }
}

/** A reference pinned to an object ID. Detached objects retain their last known value. */
export class Instance {
  readonly id?: string;
  constructor(
    private owner: RealtimeObject,
    private last: Node,
  ) {
    this.id = last.objectId;
  }
  private current() {
    if (this.id) this.last = this.owner.find(this.id) ?? this.last;
    return this.last;
  }
  get(key: string): Instance | undefined {
    const node = this.current().map?.entries[key]?.data;
    return node && new Instance(this.owner, node);
  }
  value() {
    const n = this.current();
    return n.map ? undefined : compact(n, false);
  }
  compact() {
    return compact(this.current(), false);
  }
  compactJson() {
    return compact(this.current(), true);
  }
  size() {
    const m = this.current().map;
    return m && Object.keys(m.entries).length;
  }
  keys() {
    return Object.keys(this.current().map?.entries ?? {})[Symbol.iterator]();
  }
  *entries(): IterableIterator<[string, Instance]> {
    for (const key of this.keys()) yield [key, this.get(key)];
  }
  *values(): IterableIterator<Instance> {
    for (const key of this.keys()) yield this.get(key);
  }
  private async write(body: ObjectOperation) {
    if (!this.id) throw new TypeError("Only LiveObjects support writes");
    await this.owner.publish({ objectId: this.id, ...body });
  }
  set(key: string, value: unknown) {
    if (value instanceof LiveMap || value instanceof LiveCounter)
      throw new TypeError("Create nested objects through a path");
    return this.write({ mapSet: { key, value: leaf(value) } });
  }
  remove(key: string) {
    return this.write({ mapRemove: { key } });
  }
  increment(amount = 1) {
    return this.write({ counterInc: { number: amount } });
  }
  decrement(amount = 1) {
    return this.increment(-amount);
  }
  subscribe(listener: (event: { object: Instance; serial: string }) => void) {
    if (!this.id) throw new TypeError("Only LiveObjects support subscriptions");
    return this.owner.watchId(this.id, (serial) => {
      this.current();
      listener({ object: this, serial });
    });
  }
}

type ObjectsEvent = "syncing" | "synced" | "disconnected";

/** Channel-scoped snapshot. Paths resolve against the latest sync on every read. */
export class RealtimeObject {
  private root?: Node;
  private serial?: bigint;
  private syncing?: Promise<void>;
  private pending = new Map<string, (frame?: Frame, error?: Error) => void>();
  private listeners = new Set<(before: Node | undefined, serial: string) => void>();
  private nextId = 0;
  private lifecycle = {
    syncing: new Set<() => void>(),
    synced: new Set<() => void>(),
    disconnected: new Set<() => void>(),
  };
  on(event: ObjectsEvent, callback: () => void) {
    this.lifecycle[event].add(callback);
    return { unsubscribe: () => this.off(event, callback) };
  }
  off(event: ObjectsEvent, callback: () => void) {
    this.lifecycle[event].delete(callback);
  }
  find(id: string, root = this.root): Node | undefined {
    if (!root) return undefined;
    if (root.objectId === id && (root.map || root.counter)) return root;
    for (const entry of Object.values(root.map?.entries ?? {})) {
      if (!entry.data?.map && !entry.data?.counter) continue;
      const match = this.find(id, entry.data);
      if (match) return match;
    }
    return undefined;
  }
  watchId(id: string, listener: (serial: string) => void) {
    const callback = (before: Node | undefined, serial: string) => {
      if (!before || JSON.stringify(this.find(id, before)) !== JSON.stringify(this.find(id)))
        listener(serial);
    };
    this.listeners.add(callback);
    return {
      unsubscribe: () => {
        this.listeners.delete(callback);
      },
    };
  }
  private waiting = new Map<string, Frame>();

  constructor(private channel: Channel) {
    channel.bind("sockudo:object", (frame: Frame) => this.update(frame));
    channel.bind("sockudo:object_sync", (frame: Frame) =>
      this.pending.get(frame.requestId)?.(frame),
    );
    channel.bind("sockudo:object_ack", (frame: Frame) =>
      this.pending.get(frame.requestId)?.(frame),
    );
    channel.bind("sockudo:subscription_succeeded", () => {
      if (!this.syncing)
        void this.get().catch((error) => channel.emit("sockudo:object_error", error));
    });
  }

  disconnect() {
    this.root = this.serial = undefined;
    for (const fn of this.lifecycle.disconnected) fn();
    for (const finish of this.pending.values())
      finish(undefined, new Error("Channel disconnected"));
  }

  private update(frame: Frame) {
    if (!frame.value?.map || frame.serial == null) return;
    const serial = BigInt(frame.serial);
    if (this.serial != null && serial <= this.serial) return;
    const before = this.root;
    this.serial = serial;
    this.root = frame.value;
    for (const [id, ack] of this.waiting) {
      if (serial >= BigInt(ack.serial)) this.pending.get(id)?.(ack);
    }
    for (const callback of [...this.listeners]) callback(before, serial.toString());
  }

  resolve(keys: string[], root = this.root) {
    return keys.reduce<Node | undefined>((node, key) => node?.map?.entries[key]?.data, root);
  }

  watch(object: PathObject, keys: string[], listener: Listener) {
    const callback = (before: Node | undefined, serial: string) => {
      if (
        !before ||
        JSON.stringify(this.resolve(keys, before)) !== JSON.stringify(this.resolve(keys))
      ) {
        listener({ object, serial });
      }
    };
    this.listeners.add(callback);
    return {
      unsubscribe: () => {
        this.listeners.delete(callback);
      },
    };
  }

  async get(): Promise<PathObject> {
    if (!this.root) {
      if (!this.syncing) for (const fn of this.lifecycle.syncing) fn();
      this.syncing ??= this.request()
        .then((frame) => {
          if (!frame.value?.map || frame.serial == null)
            throw new Error("Invalid object sync response");
          this.update(frame);
          for (const fn of this.lifecycle.synced) fn();
        })
        .finally(() => {
          this.syncing = undefined;
        });
      await this.syncing;
    }
    return new PathObject(this, []);
  }

  publish(operations: ObjectOperation | ObjectOperation[]): Promise<ObjectAck> {
    return this.request(Array.isArray(operations) ? operations : [operations]);
  }

  private request(operations?: ObjectOperation[]): Promise<Frame> {
    const channel = this.channel;
    if (channel.sockudo.protocolVersion !== 2 || channel.name.startsWith("private-encrypted-")) {
      return Promise.reject(new Error("LiveObjects requires an unencrypted Protocol V2 channel"));
    }
    if (this.pending.size >= 256)
      return Promise.reject(new Error("Too many pending object requests"));
    const requestId = String(++this.nextId);
    return new Promise((resolve, reject) => {
      const finish = (frame?: Frame, error?: Error) => {
        if (
          operations &&
          !error &&
          !frame?.error &&
          frame?.serial != null &&
          this.serial != null &&
          this.serial < BigInt(frame.serial)
        ) {
          this.waiting.set(requestId, frame);
          return;
        }
        this.waiting.delete(requestId);
        clearTimeout(timer);
        this.pending.delete(requestId);
        channel.unbind("sockudo:subscription_succeeded", send);
        channel.unbind("sockudo:subscription_error", failed);
        if (error) reject(error);
        else if (frame.error)
          reject(Object.assign(new Error(frame.error.message), { code: frame.error.code }));
        else resolve(frame);
      };
      const failed = () => finish(undefined, new Error("Channel subscription failed"));
      const send = () => {
        channel.unbind("sockudo:subscription_succeeded", send);
        try {
          if (
            !channel.sockudo.send_event(
              operations ? "sockudo:object" : "sockudo:object_sync",
              { requestId, operations },
              channel.name,
            )
          ) {
            finish(undefined, new Error("Object request was not sent"));
          }
        } catch (error) {
          finish(undefined, error as Error);
        }
      };
      const timer = setTimeout(
        () => finish(undefined, new Error("Object request timed out")),
        15000,
      );
      this.pending.set(requestId, finish);
      if (channel.subscribed) send();
      else {
        channel.bind("sockudo:subscription_succeeded", send);
        channel.bind("sockudo:subscription_error", failed);
      }
    });
  }
}
