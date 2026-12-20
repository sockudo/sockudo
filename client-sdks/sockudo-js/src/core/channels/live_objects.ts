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
  baseSerial?: number | string;
  patch?: Patch[];
  deleted?: string[];
  detached?: Record<string, Node>;
  operations?: { action: string | number; objectId: string }[];
  error?: { code: number; message: string };
};
export type ObjectMessage = { operation: { action: string; objectId: string }; serial: string };
export type PathObjectEvent = { object: PathObject; serial: string; message?: ObjectMessage };
export type InstanceSubscriptionEvent = {
  object: Instance;
  serial: string;
  message?: ObjectMessage;
};
export type PathObjectSubscriptionOptions = { depth?: number };
type Listener = (event: PathObjectEvent) => void;
type Patch = { op: "add" | "replace" | "remove"; path: string; value?: unknown };

function removed(channel: Channel) {
  const registry = channel.sockudo.channels;
  return channel.subscriptionCancelled || (registry && registry.find(channel.name) !== channel);
}

// Clone touched dictionaries once. No traversal through prototypes, including for
// legitimate map keys such as "__proto__". A rejected patch leaves root intact.
function applyPatch(root: Node, patch: Patch[]): Node | undefined {
  const copies = new WeakSet<object>();
  function copy(value: object) {
    const clone = Object.assign(Object.create(null), value);
    copies.add(clone);
    return clone;
  }
  const next = copy(root);
  for (const change of patch) {
    if (
      !change ||
      typeof change.path !== "string" ||
      !change.path.startsWith("/") ||
      /~(?![01])/.test(change.path)
    )
      return;
    const keys = change.path
      .slice(1)
      .split("/")
      .map((k) => k.replace(/~1/g, "/").replace(/~0/g, "~"));
    const key = keys.pop();
    let node = next;
    for (const k of keys) {
      const child = node[k];
      if (!child || typeof child !== "object" || Array.isArray(child)) return;
      if (!copies.has(child)) node[k] = copy(child);
      node = node[k];
    }
    if (change.op === "remove") {
      if (!Object.hasOwn(node, key)) return;
      delete node[key];
    } else if ((change.op === "replace" || change.op === "add") && Object.hasOwn(change, "value")) {
      if (change.op === "replace" && !Object.hasOwn(node, key)) return;
      node[key] = change.value;
    } else return;
  }
  if (next.map?.entries && typeof next.map.entries === "object") return next;
}

function changed(a: Node | undefined, b: Node | undefined, depth: number): boolean {
  if (a === b) return false;
  if (!a || !b || a.objectId !== b.objectId) return true;
  if (depth === 0 && a.objectId) return false;
  if (!a.map || !b.map) return JSON.stringify(a) !== JSON.stringify(b);
  const x = a.map.entries,
    y = b.map.entries;
  if (x === y) return false;
  const keys = Object.keys(x);
  return (
    keys.length !== Object.keys(y).length ||
    keys.some((k) => !Object.hasOwn(y, k) || changed(x[k].data, y[k].data, depth - 1))
  );
}

// Readers that fall behind get the most recent snapshot, with bounded memory.
function iterate<T extends { message?: ObjectMessage }>(
  subscribe: (fn: (value: T) => void) => { unsubscribe(): void },
): AsyncIterableIterator<T> {
  let queued: T;
  let wake: (value: IteratorResult<T>) => void;
  let closed = false;
  const subscription = subscribe((value) => {
    if (closed) return;
    closed = value.message?.operation.action === "object.delete";
    if (wake) {
      wake({ value, done: false });
      wake = undefined;
    } else queued = value;
  });
  return {
    [Symbol.asyncIterator]() {
      return this;
    },
    async next() {
      if (queued) {
        const value = queued;
        queued = undefined;
        return { value, done: false };
      }
      if (closed) return { value: undefined, done: true };
      if (wake) throw new Error("Iterator already has a pending next()");
      return new Promise<IteratorResult<T>>((resolve) => {
        wake = resolve;
      });
    },
    async return() {
      subscription.unsubscribe();
      closed = true;
      queued = undefined;
      wake?.({ value: undefined, done: true });
      wake = undefined;
      return { value: undefined, done: true };
    },
  };
}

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

function compact(
  node: Node | undefined,
  asJson: boolean,
  owner?: RealtimeObject,
  ancestors?: Set<string>,
): unknown {
  if (!node) return undefined;
  // A pinned subtree has a different starting point from the wire snapshot.
  // Resolve cut edges by ID and stop only at cycles on this specific path.
  const id = node.objectId;
  if (owner && id) {
    if (ancestors?.has(id)) return undefined;
    if (!node.map && !node.counter) node = owner.find(id) ?? node;
  }
  if (node.map) {
    if (owner && id) (ancestors ??= new Set()).add(id);
    const result = Object.fromEntries(
      Object.entries(node.map.entries).map(([key, entry]) => [
        key,
        compact(entry.data, asJson, owner, ancestors),
      ]),
    );
    if (id) ancestors?.delete(id);
    return result;
  }
  if (node.json != null) return JSON.parse(node.json);
  if (node.bytes != null) return asJson ? node.bytes : decode(node.bytes);
  return node.counter?.data.number ?? node.number ?? node.string ?? node.boolean;
}

function pathString(keys: string[]): string {
  return keys.map((k) => k.replace(/[\\*.]/g, "\\$&")).join(".");
}

function target(keys: string[], parentId?: string) {
  if (parentId) return keys.length ? { parentId, path: pathString(keys) } : { objectId: parentId };
  return keys.length ? { path: pathString(keys) } : { objectId: "root" };
}

/** A synchronous writer. The callback's mutations are sent together on return. */
export class BatchContext {
  constructor(
    private keys: string[],
    private operations: ObjectOperation[],
    private owner?: RealtimeObject,
    private parentId?: string,
  ) {}
  get(key: string) {
    return new BatchContext([...this.keys, key], this.operations, this.owner, this.parentId);
  }
  set(key: string, value: unknown): void {
    const child = this.get(key);
    if (value instanceof LiveMap) {
      this.operations.push({ ...target(child.keys, this.parentId), mapCreate: { semantics: 0 } });
      for (const [k, v] of Object.entries(value.initial)) child.set(k, v);
    } else if (value instanceof LiveCounter) {
      this.operations.push({
        ...target(child.keys, this.parentId),
        counterCreate: { count: value.initialCount },
      });
    } else {
      this.operations.push({
        ...target(this.keys, this.parentId),
        mapSet: {
          key,
          value: value instanceof Instance ? value.reference(this.owner) : leaf(value),
        },
      });
    }
  }
  remove(key: string) {
    this.operations.push({ ...target(this.keys, this.parentId), mapRemove: { key } });
  }
  increment(amount = 1) {
    this.operations.push({ ...target(this.keys, this.parentId), counterInc: { number: amount } });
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
    await fn(new BatchContext(this.segments, operations, this.owner));
    if (operations.length) await this.owner.publish(operations);
  }
  subscribe(listener: Listener, options?: PathObjectSubscriptionOptions) {
    return this.owner.watch(this, this.segments, listener, options?.depth);
  }
  subscribeIterator(options?: PathObjectSubscriptionOptions) {
    return iterate<PathObjectEvent>((fn) => this.subscribe(fn, options));
  }
}

/** A reference pinned to an object ID, even after its map entry is replaced. */
export class Instance {
  readonly id?: string;
  private lifetime?: { deleted: boolean };
  constructor(
    private owner: RealtimeObject,
    private last: Node,
  ) {
    this.id = last.objectId;
    if (this.id) this.lifetime = owner.track(this.id);
  }
  private current() {
    if (this.lifetime?.deleted) throw new Error("LiveObject has been deleted");
    if (this.owner.state === "disconnected") throw new Error("Channel disconnected");
    if (this.id) this.last = this.owner.find(this.id) ?? this.last;
    return this.last;
  }
  reference(owner: RealtimeObject) {
    if (owner !== this.owner || !this.id)
      throw new TypeError("Expected a LiveObject on this channel");
    this.current();
    return { objectId: this.id };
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
    return compact(this.current(), false, this.owner);
  }
  compactJson() {
    return compact(this.current(), true, this.owner);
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
  async batch(fn: (batch: BatchContext) => void | Promise<void>) {
    this.reference(this.owner);
    const ops: ObjectOperation[] = [];
    await fn(new BatchContext([], ops, this.owner, this.id));
    if (ops.length) await this.owner.publish(ops);
  }
  set(key: string, value: unknown) {
    if (!this.current().map) throw new TypeError("Expected a LiveMap");
    return this.batch((b) => b.set(key, value));
  }
  remove(key: string) {
    if (!this.current().map) throw new TypeError("Expected a LiveMap");
    return this.batch((b) => b.remove(key));
  }
  increment(amount = 1) {
    if (!this.current().counter) throw new TypeError("Expected a LiveCounter");
    return this.batch((b) => b.increment(amount));
  }
  decrement(amount = 1) {
    return this.increment(-amount);
  }
  subscribe(listener: (event: InstanceSubscriptionEvent) => void) {
    this.reference(this.owner);
    return this.owner.watchId(this.id, (serial, message) => {
      if (!this.lifetime.deleted) this.current();
      listener({ object: this, serial, message });
    });
  }
  subscribeIterator() {
    return iterate<InstanceSubscriptionEvent>((fn) => this.subscribe(fn));
  }
}

export type ObjectsEvent = "syncing" | "synced" | "disconnected";
type Update = {
  before?: Node;
  detached: Record<string, Node>;
  serial: string;
  messages: ObjectMessage[];
  deleted: Set<string>;
};

/** Channel-scoped snapshot. Paths resolve against the latest sync on every read. */
export class RealtimeObject {
  private root?: Node;
  private detached: Record<string, Node> = {};
  private tracked = new Map<string, { deleted: boolean }>();
  private indexes = new WeakMap<Node, Map<string, Node>>();
  private serial?: bigint;
  private syncing?: Promise<void>;
  private pending = new Map<string, (frame?: Frame, error?: Error) => void>();
  private listeners = new Set<(update: Update) => void>();
  private nextId = 0;
  private lifecycle = {
    syncing: new Set<() => void>(),
    synced: new Set<() => void>(),
    disconnected: new Set<() => void>(),
  };
  private status: ObjectsEvent | "initialized" = "initialized";
  get state() {
    return this.status;
  }
  private transition(state: ObjectsEvent) {
    if (this.status === state) return;
    this.status = state;
    for (const fn of [...this.lifecycle[state]]) fn();
  }
  on(event: ObjectsEvent, callback: () => void) {
    this.lifecycle[event].add(callback);
    return { unsubscribe: () => this.off(event, callback) };
  }
  off(event: ObjectsEvent, callback: () => void) {
    this.lifecycle[event].delete(callback);
  }
  track(id: string) {
    let token = this.tracked.get(id);
    if (!token) this.tracked.set(id, (token = { deleted: false }));
    return token;
  }
  // Build once per requested revision, never for a path-only reader.
  private lookup(id: string, root?: Node): Node | undefined {
    if (!root) return undefined;
    if (root.objectId === id && (root.map || root.counter)) return root;
    let index = this.indexes.get(root);
    if (!index) {
      index = new Map();
      // Breadth-first traversal prefers the least nested expansion. Never
      // replace it with a copy truncated by an ancestor on another path.
      const queue = [root];
      for (const node of queue) {
        if (node.objectId) {
          if (index.has(node.objectId)) continue;
          index.set(node.objectId, node);
        }
        for (const { data } of Object.values(node.map?.entries ?? {})) {
          if (data?.map || data?.counter) queue.push(data);
        }
      }
      this.indexes.set(root, index);
    }
    return index.get(id);
  }
  find(id: string, root = this.root): Node | undefined {
    return this.lookup(id, root) ?? this.detached[id];
  }
  watchId(id: string, listener: (serial: string, message?: ObjectMessage) => void) {
    const callback = ({ before, detached, serial, messages, deleted }: Update) => {
      if (deleted.has(id)) {
        this.listeners.delete(callback);
        listener(serial, { serial, operation: { objectId: id, action: "object.delete" } });
        return;
      }
      const node = this.find(id);
      if (node && changed(this.lookup(id, before) ?? detached[id], node, 1))
        listener(
          serial,
          messages.find((m) => m.operation.objectId === id),
        );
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
    channel.bind("sockudo:object", (frame: Frame) => {
      if (channel.subscribed && !channel.subscriptionCancelled) this.update(frame);
    });
    channel.bind("sockudo:object_sync", (frame: Frame) => {
      const finish = this.pending.get(frame.requestId);
      if (!finish) return;
      if (!frame.error && frame.value?.map && frame.serial != null) this.update(frame);
      finish(frame);
    });
    channel.bind("sockudo:object_ack", (frame: Frame) =>
      this.pending.get(frame.requestId)?.(frame),
    );
    channel.bind("sockudo:subscription_succeeded", () => this.resync());
  }

  disconnect() {
    this.root = this.serial = this.syncing = undefined;
    this.detached = {};
    for (const finish of this.pending.values())
      finish(undefined, new Error("Channel disconnected"));
    this.transition("disconnected");
  }

  private resync() {
    if (this.syncing) return;
    void this.synchronize().catch((error) => this.channel.emit("sockudo:object_error", error));
  }
  private synchronize() {
    if (removed(this.channel)) return Promise.reject(new Error("Channel disconnected"));
    if (this.syncing) return this.syncing;
    const pending = this.request()
      .then((frame) => {
        if (!frame.value?.map || frame.serial == null)
          throw new Error("Invalid object sync response");
        if (this.syncing === pending) this.transition("synced");
      })
      .catch((error) => {
        if (this.syncing === pending) this.status = "initialized";
        throw error;
      })
      .finally(() => {
        if (this.syncing === pending) this.syncing = undefined;
      });
    this.syncing = pending;
    this.transition("syncing");
    return pending;
  }
  private update(frame: Frame) {
    if (frame.serial == null) return;
    const serial = BigInt(frame.serial);
    if (this.serial != null && serial <= this.serial) return;
    const before = this.root;
    const detached = this.detached;
    let value = frame.value;
    if (Array.isArray(frame.patch)) {
      value =
        before && frame.baseSerial != null && BigInt(frame.baseSerial) === this.serial
          ? applyPatch(before, frame.patch)
          : undefined;
      if (!value) {
        this.resync();
        return;
      }
    }
    if (!value?.map) return;
    this.serial = serial;
    this.root = value;
    this.detached = frame.detached ?? (frame.patch ? detached : {});
    const deleted = new Set(frame.deleted);
    // Incremental servers include the full detached dictionary on snapshots.
    // Legacy servers omit it, so absence from the root alone cannot imply deletion.
    if (!frame.patch && frame.detached) {
      for (const id of this.tracked.keys()) {
        if (!this.find(id)) deleted.add(id);
      }
    }
    deleted.delete("root");
    for (const id of deleted) {
      const lifetime = this.tracked.get(id);
      if (lifetime) lifetime.deleted = true;
      this.tracked.delete(id);
    }
    for (const [id, ack] of this.waiting) {
      if (serial >= BigInt(ack.serial)) this.pending.get(id)?.(ack);
    }
    const actions = [
      "map.create",
      "map.set",
      "map.remove",
      "counter.create",
      "counter.inc",
      "object.delete",
      "map.clear",
    ];
    const messages = (frame.operations ?? []).map(({ action, objectId }) => ({
      operation: {
        action: typeof action === "string" ? action : (actions[action] ?? "unknown"),
        objectId,
      },
      serial: serial.toString(),
    }));
    const update = { before, detached, serial: serial.toString(), messages, deleted };
    for (const callback of [...this.listeners]) callback(update);
  }

  resolve(keys: string[], root = this.root) {
    return keys.reduce<Node | undefined>((node, key) => {
      const child = node?.map?.entries[key]?.data;
      return child?.objectId && !child.map && !child.counter
        ? (this.lookup(child.objectId, root) ?? child)
        : child;
    }, root);
  }

  watch(object: PathObject, keys: string[], listener: Listener, depth = Infinity) {
    if (!(depth > 0)) throw new RangeError("Subscription depth must be positive");
    const callback = ({ before, serial, messages }: Update) => {
      const node = this.resolve(keys);
      if (!before || changed(this.resolve(keys, before), node, depth)) {
        const parent = keys.length ? this.resolve(keys.slice(0, -1)) : undefined;
        const message = messages.find(
          (m) =>
            m.operation.action !== "object.delete" &&
            (m.operation.objectId === parent?.objectId || this.lookup(m.operation.objectId, node)),
        );
        listener({ object, serial, message });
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
    if (!this.root || this.syncing || this.state !== "synced") await this.synchronize();
    return new PathObject(this, []);
  }

  publish(operations: ObjectOperation | ObjectOperation[]): Promise<ObjectAck> {
    return this.request(Array.isArray(operations) ? operations : [operations]);
  }

  private request(operations?: ObjectOperation[]): Promise<Frame> {
    const channel = this.channel;
    if (removed(channel)) {
      return Promise.reject(new Error("Channel disconnected"));
    }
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
              operations ? { requestId, operations } : { requestId, delta: true },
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
