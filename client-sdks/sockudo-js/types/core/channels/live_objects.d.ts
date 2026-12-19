import type Channel from "./channel.js";
export type ObjectOperation = Record<string, unknown>;
export type ObjectAck = {
    requestId: string;
    objectIds?: string[];
    serials?: string[];
};
type Node = {
    objectId?: string;
    map?: {
        entries: Record<string, {
            data: Node;
        }>;
    };
    counter?: {
        data: {
            number: number;
        };
    };
    number?: number;
    boolean?: boolean;
    string?: string;
    bytes?: string;
    json?: string;
};
export type ObjectMessage = {
    operation: {
        action: string;
        objectId: string;
    };
    serial: string;
};
export type PathObjectEvent = {
    object: PathObject;
    serial: string;
    message?: ObjectMessage;
};
export type InstanceSubscriptionEvent = {
    object: Instance;
    serial: string;
    message?: ObjectMessage;
};
export type PathObjectSubscriptionOptions = {
    depth?: number;
};
type Listener = (event: PathObjectEvent) => void;
export declare class LiveCounter {
    readonly initialCount: number;
    private constructor();
    static create(initialCount?: number): LiveCounter;
}
export declare class LiveMap {
    readonly initial: Record<string, unknown>;
    private constructor();
    static create(initial?: Record<string, unknown>): LiveMap;
}
export declare class BatchContext {
    private keys;
    private operations;
    private owner?;
    private parentId?;
    constructor(keys: string[], operations: ObjectOperation[], owner?: RealtimeObject, parentId?: string);
    get(key: string): BatchContext;
    set(key: string, value: unknown): void;
    remove(key: string): void;
    increment(amount?: number): void;
    decrement(amount?: number): void;
}
export declare class PathObject {
    private owner;
    private segments;
    constructor(owner: RealtimeObject, segments: string[]);
    path(): string;
    get(key: string): PathObject;
    at(path: string): PathObject;
    private node;
    kind(): "map" | "counter" | "value" | undefined;
    value(): unknown;
    compact(): unknown;
    compactJson(): unknown;
    size(): number;
    keys(): ArrayIterator<string>;
    entries(): IterableIterator<[string, PathObject]>;
    values(): IterableIterator<PathObject>;
    instance(): Instance | undefined;
    set(key: string, value: unknown): Promise<void>;
    remove(key: string): Promise<void>;
    increment(amount?: number): Promise<void>;
    decrement(amount?: number): Promise<void>;
    batch(fn: (batch: BatchContext) => void | Promise<void>): Promise<void>;
    subscribe(listener: Listener, options?: PathObjectSubscriptionOptions): {
        unsubscribe: () => void;
    };
    subscribeIterator(options?: PathObjectSubscriptionOptions): AsyncIterableIterator<PathObjectEvent>;
}
export declare class Instance {
    private owner;
    private last;
    readonly id?: string;
    private lifetime?;
    constructor(owner: RealtimeObject, last: Node);
    private current;
    reference(owner: RealtimeObject): {
        objectId: string;
    };
    get(key: string): Instance | undefined;
    value(): unknown;
    compact(): unknown;
    compactJson(): unknown;
    size(): number;
    keys(): ArrayIterator<string>;
    entries(): IterableIterator<[string, Instance]>;
    values(): IterableIterator<Instance>;
    batch(fn: (batch: BatchContext) => void | Promise<void>): Promise<void>;
    set(key: string, value: unknown): Promise<void>;
    remove(key: string): Promise<void>;
    increment(amount?: number): Promise<void>;
    decrement(amount?: number): Promise<void>;
    subscribe(listener: (event: InstanceSubscriptionEvent) => void): {
        unsubscribe: () => void;
    };
    subscribeIterator(): AsyncIterableIterator<InstanceSubscriptionEvent>;
}
export type ObjectsEvent = "syncing" | "synced" | "disconnected";
export declare class RealtimeObject {
    private channel;
    private root?;
    private detached;
    private tracked;
    private indexes;
    private serial?;
    private syncing?;
    private pending;
    private listeners;
    private nextId;
    private lifecycle;
    private status;
    get state(): ObjectsEvent | "initialized";
    private transition;
    on(event: ObjectsEvent, callback: () => void): {
        unsubscribe: () => void;
    };
    off(event: ObjectsEvent, callback: () => void): void;
    track(id: string): {
        deleted: boolean;
    };
    private lookup;
    find(id: string, root?: Node): Node | undefined;
    watchId(id: string, listener: (serial: string, message?: ObjectMessage) => void): {
        unsubscribe: () => void;
    };
    private waiting;
    constructor(channel: Channel);
    disconnect(): void;
    private resync;
    private synchronize;
    private update;
    resolve(keys: string[], root?: Node): Node;
    watch(object: PathObject, keys: string[], listener: Listener, depth?: number): {
        unsubscribe: () => void;
    };
    get(): Promise<PathObject>;
    publish(operations: ObjectOperation | ObjectOperation[]): Promise<ObjectAck>;
    private request;
}
export {};
