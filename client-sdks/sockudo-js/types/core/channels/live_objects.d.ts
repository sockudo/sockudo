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
export type PathObjectEvent = {
    object: PathObject;
    serial: string;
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
    constructor(keys: string[], operations: ObjectOperation[]);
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
    subscribe(listener: Listener): {
        unsubscribe: () => void;
    };
}
export declare class Instance {
    private owner;
    private last;
    readonly id?: string;
    constructor(owner: RealtimeObject, last: Node);
    private current;
    get(key: string): Instance | undefined;
    value(): unknown;
    compact(): unknown;
    compactJson(): unknown;
    size(): number;
    keys(): ArrayIterator<string>;
    entries(): IterableIterator<[string, Instance]>;
    values(): IterableIterator<Instance>;
    private write;
    set(key: string, value: unknown): Promise<void>;
    remove(key: string): Promise<void>;
    increment(amount?: number): Promise<void>;
    decrement(amount?: number): Promise<void>;
    subscribe(listener: (event: {
        object: Instance;
        serial: string;
    }) => void): {
        unsubscribe: () => void;
    };
}
type ObjectsEvent = "syncing" | "synced" | "disconnected";
export declare class RealtimeObject {
    private channel;
    private root?;
    private serial?;
    private syncing?;
    private pending;
    private listeners;
    private nextId;
    private lifecycle;
    on(event: ObjectsEvent, callback: () => void): {
        unsubscribe: () => void;
    };
    off(event: ObjectsEvent, callback: () => void): void;
    find(id: string, root?: Node): Node | undefined;
    watchId(id: string, listener: (serial: string) => void): {
        unsubscribe: () => void;
    };
    private waiting;
    constructor(channel: Channel);
    disconnect(): void;
    private update;
    resolve(keys: string[], root?: Node): Node;
    watch(object: PathObject, keys: string[], listener: Listener): {
        unsubscribe: () => void;
    };
    get(): Promise<PathObject>;
    publish(operations: ObjectOperation | ObjectOperation[]): Promise<ObjectAck>;
    private request;
}
export {};
