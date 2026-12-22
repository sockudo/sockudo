import { vi } from "vitest";
import EventsDispatcher from "../src/core/events/dispatcher";

export interface Deferred<T> {
  promise: Promise<T>;
  resolve: (value: T | PromiseLike<T>) => void;
  reject: (reason?: unknown) => void;
}

export function createDeferred<T>(): Deferred<T> {
  let resolve!: Deferred<T>["resolve"];
  let reject!: Deferred<T>["reject"];
  const promise = new Promise<T>((res, rej) => {
    resolve = res;
    reject = rej;
  });
  return { promise, resolve, reject };
}

export async function flushMicrotasks(turns = 2): Promise<void> {
  for (let i = 0; i < turns; i += 1) {
    await Promise.resolve();
  }
}

export function retryCount(timeline: {
  info: { mock: { calls: Array<Array<{ action?: string }>> } };
}): number {
  return timeline.info.mock.calls.filter(([entry]) => entry?.action === "retry").length;
}

export function fakeConnection(id = "1.1") {
  const connection = new EventsDispatcher() as EventsDispatcher & {
    id: string;
    activityTimeout: number;
    handlesActivityChecks: () => boolean;
    close: () => void;
  };
  connection.id = id;
  connection.activityTimeout = 120_000;
  connection.handlesActivityChecks = () => true;
  connection.close = vi.fn();
  return connection;
}
