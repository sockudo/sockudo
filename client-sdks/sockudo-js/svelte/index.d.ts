import type Sockudo from "../types/core/sockudo";
import { type LiveObjectSnapshot } from "../types/framework/live_objects";
export type { LiveObjectSnapshot } from "../types/framework/live_objects";
export interface LiveObjectStore<T> {
  subscribe(run: (state: LiveObjectSnapshot<T>) => void): () => void;
}
export declare function liveObject<T = unknown>(
  client: Sockudo,
  channelName: string,
  path?: string,
): LiveObjectStore<T>;
export declare function liveMap<T extends object = Record<string, unknown>>(
  client: Sockudo,
  channelName: string,
  path?: string,
): LiveObjectStore<T>;
export declare function liveCounter(
  client: Sockudo,
  channelName: string,
  path: string,
): LiveObjectStore<number>;
