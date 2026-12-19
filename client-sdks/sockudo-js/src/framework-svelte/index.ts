import type Sockudo from "../core/sockudo";
import { createObjectStore, type LiveObjectSnapshot } from "../framework/live_objects";
export type { LiveObjectSnapshot } from "../framework/live_objects";

export interface LiveObjectStore<T> {
  subscribe(run: (state: LiveObjectSnapshot<T>) => void): () => void;
}

function readable<T>(
  client: Sockudo,
  channelName: string,
  path: string,
  kind?: "map" | "counter",
): LiveObjectStore<T> {
  const { subscribe } = createObjectStore<T>(
    client,
    channelName,
    path,
    kind,
    typeof window !== "undefined",
  );
  return { subscribe };
}

export function liveObject<T = unknown>(client: Sockudo, channelName: string, path = "") {
  return readable<T>(client, channelName, path);
}

export function liveMap<T extends object = Record<string, unknown>>(
  client: Sockudo,
  channelName: string,
  path = "",
) {
  return readable<T>(client, channelName, path, "map");
}

export function liveCounter(client: Sockudo, channelName: string, path: string) {
  return readable<number>(client, channelName, path, "counter");
}
