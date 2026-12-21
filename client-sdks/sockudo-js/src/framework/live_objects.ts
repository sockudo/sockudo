import type Sockudo from "../core/sockudo";
import type { PathObject } from "../core/channels/live_objects";
import { releaseChannel, subscribeToChannel } from "./shared";

export interface LiveObjectOptions {
  client?: Sockudo;
  enabled?: boolean;
}

export interface LiveObjectSnapshot<T> {
  value: T | undefined;
  object: PathObject | undefined;
  error: Error | null;
}

type Kind = "map" | "counter";
const empty = Object.freeze({ value: undefined, object: undefined, error: null });

/** A lazy store with stable snapshots for React and synchronous initial delivery for Svelte. */
export function createObjectStore<T>(
  client: Sockudo,
  channelName: string,
  path: string,
  kind?: Kind,
  enabled = true,
) {
  let snapshot: LiveObjectSnapshot<T> = empty;
  const listeners = new Set<(state: LiveObjectSnapshot<T>) => void>();
  let stop: (() => void) | undefined;

  function update(next: LiveObjectSnapshot<T>) {
    snapshot = next;
    for (const listener of listeners) listener(next);
  }

  function start() {
    if (client.protocolVersion !== 2 || channelName.startsWith("private-encrypted-")) {
      throw new Error("LiveObjects requires an unencrypted Protocol V2 channel");
    }
    const channel = subscribeToChannel(client, channelName);
    const objects = channel.object;
    let generation = 0;
    let watch: { unsubscribe(): void } | undefined;

    function clear() {
      generation++;
      watch?.unsubscribe();
      watch = undefined;
    }
    function fail(reason: unknown) {
      clear();
      const error =
        reason instanceof Error
          ? reason
          : new Error("Channel subscription failed", { cause: reason });
      update({ ...empty, error });
    }
    function disconnect() {
      clear();
      update(empty);
    }
    function sync() {
      clear();
      // Discard a pending initial sync if the channel disconnects or the view goes away.
      const current = generation;
      void objects.get().then(
        (root) => {
          if (current !== generation) return;
          const object = path ? root.at(path) : root;
          const read = () => {
            const actual = object.kind();
            if (kind && actual && actual !== kind) {
              update({
                ...empty,
                error: new TypeError(`Expected a live ${kind} at ${path || "root"}`),
              });
              return;
            }
            update({ object, value: object.compact() as T | undefined, error: null });
          };
          watch = object.subscribe(read);
          read();
        },
        (error) => {
          if (current === generation) fail(error);
        },
      );
    }

    const disconnected = objects.on("disconnected", disconnect);
    channel.bind("sockudo:subscription_succeeded", sync);
    channel.bind("sockudo:subscription_error", fail);
    if (channel.subscribed) sync();
    return () => {
      clear();
      disconnected.unsubscribe();
      channel.unbind("sockudo:subscription_succeeded", sync);
      channel.unbind("sockudo:subscription_error", fail);
      releaseChannel(client, channel);
    };
  }

  return {
    getSnapshot: () => snapshot,
    getServerSnapshot: (): LiveObjectSnapshot<T> => empty,
    subscribe(listener: (state: LiveObjectSnapshot<T>) => void) {
      if (!listeners.size && enabled) {
        try {
          stop = start();
        } catch (error) {
          snapshot = {
            ...empty,
            error:
              error instanceof Error
                ? error
                : new Error("LiveObjects subscription failed", { cause: error }),
          };
        }
      }
      listeners.add(listener);
      listener(snapshot);
      return () => {
        if (!listeners.delete(listener) || listeners.size) return;
        stop?.();
        stop = undefined;
        snapshot = empty;
      };
    },
  };
}
