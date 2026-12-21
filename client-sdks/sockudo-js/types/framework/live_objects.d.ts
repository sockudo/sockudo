import type Sockudo from "../core/sockudo";
import type { PathObject } from "../core/channels/live_objects";
export interface LiveObjectOptions {
  client?: Sockudo;
  enabled?: boolean;
}
export interface LiveObjectSnapshot<T> {
  value: T | undefined;
  object: PathObject | undefined;
  error: Error | null;
}
