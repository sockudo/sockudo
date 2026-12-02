import { getMutableMessageInfo, reduceMutableMessageEvent } from "@sockudo/client";
import type { MutableMessageState, MutableMessageVersionInfo } from "../core/versioned_messages";
import type Sockudo from "../core/sockudo";
import type Channel from "../core/channels/channel";
import type {
  AnnotationEvent,
  AnnotationEventsParams,
  AnnotationEventsResponse,
  ChannelHistoryPage,
  ChannelHistoryParams,
  ChannelSubscriptionOptions,
  DeleteAnnotationResponse,
  GetMessageResponse,
  ListMessageVersionsResponse,
  MessageVersionsParams,
  PublishAnnotationRequest,
  PublishAnnotationResponse,
} from "../core/channels/channel";
import type PresenceChannel from "../core/channels/presence_channel";
import type Metadata from "../core/channels/metadata";
import type { RecoveryPosition, SockudoEvent } from "../core/connection/protocol/message-types";
import type {
  PresenceHistoryPage,
  PresenceHistoryParams,
  PresenceSnapshot,
  PresenceSnapshotParams,
} from "../core/channels/presence_channel";

/** Options a channel needs from the connector. */
export interface SockudoEchoChannelOptions {
  namespace: string | false;
  protocolVersion: number;
  /** Most mutable messages tracked per channel by `listenForVersions`. */
  maxTrackedMessages?: number;
}

type Listener = (...args: any[]) => any;

const NOTIFICATION_CREATED_EVENT =
  ".Illuminate\\Notifications\\Events\\BroadcastNotificationCreated";

const DEFAULT_MAX_TRACKED_MESSAGES = 1000;

/**
 * Formats Laravel event names the same way Laravel Echo does: a leading `.` or
 * `\` opts out of the namespace, otherwise the namespace is prepended and dots
 * become backslashes.
 */
export class EventFormatter {
  constructor(private namespace: string | boolean | undefined) {}

  format(event: string): string {
    if ([".", "\\"].includes(event.charAt(0))) {
      return event.substring(1);
    } else if (this.namespace) {
      event = this.namespace + "." + event;
    }

    return event.replace(/\./g, "\\");
  }

  setNamespace(value: string | boolean): void {
    this.namespace = value;
  }
}

function platformPrefixes(protocolVersion: number): { event: string; internal: string } {
  return protocolVersion === 2
    ? { event: "sockudo:", internal: "sockudo_internal:" }
    : { event: "pusher:", internal: "pusher_internal:" };
}

/**
 * A Laravel Echo channel backed by a Sockudo subscription.
 *
 * It implements Echo's channel contract (`listen`, `stopListening`,
 * `subscribed`, `error`, `notification`, whispers) and adds Protocol V2
 * features: envelope metadata on every listener, versioned-message
 * projections, annotations, history, and recovery positions.
 */
export class SockudoChannel {
  /** The Sockudo client. Named `sockudo`; `pusher` is kept as an alias for Echo code. */
  sockudo: Sockudo;
  name: string;
  options: SockudoEchoChannelOptions;
  eventFormatter: EventFormatter;
  subscription: Channel;
  subscriptionOptions: ChannelSubscriptionOptions | undefined;
  notificationCreatedEvent: string = NOTIFICATION_CREATED_EVENT;

  protected readonly prefixes: { event: string; internal: string };
  private readonly globalListeners = new Map<Listener, Listener>();
  private readonly versionListeners = new Map<Listener, Listener>();

  constructor(
    sockudo: Sockudo,
    name: string,
    options: SockudoEchoChannelOptions,
    subscriptionOptions?: ChannelSubscriptionOptions,
  ) {
    this.sockudo = sockudo;
    this.name = name;
    this.options = options;
    this.subscriptionOptions = subscriptionOptions;
    this.prefixes = platformPrefixes(options.protocolVersion);
    this.eventFormatter = new EventFormatter(options.namespace);

    this.subscribe();
  }

  get pusher(): Sockudo {
    return this.sockudo;
  }

  /** Subscribe to the Sockudo channel with this channel's V2 subscription options. */
  subscribe(): void {
    this.subscription = this.sockudo.subscribe(this.name, this.subscriptionOptions);
  }

  /** Unsubscribe from the Sockudo channel. */
  unsubscribe(): void {
    this.sockudo.unsubscribe(this.name);
  }

  /**
   * Listen for an event. On Protocol V2 the callback's second argument carries
   * `message_id`, `stream_id`, `serial`, `extras`, and `tags`.
   */
  listen(event: string, callback: (data: any, metadata: Metadata) => void): this {
    this.on(this.eventFormatter.format(event), callback);
    return this;
  }

  /** Listen for every application event, with V2 metadata as the third argument. */
  listenToAll(callback: (event: string, data: any, metadata?: Metadata) => void): this {
    const wrapper = (event: string, data: any, metadata?: Metadata) => {
      if (this.isPlatformOrInternal(event)) {
        return;
      }

      const namespace = String(this.options.namespace ?? "").replace(/\./g, "\\");
      const formattedEvent =
        namespace && event.startsWith(namespace)
          ? event.substring(namespace.length + 1)
          : "." + event;

      callback(formattedEvent, data, metadata);
    };

    this.globalListeners.set(callback, wrapper);
    this.subscription.bind_global(wrapper);
    return this;
  }

  /** Stop listening for an event, or for one callback of it. */
  stopListening(event: string, callback?: Listener): this {
    this.subscription.unbind(this.eventFormatter.format(event), callback);
    return this;
  }

  /** Stop a `listenToAll` callback, or all of them. */
  stopListeningToAll(callback?: Listener): this {
    if (callback) {
      const wrapper = this.globalListeners.get(callback);
      if (wrapper) {
        this.subscription.unbind_global(wrapper);
        this.globalListeners.delete(callback);
      }
    } else {
      for (const wrapper of this.globalListeners.values()) {
        this.subscription.unbind_global(wrapper);
      }
      this.globalListeners.clear();
    }

    return this;
  }

  listenForWhisper(event: string, callback: Listener): this {
    return this.listen(".client-" + event, callback);
  }

  stopListeningForWhisper(event: string, callback?: Listener): this {
    return this.stopListening(".client-" + event, callback);
  }

  notification(callback: Listener): this {
    return this.listen(this.notificationCreatedEvent, callback);
  }

  stopListeningForNotification(callback: Listener): this {
    return this.stopListening(this.notificationCreatedEvent, callback);
  }

  /** Called on every successful (re)subscription. */
  subscribed(callback: Listener): this {
    this.on(this.prefixes.event + "subscription_succeeded", () => {
      callback();
    });
    return this;
  }

  /** Called when the subscription fails, for example on a 403 from `/broadcasting/auth`. */
  error(callback: Listener): this {
    this.on(this.prefixes.event + "subscription_error", (status: Record<string, any>) => {
      callback(status);
    });
    return this;
  }

  /** Called when the server reports the channel's subscription count. */
  subscriptionCount(callback: (count: number) => void): this {
    this.on(this.prefixes.event + "subscription_count", (data: { subscription_count?: number }) => {
      if (typeof data?.subscription_count === "number") {
        callback(data.subscription_count);
      }
    });
    return this;
  }

  /** Bind a raw Sockudo event name (no namespace formatting). */
  on(event: string, callback: Listener): this {
    this.subscription.bind(event, callback);
    return this;
  }

  /**
   * Receive the latest state of each versioned message on this channel.
   *
   * Every `message.create`, `message.update`, `message.delete`, and
   * `message.append` delivery is folded into the message's current state with
   * `reduceMutableMessageEvent`. At most `maxTrackedMessages` messages are kept;
   * the least recently changed one is dropped first. Requires Protocol V2.
   */
  listenForVersions(
    callback: (state: MutableMessageState, info: MutableMessageVersionInfo) => void,
    onError?: (error: Error, event: SockudoEvent) => void,
  ): this {
    const states = new Map<string, MutableMessageState>();
    const limit = Math.max(1, this.options.maxTrackedMessages ?? DEFAULT_MAX_TRACKED_MESSAGES);

    const wrapper = (eventName: string, data: any, metadata?: Metadata) => {
      if (!metadata?.extras || this.isPlatformOrInternal(eventName)) {
        return;
      }

      const event: SockudoEvent = {
        event: eventName,
        channel: this.name,
        data,
        extras: metadata.extras,
        serial: metadata.serial,
        stream_id: metadata.stream_id,
        message_id: metadata.message_id,
      };
      const info = getMutableMessageInfo(event);
      if (!info) {
        return;
      }

      let next: MutableMessageState;
      try {
        next = reduceMutableMessageEvent(states.get(info.messageSerial) ?? null, event);
      } catch (error) {
        onError?.(error as Error, event);
        return;
      }

      states.delete(info.messageSerial);
      states.set(info.messageSerial, next);
      if (states.size > limit) {
        const oldest = states.keys().next().value;
        if (oldest !== undefined) {
          states.delete(oldest);
        }
      }

      callback(next, info);
    };

    this.versionListeners.set(callback, wrapper);
    this.subscription.bind_global(wrapper);
    return this;
  }

  /** Stop a `listenForVersions` callback, or all of them. */
  stopListeningForVersions(callback?: Listener): this {
    if (callback) {
      const wrapper = this.versionListeners.get(callback);
      if (wrapper) {
        this.subscription.unbind_global(wrapper);
        this.versionListeners.delete(callback);
      }
    } else {
      for (const wrapper of this.versionListeners.values()) {
        this.subscription.unbind_global(wrapper);
      }
      this.versionListeners.clear();
    }
    return this;
  }

  /**
   * Receive raw `annotation.create` and `annotation.delete` events. The channel
   * must be subscribed with `annotationSubscribe: true`.
   */
  listenForAnnotations(callback: (annotation: AnnotationEvent) => void): this {
    this.on("annotation.create", callback);
    this.on("annotation.delete", callback);
    return this;
  }

  stopListeningForAnnotations(callback?: Listener): this {
    this.subscription.unbind("annotation.create", callback);
    this.subscription.unbind("annotation.delete", callback);
    return this;
  }

  /** Receive `message.summary` annotation rollups. */
  listenForSummaries(callback: (summary: any) => void): this {
    return this.on("message.summary", callback);
  }

  stopListeningForSummaries(callback?: Listener): this {
    this.subscription.unbind("message.summary", callback);
    return this;
  }

  /** Read durable channel history through the `versionedMessages.endpoint` proxy. */
  history(params?: ChannelHistoryParams): Promise<ChannelHistoryPage> {
    return this.subscription.channelHistory(params);
  }

  getMessage(messageSerial: string): Promise<GetMessageResponse> {
    return this.subscription.getMessage(messageSerial);
  }

  getMessageVersions(
    messageSerial: string,
    params?: MessageVersionsParams,
  ): Promise<ListMessageVersionsResponse> {
    return this.subscription.getMessageVersions(messageSerial, params);
  }

  publishAnnotation(
    messageSerial: string,
    annotation: PublishAnnotationRequest,
  ): Promise<PublishAnnotationResponse> {
    return this.subscription.publishAnnotation(messageSerial, annotation);
  }

  deleteAnnotation(
    messageSerial: string,
    annotationSerial: string,
    socketId?: string,
  ): Promise<DeleteAnnotationResponse> {
    return this.subscription.deleteAnnotation(messageSerial, annotationSerial, socketId);
  }

  listAnnotations(
    messageSerial: string,
    params?: AnnotationEventsParams,
  ): Promise<AnnotationEventsResponse> {
    return this.subscription.listAnnotations(messageSerial, params);
  }

  /** The last position Sockudo confirmed for this channel, used for connection recovery. */
  recoveryPosition(): RecoveryPosition | null {
    return this.sockudo.getRecoveryPosition(this.name);
  }

  protected isPlatformOrInternal(event: string): boolean {
    return (
      event.startsWith(this.prefixes.event) ||
      event.startsWith(this.prefixes.internal) ||
      event.startsWith("pusher:") ||
      event.startsWith("pusher_internal:")
    );
  }
}

/** A private channel. Authorized through Laravel's `/broadcasting/auth`. */
export class SockudoPrivateChannel extends SockudoChannel {
  /** Send a client event to other subscribers. */
  whisper(eventName: string, data: Record<any, any>): this {
    this.subscription.trigger(`client-${eventName}`, data);
    return this;
  }
}

/**
 * An end-to-end encrypted private channel. The Sockudo client must support
 * encryption: pass `Sockudo` from `@sockudo/client/with-encryption`.
 */
export class SockudoEncryptedPrivateChannel extends SockudoChannel {
  whisper(eventName: string, data: Record<any, any>): this {
    this.subscription.trigger(`client-${eventName}`, data);
    return this;
  }
}

/** A presence channel with Echo's `here`, `joining`, and `leaving` callbacks. */
export class SockudoPresenceChannel extends SockudoPrivateChannel {
  declare subscription: PresenceChannel;

  /** Called with the member list (each member's `user_info`) after every subscription. */
  here(callback: (members: any[]) => void): this {
    this.on(this.prefixes.event + "subscription_succeeded", (members: any) => {
      const hash = members?.members ?? {};
      callback(Object.keys(hash).map((id) => hash[id]));
    });
    return this;
  }

  joining(callback: (info: any) => void): this {
    this.on(this.prefixes.event + "member_added", (member: any) => {
      callback(member.info);
    });
    return this;
  }

  leaving(callback: (info: any) => void): this {
    this.on(this.prefixes.event + "member_removed", (member: any) => {
      callback(member.info);
    });
    return this;
  }

  /** Durable presence transitions, through the `presenceHistory.endpoint` proxy. */
  presenceHistory(params?: PresenceHistoryParams): Promise<PresenceHistoryPage> {
    return this.subscription.history(params);
  }

  /** Membership reconstructed at a point in time, through the `presenceHistory.endpoint` proxy. */
  presenceSnapshot(params?: PresenceSnapshotParams): Promise<PresenceSnapshot> {
    return this.subscription.snapshot(params);
  }
}
