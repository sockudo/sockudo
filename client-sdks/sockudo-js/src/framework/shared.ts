import type Sockudo from "../core/sockudo";
import type Channel from "../core/channels/channel";
import type { ChannelDeltaSettings } from "../core/channels/channel";
import type PresenceChannel from "../core/channels/presence_channel";
import type Members from "../core/channels/members";
import type { FilterNode } from "../core/channels/filter";
import { eventPrefixFor, protocolVersion } from "../core/protocol_prefix";

export interface ChannelHookOptions {
  client?: Sockudo;
  enabled?: boolean;
  filter?: FilterNode;
  delta?: ChannelDeltaSettings;
  events?: string[];
  expression?: string | { language: "jmespath"; source: string };
  onEvent?: (eventName: string, data: any) => void;
  onSubscriptionSucceeded?: (data: any) => void;
  onSubscriptionError?: (error: any) => void;
  onMemberAdded?: (member: any) => void;
  onMemberRemoved?: (member: any) => void;
}

export interface ChannelStateSnapshot<TChannel extends Channel = Channel> {
  channel: TChannel | null;
  subscribed: boolean;
  subscriptionPending: boolean;
  subscriptionCount: number | null;
  members: any[] | null;
  membersCount: number | null;
  me: any;
  lastEventName: string | null;
  lastEventData: any;
}

interface BoundChannelCallbacks<TChannel extends Channel> {
  onStateChange: (snapshot: ChannelStateSnapshot<TChannel>) => void;
  onEvent?: (eventName: string, data: any) => void;
  onSubscriptionSucceeded?: (data: any) => void;
  onSubscriptionError?: (error: any) => void;
  onMemberAdded?: (member: any) => void;
  onMemberRemoved?: (member: any) => void;
}

export function isPresenceChannel(channel: Channel | null): channel is PresenceChannel {
  return Boolean(channel && "members" in channel);
}

function snapshotMembers(members: Members): any[] {
  const snapshot: any[] = [];
  members.each((member: any) => {
    snapshot.push(member);
  });
  return snapshot;
}

export function emptyChannelSnapshot<
  TChannel extends Channel = Channel,
>(): ChannelStateSnapshot<TChannel> {
  return {
    channel: null,
    subscribed: false,
    subscriptionPending: false,
    subscriptionCount: null,
    members: null,
    membersCount: null,
    me: null,
    lastEventName: null,
    lastEventData: undefined,
  };
}

export function createChannelSnapshot<TChannel extends Channel = Channel>(
  channel: TChannel,
  lastEventName: string | null = null,
  lastEventData: any = undefined,
): ChannelStateSnapshot<TChannel> {
  if (isPresenceChannel(channel)) {
    return {
      channel,
      subscribed: channel.subscribed,
      subscriptionPending: channel.subscriptionPending,
      subscriptionCount: channel.subscriptionCount,
      members: snapshotMembers(channel.members),
      membersCount: channel.members.count,
      me: channel.members.me,
      lastEventName,
      lastEventData,
    };
  }

  return {
    channel,
    subscribed: channel.subscribed,
    subscriptionPending: channel.subscriptionPending,
    subscriptionCount: channel.subscriptionCount,
    members: null,
    membersCount: null,
    me: null,
    lastEventName,
    lastEventData,
  };
}

export function subscribeToChannel<TChannel extends Channel = Channel>(
  client: Sockudo,
  channelName: string,
  options: ChannelHookOptions = {},
): TChannel {
  const subscribeOptions =
    options.filter || options.delta || options.events || options.expression
      ? {
          filter: options.filter,
          delta: options.delta,
          events: options.events,
          expression: options.expression,
        }
      : undefined;

  return client.subscribe(channelName, subscribeOptions) as TChannel;
}

/**
 * The platform event name for the channel's client. Read the version from the
 * client, not from module state: this module is bundled separately into the
 * React and Vue entrypoints, whose copy of the prefix state never changes.
 */
function platformEvent(channel: Channel, name: string): string {
  const version = (channel.sockudo as { protocolVersion?: number } | undefined)?.protocolVersion;
  return eventPrefixFor(version ?? protocolVersion()) + name;
}

export function bindChannelState<TChannel extends Channel = Channel>(
  channel: TChannel,
  callbacks: BoundChannelCallbacks<TChannel>,
): () => void {
  const succeededEvent = platformEvent(channel, "subscription_succeeded");
  const errorEvent = platformEvent(channel, "subscription_error");
  const memberAddedEvent = platformEvent(channel, "member_added");
  const memberRemovedEvent = platformEvent(channel, "member_removed");
  const globalHandler = (eventName: string, data: any) => {
    callbacks.onEvent?.(eventName, data);
    callbacks.onStateChange(createChannelSnapshot(channel, eventName, data));
  };
  const subscriptionSucceededHandler = (data: any) => {
    callbacks.onSubscriptionSucceeded?.(data);
  };
  const subscriptionErrorHandler = (error: any) => {
    callbacks.onSubscriptionError?.(error);
  };
  const memberAddedHandler = (member: any) => {
    callbacks.onMemberAdded?.(member);
  };
  const memberRemovedHandler = (member: any) => {
    callbacks.onMemberRemoved?.(member);
  };

  channel.bind_global(globalHandler);
  channel.bind(succeededEvent, subscriptionSucceededHandler);
  channel.bind(errorEvent, subscriptionErrorHandler);

  if (isPresenceChannel(channel)) {
    channel.bind(memberAddedEvent, memberAddedHandler);
    channel.bind(memberRemovedEvent, memberRemovedHandler);
  }

  callbacks.onStateChange(createChannelSnapshot(channel));

  return () => {
    channel.unbind_global(globalHandler);
    channel.unbind(succeededEvent, subscriptionSucceededHandler);
    channel.unbind(errorEvent, subscriptionErrorHandler);

    if (isPresenceChannel(channel)) {
      channel.unbind(memberAddedEvent, memberAddedHandler);
      channel.unbind(memberRemovedEvent, memberRemovedHandler);
    }
  };
}
