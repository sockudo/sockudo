import type Sockudo from "../types/core/sockudo";
import type Channel from "../types/core/channels/channel";
import type PresenceChannel from "../types/core/channels/presence_channel";
import type Metadata from "../types/core/channels/metadata";
import type { Options } from "../types/core/options";
import type { ChannelSubscriptionOptions } from "../types/core/channels/channel";
import type {
  RecoveryPosition,
  SockudoEvent,
} from "../types/core/connection/protocol/message-types";
import type {
  MutableMessageState,
  MutableMessageVersionInfo,
} from "../types/core/versioned_messages";

export type ConnectionStatus =
  | "connected"
  | "disconnected"
  | "connecting"
  | "reconnecting"
  | "failed";

type Listener = (...args: any[]) => any;
type SockudoConstructor = new (key: string, options: Options) => Sockudo;

export type SubscriptionOptionsResolver =
  | Record<string, ChannelSubscriptionOptions>
  | ((channelName: string) => ChannelSubscriptionOptions | undefined);

export interface SockudoEchoOptions extends Omit<Options, "auth" | "userAuthentication"> {
  broadcaster?: unknown;
  key: string;
  protocolVersion?: number;
  client?: Sockudo;
  Sockudo?: SockudoConstructor;
  authEndpoint?: string;
  auth?: { headers?: Record<string, string>; params?: Record<string, string | number | boolean> };
  userAuthentication?: { endpoint?: string; headers?: Record<string, string> };
  csrfToken?: string | null;
  bearerToken?: string | null;
  host?: string | null;
  namespace?: string | false;
  withoutInterceptors?: boolean;
  subscriptionOptions?: SubscriptionOptionsResolver;
  maxTrackedMessages?: number;
  [key: string]: unknown;
}

export interface SockudoEchoChannelOptions {
  namespace: string | false;
  protocolVersion: number;
  maxTrackedMessages?: number;
}

export declare class EventFormatter {
  constructor(namespace: string | boolean | undefined);
  format(event: string): string;
  setNamespace(value: string | boolean): void;
}

export declare class SockudoChannel {
  sockudo: Sockudo;
  readonly pusher: Sockudo;
  name: string;
  options: SockudoEchoChannelOptions;
  eventFormatter: EventFormatter;
  subscription: Channel;
  subscriptionOptions: ChannelSubscriptionOptions | undefined;
  notificationCreatedEvent: string;
  constructor(
    sockudo: Sockudo,
    name: string,
    options: SockudoEchoChannelOptions,
    subscriptionOptions?: ChannelSubscriptionOptions,
  );
  subscribe(): void;
  unsubscribe(): void;
  listen(event: string, callback: (data: any, metadata: Metadata) => void): this;
  listenToAll(callback: (event: string, data: any, metadata?: Metadata) => void): this;
  stopListening(event: string, callback?: Listener): this;
  stopListeningToAll(callback?: Listener): this;
  listenForWhisper(event: string, callback: Listener): this;
  stopListeningForWhisper(event: string, callback?: Listener): this;
  notification(callback: Listener): this;
  stopListeningForNotification(callback: Listener): this;
  subscribed(callback: Listener): this;
  error(callback: Listener): this;
  subscriptionCount(callback: (count: number) => void): this;
  on(event: string, callback: Listener): this;
  listenForVersions(
    callback: (state: MutableMessageState, info: MutableMessageVersionInfo) => void,
    onError?: (error: Error, event: SockudoEvent) => void,
  ): this;
  stopListeningForVersions(callback?: Listener): this;
  listenForAnnotations(callback: (annotation: any) => void): this;
  stopListeningForAnnotations(callback?: Listener): this;
  listenForSummaries(callback: (summary: any) => void): this;
  stopListeningForSummaries(callback?: Listener): this;
  history(params?: Record<string, unknown>): Promise<any>;
  getMessage(messageSerial: string): Promise<any>;
  getMessageVersions(messageSerial: string, params?: Record<string, unknown>): Promise<any>;
  publishAnnotation(messageSerial: string, annotation: Record<string, unknown>): Promise<any>;
  deleteAnnotation(
    messageSerial: string,
    annotationSerial: string,
    socketId?: string,
  ): Promise<any>;
  listAnnotations(messageSerial: string, params?: Record<string, unknown>): Promise<any>;
  recoveryPosition(): RecoveryPosition | null;
}

export declare class SockudoPrivateChannel extends SockudoChannel {
  whisper(eventName: string, data: Record<any, any>): this;
}

export declare class SockudoEncryptedPrivateChannel extends SockudoChannel {
  whisper(eventName: string, data: Record<any, any>): this;
}

export declare class SockudoPresenceChannel extends SockudoPrivateChannel {
  subscription: PresenceChannel;
  here(callback: (members: any[]) => void): this;
  joining(callback: (info: any) => void): this;
  leaving(callback: (info: any) => void): this;
  presenceHistory(params?: Record<string, unknown>): Promise<any>;
  presenceSnapshot(params?: Record<string, unknown>): Promise<any>;
}

export declare class SockudoConnector {
  static readonly defaultOptions: {
    auth: { headers: Record<string, string> };
    authEndpoint: string;
    userAuthentication: { endpoint: string; headers: Record<string, string> };
    csrfToken: string | null;
    bearerToken: string | null;
    host: string | null;
    namespace: string | false;
    protocolVersion: number;
  };
  options: SockudoEchoOptions & typeof SockudoConnector.defaultOptions;
  sockudo: Sockudo;
  readonly pusher: Sockudo;
  channels: Record<string, SockudoChannel>;
  constructor(options: SockudoEchoOptions);
  sockudoOptions(): Options;
  connect(): void;
  signin(): void;
  listen(name: string, event: string, callback: Listener): SockudoChannel;
  channel(name: string, subscriptionOptions?: ChannelSubscriptionOptions): SockudoChannel;
  privateChannel(
    name: string,
    subscriptionOptions?: ChannelSubscriptionOptions,
  ): SockudoPrivateChannel;
  encryptedPrivateChannel(
    name: string,
    subscriptionOptions?: ChannelSubscriptionOptions,
  ): SockudoEncryptedPrivateChannel;
  presenceChannel(
    name: string,
    subscriptionOptions?: ChannelSubscriptionOptions,
  ): SockudoPresenceChannel;
  leave(name: string): void;
  leaveChannel(name: string): void;
  socketId(): string | undefined;
  connectionStatus(): ConnectionStatus;
  onConnectionChange(callback: (status: ConnectionStatus) => void): () => void;
  onResumed(callback: (data: any) => void): () => void;
  onResumeFailed(callback: (data: any) => void): () => void;
  onRewindComplete(callback: (data: any) => void): () => void;
  getRecoveryPositions(): Record<string, RecoveryPosition>;
  setRecoveryPositions(positions: Record<string, RecoveryPosition>): void;
  disconnect(): void;
}
