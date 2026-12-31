type FetchResponse = Awaited<ReturnType<typeof fetch>>;

type ResponseWithIdempotency = FetchResponse & {
  idempotencyKey?: string;
  idempotencyKeys?: string[];
};

export = Sockudo;

declare class Sockudo {
  constructor(opts: Sockudo.Options);

  trigger(
    channel: string | Array<string>,
    event: string,
    data: any,
    params?: Sockudo.TriggerParams,
  ): Promise<ResponseWithIdempotency>;

  trigger(
    channel: string | Array<string>,
    event: string,
    data: any,
  ): Promise<ResponseWithIdempotency>;

  triggerBatch(events: Array<Sockudo.BatchEvent>): Promise<ResponseWithIdempotency>;

  get(opts: Sockudo.GetOptions): Promise<FetchResponse>;
  delete(opts: Sockudo.GetOptions): Promise<FetchResponse>;
  channel(name: string): { object: Sockudo.HttpObject };
  channelHistory(channel: string, params?: Sockudo.HistoryParams): Promise<Sockudo.HistoryPage>;
  getMessage(channel: string, messageSerial: string): Promise<Sockudo.GetMessageResponse>;
  getMessageVersions(
    channel: string,
    messageSerial: string,
    params?: Sockudo.MessageVersionsParams,
  ): Promise<Sockudo.ListMessageVersionsResponse>;
  updateMessage(
    channel: string,
    messageSerial: string,
    body: Record<string, unknown>,
  ): Promise<Sockudo.MutationResponse>;
  deleteMessage(
    channel: string,
    messageSerial: string,
    body?: Record<string, unknown>,
  ): Promise<Sockudo.MutationResponse>;
  appendMessage(
    channel: string,
    messageSerial: string,
    body: { data: string; [key: string]: unknown },
  ): Promise<Sockudo.MutationResponse>;
  publishAnnotation(
    channel: string,
    messageSerial: string,
    body: Sockudo.PublishAnnotationBody,
  ): Promise<Sockudo.PublishAnnotationResponse>;
  deleteAnnotation(
    channel: string,
    messageSerial: string,
    annotationSerial: string,
    params?: { socket_id?: string },
  ): Promise<Sockudo.DeleteAnnotationResponse>;
  listAnnotations(
    channel: string,
    messageSerial: string,
    params?: Sockudo.AnnotationEventsParams,
  ): Promise<Sockudo.AnnotationEventsResponse>;
  channelPresenceHistory(
    channel: string,
    params?: Sockudo.PresenceHistoryParams,
  ): Promise<Sockudo.PresenceHistoryPage>;
  channelPresenceSnapshot(
    channel: string,
    params?: Sockudo.PresenceSnapshotParams,
  ): Promise<Sockudo.PresenceSnapshot>;
  post(opts: Sockudo.PostOptions): Promise<FetchResponse>;

  /**
   * @deprecated Use authorizeChannel
   */
  authenticate(
    socketId: string,
    channel: string,
    data?: Sockudo.PresenceChannelData,
  ): Sockudo.ChannelAuthResponse;

  authorizeChannel(
    socketId: string,
    channel: string,
    data?: Sockudo.PresenceChannelData,
  ): Sockudo.ChannelAuthResponse;

  authenticateUser(socketId: string, userData: Sockudo.UserChannelData): Sockudo.UserAuthResponse;

  sendToUser(userId: string, event: string, data: any): Promise<FetchResponse>;

  terminateUserConnections(userId: string): Promise<FetchResponse>;

  terminateChannelConnections(channel: string): Promise<FetchResponse>;

  getConnectionCount(): Promise<Sockudo.ConnectionCountResponse>;

  forceReconnectUser(userId: string): Promise<FetchResponse>;

  activateDevice(
    device: Sockudo.PushDeviceDetails,
    options?: { rotateDeviceIdentityToken?: boolean },
  ): Promise<Sockudo.PushDeviceRegistrationResponse>;
  createDeviceActivation(
    device: Sockudo.PushDeviceDetails,
  ): Promise<Sockudo.PushDeviceRegistrationResponse>;
  updateDeviceRegistration(
    device: Sockudo.PushDeviceDetails,
    deviceIdentityToken: string,
  ): Promise<Sockudo.PushDeviceRegistrationResponse>;
  listDeviceRegistrations(
    params?: Sockudo.PushCursorParams,
  ): Promise<Sockudo.PushListResponse<Record<string, unknown>>>;
  getDeviceRegistration(
    deviceId: string,
    deviceIdentityToken?: string,
  ): Promise<Record<string, unknown>>;
  deleteDeviceRegistration(deviceId: string, deviceIdentityToken?: string): Promise<FetchResponse>;
  removeDeviceRegistrationsByClient(clientId: string): Promise<Record<string, unknown>>;
  upsertChannelPushSubscription(
    subscription: Sockudo.PushChannelSubscription,
    deviceIdentityToken?: string,
  ): Promise<Sockudo.PushChannelSubscription>;
  listChannelPushSubscriptions(
    params?: Sockudo.PushSubscriptionParams,
    deviceIdentityToken?: string,
  ): Promise<Sockudo.PushListResponse<Sockudo.PushChannelSubscription>>;
  deleteChannelPushSubscriptions(
    params: { channel?: string; deviceId?: string },
    deviceIdentityToken?: string,
  ): Promise<Record<string, unknown>>;
  listChannelPushSubscriptionChannels(
    params?: Sockudo.PushCursorParams,
  ): Promise<Sockudo.PushListResponse<string>>;
  listPushCredentials(
    params?: Sockudo.PushCursorParams,
  ): Promise<Sockudo.PushListResponse<Record<string, unknown>>>;
  putPushCredential(
    provider: "fcm" | "apns" | "webpush" | "hms" | "wns",
    credential: Record<string, unknown>,
  ): Promise<Record<string, unknown>>;
  publishPush(request: Sockudo.PushPublishRequest): Promise<Sockudo.PushPublishAcceptedResponse>;
  publishPushDirect(
    request: Sockudo.PushPublishRequest,
  ): Promise<Sockudo.PushPublishAcceptedResponse>;
  publishPushBatch(
    requests: Sockudo.PushPublishRequest[],
  ): Promise<{ items: Sockudo.PushPublishAcceptedResponse[] }>;
  schedulePush(
    request: Sockudo.PushPublishRequest & { notBeforeMs: number },
  ): Promise<Sockudo.PushPublishAcceptedResponse>;
  getPublishStatus(publishId: string): Promise<Record<string, unknown>>;
  cancelScheduledPush(publishId: string): Promise<FetchResponse>;
  postPushDeliveryStatus(event: Sockudo.PushDeliveryStatusEvent): Promise<Record<string, unknown>>;
  createApnsLiveActivityChannel(
    storagePolicy?: Sockudo.ApnsChannelStoragePolicy,
  ): Promise<Sockudo.ApnsBroadcastChannel>;
  getApnsLiveActivityChannel(channelId: string): Promise<Sockudo.ApnsBroadcastChannel>;
  listApnsLiveActivityChannels(): Promise<Sockudo.ApnsBroadcastChannelList>;
  deleteApnsLiveActivityChannel(channelId: string): Promise<FetchResponse>;

  webhook(request: Sockudo.WebHookRequest): Sockudo.WebHook;
  createSignedQueryString(opts: Sockudo.SignedQueryStringOptions): string;
}

declare namespace Sockudo {
  export type ObjectData =
    | { string: string }
    | { number: number }
    | { boolean: boolean }
    | { bytes: Uint8Array }
    | { json: unknown }
    | { objectId: string };
  export type ObjectCreate =
    | { mapCreate: { semantics?: "lww"; entries?: Record<string, { data: ObjectData }> } }
    | { counterCreate: { count?: number } };
  export type ObjectOperation = { id?: string; objectId?: string; path?: string } & (
    | ObjectCreate
    | { mapSet: { key: string; value: ObjectData } }
    | { mapRemove: { key: string } }
    | { counterInc: { number: number } }
    | { mapClear: Record<string, never> }
    | { objectDelete: Record<string, never> }
    | { mapCreateWithObjectId: { initialValue: string; nonce: string } }
    | { counterCreateWithObjectId: { initialValue: string; nonce: string } }
  );
  export type FullObject =
    | ObjectData
    | {
        objectId: string;
        map: { semantics: "lww" | "unknown"; entries: Record<string, { data: FullObject }> };
      }
    | { objectId: string; counter: { data: { number: number } } };
  export interface ObjectGetParams {
    objectId?: string;
    path?: string;
    compact?: boolean;
  }
  export interface ObjectPublishResult {
    messageId: string;
    channel: string;
    objectIds: string[];
  }
  export interface HttpObject {
    get(params: ObjectGetParams & { compact: false }): Promise<FullObject>;
    get(params?: ObjectGetParams): Promise<unknown>;
    publish(operation: ObjectOperation | ObjectOperation[]): Promise<ObjectPublishResult>;
    generateObjectId(
      create: ObjectCreate,
    ): Promise<{ objectId: string; initialValue: string; nonce: string }>;
  }

  export function forCluster(cluster: string, opts: BaseOptions): Sockudo;
  export function forURL(connectionString: string, opts?: Partial<Options>): Sockudo;

  export interface BaseOptions {
    appId: string | number;
    key: string;
    secret: string;
    port?: string | number;
    useTLS?: boolean;
    encrypted?: boolean;
    timeout?: number;
    dispatcher?: unknown;
    encryptionMasterKeyBase64?: string;
    autoIdempotencyKey?: boolean;
    maxRetries?: number;
  }
  interface ClusterOptions extends BaseOptions {
    cluster: string;
  }
  interface HostOptions extends BaseOptions {
    host: string;
    port?: string | number;
  }

  export type Options = ClusterOptions | HostOptions;

  export interface TriggerParams {
    socket_id?: string;
    info?: string;
    idempotency_key?: string | true;
    message_id?: string;
  }

  export interface BatchEvent {
    channel: string;
    name: string;
    data: any;
    socket_id?: string;
    info?: string;
    idempotency_key?: string | true;
    message_id?: string;
  }

  type ReservedParams =
    | "auth_key"
    | "auth_timestamp"
    | "auth_version"
    | "auth_signature"
    | "body_md5";

  // I can't help but feel that this is a bit of a hack, but it seems to be the
  // best way of defining a type which allows any key except some known set.
  // Relies on the observation that if a reserved key is provided, it must fit
  // the RHS of the intersection, and have type `never`.
  //
  // https://stackoverflow.com/a/58594586
  export type Params = { [key: string]: any } & {
    [K in ReservedParams]?: never;
  };

  export interface RequestOptions {
    path: string;
    params?: Params;
    headers?: Record<string, string>;
  }
  export type GetOptions = RequestOptions;

  export interface PushCursorParams extends Params {
    limit?: number;
    cursor?: string;
  }
  export interface PushSubscriptionParams extends PushCursorParams {
    channel?: string;
    deviceId?: string;
  }
  export interface PushListResponse<T> {
    items: T[];
    next_cursor?: string | null;
    has_more: boolean;
  }
  export type PushProviderKind = "fcm" | "apns" | "webPush" | "hms" | "wns";
  export type PushRecipient =
    | { transportType: "gcm"; registrationToken: string }
    | { transportType: "apns"; deviceToken: string }
    | { transportType: "apnsLiveActivity"; activityToken: string }
    | {
        transportType: "apnsLiveActivityBroadcast";
        channelId: string;
        storagePolicy?: ApnsChannelStoragePolicy;
      }
    | { transportType: "web"; endpoint: string; p256dh: string; auth: string }
    | { transportType: "hms"; registrationToken: string }
    | { transportType: "wns"; channelUri: string };
  export interface PushDeviceDetails {
    appId?: string;
    id: string;
    clientId?: string;
    formFactor: string;
    platform: string;
    metadata?: Record<string, unknown>;
    deviceSecret?: string;
    timezone: string;
    locale: string;
    lastActiveAtMs?: number;
    push: {
      recipient: PushRecipient;
      state?: string;
      failureCount?: number;
      errorReason?: string;
    };
  }
  export interface PushDeviceRegistrationResponse {
    change: string;
    tokenHash: string;
    device: Record<string, unknown>;
    deviceIdentityToken?: string;
  }
  export interface PushChannelSubscription {
    appId?: string;
    channel: string;
    deviceId: string;
    clientId?: string;
    provider: PushProviderKind;
    tokenHash: string;
    credentialVersion: number;
  }
  export interface PushPayload {
    templateId?: string;
    templateData?: Record<string, unknown>;
    title?: string;
    body?: string;
    icon?: string;
    sound?: string;
    collapseKey?: string;
    subtitle?: string;
    /** HTTPS image URL. */
    image?: string;
    /** Absolute badge count (>= 0). */
    badge?: number;
    threadId?: string;
    category?: string;
    /** Android notification channel. */
    channelId?: string;
    /** Replaces a showing notification with the same tag; defaults to `collapseKey`. */
    tag?: string;
    /** URL opened when the notification is tapped. */
    url?: string;
    priority?: PushPriority;
    /** Background/silent update. */
    contentAvailable?: boolean;
    mutableContent?: boolean;
    interruptionLevel?: PushInterruptionLevel;
  }

  export type PushPriority = "high" | "normal";
  export type PushInterruptionLevel = "passive" | "active" | "time-sensitive" | "critical";
  export type ApnsChannelStoragePolicy = "noStorage" | "mostRecent";
  export type ApnsLiveActivityEvent = "start" | "update" | "end";
  export type ApnsLiveActivityPriority = "lowPower" | "conservePower" | "immediate";
  export interface ApnsLiveActivityPayload {
    event: ApnsLiveActivityEvent;
    timestamp: number;
    contentState: Record<string, unknown>;
    attributesType?: string;
    attributes?: Record<string, unknown>;
    alert?: Record<string, unknown>;
    staleDate?: number;
    dismissalDate?: number;
    relevanceScore?: number;
    inputPushToken?: boolean;
    inputPushChannel?: string;
    priority?: ApnsLiveActivityPriority;
  }
  export interface ApnsBroadcastChannel {
    channelId: string;
    storagePolicy: ApnsChannelStoragePolicy;
  }
  export interface ApnsBroadcastChannelList {
    channels: string[];
  }
  export type PushPublishTarget =
    | { type: "device"; deviceId: string }
    | { type: "client"; clientId: string }
    | { type: "channel"; channel: string }
    | { type: "registeredTopic"; topic: string }
    | { type: "userTopic"; topic: string }
    | { type: "recipient"; recipient: PushRecipient }
    | { type: "providerTopic"; provider: PushProviderKind; topic: string }
    | {
        type: "providerCondition";
        provider: PushProviderKind;
        condition: string;
      };
  export interface PushPublishRequest {
    publishId?: string;
    recipients: PushPublishTarget[];
    payload: PushPayload;
    providerOverrides?: Array<{
      provider: PushProviderKind;
      payload: Record<string, unknown>;
    }>;
    liveActivity?: ApnsLiveActivityPayload;
    sync?: false;
    notBeforeMs?: number;
    expiresAtMs?: number;
  }
  export interface PushPublishAcceptedResponse {
    publish_id?: string;
    publishId?: string;
    status: string;
    expectedRecipients: number;
    fanoutRegime: string;
    renderedPayloads?: Array<Record<string, unknown>>;
  }
  export interface PushDeliveryStatusEvent {
    appId?: string;
    publishId: string;
    eventId: string;
    occurredAtMs: number;
    result: Record<string, unknown>;
  }

  export interface HistoryParams extends Params {
    limit?: number;
    direction?: string;
    cursor?: string;
    start_serial?: number;
    end_serial?: number;
    start_time_ms?: number;
    end_time_ms?: number;
  }
  export interface HistoryItem {
    stream_id?: string | null;
    serial?: number | null;
    published_at_ms?: number | null;
    message_id?: string | null;
    event_name?: string | null;
    operation_kind?: string | null;
    payload_size_bytes?: number | null;
    message?: { [key: string]: unknown } | null;
  }
  export interface HistoryBounds {
    start_serial?: number | null;
    end_serial?: number | null;
    start_time_ms?: number | null;
    end_time_ms?: number | null;
  }
  export interface HistoryContinuity {
    stream_id?: string | null;
    oldest_available_serial?: number | null;
    newest_available_serial?: number | null;
    oldest_available_published_at_ms?: number | null;
    newest_available_published_at_ms?: number | null;
    retained_messages: number;
    retained_bytes: number;
    complete: boolean;
    truncated_by_retention: boolean;
  }
  export interface ConnectionCountResponse {
    connections: number;
  }
  export interface HistoryPage {
    items: Array<HistoryItem>;
    direction: string;
    limit: number;
    has_more: boolean;
    next_cursor?: string | null;
    bounds: HistoryBounds;
    continuity: HistoryContinuity;
    stream_state?: { [key: string]: unknown };
  }
  export interface MessageVersionsParams extends Params {
    limit?: number;
    direction?: string;
    cursor?: string;
  }

  export interface PublishAnnotationBody {
    type: string;
    name?: string;
    clientId?: string;
    socketId?: string;
    count?: number;
    data?: any;
    encoding?: string;
  }

  export interface PublishAnnotationResponse {
    annotationSerial: string;
  }

  export interface DeleteAnnotationResponse {
    annotationSerial: string;
    deletedAnnotationSerial: string;
  }

  export interface AnnotationEventsParams extends Params {
    type?: string;
    from_serial?: string;
    limit?: number;
    socket_id?: string;
  }

  export interface AnnotationEvent {
    action: "annotation.create" | "annotation.delete";
    id?: string | null;
    serial: string;
    messageSerial: string;
    type: string;
    name?: string | null;
    clientId?: string | null;
    count?: number | null;
    data?: any;
    encoding?: string | null;
    timestamp?: number | null;
  }

  export interface AnnotationEventsResponse {
    channel: string;
    messageSerial: string;
    limit: number;
    hasMore: boolean;
    nextCursor?: string | null;
    items: Array<AnnotationEvent>;
  }

  export type HistoryDirection = "newest_first" | "oldest_first";

  export interface PresenceHistoryParams extends HistoryParams {
    direction?: HistoryDirection;
  }

  export type PresenceHistoryEventKind = "member_added" | "member_removed";
  export type PresenceHistoryEventCause =
    | "join"
    | "disconnect"
    | "orphan_cleanup"
    | "timeout"
    | "forced_disconnect";

  export interface PresenceHistoryEventPayload {
    stream_id: string;
    serial: number;
    published_at_ms: number;
    event: PresenceHistoryEventKind;
    cause: PresenceHistoryEventCause;
    user_id: string;
    connection_id?: string | null;
    user_info?: { [key: string]: any } | null;
    dead_node_id?: string | null;
  }

  export interface PresenceHistoryItem {
    stream_id: string;
    serial: number;
    published_at_ms: number;
    event: PresenceHistoryEventKind;
    cause: PresenceHistoryEventCause;
    user_id: string;
    connection_id?: string | null;
    dead_node_id?: string | null;
    payload_size_bytes: number;
    presence_event: PresenceHistoryEventPayload;
  }

  export interface PresenceHistoryBounds {
    start_serial?: number | null;
    end_serial?: number | null;
    start_time_ms?: number | null;
    end_time_ms?: number | null;
  }

  export interface PresenceHistoryContinuity {
    stream_id?: string | null;
    oldest_available_serial?: number | null;
    newest_available_serial?: number | null;
    oldest_available_published_at_ms?: number | null;
    newest_available_published_at_ms?: number | null;
    retained_events: number;
    retained_bytes: number;
    complete: boolean;
    truncated_by_retention: boolean;
  }

  export interface PresenceHistoryPage {
    items: Array<PresenceHistoryItem>;
    direction: HistoryDirection;
    limit: number;
    has_more: boolean;
    next_cursor?: string | null;
    bounds: PresenceHistoryBounds;
    continuity: PresenceHistoryContinuity;
  }

  export interface PresenceSnapshotParams extends Params {
    at_time_ms?: number;
    /** Ably-compatible alias for at_time_ms */
    at?: number;
    at_serial?: number;
  }

  export interface PresenceSnapshotMember {
    user_id: string;
    last_event: PresenceHistoryEventKind;
    last_event_serial: number;
    last_event_at_ms: number;
  }

  export interface PresenceSnapshot {
    channel: string;
    members: Array<PresenceSnapshotMember>;
    member_count: number;
    events_replayed: number;
    snapshot_serial?: number | null;
    snapshot_time_ms?: number | null;
    continuity: PresenceHistoryContinuity;
  }

  export interface MessageVersionInfo {
    serial: string;
    timestamp_ms: number;
    client_id?: string | null;
    description?: string | null;
    metadata?: { [key: string]: unknown } | null;
  }
  export interface VersionedRealtimeMessage {
    event?: string;
    channel?: string;
    data?: any;
    name?: string;
    serial?: number;
    action: "create" | "update" | "delete" | "append" | "summary";
    message_serial: string;
    history_serial?: number | null;
    delivery_serial?: number | null;
    version?: MessageVersionInfo | null;
    extras?: { [key: string]: unknown };
  }
  export interface GetMessageResponse {
    channel: string;
    item: VersionedRealtimeMessage;
  }
  export interface ListMessageVersionsResponse {
    channel: string;
    direction: string;
    limit: number;
    has_more: boolean;
    next_cursor?: string | null;
    items: Array<VersionedRealtimeMessage>;
  }
  export interface MutationResponse {
    channel: string;
    message_serial: string;
    action: "create" | "update" | "delete" | "append" | "summary";
    accepted: boolean;
    version_serial?: string | null;
    history_serial?: number | string | null;
    delivery_serial?: number | string | null;
    status: string;
  }
  export interface PostOptions extends RequestOptions {
    body: string;
  }
  export interface SignedQueryStringOptions {
    method: string;
    path: string;
    body?: string;
    params?: Params;
  }

  /**
   * @deprecated Use ChannelAuthResponse
   */
  export interface AuthResponse {
    auth: string;
    channel_data?: string;
    shared_secret?: string;
  }

  export interface ChannelAuthResponse {
    auth: string;
    channel_data?: string;
    shared_secret?: string;
  }

  export interface UserAuthResponse {
    auth: string;
    user_data: string;
  }

  export interface PresenceChannelData {
    user_id: string;
    user_info?: {
      [key: string]: any;
    };
  }

  export interface UserChannelData {
    id: string;
    [key: string]: any;
  }

  export interface WebHookRequest {
    headers: object;
    rawBody: string;
  }

  interface Event {
    name: string;
    channel?: string;
    event?: string;
    data?: unknown;
    socket_id?: string;
    user_id?: string;
    [key: string]: unknown;
  }

  interface WebHookData {
    time_ms: number;
    events: Array<Event>;
  }

  export interface Token {
    key: string;
    secret: string;
  }

  export class WebHook {
    constructor(token: Token, request: WebHookRequest);

    isValid(extraTokens?: Token | Array<Token>): boolean;
    isContentTypeValid(): boolean;
    isBodyValid(): boolean;
    getData(): WebHookData;
    getEvents(): Array<Event>;
    getTime(): Date;
  }

  export class RequestError extends Error {
    constructor(message: string, url: string, error: Error, status?: number, body?: string);
    url: string;
    error: Error;
    status?: number;
    body?: string;
  }

  export class WebHookError extends Error {
    constructor(message: string, contentType: string, body: string, signature: string);
    contentType: string;
    body: string;
    signature: string;
  }

  export type Response = FetchResponse;
}
