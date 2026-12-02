import SockudoClient from "@sockudo/client";
import type Sockudo from "../core/sockudo";
import type { AuthTokenCallback, Options as SockudoOptions } from "../core/options";
import type { ChannelSubscriptionOptions } from "../core/channels/channel";
import type { RecoveryPosition } from "../core/connection/protocol/message-types";
import {
  SockudoChannel,
  SockudoEncryptedPrivateChannel,
  SockudoPresenceChannel,
  SockudoPrivateChannel,
  type SockudoEchoChannelOptions,
} from "./channels";

/** Connection states Laravel Echo exposes. */
export type ConnectionStatus =
  | "connected"
  | "disconnected"
  | "connecting"
  | "reconnecting"
  | "failed";

type SockudoConstructor = new (key: string, options: SockudoOptions) => Sockudo;

export type SubscriptionOptionsResolver =
  | Record<string, ChannelSubscriptionOptions>
  | ((channelName: string) => ChannelSubscriptionOptions | undefined);

/**
 * Options accepted by `new Echo({ broadcaster: SockudoConnector, ... })`.
 *
 * Laravel Echo's own options (`authEndpoint`, `auth`, `userAuthentication`,
 * `csrfToken`, `bearerToken`, `namespace`) keep their Echo meaning. Every other
 * option is passed to the Sockudo client, so any `@sockudo/client` option
 * (`connectionRecovery`, `wireFormat`, `deltaCompression`, `versionedMessages`,
 * `presenceHistory`, `authUrl`, ...) works here.
 */
export interface SockudoEchoOptions extends Omit<SockudoOptions, "auth" | "userAuthentication"> {
  broadcaster?: unknown;
  key: string;
  /** Echo option. Protocol V2 by default; set 1 to keep Pusher-compatible frames. */
  protocolVersion?: number;
  /** An existing Sockudo client to reuse instead of creating one. */
  client?: Sockudo;
  /**
   * The Sockudo class to construct. Defaults to `@sockudo/client`; pass the
   * class from `@sockudo/client/with-encryption` for encrypted channels.
   */
  Sockudo?: SockudoConstructor;
  authEndpoint?: string;
  auth?: { headers?: Record<string, string>; params?: Record<string, string | number | boolean> };
  userAuthentication?: { endpoint?: string; headers?: Record<string, string> };
  csrfToken?: string | null;
  bearerToken?: string | null;
  host?: string | null;
  namespace?: string | false;
  withoutInterceptors?: boolean;
  /** V2 subscription options (rewind, filters, delta, annotations) per channel name. */
  subscriptionOptions?: SubscriptionOptionsResolver;
  /** Most versioned messages `listenForVersions` tracks per channel. Defaults to 1000. */
  maxTrackedMessages?: number;
  [key: string]: unknown;
}

type AnySockudoChannel =
  | SockudoChannel
  | SockudoPrivateChannel
  | SockudoEncryptedPrivateChannel
  | SockudoPresenceChannel;

const ECHO_OPTION_KEYS = [
  "broadcaster",
  "client",
  "Sockudo",
  "authEndpoint",
  "auth",
  "userAuthentication",
  "csrfToken",
  "bearerToken",
  "host",
  "key",
  "namespace",
  "withoutInterceptors",
  "subscriptionOptions",
  "maxTrackedMessages",
  "authUrl",
] as const;

/**
 * A Laravel Echo connector for Sockudo.
 *
 * ```ts
 * import Echo from "laravel-echo";
 * import { SockudoConnector } from "@sockudo/client/echo";
 *
 * window.Echo = new Echo({ broadcaster: SockudoConnector, key: "app-key", wsHost: "..." });
 * ```
 *
 * It speaks Protocol V2 by default, so Echo applications get connection
 * recovery, rewind, tag filters, delta compression, binary wire formats,
 * versioned messages, annotations, and history while channel authorization
 * keeps using Laravel's `/broadcasting/auth` route.
 */
export class SockudoConnector {
  static readonly defaultOptions = {
    auth: { headers: {} as Record<string, string> },
    authEndpoint: "/broadcasting/auth",
    userAuthentication: {
      endpoint: "/broadcasting/user-auth",
      headers: {} as Record<string, string>,
    },
    csrfToken: null as string | null,
    bearerToken: null as string | null,
    host: null as string | null,
    namespace: "App.Events" as string | false,
    protocolVersion: 2,
  };

  options: SockudoEchoOptions & typeof SockudoConnector.defaultOptions;
  sockudo: Sockudo;
  channels: Record<string, AnySockudoChannel> = {};

  constructor(options: SockudoEchoOptions) {
    this.setOptions(options);
    this.connect();
  }

  /** Laravel Echo code that reads `Echo.connector.pusher` keeps working. */
  get pusher(): Sockudo {
    return this.sockudo;
  }

  protected setOptions(options: SockudoEchoOptions): void {
    const defaults = SockudoConnector.defaultOptions;
    this.options = {
      ...defaults,
      ...options,
      auth: { ...defaults.auth, ...options.auth, headers: { ...options.auth?.headers } },
      userAuthentication: {
        ...defaults.userAuthentication,
        ...options.userAuthentication,
        headers: { ...options.userAuthentication?.headers },
      },
    } as SockudoEchoOptions & typeof SockudoConnector.defaultOptions;

    const csrf = this.csrfToken();
    if (csrf) {
      this.options.auth.headers["X-CSRF-TOKEN"] = csrf;
      this.options.userAuthentication.headers["X-CSRF-TOKEN"] = csrf;
    }

    if (this.options.bearerToken) {
      const bearer = "Bearer " + this.options.bearerToken;
      this.options.auth.headers["Authorization"] = bearer;
      this.options.userAuthentication.headers["Authorization"] = bearer;
    }
  }

  protected csrfToken(): string | null {
    const laravel = (globalThis as { Laravel?: { csrfToken?: string } }).Laravel;
    if (laravel?.csrfToken) {
      return laravel.csrfToken;
    }

    if (this.options.csrfToken) {
      return this.options.csrfToken;
    }

    if (typeof document !== "undefined" && typeof document.querySelector === "function") {
      return document.querySelector('meta[name="csrf-token"]')?.getAttribute("content") ?? null;
    }

    return null;
  }

  /** The options passed to the Sockudo client. */
  sockudoOptions(): SockudoOptions {
    const options = this.options;
    const clientOptions: Record<string, unknown> = { ...options };
    for (const key of ECHO_OPTION_KEYS) {
      delete clientOptions[key];
    }

    if (clientOptions.wsHost == null && options.host) {
      clientOptions.wsHost = options.host;
    }

    clientOptions.protocolVersion = options.protocolVersion;

    if (!("channelAuthorization" in options) || options.channelAuthorization == null) {
      clientOptions.channelAuthorization = {
        transport: "ajax",
        endpoint: options.authEndpoint,
        headers: options.auth.headers,
        ...(options.auth.params ? { params: options.auth.params } : {}),
      };
    }

    clientOptions.userAuthentication = {
      transport: "ajax",
      endpoint: options.userAuthentication.endpoint,
      headers: options.userAuthentication.headers,
    };

    // The client's own `authUrl` request carries no headers, so a Laravel route
    // behind the `web` middleware would reject it for a missing CSRF token.
    // Send the capability-token request with Echo's auth headers instead.
    if (typeof options.authUrl === "string" && options.authCallback == null) {
      clientOptions.authCallback = this.capabilityTokenCallback(options.authUrl);
    }

    return clientOptions as SockudoOptions;
  }

  protected capabilityTokenCallback(authUrl: string): AuthTokenCallback {
    return async (request) => {
      const response = await fetch(authUrl, {
        method: "POST",
        credentials: "same-origin",
        headers: {
          "Content-Type": "application/json",
          Accept: "application/json",
          ...this.options.auth.headers,
        },
        body: JSON.stringify({ socket_id: request.socketId, reason: request.reason }),
      });

      if (!response.ok) {
        throw new Error(`Capability token request failed with status ${response.status}`);
      }

      return response.json();
    };
  }

  connect(): void {
    if (this.options.client) {
      this.sockudo = this.options.client;
      // A reused client already negotiated its protocol; event names must follow it.
      this.options.protocolVersion = this.sockudo.protocolVersion ?? this.options.protocolVersion;
      return;
    }

    const SockudoClass = (this.options.Sockudo ?? SockudoClient) as unknown as SockudoConstructor;
    this.sockudo = new SockudoClass(this.options.key, this.sockudoOptions());
  }

  protected channelOptions(): SockudoEchoChannelOptions {
    return {
      namespace: this.options.namespace,
      protocolVersion: this.options.protocolVersion,
      maxTrackedMessages: this.options.maxTrackedMessages,
    };
  }

  protected resolveSubscriptionOptions(
    name: string,
    explicit?: ChannelSubscriptionOptions,
  ): ChannelSubscriptionOptions | undefined {
    if (explicit) {
      return explicit;
    }

    const resolver = this.options.subscriptionOptions;
    if (typeof resolver === "function") {
      return resolver(name);
    }

    return resolver?.[name];
  }

  protected remember<T extends AnySockudoChannel>(
    name: string,
    subscriptionOptions: ChannelSubscriptionOptions | undefined,
    make: (options: ChannelSubscriptionOptions | undefined) => T,
  ): T {
    if (!this.channels[name]) {
      this.channels[name] = make(this.resolveSubscriptionOptions(name, subscriptionOptions));
    }

    return this.channels[name] as T;
  }

  /** Authenticate the connection as the signed-in user (`/broadcasting/user-auth`). */
  signin(): void {
    this.sockudo.signin();
  }

  listen(name: string, event: string, callback: (...args: any[]) => any): AnySockudoChannel {
    return this.channel(name).listen(event, callback);
  }

  /**
   * Get a public channel. Pass V2 subscription options as the second argument,
   * or configure them for every caller with the `subscriptionOptions` option.
   */
  channel(name: string, subscriptionOptions?: ChannelSubscriptionOptions): SockudoChannel {
    return this.remember(
      name,
      subscriptionOptions,
      (options) => new SockudoChannel(this.sockudo, name, this.channelOptions(), options),
    );
  }

  privateChannel(
    name: string,
    subscriptionOptions?: ChannelSubscriptionOptions,
  ): SockudoPrivateChannel {
    const full = "private-" + name;
    return this.remember(
      full,
      subscriptionOptions,
      (options) => new SockudoPrivateChannel(this.sockudo, full, this.channelOptions(), options),
    );
  }

  encryptedPrivateChannel(
    name: string,
    subscriptionOptions?: ChannelSubscriptionOptions,
  ): SockudoEncryptedPrivateChannel {
    const full = "private-encrypted-" + name;
    return this.remember(
      full,
      subscriptionOptions,
      (options) =>
        new SockudoEncryptedPrivateChannel(this.sockudo, full, this.channelOptions(), options),
    );
  }

  presenceChannel(
    name: string,
    subscriptionOptions?: ChannelSubscriptionOptions,
  ): SockudoPresenceChannel {
    const full = "presence-" + name;
    return this.remember(
      full,
      subscriptionOptions,
      (options) => new SockudoPresenceChannel(this.sockudo, full, this.channelOptions(), options),
    );
  }

  leave(name: string): void {
    for (const channel of [
      name,
      "private-" + name,
      "private-encrypted-" + name,
      "presence-" + name,
    ]) {
      this.leaveChannel(channel);
    }
  }

  leaveChannel(name: string): void {
    if (this.channels[name]) {
      this.channels[name].unsubscribe();
      delete this.channels[name];
    }
  }

  socketId(): string | undefined {
    return this.sockudo.connection.socket_id;
  }

  connectionStatus(): ConnectionStatus {
    const state = this.sockudo.connection.state;

    switch (state) {
      case "connected":
      case "connecting":
        return state;
      case "failed":
      case "unavailable":
        return "failed";
      default:
        return "disconnected";
    }
  }

  onConnectionChange(callback: (status: ConnectionStatus) => void): () => void {
    const update = () => callback(this.connectionStatus());
    const events = ["state_change", "connected", "disconnected"];

    for (const event of events) {
      this.sockudo.connection.bind(event, update);
    }

    return () => {
      for (const event of events) {
        this.sockudo.connection.unbind(event, update);
      }
    };
  }

  /**
   * Called when Sockudo resumes channels after a reconnect. The payload lists
   * each recovered channel and whether it came from the hot buffer or durable
   * history. Requires Protocol V2 and `connectionRecovery: true`.
   */
  onResumed(callback: (data: any) => void): () => void {
    return this.bindPlatform("resume_success", callback);
  }

  /** Called when Sockudo cannot prove continuity; the client resubscribes from now. */
  onResumeFailed(callback: (data: any) => void): () => void {
    return this.bindPlatform("resume_failed", callback);
  }

  /** Called when a subscription's `rewind` replay has finished. */
  onRewindComplete(callback: (data: any) => void): () => void {
    return this.bindPlatform("rewind_complete", callback);
  }

  getRecoveryPositions(): Record<string, RecoveryPosition> {
    return this.sockudo.getRecoveryPositions();
  }

  /** Restore positions saved from an earlier page load before channels subscribe. */
  setRecoveryPositions(positions: Record<string, RecoveryPosition>): void {
    this.sockudo.setRecoveryPositions(positions);
  }

  disconnect(): void {
    this.sockudo.disconnect();
  }

  protected bindPlatform(name: string, callback: (data: any) => void): () => void {
    const prefix = this.options.protocolVersion === 2 ? "sockudo:" : "pusher:";
    const event = prefix + name;
    this.sockudo.bind(event, callback);
    return () => {
      this.sockudo.unbind(event, callback);
    };
  }
}
