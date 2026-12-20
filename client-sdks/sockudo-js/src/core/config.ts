import { AppendMode, Options, PresenceHistoryOptions, VersionedMessagesOptions } from "./options";
import Defaults from "./defaults";
import {
  ChannelAuthorizationHandler,
  UserAuthenticationHandler,
  ChannelAuthorizationOptions,
} from "./auth/options";
import UserAuthenticator from "./auth/user_authenticator";
import ChannelAuthorizer from "./auth/channel_authorizer";
import { ChannelAuthorizerProxy } from "./auth/deprecated_channel_authorizer";
import Runtime from "runtime";
import * as nacl from "tweetnacl";

export type AuthTransport = "fetch" | "ajax";
export type Transport = "ws" | "wss";

export interface Config {
  // these are all 'required' config parameters, it's not necessary for the user
  // to set them, but they have configured defaults.
  activityTimeout: number;
  enableStats: boolean;
  httpHost: string;
  httpPath: string;
  httpPort: number;
  httpsPort: number;
  pongTimeout: number;
  statsHost: string;
  unavailableTimeout: number;
  maxReconnectAttempts: number | null;
  maxReconnectGapInSeconds: number;
  reconnectJitter: number;
  retryJitterMs: number;
  useTLS: boolean;
  wsHost: string;
  wsPath: string;
  wsPort: number;
  wssPort: number;
  wireFormat?: "json" | "messagepack" | "msgpack" | "protobuf" | "proto";
  appendMode?: AppendMode;
  userAuthenticator: UserAuthenticationHandler;
  channelAuthorizer: ChannelAuthorizationHandler;
  authToken?: string;

  // these are all optional parameters or overrrides. The customer can set these
  // but it's not strictly necessary
  echoMessages?: boolean;
  forceTLS?: boolean;
  cluster?: string;
  disabledTransports?: Transport[];
  enabledTransports?: Transport[];
  ignoreNullOrigin?: boolean;
  nacl?: nacl;
  timelineParams?: any;
  presenceHistory?: PresenceHistoryOptions;
  versionedMessages?: VersionedMessagesOptions;
}

// getConfig mainly sets the defaults for the options that are not provided
export function getConfig(opts: Options, sockudo): Config {
  let config: Config = {
    activityTimeout: opts.activityTimeout || Defaults.activityTimeout,
    cluster: opts.cluster,
    httpPath: opts.httpPath || Defaults.httpPath,
    httpPort: opts.httpPort || Defaults.httpPort,
    httpsPort: opts.httpsPort || Defaults.httpsPort,
    pongTimeout: opts.pongTimeout || Defaults.pongTimeout,
    statsHost: opts.statsHost || Defaults.stats_host,
    unavailableTimeout: resolveUnavailableTimeout(opts.unavailableTimeout),
    maxReconnectAttempts:
      opts.maxReconnectAttempts === undefined
        ? Defaults.maxReconnectAttempts
        : opts.maxReconnectAttempts,
    maxReconnectGapInSeconds: opts.maxReconnectGapInSeconds ?? Defaults.maxReconnectGapInSeconds,
    reconnectJitter: clampJitter(opts.reconnectJitter ?? Defaults.reconnectJitter),
    retryJitterMs: clampRetryJitterMs(opts.retryJitterMs ?? Defaults.retryJitterMs),
    wsPath: opts.wsPath || Defaults.wsPath,
    wsPort: opts.wsPort || Defaults.wsPort,
    wssPort: opts.wssPort || Defaults.wssPort,

    enableStats: getEnableStatsConfig(opts),
    httpHost: getHttpHost(opts),
    useTLS: shouldUseTLS(opts),
    wsHost: getWebsocketHost(opts),

    userAuthenticator: buildUserAuthenticator(opts),
    channelAuthorizer: buildChannelAuthorizer(opts, sockudo),
    authToken: opts.token,
  };

  if ("echoMessages" in opts) config.echoMessages = opts.echoMessages;
  if ("disabledTransports" in opts) config.disabledTransports = opts.disabledTransports;
  if ("enabledTransports" in opts) config.enabledTransports = opts.enabledTransports;
  if ("ignoreNullOrigin" in opts) config.ignoreNullOrigin = opts.ignoreNullOrigin;
  if ("timelineParams" in opts) config.timelineParams = opts.timelineParams;
  if ("wireFormat" in opts) config.wireFormat = opts.wireFormat;
  if ("appendMode" in opts) config.appendMode = opts.appendMode;
  if ("nacl" in opts) {
    config.nacl = opts.nacl;
  }
  if ("presenceHistory" in opts) {
    config.presenceHistory = opts.presenceHistory;
  }
  if ("versionedMessages" in opts) {
    config.versionedMessages = opts.versionedMessages;
  }

  return config;
}

function resolveUnavailableTimeout(timeout: unknown): number {
  if (timeout === undefined) {
    return Defaults.unavailableTimeout;
  }
  if (typeof timeout !== "number" || !Number.isFinite(timeout) || timeout <= 0) {
    throw new RangeError("unavailableTimeout must be a positive finite number");
  }
  return timeout;
}

function clampJitter(jitter: number): number {
  if (!Number.isFinite(jitter) || jitter <= 0) {
    return 0;
  }
  return Math.min(jitter, 1);
}

function clampRetryJitterMs(jitterMs: number): number {
  if (!Number.isFinite(jitterMs) || jitterMs <= 0) {
    return 0;
  }
  return Math.round(jitterMs);
}

function getHttpHost(opts: Options): string {
  if (opts.httpHost) {
    return opts.httpHost;
  }
  if (opts.cluster) {
    return `sockjs-${opts.cluster}.sockudo.io`;
  }
  return Defaults.httpHost;
}

function getWebsocketHost(opts: Options): string {
  if (opts.wsHost) {
    return opts.wsHost;
  }
  if (opts.cluster) {
    return getWebsocketHostFromCluster(opts.cluster);
  }
  return Defaults.wsHost;
}

function getWebsocketHostFromCluster(cluster: string): string {
  return `ws-${cluster}.sockudo.io`;
}

function shouldUseTLS(opts: Options): boolean {
  if (Runtime.getProtocol() === "https:") {
    return true;
  } else if (opts.forceTLS === false) {
    return false;
  }
  return true;
}

// if enableStats is set take the value
// if disableStats is set take the inverse
// otherwise default to false
function getEnableStatsConfig(opts: Options): boolean {
  if ("enableStats" in opts) {
    return opts.enableStats;
  }
  if ("disableStats" in opts) {
    return !opts.disableStats;
  }
  return false;
}

function buildUserAuthenticator(opts: Options): UserAuthenticationHandler {
  const userAuthentication = {
    ...Defaults.userAuthentication,
    ...opts.userAuthentication,
  };
  if ("customHandler" in userAuthentication && userAuthentication["customHandler"] != null) {
    return userAuthentication["customHandler"];
  }

  return UserAuthenticator(userAuthentication);
}

function buildChannelAuth(opts: Options, sockudo): ChannelAuthorizationOptions {
  let channelAuthorization: ChannelAuthorizationOptions;
  if ("channelAuthorization" in opts) {
    channelAuthorization = {
      ...Defaults.channelAuthorization,
      ...opts.channelAuthorization,
    };
  } else {
    channelAuthorization = {
      transport: opts.authTransport || Defaults.authTransport,
      endpoint: opts.authEndpoint || Defaults.authEndpoint,
    };
    if ("auth" in opts) {
      if ("params" in opts.auth) channelAuthorization.params = opts.auth.params;
      if ("headers" in opts.auth) channelAuthorization.headers = opts.auth.headers;
    }
    if ("authorizer" in opts)
      channelAuthorization.customHandler = ChannelAuthorizerProxy(
        sockudo,
        channelAuthorization,
        opts.authorizer,
      );
  }
  return channelAuthorization;
}

function buildChannelAuthorizer(opts: Options, sockudo): ChannelAuthorizationHandler {
  const channelAuthorization = buildChannelAuth(opts, sockudo);
  if ("customHandler" in channelAuthorization && channelAuthorization["customHandler"] != null) {
    return channelAuthorization["customHandler"];
  }

  return ChannelAuthorizer(channelAuthorization);
}
