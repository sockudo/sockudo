# @sockudo/client

Sockudo JavaScript client SDK with modern runtime targets:
- Web
- Node.js
- Web Worker
- React hooks
- Vue composables
- Svelte readable stores for LiveObjects
- React Native
- NativeScript

## Install

For apps, install the published package:

```bash
npm install @sockudo/client
# or: bun add @sockudo/client
# or: pnpm add @sockudo/client
```

For contributors working inside this repository, build the SDK from its package directory:

```bash
cd client-sdks/sockudo-js
bun install
bun run build:all
```

## Runtime Imports

Use the entrypoint that matches your runtime:

```ts
// Browser / default
import Sockudo from "@sockudo/client";

// Filter helper entrypoint
import { Filter } from "@sockudo/client/filter";

// With encryption
import SockudoEncrypted from "@sockudo/client/with-encryption";

// Worker
import WorkerSockudo from "@sockudo/client/worker";

// Worker with encryption
import WorkerEncrypted from "@sockudo/client/worker/with-encryption";

// React hooks
import { SockudoProvider, useChannel } from "@sockudo/client/react";

// Vue composables
import { createSockudoPlugin, useChannel as useSockudoChannel } from "@sockudo/client/vue";

// Laravel Echo connector (Protocol V2)
import { SockudoConnector } from "@sockudo/client/echo";

// React Native
import ReactNativeSockudo from "@sockudo/client/react-native";

// NativeScript
import NativeScriptSockudo from "@sockudo/client/nativescript";
```

The package also exposes runtime-aware fields in `package.json` (`main`, `browser`, `react-native`, `nativescript`, `exports`) so bundlers can resolve correctly.

## Quick Start

```ts
import Sockudo from "@sockudo/client";

const sockudo = new Sockudo("app-key", {
  wsHost: "your-sockudo-host",
  wsPort: 6001,
  wssPort: 6001,
  forceTLS: true,
  enabledTransports: ["ws", "wss"],
});

const channel = sockudo.subscribe("public-updates");
channel.bind("message", (payload: unknown) => {
  console.log(payload);
});
```

The default client mode is Protocol V1 compatibility (`protocol=7`). Opt into Protocol V2 explicitly when you want Sockudo-native event prefixes and V2-only features.

```ts
const sockudoV2 = new Sockudo("app-key", {
  wsHost: "your-sockudo-host",
  wsPort: 6001,
  forceTLS: true,
  protocolVersion: 2,
});
```

Protocol V2 heartbeat behavior:

- the server uses native WebSocket ping/pong frames for automatic liveness
- browser-style runtimes that do not expose native ping APIs may still use lightweight `sockudo:ping` / `sockudo:pong` fallback messages for client-side activity checks
- fallback heartbeat messages are not part of V2 broadcast continuity and do not carry `message_id`, `serial`, or `stream_id`

Protocol V2 also supports `wireFormat: "messagepack"` and
`wireFormat: "protobuf"`. Both preserve `Uint8Array` message data as native
binary values. The MessagePack representation is the additive tagged variant
`["binary", <bin>]`; existing wire variants remain unchanged.

### Capability-token authentication

Protocol V2 can authenticate the WebSocket with a scoped capability token.
Use `authCallback` (or `authUrl`) when the client must refresh credentials:

```ts
const client = new Sockudo("app-key", {
  cluster: "local",
  protocolVersion: 2,
  token: initialToken,
  authCallback: async ({ socketId, reason, signal }) => {
    return fetchCapabilityToken({ socketId, reason, signal });
  },
});
```

The optional static `token` is used for the first connection. Provider-backed
tokens are fetched again before reconnects and refreshed in place with
`sockudo:auth` at 80% of a JWT's `iat`–`exp` lifetime. `authUrl` receives a
JSON `POST` containing `{ socket_id, reason }` and must return either a token
string as JSON or an object containing `token` and optional expiry fields.
The auth request also contains an optional `signal`; pass it to your provider's
fetch or other abortable operation. In-flight `authUrl` fetches are aborted
when the attempt is invalidated.

Code `40142` refreshes only when a provider is configured; static tokens are
never resent in a refresh loop. Code `40160` emits `TokenRevokedError` and is
not retried in place. Token auth with Protocol V1 is rejected during client
construction.

## Reconnection

Unexpected disconnects emit the distinct `reconnecting` state and retry with a
bounded quadratic delay: 0s, 1s, 4s, 9s, up to 120s. Protocol retry and
TLS-upgrade close codes reconnect immediately. The default retry limit is six;
set `maxReconnectAttempts: null` for unlimited retries.

Because that delay is the same for every client, clients dropped by a single
event retry in lockstep. Set `reconnectJitter` to randomize each delay by that
fraction and spread the retries out: `0.5` picks uniformly from 50–100% of
the delay, `1` from 0–100%. It defaults to `0`, which keeps the delays exact.

Protocol retry closes, such as `4200` when a server node shuts down, reconnect
immediately, so a node's whole population returns at once. Set
`retryJitterMs` to wait a random 0 to `retryJitterMs` milliseconds before
those retries. It defaults to `0`. TLS-upgrade retries stay immediate.

Each connection attempt is bounded by one `unavailableTimeout` watchdog
(default 10 s; must be a positive finite number in milliseconds, including
values above 60 s) covering `authCallback`/`authUrl` token preparation,
WebSocket upgrade, and handshake completion. Expiry aborts the current token
request's `AbortSignal` and any in-flight `authUrl` fetch. Providers that ignore
the signal cannot be forcibly stopped, but their late resolution or rejection
is ignored via request identity and cannot commit stale tokens or stall
reconnects. When the watchdog expires, the client tears down the attempt, emits
`unavailable`, and schedules one bounded reconnect retry (respecting
`maxReconnectAttempts`).

Within an attempt, the default strategy does not run a separate competing
hung-attempt timeout or doubling ladder; `ConnectionManager`'s
`unavailableTimeout` watchdog is the sole owner of hung-attempt expiry. Fast
failures (for example a refused TCP connection) still retry internally via
`SequentialStrategy` with jittered backoff (0.5-1 s, growing to 2.5-5 s) until
a socket connects or the attempt's `unavailableTimeout` expires.

```ts
const client = new Sockudo("app-key", {
  cluster: "local",
  maxReconnectAttempts: 10,
  maxReconnectGapInSeconds: 60,
  reconnectJitter: 0.5,
  retryJitterMs: 2000,
});

client.connection.bind("reconnecting", () => {
  console.log("reconnecting");
});
```

The attempt counter resets after a successful connection, on explicit
`connect()` or `disconnect()` calls, and when the network comes back `online`.
When `online` fires while disconnected or trying to connect, it cancels pending
backoff timers, aborts any stalled in-flight connection or token request, and
retries immediately—including resuming clients that entered `disconnected` after
exhausting a non-zero `maxReconnectAttempts` budget while offline. Active
`connected` sockets are left untouched. Explicit `disconnect()` calls,
server-refused disconnects, `initialized`, and `failed` states never auto-resume
on `online`; those terminal states require an explicit `connect()`. Setting
`maxReconnectAttempts: 0` disables automatic reconnects including `online`
resume.

If token preparation (`authCallback` / `authUrl`) fails on the initial
connection attempt, the client emits `error` and transitions to `failed`. If it
fails during a reconnect attempt, the client emits `error` and retries with
normal bounded backoff until `maxReconnectAttempts` is exhausted (transitioning
to `disconnected`) rather than immediately failing.

## Features

Protocol V2 subscriptions can combine event names, tag filters, and a bounded
JMESPath expression. All supplied components must match:

```ts
client.subscribe("orders.*", {
  events: ["order.updated"],
  filter: Filter.eq("region", "eu"),
  expression: 'data.total >= `100` && headers.priority == `"high"`',
});
```

- Pusher-protocol-compatible client surface
- Protocol V1 compatibility by default
- WebSocket-first connection strategy
- Fetch-first auth/timeline integrations
- ESM-first package outputs
- Runtime-specific builds for web/node/worker/react-native/nativescript
- Built-in React hooks via `@sockudo/client/react`
- Built-in Vue composables via `@sockudo/client/vue`
- Continuity-aware recovery positions and subscribe-time rewind in Protocol V2

## Recovery And Rewind

```ts
const client = new Sockudo("app-key", {
  wsHost: "127.0.0.1",
  wsPort: 6001,
  forceTLS: false,
  protocolVersion: 2,
  connectionRecovery: true,
});

const channel = client.subscribe("market:BTC", {
  rewind: { seconds: 30 },
});

channel.bind("message", () => {
  console.log(client.getRecoveryPosition("market:BTC"));
});

client.bind("sockudo:resume_success", (payload) => {
  console.log(payload.recovered, payload.failed);
});

channel.bind("sockudo:rewind_complete", (payload) => {
  console.log(payload.historical_count, payload.complete);
});
```

## Mutable Messages (Release 4.3)

Protocol V2 mutable messages use explicit action events:

- `sockudo:message.update`
- `sockudo:message.delete`
- `sockudo:message.append`

Client interpretation rules:

- `message.update`: replace local state with the full payload in the event
- `message.delete`: treat the event as the latest visible version; the payload may be `null`
- `message.append`: concatenate the incoming string fragment onto your current local string state

If you do not already have a string base for `message.append`, fetch the latest visible message first and seed local state before applying more appends.

The JS SDK exports helpers for this:

```ts
import Sockudo, {
  isMutableMessageEvent,
  reduceMutableMessageEvent,
  type MutableMessageState,
} from "@sockudo/client";

const client = new Sockudo("app-key", {
  wsHost: "127.0.0.1",
  wsPort: 6001,
  forceTLS: false,
  protocolVersion: 2,
});

let state: MutableMessageState | null = null;

client.subscribe("chat:room-1").bind_global((eventName, payload) => {
  if (!isMutableMessageEvent(payload)) {
    return;
  }
  state = reduceMutableMessageEvent(state, payload);
  console.log(state?.messageSerial, state?.action, state?.data);
});
```

Version-history consumption:

- consume `GET /apps/{appId}/channels/{channelName}/messages/{messageSerial}` when you need the latest visible state
- consume `GET /apps/{appId}/channels/{channelName}/messages/{messageSerial}/versions` when you need preserved historical versions
- process versions in `version_serial` order; the last version is the winning visible state

Proxy-backed read helpers:

Configure `versionedMessages.endpoint` when you want first-class helper methods without exposing server credentials in the client. The endpoint should accept a JSON POST body of the form `{ channel, messageSerial?, params?, action }` and proxy the request to Sockudo's REST API using server-side HMAC auth.

```ts
const client = new Sockudo("app-key", {
  cluster: "local",
  wsHost: "127.0.0.1",
  wsPort: 6001,
  forceTLS: false,
  versionedMessages: {
    endpoint: "/sockudo/versioned",
  },
});

const channel = client.subscribe("chat:room-1");

const latest = await channel.getMessage("message-serial");
const versions = await channel.getMessageVersions("message-serial", {
  limit: 20,
  direction: "oldest_first",
});
const history = await channel.channelHistory({
  limit: 50,
  direction: "newest_first",
});
```

## React Hooks

Install the framework peer dependencies:

```bash
npm install @sockudo/client react react-dom
```

```ts
import React from "react";
import Sockudo from "@sockudo/client";
import { SockudoProvider, useChannel } from "@sockudo/client/react";

const client = new Sockudo("app-key", {
  wsHost: "127.0.0.1",
  wsPort: 6001,
  forceTLS: false,
});

client.connect();

function PresencePanel() {
  const { subscribed, members } = useChannel("presence-room");

  return (
    <div>
      <div>Subscribed: {String(subscribed)}</div>
      <div>Members: {members?.length ?? 0}</div>
    </div>
  );
}

export function App() {
  return (
    <SockudoProvider client={client}>
      <PresencePanel />
    </SockudoProvider>
  );
}
```

Available React exports:
- `SockudoProvider`
- `useSockudo`
- `useSockudoEvent`
- `useChannel`
- `usePresenceChannel`
- `useLiveObject`, `useLiveMap`, `useLiveCounter`

## Vue Composables

Install the framework peer dependency:

```bash
npm install @sockudo/client vue
```

```ts
import { createApp, defineComponent, h } from "vue";
import Sockudo from "@sockudo/client";
import { createSockudoPlugin, useChannel } from "@sockudo/client/vue";

const client = new Sockudo("app-key", {
  wsHost: "127.0.0.1",
  wsPort: 6001,
  forceTLS: false,
});

client.connect();

const PresencePanel = defineComponent({
  setup() {
    const { subscribed, members } = useChannel("presence-room");
    return () =>
      h("div", [
        h("div", `Subscribed: ${String(subscribed.value)}`),
        h("div", `Members: ${members.value?.length ?? 0}`),
      ]);
  },
});

createApp(PresencePanel).use(createSockudoPlugin(client)).mount("#app");
```

Available Vue exports:
- `createSockudoPlugin`
- `provideSockudo`
- `useSockudo`
- `useSockudoEvent`
- `useChannel`
- `usePresenceChannel`
- `useLiveObject`, `useLiveMap`, `useLiveCounter`

## Laravel Echo

`@sockudo/client/echo` is a Laravel Echo connector that speaks Protocol V2. Echo's API and
Laravel's `/broadcasting/auth` route stay the same; listeners also receive V2 envelope metadata.

```bash
npm install @sockudo/client laravel-echo
```

```ts
import Echo from "laravel-echo";
import { SockudoConnector } from "@sockudo/client/echo";

const echo = new Echo({
  broadcaster: SockudoConnector,
  key: "app-key",
  wsHost: "127.0.0.1",
  wsPort: 6001,
  forceTLS: false,
  connectionRecovery: true,
});

echo
  .private("orders.1")
  .listen("OrderUpdated", (event, meta) => console.log(event, meta.serial))
  .listenForVersions((state) => console.log(state.messageSerial, state.data));
```

Every non-Echo option goes to the Sockudo client. Per-channel rewind, filters, delta, and
annotation subscriptions come from the `subscriptionOptions` option or
`echo.connector.channel(name, options)`. See the
[Laravel guide](https://sockudo.io/docs/server-sdks/laravel#connect-laravel-echo).

## Push Proxy and Apple Live Activities

`SockudoPushRegistration` is exported from the root package with public TypeScript declarations.
Point it at an authenticated application backend; never put a Sockudo app secret, APNs provider key,
or unrestricted `push-admin` capability in browser, React Native, or NativeScript code.

React Native and NativeScript applications observe ActivityKit tokens through their app-specific
iOS bridge because `ActivityKit.Activity` is generic over the Widget Extension's custom attributes.
Upload every push-to-start and activity-token rotation to your backend. A narrowly authorized proxy
can then use the typed request:

```ts
import { SockudoPushRegistration } from "@sockudo/client";

const push = new SockudoPushRegistration({
  endpoint: "https://api.example.com/sockudo/push",
  headers: async () => ({ Authorization: `Bearer ${await sessionToken()}` }),
});

await push.publishLiveActivity({
  publishId: "ride-184-update-42",
  recipients: [{
    type: "recipient",
    recipient: {
      transportType: "apnsLiveActivity",
      activityToken: currentActivityToken,
    },
  }],
  liveActivity: {
    event: "update",
    timestamp: 1725000042,
    contentState: { status: "arriving", etaMinutes: 1 },
    priority: "conservePower",
  },
});
```

For one-to-many iOS 18 delivery, use `transportType: "apnsLiveActivityBroadcast"` with a channel ID
and its immutable `storagePolicy`. Channel creation and deletion remain server-admin operations.
See the [Apple Live Activities guide](../../docs/content/docs/server/apple-live-activities.mdx).

## React Native Notes

- React Native build output is `dist/react-native/sockudo.js`
- Package exposes both:
  - root `react-native` resolution
  - explicit `@sockudo/client/react-native` subpath
- `@react-native-community/netinfo` is an optional peer dependency
- React Native support remains inside `@sockudo/client`; React and Vue integrations stay as subpath exports in the same package

## NativeScript Notes

- Install the NativeScript websocket polyfill:

```bash
npm install @sockudo/client @valor/nativescript-websockets
```

- Import `@sockudo/client/nativescript` to automatically load the websocket polyfill before the SDK.
- NativeScript build output is `dist/nativescript/sockudo.js`
- Package exposes both:
  - root `nativescript` resolution
  - explicit `@sockudo/client/nativescript` subpath

## Development

### Requirements

- Bun `>=1.0.0`
- Node.js `>=22` for the published SDK
- Node.js `^22.22.2 || ^24.15.0 || >=26.0.0` to install and run the tests; `jsdom` 31 is
  test-only and declares that range, so `npm ci` warns on older releases

### Commands

```bash
# typecheck + lint + tests
bun run check

# typecheck only
bun run typecheck

# lint
bun run lint

# format
bun run format
bun run format:check

# tests
bun test
bun run test:watch

# builds
bun run build
bun run build:all
```

## Release Process

GitHub Actions are managed from the monorepo root:

- CI: `.github/workflows/sdk-ci.yml`
- Publish: `.github/workflows/sdk-release.yml` with tag `client-js-vX.Y.Z`
- Setup: see `docs/sdk-publishing-2026.md` for npm trusted publishing and provenance.

The release gate runs format checks, type checks, linting, tests, `build:all`, and `npm pack
--dry-run` before publishing.

## Repository

- Source: `https://github.com/sockudo/sockudo/tree/main/client-sdks/sockudo-js`
- Legacy repo: `https://github.com/sockudo/sockudo-js` (archived)
- npm: `https://www.npmjs.com/package/@sockudo/client`

## LiveObjects

Use a subscribed, unencrypted Protocol V2 channel on a server with native
LiveObjects enabled. Direct writes require a private or presence channel,
client messages enabled, and permission to publish objects. These examples
initialize a fresh channel. Repeating the setup replaces existing objects.

Set `protocolVersion: 2` when creating the client. A path follows the
current value at its key, including after replacement. Use `instance()` to
address the current object ID instead.

```ts
import { LiveMap, LiveCounter } from "@sockudo/client";

const root = await channel.object.get();
const score = root.at("game.score");
const subscription = score.subscribe(({ object }) => console.log(object.value()));
await root.set("game", LiveMap.create({ score: LiveCounter.create() }));
await root.get("game").batch((game) => {
  game.get("score").increment();
  game.set("active", true);
});
console.log(root.compact());
subscription.unsubscribe();
```

`get(key)` treats each key literally. `at(path)` accepts dot-separated keys
with backslash escaping. Plain objects and arrays are JSON leaves. Use
`LiveMap.create()` for a mutable nested map. `compactJson()` encodes byte
arrays as base64. Listen for `syncing` and `synced` with `channel.object.on()`.

Pass `{ depth: 1 }` as a second argument to `subscribe()` to observe direct
changes only. Use `subscribeIterator()` on a path or instance for a
`for await` loop. A slow iterator coalesces updates to the latest state.

An instance can be assigned to another key on the same channel, updated
by ID, and used as a batch root. Removing a key detaches the object if it
has no other references. During the server's grace period it can still
be read, updated, or linked again. Deletion is final and automatically
unsubscribes instance listeners. Path listeners continue watching their key.

```ts
const pinned = score.instance();
if (pinned) {
  pinned.subscribe(({ object, message }) => {
    if (message?.operation.action === "object.delete") {
      console.log("Deleted", object.id);
      return;
    }
    console.log("Score", object.value());
  });
  await pinned.batch((counter) => counter.increment());
  await root.set("alias", pinned);
}
```

The optional message describes the operation action and target object ID.
A batch or a fresh snapshot can result in a single notification. Use
`channel.object.state` to read the current synchronization status.
Unsubscribing clears the local snapshot and rejects pending requests, including
those waiting for the channel to attach. After removing a channel, use the
new subscription's `channel.object`. Pinned maps resolve aliases by object ID.
When compacting a cycle, only the link back to an ancestor becomes `undefined`.

The SDK starts with a full snapshot and requests incremental updates.
It ignores stale revisions and resynchronizes if a patch does not match
the local revision. The server may also send a full replacement. Persistence
depends on the configured object store. The in-memory store loses state on restart.

### LiveObjects in React, Vue and Svelte

Use the Protocol V2 setup above and initialize the counter once. Components
sharing a channel can watch different paths. The last consumer releases the
subscription unless the application already owned it.

| Watch | React and Vue | Svelte |
| --- | --- | --- |
| Root or nested path | `useLiveObject` | `liveObject` |
| Map | `useLiveMap` | `liveMap` |
| Counter | `useLiveCounter` | `liveCounter` |

```ts
// React, inside a SockudoProvider
import { useLiveCounter } from "@sockudo/client/react";
const { value, object, error } = useLiveCounter("private-game-42", "game.score");
```

```ts
// Vue, inside setup() with createSockudoPlugin
import { useLiveMap } from "@sockudo/client/vue";
const { value: game, stop } = useLiveMap<{ score: number }>("private-game-42", "game");
console.log(game.value?.score);
```

```ts
// Svelte, inside the component script. Render $score.value in the template.
import { liveCounter } from "@sockudo/client/svelte";
const score = liveCounter(client, "private-game-42", "game.score");
```

The snapshot exposes a compact `value`, a writable `object` path and a sync
`error`. Both value and object are undefined during initial sync. A missing
key has an undefined value after sync. Vue returns refs and a `stop()` function.
React and Vue accept `{ client, enabled }` as the third argument. Svelte stores
subscribe lazily in the browser. See the [component examples](https://sockudo.io/docs/clients/javascript#liveobjects-in-react-vue-and-svelte).
