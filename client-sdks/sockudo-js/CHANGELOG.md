# Changelog

## [2.5.0] - 2026-12-22

### Added

* `channel.object` for LiveObjects on unencrypted Protocol V2 channels: root and path reads, maps,
  counters, atomic batches, object-ID instances, subscriptions, and `syncing` / `synced` /
  `disconnected` lifecycle events
* React and Vue `useLiveObject`, `useLiveMap`, and `useLiveCounter` bindings, plus the new
  `@sockudo/client/svelte` entry point with `liveObject`, `liveMap`, and `liveCounter` readable stores
* `AuthTokenRequest#signal`, an optional `AbortSignal` passed to `authCallback` and forwarded to
  `authUrl` `fetch` requests so in-flight token fetches are aborted when a connection attempt is
  invalidated or disconnected

### Changed

* `unavailableTimeout` is now the sole attempt-scoped watchdog covering capability-token
  preparation, WebSocket upgrade, and handshake completion; on expiry it tears down the attempt,
  emits `unavailable`, and schedules a bounded reconnect retry instead of competing with the
  default strategy's former 15-60 s hung-attempt timeout ladder
* `unavailableTimeout` now validates inputs strictly and throws a `RangeError` for non-positive or
  non-finite values

### Fixed

* React and Vue framework consumers now share channel subscriptions and release only framework-owned
  channels, so one consumer unmounting no longer disconnects other consumers or an application-owned
  subscription
* cancelled pending subscriptions no longer complete a late subscribe after authorization or socket
  loss, and stale cancelled channels are removed on disconnect
* coming back `online` now resets `reconnectAttempts`, cancels pending backoff timers, aborts
  stalled in-flight connection or token-preparation attempts, and resumes clients that entered
  `disconnected` after exhausting a non-zero `maxReconnectAttempts` budget while offline, while
  leaving active `connected` sockets, explicit `disconnect()`, server-refused disconnects,
  `initialized`, `failed`, and `maxReconnectAttempts: 0` untouched
* capability-token preparation failures (`authCallback`, `authUrl`, or `beforeConnect`) during a
  reconnect now emit `error` and retry with bounded backoff instead of transitioning immediately to
  terminal `failed`; late token settlements and in-flight refreshes invalidated by a drop or
  disconnect are ignored via request identity and cannot commit stale tokens or stall newer
  attempts
* guarded connection attempts, strategy runners, state transitions, and detach-first cleanup with
  attempt generations so reentrant `connect()` / `disconnect()` calls from event or abort listeners
  are preserved instead of overwritten by stale teardown
* prevented `SequentialStrategy` from creating dangling retry timers when a transport reports a
  failure after its runner was already aborted

## [2.4.0] - 2026-12-02

### Added

* `@sockudo/client/echo`: `SockudoConnector`, a Laravel Echo connector that speaks Protocol V2 by
  default, with versioned-message projections (`listenForVersions`), annotations, history,
  recovery callbacks, per-channel subscription options, and capability-token requests that carry
  Echo's CSRF and bearer headers. `laravel-echo` is an optional peer dependency.
* channel listeners receive Protocol V2 envelope metadata (`message_id`, `stream_id`, `serial`,
  `extras`, `tags`) as their second argument, including on encrypted channels, and `bind_global`
  callbacks receive it as a third argument
* `Sockudo#protocolVersion`, the protocol version the client negotiates
* typed push notification fields: `subtitle`, `image`, `badge`, `threadId`, `category`,
  `channelId`, `tag`, `url`, `priority`, `contentAvailable`, `mutableContent`, and
  `interruptionLevel`

### Fixed

* React hooks and Vue composables now fire `onSubscriptionSucceeded`, `onSubscriptionError`,
  `onMemberAdded`, and `onMemberRemoved` for Protocol V2 clients. The `@sockudo/client/react` and
  `@sockudo/client/vue` bundles carried their own copy of the event-prefix state, which stayed on
  `pusher:`, so they bound `pusher:` events while V2 clients emit `sockudo:` events. They now read
  the protocol version from the client.

## [2.3.0] - 2026-11-27

### Added

* public TypeScript declarations for push proxy APIs and typed Apple Live Activity direct and
  broadcast publishing
* `reconnectJitter` option that randomizes each bounded reconnect delay downwards by that
  fraction (0-1) after the cap, so clients dropped by one event do not return in lockstep at
  `maxReconnectGapInSeconds`
* `retryJitterMs` option that waits a random delay before immediate protocol retries (such as the
  `4200` server-shutdown close), so a draining node's clients do not reconnect in the same instant

### Changed

* published TypeScript declarations now name the client `Sockudo`, `SockudoWithEncryption`, and
  `SockudoEvent`, matching the runtime; the deep-path-only `PusherEvent` alias is removed
* the Vite and Vitest configs resolve their paths through `import.meta.dirname` instead of
  `__dirname`, which Vite's upcoming native config loader does not support

### Fixed

* honour `delta_compression_enabled` with `enabled: false`; `data.enabled || true` always reported
  delta compression as enabled
* track delta bases per event and conflation key, as the server does; a single base per channel
  applied one event's delta to another event's base whenever events interleaved, failing the
  checksum and forcing a resync
* bound the per-channel delta event-base groups at 4096, evicting the least recently used group
  and resyncing when a delta needs an evicted base, instead of growing memory without limit on
  channels whose event names or conflation keys keep changing
* retry a connection attempt that fails before its 15 s timeout after a short jittered backoff
  (0.5-1 s, growing to 2.5-5 s) instead of waiting out the full timeout, so clients come back
  within seconds of an outage ending (sockudo/sockudo#532); fast retries also keep the attempt
  timeout, so an attempt that hangs afterwards is abandoned after 15 s instead of 60 s
* stop retrying when a connection attempt is aborted, even if its transport reports a failure
  afterwards
* resolve the documented `@sockudo/client/with-encryption`, `@sockudo/client/worker`, and
  `@sockudo/client/worker/with-encryption` subpaths, plus the `node.js` shim, which still imported
  the pre-rename `pusher-*` bundles and failed with `ERR_MODULE_NOT_FOUND` in Node and bundlers
  (sockudo/sockudo#569)
* declare `channel.sockudo`, `user.sockudo`, and the `sockudo` constructor and factory parameters
  that the runtime exposes, instead of a `pusher` field that was always `undefined`
* emit `pusher:signin_error` (`sockudo:signin_error` under Protocol V2) when user authentication
  fails, mirroring the existing `subscription_error` contract; ported from pusher-js v8.6.0
* run the signin cleanup even when a `signin_error` listener throws, so `user.signinDonePromise`
  settles and presence authorization does not wait for a disconnect

### Security

* clear the development dependency advisories: `oxfmt` 0.80.0 drops the vulnerable `tinypool`,
  `vitest` 4.1.12 fixes `@vitest/mocker` path traversal and mock injection, `vite` 8.3.8 fixes the
  `launch-editor` and dev-server issues, and `vue` 3.5.46 fixes the `@vue/server-renderer` XSS.
  `undici` and `source-map-js` now resolve to patched releases through `jsdom` 31 and the existing
  parent ranges
* remove the `overrides` block; every previously pinned transitive resolves to a patched version
  through its parent's own range, so the forced versions are no longer needed
* move `protobufjs` to 7.6.6 and `@msgpack/msgpack` to 3.1.3

## [2.2.0] - 2026-08-17

### Added

* bounded automatic reconnection with configurable attempt and retry-gap limits plus an explicit
  `reconnecting` state
* Protocol V2 capability-token refresh through static tokens, auth URLs, and callbacks, including
  proactive JWT refresh and typed expiration/revocation errors
* native continuity and recovery metadata used by Sockudo 5 and the AI Transport SDK

### Fixed

* refresh provider tokens before reconnecting and never resend static, expired, or revoked tokens
* restore the React Native entrypoint and harden Ably-compatible auth, presence, and connection
  behavior
* update `protobufjs` to the patched 7.6.5 release

## [2.1.0] - 2026-06-27

### Fixed

* harden forward-compatible realtime decoding for unknown V2 frames, `extras.ai`
  passthrough, malformed presence member events, and u64 serial preservation
* add Protocol V2 capability-token URL auth through `token`, `authUrl`, and
  `authCallback`, including reconnect refresh, proactive JWT refresh,
  `sockudo:auth`, and typed expiry/revocation errors
* reject capability-token configuration under Protocol V1 and avoid resending
  static or revoked tokens
* synchronize checked-in declarations with the V2 event and capability-token APIs

## [1.1.0](https://github.com/sockudo/sockudo-js/compare/v1.0.0...v1.1.0) (2026-02-11)


### Features

* initialize @sockudo/client package with CI publish workflow ([680b3f5](https://github.com/sockudo/sockudo-js/commit/680b3f54d0452ce1879b6f005a8c61f57754be64))
