# Changelog

## 3.0.1 - 2026-12-20

- Aligned reconnect recovery and resilience with `sockudo-kotlin` and `sockudo-js`:
  - Started `ReachabilityMonitor` on `connect()` (not only after first handshake), reset `reconnectAttempts` on connectivity recovery, and resumed `.disconnected` clients whose retry budget was exhausted while offline without overriding manual `disconnect()` or server-refused closes.
  - Armed `unavailableTimeout` before initial auth / socket open and reset transport + timer on synchronous `openWebSocket` URL errors so failed connects cannot trigger a stale watchdog retry.
  - Treated `capabilityTokenProvider` failures during reconnect as retryable with backoff instead of transitioning to terminal `.failed`.
  - Added `Options.retryJitterMs` (default `0`) to optionally spread immediate `4200`–`4299` retries.
  - Applied close actions (`4000` TLS upgrade, `4001`–`4099`/`4300+` refused, `4100`–`4199` backoff, `4200`–`4299` immediate retry) when server `sockudo:error` / `pusher:error` frames arrive while connecting.
- Fixed wedged channel subscriptions after reconnects and server-side `4009` / `4300` subscription errors:
  - Replaced loose connection/socket flags with an explicit `TransportState` + `SocketSession` owning a single structured `async` receive loop, clearing `socketID` immediately on disconnect, socket close, and retry/retry-limit reset, preserving server close codes on `receive()` failure, disabling `URLSessionConfiguration.waitsForConnectivity` so connect refusals fail fast into backoff, turning `unavailableTimeout` into a connect/handshake watchdog that tears down hung attempts and retries with backoff, and preventing stale socket/ping/close callbacks from disrupting newer connections.
  - Replaced channel subscription booleans with an explicit `SubscriptionState` enum (`unsubscribed`, `authorizing`, `subscribing`, `subscribed`) that guards in-flight `authorize()` completions against reconnects and unsubscribes, commits `PresenceChannel` / `EncryptedChannel` auth state only after the stale-attempt check passes, rejects blank auth tokens locally, and defers replacement `subscribe()` calls after pending-and-sent `unsubscribe()` until the cancelled attempt settles.
  - Cleared pending subscription state before emitting `"error"` and `sockudo:subscription_error` / `pusher:subscription_error` (with `type`, `error`, and optional `code`) on channel-scoped server errors (with a legacy `channel == nil` fallback for `4009` / `4300`), enabling immediate recovery via `subscribe()` or `unsubscribe()` + `subscribe()` from listeners.

## 3.0.0 - 2026-08-17

### Breaking changes

- Replaced `MainActor` isolation on client coordination APIs and callbacks with the dedicated
  `SockudoActor`. Callers outside that actor continue to use `await`, while callback code can
  synchronously access other `SockudoActor` state.

### Changed

- Replaced run-loop timers with cancellable actor-isolated tasks and guarded logger/delegate state
  used across executors.
- Corrected Protocol V2 capability-token refresh, expiration, revocation, and reconnect behavior.
- Removed the explicit swift-testing dependency now that Testing ships with the Swift toolchain.

## 2.1.0 - 2026-06-27

- Added Protocol V2 capability-token options, initial WebSocket `token` query support, typed
  `sockudo:auth_success` / `sockudo:token_expired` state, and provider-backed `sockudo:auth`
  refresh attempts. Provider-backed JWTs with `exp` now schedule proactive refresh at 80% of token
  lifetime; opaque provider tokens refresh reactively and static-only tokens are not scheduled.
- Providers are now called before reconnects; V1 token configuration is rejected, and revoked or
  static tokens are not resent.
- Added Protocol V2 `append_rollup_window` validation/query support for the locked server windows
  `0`, `20`, `40`, `100`, and `500`.
- Added presence channel `update(data:)`, `sockudo_internal:presence_update` member updates, and
  `sockudo:presence_update` channel emission.
- Added `attachSerial`, `ChannelHistoryParams.untilAttach`, channel-level history/latest/version
  helpers, and proxy-backed versioned message create/update/append/delete helpers with typed
  acknowledgements and 10 second proxy timeouts.
- Hardened realtime decoding for forward compatibility: full-width serials are preserved, unknown
  extras tiers such as `extras.ai` remain available through raw extras passthrough, and unknown
  internal channel events no longer mutate presence/member state.

## 0.1.0

- Initial public release of the official Sockudo Swift client.
- Added public, private, presence, and encrypted channel support.
- Added channel auth, user sign-in, watchlist events, and client events.
- Added filter-aware subscriptions and Fossil/Xdelta3 delta decoding.
- Added Swift Package Manager packaging and GitHub Actions CI.
