# Changelog

## 2.3.4 - 2026-12-20

- Hardened reconnect transport with an attempt-scoped watchdog covering token acquisition, WebSocket upgrade, and `connection_established`; stale completions and socket callbacks can no longer tear down replacement connections, and synchronous socket-open failures now enter `FAILED` or bounded reconnect backoff instead of leaving the client stuck.
- Completed server-initiated WebSocket close handshakes immediately while preserving the peer's close code and reason for recovery handling.
- Added a 15-second default HTTP call timeout and cancellable OkHttp requests for channel auth, presence history, and versioned messages; long-lived WebSocket reads remain unbounded, and explicit versioned-message timeout semantics are preserved.
- Moved versioned-message JSON encoding and decoding off the caller thread and capability-token providers off `sockudo-event`, with bounded provider concurrency and attempt-identity checks.
- Made Protocol V1 negotiated activity timeouts per socket instead of mutating `SockudoOptions`; Protocol V2 continues to use the configured native WebSocket ping interval, and `pongTimeout` is documented as V1-only.

## 2.3.3 - 2026-12-16

- Replaced scattered mutable lifecycle flags in `SockudoChannel` and `SockudoClient` with internal `sealed interface` state machines (`SubscriptionState`, `TransportState`, `ProtocolErrorResolution`), eliminating torn cross-thread state reads and closing races where legacy channel-less `4009`/`4300` errors aborted channels still awaiting HTTP authorization, stale initial `authTokenProvider` fetches opened duplicate sockets after `disconnect()` + `connect()`, or stale in-place token refreshes / user sign-in completions acted on a replacement session.
- Treated `withTimeout` cancellation of `authTokenProvider` and channel authorization as recoverable failures: a timed-out initial token fetch now transitions to `FAILED` and allows `connect()` retry without `disconnect()`, and a timed-out channel authorization emits an auth failure so the channel can resubscribe.
- Allowed proactive token refreshes scheduled before `connection_established` to survive the handshake socket-ID assignment, so a slow handshake no longer drops the refresh.

## 2.3.2 - 2026-12-15

- Fixed wedged channel subscriptions after reconnects and server-side `4009` / `4300` subscription errors:
  - Confined connection and channel lifecycle mutations (`connect`, `disconnect`, `subscribe`, `unsubscribe`, socket close/retry) and coalesced `client_overloaded` overflow reports to the `sockudo-event` thread without blocking caller threads, and shut down the `sockudo-event` executor in `close()`.
  - Added `socketGeneration` guards across `WebSocketListener` callbacks (including revalidation after `onError` / `CONNECTED` listeners) and queued inbox frames so stale sockets or in-callback reconnects can never disrupt a newer connection, and cancelled pending reconnect retries on explicit `connect()`.
  - Added per-attempt subscription IDs alongside `socketId` and channel-identity validation across `authorize()` so stale attempts cannot corrupt newer attempts, cleared `socketId` on disconnect/close, offloaded default auth HTTP calls to `Dispatchers.IO`, rejected blank auth tokens locally, and serialized replacement `subscribe()` calls after pending-and-sent `unsubscribe()` so late acknowledgements cannot prematurely subscribe a replacement channel.
  - Cleared pending subscription state before notifying connection or channel error listeners on channel-scoped `sockudo:error` / `pusher:error` frames (with a legacy `channel == null` fallback for `4009` / `4300`), enabling immediate `unsubscribe()` + `subscribe()` recovery from listeners.
  - Made `EventDispatcher` (lock-free `CopyOnWriteArrayList` hot path) and `PresenceMembers` thread-safe.

## 2.3.1 - 2026-10-17

- Fixed a `NoSuchMethodError` crash on Android 12 and below (API < 33) on every connect and push registration: URL encoding used `URLEncoder.encode(String, Charset)`, which Android only added in API 33.
- Fixed a `NoSuchMethodError` crash on Android 14 and below (API < 35) when delta-compression conflation caches evicted entries: `MutableList.removeFirst()` bound to the JDK 21 `java.util.List.removeFirst()`.
- Added an Animal Sniffer build check against the Android API 26 surface so JDK APIs missing on Android fail the build. Documented Android API 26+ as the minimum.

## 2.3.0 - 2026-09-14

- Added Pusher-style connection/error listeners (`SockudoConnectionEventListener`, `SockudoError`) while preserving the raw Pusher-compatible `state_change` event.
- Added typed channel event and auth listeners (`SockudoChannelEventListener.onEvent`, `onSubscriptionSucceeded`, `onAuthenticationFailure`, `onError`) while preserving the raw `bind`/`on` event API.
- Offloaded decoding and subscriber callbacks onto a dedicated `sockudo-event` thread, with a bounded queue so the WebSocket reader never blocks; queue overflow surfaces a `client_overloaded` error.
- Lowered the JVM target from 21 to 17 for broader compatibility (no Java 21-specific features used).
- Pointed published POM homepage and SCM metadata at the monorepo (`client-sdks/sockudo-kotlin`) instead of the retired per-SDK repository.

## 2.2.0 - 2026-08-17

- Added `RECONNECTING`, bounded reconnect attempts, configurable retry gaps, and quadratic backoff
  with immediate retry for retryable/TLS-only close codes.
- Corrected Protocol V2 capability-token refresh, expiration, revocation, and reconnect behavior.
- Lowered the JVM target from 23 to 21.

## 2.1.0 - 2026-06-27

- Added Protocol V2 client platform primitives: capability-token URL auth with provider refresh, presence member updates, attach-serial exposure with `until_attach` channel history params, proxy-backed mutable-message write helpers, and `appendRollupWindow` negotiation.
- Added proactive 80%-lifetime refresh scheduling for JWT tokens returned by `ClientAuthTokenProvider`; opaque and static tokens remain reactive-only and rely on `sockudo:token_expired`.
- Hardened Protocol V2 realtime decoding for forward compatibility: integer string serials now parse without floating-point truncation, `extras.ai` and unknown extras are retained, and unknown internal presence frames no longer mutate member state.
- Added forward-compat fixture replay coverage for realtime frames and serial boundary tests beyond 32-bit and JavaScript safe-integer limits.
- Capability-token auth now fails closed outside Protocol V2, fetches provider tokens before reconnect, refreshes only code `40142`, and never resends static or revoked tokens.

## 0.1.0

- Initial public release of the official Sockudo Kotlin client.
- Added public, private, presence, and encrypted channel support.
- Added channel auth, user sign-in, watchlist events, and client events.
- Added filter-aware subscriptions and Fossil/Xdelta3 delta decoding.
- Added CI, Maven publishing workflow, and live integration tests.
