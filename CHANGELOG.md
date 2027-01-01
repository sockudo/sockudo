# Changelog

## Unreleased

Protocol V1 Pusher compatibility is unchanged; the V1 heartbeat adds a native WebSocket Ping frame
next to `pusher:ping` (see Fixed). Upgrade notes: the new cluster request type
`TerminateChannelConnections` is unknown to 5.3.0 nodes, so call channel termination only after
every node runs this release; inbound WebSocket messages and frames now default to 256 KiB (see
Security); and LiveObjects requires shared object storage across nodes (see Added).

### Security

- `#server-to-user-<user_id>` channels now require the connection's authenticated user identity
  (from `pusher:signin` / `sockudo:signin` or a Protocol V2 capability token; a presence-derived
  `user_id` fallback does not count) to match `<user_id>` on subscribe, rewind, history, resume,
  annotation summary snapshots, and live fanout, on both Protocol V1 and V2. Signing in as a
  different user unsubscribes the previous user's server-to-user channel. HTTP annotation and
  message-mutation requests that pass a `socket_id` actor enforce the same identity match.
- HTTP API `body_md5` is now validated against the actual request body on every method: non-empty
  bodies require it, empty bodies accept an omitted value or the MD5 of the empty string, and any
  mismatch or other empty value is rejected with a consistent auth error.
- `[meta]` channel subscriptions now validate the underlying target channel, including name,
  namespace, length, auth, rewind/annotation policies, user-limited access, and V2 capabilities.
  They require the `channel-metadata` capability plus `subscribe` (and `presence` for
  `[meta]presence-*`), and HMAC signatures bind to the exact `[meta]...` channel name. `[meta]`
  channels are excluded from wildcard fanout, so public `*` subscribers no longer receive
  private/presence metadata.
- Cache channels no longer bypass authentication: `private-cache-*`, `presence-cache-*`,
  `private-encrypted-cache-*`, and `private-*`/`presence-*` names containing `cache-` are
  classified by their access/presence prefix instead of as public `Cache` channels. Cache
  detection matches only the four cache prefixes, and an invalid channel HMAC now returns
  `Error::Auth` immediately instead of `Ok(false)`. This also restores presence handling,
  client-event/LiveObjects gating, and metric labels on those channels.
- Inbound WebSocket transport limits are now enforced: `max_message_size` and `max_frame_size`
  default to `262144` bytes each, and `websocket_max_payload_kb` no longer overwrites them (it is
  now only a legacy fallback for annotation summary payloads). Previously the 64 MiB / 16 MiB
  defaults made the 64 KiB setting inert, allowing unauthenticated clients to send multi-megabyte
  frames. Raise the two limits explicitly for larger payloads.
- Raised the minimum `serde_json` version to 1.0.157, fixing RUSTSEC-2026-0649 and
  RUSTSEC-2026-0650.
- WebSocket `ai-input` and `ai-cancel` publishes now reconstruct an allow-listed message (`channel`,
  `event`, `data`, and validated non-reserved `extras`) instead of forwarding the raw client frame,
  stamp `PublishContext.actor_client_id` from the verified socket user, reject reserved `sockudo_*`
  runtime headers (`sockudo_action`, `sockudo_message_serial`, `sockudo_version_serial`,
  `sockudo_history_serial`, `sockudo_version_timestamp_ms`, `sockudo_append_fragment`) and
  agent-only `extras.ai.transport.status`, reject wildcard/metachannel/`#` target channels, and
  enforce `max_event_payload_in_kb` and client-event rate limiting. This closes client `user_id`
  spoofing, durable history/version-store bypass, `ReplayBuffer` position poisoning, open-stream
  cap exhaustion, and `AppendMode::Delta` payload divergence on AI channels.

### Added

- LiveObjects for Protocol V2 and the opt-in Ably REST and WebSocket APIs, backed by memory,
  Redis, Redis Cluster, PostgreSQL, MySQL, DynamoDB, ScyllaDB, or SurrealDB. Supports LiveMap,
  LiveCounter, atomic batches, snapshots, serial-checked patches for opted-in V2 clients,
  detached-instance cleanup, `[live_objects]` retention and capacity limits, and SDK APIs
  including React, Vue, and Svelte bindings. Native LiveObjects WebSocket and signed HTTP APIs
  require the `live-objects` feature (implies `v2`; enabled automatically by `ably-compat` and
  `full`); plain `v2` builds do not include them. Clustered deployments require shared object
  storage.
- `sockudo-laravel-go` server SDK integration for Laravel applications with a Go backend,
  including broadcast adapters, capability tokens, and context-aware HTTP helpers.
- `POST /apps/{appId}/channels/{channelName}/terminate_connections` closes every connection
  subscribed to a channel, on every node, with `4009`, and returns `closed_connections`. It cuts off
  a revoked session whose socket is tied to a per-session channel rather than a signed-in user.
- `GET /apps/{appId}/connections` returns `{"connections": n}` for the app across the cluster, the
  same route and shape as Laravel Reverb.
- Push payloads take `subtitle`, `image`, `badge`, `threadId`, `category`, `channelId`, `tag`,
  `url`, `priority`, `contentAvailable`, `mutableContent` and `interruptionLevel`, mapped to each
  provider without an override. `contentAvailable` with nothing to show sends a silent push (APNs
  `background` at priority 5, data-only FCM/HMS). A `url` with a title adds Declarative Web Push
  (`web_push: 8030`, `navigate`).
- A publish's `expiresAtMs` is sent as each provider's time to live: `apns-expiration`,
  FCM/HMS `android.ttl` and the Web Push `TTL` header, capped at 28 days for FCM and Web Push and
  15 days for HMS.
- APNs overrides accept the `location`, `pushtotalk`, `widgets`, `controls` and `accessory` push
  types, and `apns-priority: 1`.

### Changed

- Rejected channel subscription attempts no longer increment `sockudo_connection_errors_total`;
  they are now counted by `sockudo_channel_subscription_errors_total` labeled by `channel_type`
  and `error_type` (`authentication_required`, `authentication_failed`, `authorization_denied`,
  `validation_failed`, `subscription_failed`).
- JSON float output is stable for extreme values: `-0.0` is preserved instead of being rewritten
  to `0.0`, values at 2^53 (`9007199254740993.0`) round ties-to-even the same way in every JSON
  parser, and subnormal or extreme literals parse the same on ingest and egress. Ordinary values
  such as `1.5`, `0.1` and regular integers are byte-identical.

### Fixed

- Client events on presence channels now include the sender's per-channel member `user_id` in the
  event metadata (`metadata.user_id` in pusher-js), matching Pusher and Soketi.
- Protocol V1 connections no longer close with `4201` every activity timeout when the client only
  answers native WebSocket Pings, as pusher-websocket-java does. The V1 heartbeat now sends a native
  Ping frame along with `pusher:ping`, and a native Pong counts as the reply, as the Pusher protocol
  describes.
- Non-fatal WebSocket `subscribe` rejections (`pusher:error` on V1, `sockudo:error` on V2) now
  include the target `channel` when non-empty and within the channel name length limit, so clients
  can distinguish channel-scoped errors (such as `4009` auth failures) from connection-level fatal
  errors.
- Standalone Redis connections (a direct URL, no Sentinel) no longer stay on a primary that a
  failover demoted behind the same endpoint, such as a managed primary endpoint that moves by DNS.
  Writes there failed with `READONLY` until restart, and adapter `PUBLISH` still succeeded but
  reached only that server's subscribers, so other nodes silently missed this node's broadcasts.
  Each standalone client now checks its cached connections with `ROLE` once per second, and
  promptly when the adapter, queue, rate limiter, cache, or delta coordinator sees a failed
  command such as `READONLY`; on a replica it rebuilds them with backoff and the adapter's
  Pub/Sub listener resubscribes, again once the endpoint answers as a primary.
- Webhook queue consumers now start after configured apps are registered during startup, so jobs
  already in the queue are no longer rejected with `InvalidAppKey` before app registration
  completes.
- aarch64 images and binaries now build jemalloc with a 64 KiB page size, so Sockudo starts on
  16 KiB and 64 KiB arm64 kernels (such as Raspberry Pi 5) instead of exiting with
  `<jemalloc>: Unsupported system page size`.
- Fixed lock-order deadlocks and resource leaks in delta compression, memory rate limiting, the
  presence registry, leased version-store caching, and the push provider dispatch worker. Presence
  removals now serialize under the per-user presence lock, stale presence-lock cleanup is atomic,
  and deferred `member_removed` webhook recheck failures are logged.
- The `sockudo_connected` gauge is initialized to `0` for each registered app at startup, so idle
  nodes expose the series instead of omitting it.
- APNs device pushes derive `apns-topic` from the push type (`.voip`, `.complication`,
  `.pushkit.fileprovider`, `.push-type.widgets`, ...). `voip`, `complication` and `fileprovider`
  overrides previously went out with the bare bundle ID and were rejected by Apple. An
  `apns-topic` header is honored when it belongs to the configured bundle ID.
- APNs device pushes send an `apns-id` that stays the same across retries of one publish to one
  device (or the caller's canonical UUID), so Apple can drop duplicates.
- APNs requests keep custom top-level keys next to `aps` instead of dropping everything but `aps`
  and `data`.
- Android notifications with a `collapseKey` set `android.notification.tag`, so a newer
  notification replaces the one showing instead of stacking. `android.collapse_key` alone only
  collapses messages queued while the device is offline.
- FCM `data` values that are not strings are sent as JSON text; FCM rejected them before. HMS `data`
  is sent as the JSON string HMS expects.
- The generic `icon` URL is no longer sent as Android's `notification.icon`, which takes a drawable
  resource name.
- Web Push collapse keys longer than 32 characters or outside the URL-safe alphabet are hashed into
  a valid `Topic` header, and the `headers` object is no longer included in the encrypted message.
- A resume on a versioned channel no longer reports success from the local hot buffer when the
  version store holds newer delivery serials, for example when a wildcard subscriber reconnects
  after another node published. It recovers from the version store instead (part of #559).
- The `CLUSTER_HEALTH_ENABLED`, `CLUSTER_HEALTH_HEARTBEAT_INTERVAL`, `CLUSTER_HEALTH_NODE_TIMEOUT`
  and `CLUSTER_HEALTH_CLEANUP_INTERVAL` environment variables now configure the cluster health
  system the horizontal adapter and the server bootstrap use (`adapter.cluster_health`). They were
  parsed into the unused top-level `cluster_health` options, so nodes kept the config-file values
  or the defaults (10000 / 30000 / 10000 ms) (#709).

### Performance

- WebSocket fanout batches queued frames into one write per socket (up to 64 frames or 64 KiB),
  caches resolved channel subscriber refs between publishes, and reuses one shutdown waiter per
  writer. Fanout measured about 3.2x faster.
- WebSocket ingest, broadcast, delta compression, and HTTP publish/query hot paths no longer
  perform redundant JSON serialization round-trips; single-node horizontal publishes skip
  encoding, and HTTP responses serialize directly.
- HTTP API responses no longer send `connection: close`, so publishers reuse one connection
  instead of opening a TCP connection per request. Idle HTTP/1.1 connections close after the new
  `[http_api] keep_alive_timeout_seconds` (default `75`, env
  `HTTP_API_KEEP_ALIVE_TIMEOUT_SECONDS`); `0` restores `connection: close`. With three local
  nodes on three cores (900 subscribers, 100 channels), the publish ceiling rises from about
  10,000 to 12,000 per second, and p99 delivery latency at 8,000 publishes per second drops from
  about 10 ms to 3 ms. The Unix socket listener keeps `connection: close`.
- The `omq` adapter defaults `io_threads` to `0`, so OMQ runs on the server tokio runtime instead
  of its own IO thread. Measured separately on the same three-node, three-core rig as the entry
  above, p99 delivery latency at 8,000 publishes per second drops from about 11 ms to 8 ms.
  `OMQ_IO_THREADS=1` restores the previous behavior.

## [5.3.0] - 2026-12-01

Protocol V1 Pusher compatibility is unchanged. This release fixes four security advisories
affecting 5.2.0 (see Security). Upgrade notes: unsigned `/stats` and `/operator/stats` moved off
the client-facing listener (see Changed), the SurrealDB backend needs a SurrealDB 4.x server, and
failed webhook deliveries are now retried, so receivers may see duplicate POSTs.

### Observability

- Server logs one `shutdown drain complete` line with per-outcome close counts when a node drains,
  so drain behaviour stays verifiable after the pod leaves scrape rotation.

### Security

Fixes four advisories affecting 5.2.0, reported by apudiu. See `SECURITY.md` and the security
docs page for 5.2.0 workarounds.

- GHSA-gg5j-wcw2-v78r (high): public wildcard subscriptions no longer receive `private-*`,
  `presence-*` (including encrypted and cache variants), `#server-to-user-*`, or user-limited
  channels, on any node.
- GHSA-r5q6-rw3h-q24r (high): `resume` only replays channels the connection is subscribed to and
  always applies subscription filters. Positions sent before a private/presence subscribe
  completes are parked (100 per connection, 30 s) and replayed after `subscription_succeeded`.
  Failures for unreadable channels use `code: "not_subscribed"` without stream metadata, and
  positions without `stream_id` use the hot buffer only.
- GHSA-4795-c9wj-3q58: a presence subscribe without `channel_data`, or an oversized multi-byte
  `filter.events` name, returns an error frame instead of panicking the connection task.
- GHSA-xfrj-v26g-242j: `/stats` and `/operator/stats` require a Pusher-signed request and report
  only the signing app. `/up/{appId}` answers exactly like `/up` and never creates metric labels
  from the path.
- Webhook transport errors no longer include the endpoint URL in logs or
  propagated errors.

### Added

- App secrets at rest (#527): with `SOCKUDO_APP_SECRET_ENCRYPTION_KEY` or
  `SOCKUDO_APP_SECRET_ENCRYPTION_KEY_FILE` set, the MySQL and PostgreSQL app
  managers store secrets AES-256-GCM encrypted in a new `secret_enc` column,
  bound to the app id. Plaintext rows keep working. `sockudo
  --encrypt-app-secret <APP_ID>` prints the column value for a secret on stdin.
- Disabled or deleted apps (#526): each node closes the live connections of
  apps that are now disabled (`4003`) or deleted (`4001`) every
  `app_manager.availability_check_interval_seconds` (default `15`, `0` off).
- Paced shutdown (#528): `shutdown_close_delay_ms` and
  `shutdown_close_spread_ms` (default `0`) delay and spread the `4200` closes
  across the grace period. `@sockudo/client` adds `retryJitterMs`.
- `SECURITY.md` with private vulnerability reporting instructions (#529).
- `redis_health_check_attempts` (`REDIS_HEALTH_CHECK_ATTEMPTS`, default `2`) retries the
  standalone Redis and Redis Cluster adapter `PING` in `/up` and `/ready` within
  `health_check_timeout_ms`, so one dropped `PING` no longer fails a readiness probe. Startup
  fails if the timeout cannot fit 250 ms per attempt plus 100 ms between attempts (#625).

- Redis Cluster adapter: broadcast bucketing spreads broadcast fan-out across
  shards. `adapter.cluster.broadcast_buckets` (1–64, default `3`, set to the
  shard count) publishes each broadcast to one hash-tagged channel per bucket,
  and each node subscribes to exactly one. `adapter.cluster.broadcast_mode`
  (`legacy` default, `publish_both`, `subscribe_bucket`, `bucketed`) sequences
  the live migration; any adjacent pair of modes delivers each broadcast exactly
  once, so move one step per rollout. Non-legacy modes require
  `use_sharded_pubsub = true` and a prefix without `{` or `}`. Env overrides:
  `ADAPTER_CLUSTER_BROADCAST_MODE`, `ADAPTER_CLUSTER_BROADCAST_BUCKETS`.
- Metrics: `sockudo_ws_control_frames_total{frame_type}` counts control frames
  (pong, acks, errors, auth, cache miss, delta negotiation, history) sent
  through the connection handler, and `sockudo_ws_message_bytes` is a
  histogram of published message size (64 B to 1 MiB buckets), observed once
  per message on the origin node.

- Official Rust realtime client `sockudo-client` in `client-sdks/sockudo-rust`
  (Protocol V1/V2, all channel types, recovery, delta, filters, tokens, JSON /
  MessagePack / Protobuf, permessage-deflate). Its CI runs a live suite against
  a server built from source, with and without WebSocket compression.

### Changed

- `/up`, `/ready`, and `/up/{appId}` health probes no longer increment
  `sockudo_http_calls_received_total` or the HTTP byte counters; the counters
  now reflect REST API traffic only.
- OpenTelemetry crates updated to 0.33.1 (`tracing-opentelemetry` 0.34.0). OTLP
  exports retry failed batches by default (3 retries, upstream exponential
  backoff); `[opentelemetry] max_retries` or `SOCKUDO_OTEL_MAX_RETRIES` changes
  that, and `0` disables retries. Schemeless gRPC endpoints now default to
  `https://`; set `OTEL_EXPORTER_OTLP_INSECURE=true` for plaintext.
- **Breaking:** on the client-facing listener, unsigned `GET /stats` and `GET /operator/stats`
  requests are rejected and the response lists only the signing app, and `GET /up/{appId}` no
  longer returns `404` for unknown apps or `503` for disabled apps. The unsigned cross-tenant
  `GET /stats`, `GET /usage`, and the app-specific `GET /up/{appId}` are now served on the
  internal metrics listener (default port `9601`); the dashboard reads them there.
- `resume_success` may include a `pending` channel list, followed by a per-channel
  `resume_success` once a parked channel is replayed. Live messages published during that
  subscribe and replay are held and released after the replay, without duplicates.
- An explicit `--config` file that fails to load now exits with status 1, and
  an existing auto-discovered `config/config.toml`/`config.json` that fails to
  parse is fatal too, instead of silently falling back (#520).
- `[app_manager] driver` accepts `postgres`/`postgresql` (and `surreal`,
  `scylla`) in config files (#521).
- `[database.postgres]` defaults to port `5432` and user `postgres` (#524).
- The fresh SQL schemas no longer insert the demo app with public credentials;
  it moved to dev/test-only `900_dev_seed_app.sql` (#522).
- SurrealDB client upgraded to 4.0. It requires a SurrealDB 4.x server; a 4.0
  server converts a 3.x datastore one-way on first start, so back it up first.

- `sockudo_ws_messages_sent_total` now counts application deliveries on every
  node. Before, only the node that received the publish counted, and only its
  own sockets, so horizontal deployments undercounted fan-out. Control frames
  such as `pusher:pong` and `subscription_succeeded` are no longer counted as
  messages. Expect the rate, and `sockudo_socket_transmitted_bytes`, to jump
  after upgrading on multi-node deployments. A publisher built without a local
  adapter no longer counts cluster-wide recipients.

- The Redis Cluster adapter transport no longer sets `RandomReplicaStrategy`
  read routing. It issues no read commands, so the setting only opened idle
  connections to every replica.
- Web Push VAPID signing and RFC 8291 payload encryption no longer go through
  `web-push-native`; `sockudo-push` now uses `p256` 0.14 and `ece-native` 0.5
  directly (same wire format, `aes128gcm` content encoding unchanged). This
  upgrades the transitive `crypto-bigint` dependency from 0.5.5 to 0.7.9 and
  `ctutils` to 0.4.5, clearing RUSTSEC-2026-0387 and RUSTSEC-2026-0385 timing
  side-channel advisories.
- OTLP `zstd` compression links patched `zstd` 0.13.4 / `zstd-safe` 7.4.0, which
  backport the fixes for RUSTSEC-2026-0391, RUSTSEC-2026-0398 and
  RUSTSEC-2026-0403; the `deny.toml` ignores are removed. Only
  `zstd::bulk::{compress, decompress}` is reached; the streaming, `Seekable`,
  `InBuffer` and `OutBuffer` APIs are not used, and the gRPC path uses `zstd`
  0.14.3 via `tonic` 0.14.8.
- Failed webhook deliveries are now retried by the queue backend instead of
  being acknowledged and lost. All drivers apply their normal retry and
  dead-letter policy (`queue.reliability.max_attempts`, default 5). Receivers
  may see duplicate POSTs when one of several endpoints fails; make them
  idempotent.
- SQS: failed jobs are released with exponential backoff
  (`queue.reliability.retry_*`) instead of immediately. This also applies to
  push stage queues on SQS. At startup Sockudo reads the `webhooks` queue's
  `RedrivePolicy`. With one, `maxReceiveCount` bounds delivery. Without one,
  Sockudo logs a warning and deletes a failing job after `max_attempts`
  receives. Set `QUEUE_SQS_REQUIRE_REDRIVE_POLICY=true` to fail startup instead.
- SQS: a failed visibility renewal no longer aborts the in-flight delivery.
- A client's reply to the server's Close frame no longer removes the socket
  from presence immediately. The last-leave webhook now waits out the presence
  lease (`presence.v2_ungraceful_timeout_seconds` for Protocol V2,
  `presence.ungraceful_timeout_seconds` for V1, which defaults to 0), as it
  already did when the reader was cancelled first; which one won was a race.
  A client that closes on its own still leaves at once.
- Dependency advisories: `url` 2.5.9 (RUSTSEC-2026-0592), `rustix` 1.1.6
  (RUSTSEC-2026-0486), and `wasmtimer` 0.4.5, which drops `pin-utils`
  (RUSTSEC-2026-0441). `chrono`, `humantime` and nine `heapless` advisories have
  no fixed release on any reachable path (`surrealdb` 4.0.1, `iggy` 0.12 and
  `rmcp` 3.10 are already newest), so `.cargo/audit.toml` ignores them.
  `cargo audit` is clean.

### Fixed

- After a Redis outage, the Redis and Redis Cluster adapters no longer answer publishes with
  `200` while delivering them only to the publishing node (#566). While its Pub/Sub
  subscription was down a node expired its peers and took the single-node shortcut, and
  listeners backed off up to 10 s before resubscribing; in a 3-node repro, 111 of 238 publishes
  after Redis returned were missed by some node. A node with a lost subscription (with Redis
  Cluster, any shard's) no longer trusts an empty peer list, so a broadcast that cannot reach
  Redis fails; on restore it heartbeats at once and publishes cross-node for `node_timeout_ms`
  while peers reappear. Listener retries start at 100 ms and cap at 1 s.
- A WebSocket Close frame that failed to write is no longer reported as sent, a Close whose
  caller went away no longer leaves the socket live (later retries returned `AlreadyClosing`),
  and drain accounting no longer counts a writer failure from before the drain as a shutdown
  write failure. The writer, session cleanup, and drain logs and metrics now read one recorded
  terminal cause (#591).
- Paced shutdown (`shutdown_close_delay_ms` / `shutdown_close_spread_ms`) no longer logs
  `failed to close websocket` for sockets that disconnect before their scheduled `4200`.
  The drain snapshots socket IDs and resolves each at its turn, skips writers whose
  cancellation token already fired, and bounds each close to 5 s. A slow close can no
  longer delay later batches, and peer transport resets are logged at debug instead of
  error.
- History reads, rewind, and cold recovery no longer return entries older than the channel's
  `retention_window_seconds` while they wait for the purge job (#536). Pages that drop expired
  entries report `truncated_by_retention: true` and `complete: false`, and a cold resume that
  needs an expired entry fails with `position_expired`. `continuity.oldest_available_*` is null
  when the oldest stored entry has expired, instead of naming an entry reads skip.
- Recovery no longer stops at the local replay tail when durable history is enabled, versioned
  messages are off, and the resume has a matching `stream_id`. If the hot replay ends before the
  durable reserved head, recovery reads durable history; cold recovery waits up to 500 ms for the
  reserved serial to commit and otherwise rejects the resume with `persistence_unavailable` /
  `durable_history_write_in_flight` (#535, #563). Messages held during the resume now pass the
  same subscription filters as live fanout.
- Connection admission now reserves the node and per-app slots under the
  capacity mutex before registering the socket. `max_connections` and
  `policy.limits.max_connections` were checked against a socket count that
  excluded upgrades still registering (which await app lookup), so a burst of
  concurrent connections could exceed either limit. Both limits are now exact,
  and a per-app quota rejection sends the documented `4004` error frame instead
  of closing silently.
- Delta compression is refused on MessagePack and Protobuf connections.
  Delta bases are the server's JSON serialization of each message, which a
  binary-format client never receives and cannot reproduce, so every delta
  failed its checksum (Fossil) or decoded to wrong data (VCDIFF, which has no
  checksum). `enable_delta_compression` and per-subscription `delta` settings
  on those connections now answer `delta_compression_enabled` with
  `{"enabled": false, "reason": ...}` and messages are sent in full.
- A per-subscription `delta: false` on a socket that had not enabled delta
  compression created enabled delta state for the socket, turning deltas on
  for every other channel it subscribed to. The opt-out is now recorded
  without enabling the socket, and a later `enable_delta_compression` or
  per-subscription opt-in keeps it (the enable used to discard earlier
  per-channel settings).
- `presence_update` with an object `data` on the JSON wire format (as the
  .NET and Swift clients send it) was rejected with "presence_update channel
  is required": the frame decoded as structured data, which lifted `channel`
  out of the payload the handler reads. The handler now restores it.
- Per-app HTTP API rate limits (#534): `max_backend_events_per_second` and
  `max_read_requests_per_second` are now enforced on the signed HTTP API through
  the configured `[rate_limiter]` driver (key prefix `rl_app:`). Publishes cost
  one unit per event (batch events count per event); signed `GET`/`HEAD` reads
  cost one unit each. Over-limit requests answer `429` with `Retry-After`. Unset
  or `0` limits are unlimited; a limiter backend outage fails open.
- The memory rate limiter no longer counts denied requests, matching the Redis
  drivers: an oversized `batch_events` request is rejected without consuming the
  app's budget, so subsequent publishes in the same window still succeed.
- Signed HTTP API requests for a disabled app return `403` (`ApplicationDisabled`) after signature
  verification. With a secret-encryption key configured, the Redis app cache stores an empty
  `secret` plus a sealed `secret_enc` instead of the plaintext secret, and replaces legacy
  plaintext entries on the next lookup (#526, #527, #546).
- Ably AI Transport `rewind` accepts a message serial (a publish ack's `serials` value, which
  contains `:`), replays `(target, attach high-water]` through the version store, and includes
  updates and later appends to older messages. It returns `90003` for an unknown or expired
  serial, a replay gap, or continuity it cannot verify; `90004` above 1,000 messages; `90005`
  for a serial from another stream; and `40000` when versioned messages are disabled. Ably
  clients receive these as `errorReason` on an `ATTACHED` response (#545).
- Ably AI Transport accepts the upstream `extras.ai.codec` id string (up to 256 bytes) as well as
  the legacy header map, and `null` values in `extras.headers`. JSON and MessagePack carry nulls;
  Protobuf omits those keys, and older Protobuf nodes ignore the new codec id until all nodes are
  upgraded. `@ably/ai-transport` publishes failed with `40000 Invalid extras` after the 2026-11-02
  wire change (#519).
- A ping or pong received after the server sent its Close frame no longer marks
  the connection active again, which allowed sends after the Close.
- Push queue work can run on standard SQS queues (`QUEUE_DRIVER=sqs`). The push queue attached a
  deduplication key to every job, which standard SQS rejects (`SQS deduplication keys require a
  FIFO queue`), so every push enqueue failed. It now sends the key only to backends that
  deduplicate. Delays longer than SQS's 15-minute limit (scheduled sends, long provider
  retry-after) are sent as 15 minutes, and a job that arrives before its `not_before` time goes
  back to SQS for the rest of the wait, counted in `sockudo_push_queue_local_requeued_total` with
  `reason="not_before_deferred"`.
- SQS FIFO queues are rejected for push at startup. FIFO queues have no per-message delay, so
  scheduled sends, nacks with a retry time and local-capacity requeues all failed with `SQS FIFO
  queues do not support per-message delay`. The SQS driver now reports `delayed_delivery = false`
  for FIFO queues.
- The Pulsar queue driver no longer reports every enqueue as failed. It called `send_batch()` on a
  producer built without batching, which always returns `not a batching producer` after the
  messages were already sent, so webhook and push callers saw errors for delivered jobs and
  retried them.
- The Pulsar queue driver supports per-job delay (`delay_ms`) through Pulsar's native delayed
  delivery and reports `delayed_delivery = true`, so push scheduled sends and retries run on
  `QUEUE_DRIVER=pulsar`.
- Push refuses to start on queue backends without per-message delay (`nats`, `rabbitmq`, `kafka`,
  `iggy`, `google-pubsub`). Every delayed push enqueue (scheduled sends, retries, nacks,
  local-capacity requeues) failed there with `queue backend X does not implement Queue v2 job
  options`; before the deduplication fix above, every push enqueue did.
- Push refuses to start when `push.queue_driver` does not match `queue.driver`. Push queue work
  always ran on the `[queue]` backend, so `PUSH_QUEUE_DRIVER=sqs` with `QUEUE_DRIVER=redis` ran
  push on Redis while reporting SQS. The shipped `config/config.toml` paired
  `push.queue_driver = "redis"` with `queue.driver = "memory"`; it now sets
  `push.queue_driver = "memory"`, which is node-local like the queue it ran on before.
- Push queue message IDs are now random (`push-<uuid>`) instead of a per-process counter. Nodes
  sharing a push queue backend, or a node restarted while its earlier jobs were still queued,
  handed out the same IDs; the Redis and memory backends rejected the second enqueue with
  `queue job ID ... already exists with a different payload` (surfacing as intermittent push
  publish `500`s, failing planner and dispatch ticks, and later queue-age `429`s), and SQS FIFO
  silently dropped the second job.
- Nacked or locally deferred push queue jobs are requeued under a new message ID. Reusing the
  original ID while the backend still held that job made Redis and the memory queue reject the
  requeue, so the backend retried the original on its own backoff instead: the requested retry
  time and push `attempt` were ignored, and deferrals (scheduled provider retries, open circuit
  breakers, rate limiting) used up backend attempts until the job moved to the backend
  dead-letter queue, outside the push dead-letter list and replay API.

### Performance

- Non-delta fanout enqueues prepared payloads with a plain loop instead of one future and
  semaphore permit per subscriber: 156 → 20 ns per subscriber at 64 sockets and 316 → 76 ns at
  2,048, with no allocations per fan-out (#628).
- V2 fanout for non-delta sockets encodes a message once per `(append mode, wire format)` group
  and shares a refcounted `Bytes` across sockets instead of encoding it per socket. In the
  encoding benchmark, a 64 KB JSON message to 1,000 sockets drops from 3.06 ms to 13.1 µs;
  MessagePack drops from 5.00 ms to 14.9 µs. These sends now use the broadcast queue budget and
  honor `max_bytes` when configured (#586).
- V2 fanout skips the per-subscriber channel-state scan when tag filtering is disabled, so it no
  longer projects the message document for JMESPath predicates.
  `apply_subscription_predicates_in_place` drops from 4.6% to 1.4% of server CPU samples in the
  2,000-client probe (#560).
- Idle Protocol V2 connections use about 70% less resident memory in the idle-connection
  benchmark. The outbound queue allocates blocks on demand, per-socket maps use 4 shards, and the
  new `[websocket] read_buffer_size` / `WEBSOCKET_READ_BUFFER_SIZE` (default `2048`, minimum
  `1024`) sets the starting receive buffer. Larger frames grow it and it shrinks back when the
  connection is quiet (#556).

## [5.2.0] - 2026-10-22

Protocol V1 Pusher compatibility is unchanged. The `iggy` driver needs Apache Iggy server 0.9 or
newer (see Changed); every other new capability is opt-in. Graceful shutdown now drains presence
and webhook work, so process supervisor timeouts may need to grow.

### Added

- Apache Iggy VSR cluster support for the `iggy` adapter and queue. The Iggy SDK now follows the
  cluster leader, fails over to the surviving replicas when its node disappears, routes polls
  and offset commits to the partition primary, and rejoins queue consumer groups after
  membership loss. `cluster_seeds` (`IGGY_CLUSTER_SEEDS`) lists extra replicas tried in order
  when the `connection_string` node is down at startup; `connect_timeout_ms`
  (`IGGY_CONNECT_TIMEOUT_MS`, default 2 s) bounds the TCP dial to each. `failover_timeout_ms`
  (`IGGY_FAILOVER_TIMEOUT_MS`, default 15 s) lets broadcast and queue publishes, and sign-in to
  a reachable seed, wait out a leader election instead of failing. `durability` and
  `consumer_offset_durability`
  (`IGGY_DURABILITY`, `IGGY_CONSUMER_OFFSET_DURABILITY`, with `ADAPTER_`/`QUEUE_` overrides)
  choose `replicated` (default) or `persisted` for topics Sockudo creates. Both components log
  the discovered cluster topology at startup. `docker-compose.iggy-cluster.yml` runs three Iggy
  replicas with three Sockudo nodes.

### Changed

- **Breaking for `iggy` deployments:** the Iggy SDK moves from 0.10 to 0.11, which requires
  Apache Iggy server 0.9 or newer. Iggy 0.8.x servers and 0.9 servers do not share a wire
  protocol, and Iggy 0.9 starts from a fresh data directory, so upgrade the Iggy servers before
  rolling out this Sockudo release. The bundled compose files pin `apache/iggy:0.9.0`, set
  `IGGY_PATH` (0.9 renamed `IGGY_SYSTEM_PATH`), set `IGGY_NODE_ADVERTISED_ADDRESS` (0.9 refuses
  a wildcard bind without one), and use a fixed shard count because the 0.9 default NUMA
  allocation fails on Docker Desktop.
- Sockudo now creates every Iggy topic it uses itself, with the configured durability, instead
  of letting the producer create it with SDK defaults.
- Iggy publishes, health checks, and producer setup run on their own task. A timeout, or a
  caller that goes away, ends the wait but never cancels the SDK call. A cancelled call that was
  signing in after a dropped connection left the client permanently disconnected: with a
  three-replica cluster and the leader killed, a Sockudo node failed every cross-node publish
  until restarted.
- On SIGTERM, existing WebSocket connections are closed with 4200 immediately, before
  `shutdown_grace_period` starts, while the listener stays open for the grace period. 5.1.0 sent
  the 4200 only after the grace period, so a pod killed during the drain window (SIGKILL at
  `terminationGracePeriodSeconds`, OOM, node failure) or behind a load balancer with a shorter
  deregistration delay never delivered it, and clients did not reconnect right away.
- Authentication failures on incoming socket messages (bad signature, unknown key) are logged at
  `warn` instead of `error`. The client still receives `pusher:error` and keeps its connection.
- The official Docker images build with Rust 1.99. Dependencies are updated, including `rustls`
  0.23.46 for a `cargo deny` advisory, `rustls-webpki` 0.103.16 and `webpki-roots` /
  `webpki-root-certs` 1.0.10 so TLS clients no longer trust distrusted emSign intermediates
  (RUSTSEC-2026-0381, RUSTSEC-2026-0382, RUSTSEC-2026-0383), `redis` 1.7.1, `tokio` 1.54, `hyper` 1.12, `rmcp` 3.6,
  `lapin` 4.12, `scylla` 1.9, `surrealdb` 3.3.4, `google-cloud-pubsub` 1.7, and the AWS SDK
  (`aws-config` 1.13). `cargo audit` now passes with no ignored advisories.

### Fixed

- Graceful shutdown waits for socket cleanup, presence leases, and delayed lifecycle webhooks
  before flushing the final webhook batch and stopping queue/cache dependencies. Previously,
  `member_removed` could disappear when its normal lease/delay or batch interval outlasted the
  listener grace period. The drain uses a separate `queue.reliability.shutdown_timeout_ms`
  budget (30 seconds by default), retains normal reconnect suppression, waits for memory-queue
  work to finish, and warns when the budget expires. Process supervisor timeouts must cover
  this drain and queue worker shutdown in addition to listener grace and teardown.
- Rate limiting ignores both forwarding headers when `trust_hops = 0`. Deployments that
  previously relied on `X-Real-IP` at zero must explicitly configure trusted proxy forwarding
  and restrict direct server access. Short, invalid, or duplicated forwarded chains fall back
  to the socket peer; diagnostics contain no header contents. Proxy examples now distinguish
  NGINX's one appended entry from Google's two appended entries.

- The memory cache driver honors the TTL passed with each write. It ignored it and kept every
  entry for the cache-wide `cache.memory.ttl` (300 seconds by default), so short-lived keys
  outlived their purpose: `GET /apps/{appId}/channels` served a listing cached for 2 seconds for
  up to five minutes (for example `filter_by_prefix=presence-` kept returning no channels after
  presence channels existed), and idempotency claims, orphan claims, and counters lasted longer
  than requested. `cache.memory.ttl` is now the default for writes without a TTL and the upper
  bound for longer ones; with both at 0 an entry does not expire, as with Redis. The cache's
  `ttl()` reports an entry's remaining TTL instead of the cache-wide value, and entries synced
  from the fallback memory cache to a recovered primary keep their remaining TTL.
- A Sockudo node using the `redis` or `redis-cluster` adapter no longer goes permanently deaf
  to its peers when Redis disappears without closing the connection and comes back on the same
  address, as during a managed Redis resize or a network partition. The subscriber connection
  only reads, so nothing ever failed on it, while publish connections reconnected on their next
  write: each node kept publishing but received nothing, saw no peer heartbeats, answered
  `/channels` from local data only, and stopped delivering cross-node broadcasts until it was
  restarted. Sentinel's resubscribe on primary change did not cover it. The subscriber
  connection is now PINGed every `pubsub_ping_interval_ms` (`[adapter.redis]` and
  `[adapter.cluster]`, default 10 s, `0` disables). A PING that fails or gets no answer within
  one interval logs a warning, increments `sockudo_horizontal_transport_reconnections_total`,
  and resubscribes.
- A newly started Sockudo node with cluster health enabled no longer drops its cross-node
  broadcasts until a peer's heartbeat arrives. A node learns about peers only from their
  heartbeats, so for up to one heartbeat interval (10 s by default) it counted itself as the
  only node and took the single-node shortcut. Peers then missed every event published through
  it, with any horizontal adapter. Peers now answer a new node's heartbeat immediately, a node
  starts heartbeating only once its listeners are up, and a node with no known peers keeps
  publishing until a full node timeout passes without hearing one.
- Connections no longer leak after a Protocol V1 pong timeout (close 4201). Disconnect cleanup
  marks a connection `disconnecting` and then awaits; the activity-timeout task ran it inline
  and aborted itself on the way, so cleanup could stop half-done. The connection then
  stayed in the adapter and its presence channels for good: `sockudo_connected` drifted above
  the real socket count, memory grew with it, and presence channels kept ghost members whose
  `member_removed` never fired. Disconnect cleanup now runs in its own task, so it finishes even
  when its caller is cancelled. `tests/load/pong-timeout-leak.mjs` reproduces the leak (13 of
  24,000 timed-out connections on 5.1.0 with the Redis adapter, none after the fix).
- During graceful shutdown, `/apps/{appId}/events` and `/apps/{appId}/batch_events` requests on
  a node without a horizontal adapter are rejected with HTTP 503, code `draining`, and
  `Retry-After` set to `shutdown_grace_period` (at least one second). Previously they were
  acknowledged with 200 while the node's sockets were closing, so the event reached no
  subscriber and the publisher could not tell. Publishers can now retry against a healthy
  instance. Requests admitted before the shutdown signal are unaffected.
- OpenTelemetry exports the configured `service_name`. The SDK's default resource detector ran
  after the configured attributes and replaced the name with `unknown_service:sockudo` whenever
  `OTEL_SERVICE_NAME` was unset. `OTEL_RESOURCE_ATTRIBUTES` and `OTEL_SERVICE_NAME` still take
  precedence over the configuration, in that order.
- OpenTelemetry no longer exports a root span for every readiness probe (`/up`, `/ready`) and
  Prometheus scrape (`/metrics`). The HTTP server span already skipped these paths, but the `up`
  and `metrics` handlers opened `info` spans of their own; they are now `debug`.
- Release builds export the horizontal adapter's consumer spans (`sockudo broadcast receive`,
  `sockudo request receive`), so a publish's trace now continues on the nodes that deliver it.
  They were `trace` spans, and builds that include surrealdb (the `full` feature, and so the
  official images) cap `tracing` at DEBUG through surrealdb's `release_max_level_debug`, which
  compiled them out. They are now `debug`. They also skip messages a node drops unprocessed (its
  own, and requests targeted at another node) and the cluster's periodic upkeep (heartbeats, and
  channel-count gossip with `aggregate_counts`), each of which would otherwise start a new root
  trace on every node. The filter directive Sockudo adds when traces are enabled is now
  `sockudo_telemetry=debug`, which also removes a startup warning about TRACE directives that
  are disabled statically.
- Presence channels report the member a socket joined each channel with when it leaves. A socket
  that joined `presence-a` as `anna:tab1` and `presence-b` as `anna` reported the socket-wide ID on
  unsubscribe and disconnect, so `member_removed` webhooks could not be matched to their join and
  Pusher clients kept a stale member. Remaining connections are counted per channel membership,
  preserving first-join/last-leave across tabs with different identities, and a repeated
  unsubscribe emits a leave only when a subscription was actually removed.

### Performance

- Idle WebSocket connections use about 43% less resident memory (68 KiB to 39 KiB per connection
  with 10,000 idle connections). Setup, message handling, error, and disconnect steps are boxed,
  so their state is allocated only while they run instead of for the life of the connection.

## [5.1.0] - 2026-09-30

Protocol V1 Pusher compatibility is unchanged. All new capabilities are opt-in and keep their
existing defaults.

### Added

- Model Context Protocol server. The new `sockudo-mcp` crate (built on the official `rmcp` SDK)
  exposes scoped tools, `sockudo://` resources, prompts, and argument completion for channels,
  publishing, durable history, versioned messages, annotations, presence history, push, and
  operations. The `sockudo` binary embeds it behind the `mcp` Cargo feature and `[mcp]` config
  (Streamable HTTP on `/mcp` or a dedicated port, bearer tokens with `read`/`write`/`admin`
  scopes and app allow-lists, per-token rate limits, audit logs, `mcp_*` Prometheus metrics),
  driving its own API router in-process. The standalone `sockudo-mcp` binary serves stdio or HTTP
  against a remote deployment.
- Full OpenTelemetry support: OTLP traces, metrics, and logs over gRPC, HTTP/protobuf, or
  HTTP/JSON, with W3C trace-context and baggage propagation through HTTP, WebSockets, horizontal
  fanout, durable queue jobs, webhooks, and push-provider requests. Local logs and Prometheus are
  preserved; standard `OTEL_*` controls, Helm values, and a Compose collector overlay are included.
- Apple Live Activities: token-based push-to-start, update, and end, iOS 18 broadcast channels
  with signed create/read/list/delete APIs, APNs payload and header validation, bounded HTTP/2
  pooling, retries, and metrics, plus typed helpers across the official server SDKs and the
  Swift, Flutter, JavaScript, and .NET clients.
- Feature-gated OMQ horizontal adapter (`adapter.driver = "omq"`) using a brokerless PUB/SUB mesh
  for broadcasts, requests, responses, and per-node targeted requests.
- Opt-in memory-pressure admission control that rejects new native and Ably WebSocket connections
  under cgroup v1/v2 or explicit byte limits while keeping established sessions, with an
  `/accept-traffic` endpoint and shedding metrics.
- `/ready` readiness endpoint with configurable connection-capacity hysteresis, independent of
  `/up` dependency health.
- Dashboard account page with password self-service, administrator resets, and optional per-user
  TOTP with recovery codes.
- First-party `sockudo/laravel` broadcasting package for Laravel 12 and 13.
- `reconnectJitter` option across the JavaScript, .NET, Flutter, Kotlin, Python, and Swift
  clients (defaults to 0, preserving existing delays), and typed connection and channel event
  listeners in the Kotlin client.
- Helm chart support for config from a Secret, deployment strategy, raw HPA metrics, and Redis
  Sentinel values.
- `request_type` label on horizontal adapter promise counters, `node_count` in request timeout
  warnings, and counters for bounded sharded Pub/Sub fan-in drops.

### Changed

- Raised the minimum supported Rust version to 1.95, which `sockudo-ws` 3.0.0 requires
  (`Atomic*::try_update`). The musl release binaries build on the declared minimum.
- Upgraded `sockudo-ws` to 3.0.0. The removed 256-byte compression window maps the legacy
  `window256b` config value to the 1 KB window instead of disabling compression.
- Mutable-message appends can store bounded, versioned chunks across PostgreSQL, MySQL, DynamoDB,
  ScyllaDB, and SurrealDB, removing quadratic write volume on long appends. The persisted format
  marker defaults off; explicit maintenance commands enable, preflight, and roll back the format.
- When the binary is built without the `versioned-messages` feature, `[versioned_messages]` and
  `[annotations]` settings now log a startup warning and are disabled instead of failing every HTTP
  publish.

### Fixed

- Redis Sentinel deployments now follow a primary failover without a restart. Each
  Sentinel-backed client polls Sentinel for the current primary, drops cached connections when it
  moves, and wakes the adapter's Pub/Sub listener to resubscribe. Previously the cache (and with
  it `/up`), rate limiter, and delta coordinator stayed pinned to the old primary, so every pod
  became NotReady until restarted.
- WebSocket connections now finish the peer Close handshake before cleanup, so clients receive a
  clean close instead of 1006 on the native and Ably read loops.
- `POST /events` accepts object `data` again instead of returning 422.
- Restored `cargo install sockudo` outside the repository by gating Tokio unstable metrics, and
  made the bundled Docker configuration start with node-local drivers.
- Allowed `,` and `;` in Pusher-compatible channel names.
- Decoded binary Ably annotation payloads through the shared base64 normalization.
- Retried Redis Cluster startup discovery with backoff, forwarded the Redis Cluster ACL username,
  inherited `database.redis.cluster` seeds for the queue when `queue.redis_cluster.nodes` is unset,
  and reused a dedicated Redis health connection instead of one per probe.
- Expired dead horizontal nodes locally regardless of leader or broadcast state.
- Extended `resolve_time` histogram buckets to cover the request timeout.
- Closed DynamoDB history, replay, and latest-version pagination gaps and rejected oversized
  append rollbacks before rewriting records.
- Moved Kotlin client callbacks off the WebSocket reader thread and lowered its JVM target to 17.

### Performance

- Indexed mutable version-store operations (latest version, identity, receipts, append counts, and
  open streams) across memory and SQL backends, cutting memory batch p50 at 1,024 revisions from
  about 1 ms to about 45 µs and SQL append-count lookups to a single counter row.

## [5.0.1] - 2026-08-21

### Fixed

- Started the Ably realtime push worker only when compatibility and its local provider capability
  are active, preventing repeated unsupported-stage warnings, and compiled the standard Docker
  image with the in-process `monolith` push workers. Fixes #400.

## [5.0.0] - 2026-08-17

### Breaking Changes

- AI Transport now uses the Session/Run public vocabulary. The TypeScript SDK renames the
  Turn-named APIs and types, writes `run-continue` instead of `turn-continue`, and exposes the
  four-arm run lifecycle (`start`, `suspend`, `resume`, and `end`). Existing `turn-continue`
  history remains readable for migration compatibility.
- The coordinated SDK release advances additive packages to 2.2.0. AI Transport and the Swift
  client advance to 3.0.0 for their breaking public API and actor-isolation changes.

Protocol V1 Pusher compatibility remains unchanged. The new Ably facade is opt-in and does not
alter the native `/app/{appKey}` route.

### Added

- Opt-in `ably-compat` REST and WebSocket facade with JSON and MessagePack realtime support,
  capability auth, presence, history, rewind, recovery, mutable messages, annotations, selected
  push-recipient APIs, and AI Transport interoperability. The supported claim excludes Live
  Objects and non-WebSocket realtime transports.
- Pinned Node, Chromium, Go, strict-completeness, and AI Transport compatibility suites plus a
  released-binary verification workflow and evidence scorecard.
- Deterministic Sockudo simulator, storage and upgrade fault injection, failure shrinking,
  outside-in binary chaos tooling, distributed correctness probes, and expanded fuzz targets for
  protocol and durable-state boundaries.
- `POST /apps/{appId}/users/{userId}/force_reconnect`, with matching helpers across all nine
  server SDKs.
- Per-node connection capacity limits, configuration-file `${VAR}` substitution, expanded
  deployment guides, Caddy support, and a broader operator dashboard.
- AI Transport steering, step lifecycle, run continuation, configurable header ceilings, and
  recovery-aware branching/tool-result handling in `@sockudo/ai-transport`.

### Changed

- Queue backends use the Queue V2 worker model, Redis blocking behavior is bounded, and Iggy
  batches offset commits for higher throughput.
- Push admission, retry, dead-letter handling, provider failure classification, queue-age
  backpressure, cleanup, repair, and durable status coordination now fail closed and expose
  stronger operational controls.
- Logging across the Rust workspace uses structured tracing fields with stable messages and safer
  content handling.
- Client SDKs share bounded reconnection behavior and corrected capability-token refresh,
  expiration, and revocation handling.
- Swift client coordination moved from `MainActor` to the dedicated `SockudoActor` to avoid
  blocking the main thread while preserving serialized state access.

### Fixed

- Applied `database.redis.master_tls` private-CA and mutual-TLS settings to direct Redis and Redis
  Cluster connections across the adapter, cache, queue, rate limiter, and delta coordinator; cache
  and rate limiting now use native Sentinel topology instead of passing an unsupported Sentinel URL.
- Made Redis sliding-window admission atomic and safely retried one dropped-connection failure with
  an idempotent member ID, preventing idle proxy disconnects from turning the next WebSocket
  handshake into HTTP 500.
- Updated the vulnerable `h2` dependency and made the NATS cross-node integration health assertion
  wait through transient reconnect states.
- Protocol V2 now uses the native nonce-based Ping/Pong heartbeat in `sockudo-ws` 2.0.1, lets the
  WebSocket engine provide native Pong responses, and closes missed Pong deadlines with code 4201,
  without running a duplicate application-level heartbeat. Protocol V1 and Ably compatibility keep
  their existing heartbeat behavior.
- Restored Protocol V1 frame handling, corrected native auth and presence behavior, and hardened
  Ably reconnect/recovery ordering and continuity failure handling. Explicit Ably channel serials
  remain authoritative on same-node resumed attachments, preventing already-seen messages from
  being mixed into durable recovery. Empty versioned channels now advertise position zero from the
  version store's stable stream identity instead of a history or hot-buffer stream that can
  conflict with the first versioned publish. Deployments without durable history filter the live
  recovery tail strictly after the client's channel serial and fail closed when buffered
  continuity cannot be proven.
- Suppressed repeated Ably ACKable protocol serials on the same resumed transport while allowing
  the first retry on a replacement transport, preventing duplicate processing and responses.
- Released socket rate-limit entries, token-expiry tasks, disconnect tasks, and stats-map guards
  promptly instead of retaining resources or holding guards across asynchronous work.
- Skipped expensive webhook channel-count queries when filters exclude the channel and fixed
  PostgreSQL user-status and JSON policy persistence edge cases.
- Corrected the React Native client entrypoint and stabilized SDK, parser, fanout, and compatibility
  CI lanes.
- Refreshed the JavaScript and PHP SDK release dependency graphs, documentation toolchain, and
  nested Rust SDK/benchmark lockfiles to patched versions with clean security audits.

### Performance

- Reduced avoidable clones and per-subscriber payload work in adapter fanout, recovery, presence,
  queues, webhooks, and the Ably compatibility facade.
- Added regression budgets for compatibility parsing, fanout grouping, recovery, and real-topology
  load evidence.

## [4.7.0] - 2026-06-28

### Added

- Coordinated SDK 2.1.0 release with Protocol V2 capability-token auth, presence updates,
  `until_attach` history, mutable-message helpers, append-rollup negotiation, and forward-compatible
  decoding across the official client SDKs.
- Forward-compatible webhook and mutation response handling across the official server SDKs.

### Fixed

- Kept V2-only versioned-message metadata out of Protocol V1 delivery.
- Corrected MySQL durable-history index sizing, Swift reconnect and delta-decoder behavior, and
  webhook hot-path allocation and filtering issues.

## [4.6.0] - 2026-06-17

### Added

- AI Transport GA readiness gates, including `scripts/ai-transport-ga-gate.sh`, the release
  readiness record in `docs/specs/ai-transport-ga-readiness.md`, and
  `config/ai-transport.example.toml` for release artifacts.
- Release-candidate evidence recorders for S14 fleet profiles, shared-Redis rolling upgrades, and
  the full in-repo SDK compatibility matrix.
- AI Transport wire-protocol v1 compatibility promise in
  `docs/specs/ai-transport-wire-protocol.md`.

### Changed

- Docker release builds now use the workspace Rust toolchain version and include the push,
  AI Transport, and benchmark workspace manifests during dependency-cache setup.
- Crates.io release publishing now includes the `sockudo-ai-transport` crate before downstream
  crates that can depend on it.
- The CI test suite now frees unused runner toolchains and avoids restoring cached `target/`
  artifacts so full-feature test builds do not exhaust GitHub runner disk space.

## [4.5.2] - 2026-06-13

### Fixed

- Published the `sockudo` binary crate release line after `4.5.x` library crates advanced independently on crates.io.
- Included the `sockudo-push` crate in the publish sequence so optional push features no longer block publishing `sockudo`.

## [4.5.1] - 2026-05-26

### Added

- Redis Cluster transport now supports targeted node request routing, per-transport reply inboxes, and optional sharded Pub/Sub for cluster-aware fanout.
- Metrics recorder access was modernized and the documentation surface was migrated to the new docs structure.
- CI can now be triggered manually with `workflow_dispatch` for recovery when GitHub drops automatic push events.

### Changed

- Long-running push provider workers keep their authentication context available across dispatch loops.
- Push signing now selects an explicit JWT crypto provider before creating provider tokens.
- Redis Cluster listeners use publishable shard-aware subscriptions for reliable cluster Pub/Sub delivery.

### Fixed

- Redis Cluster CI test services now advertise only the ports exposed by `docker-compose.test.yml`, keeping host-side transport tests reachable.
- Redis Cluster sharded Pub/Sub code was kept clippy-clean after the transport merge.

## [4.5.0] - 2026-05-18

### Added

- Optional push notification platform behind the `push` feature, with provider feature gates for FCM, APNs, Web Push, HMS, and WNS.
- Push HTTP/admin surfaces for device activation, registry management, channel subscriptions, async publish admission, status lookup, credentials, templates, schedules, feedback, and cleanup workflows.
- Durable push pipeline primitives including publish-log admission, fanout planning, provider delivery queues, weighted-fair dispatch, circuit breakers, retry/DLQ state, quotas, and stale-device cleanup.
- Push storage migrations for PostgreSQL, MySQL, DynamoDB, ScyllaDB, and SurrealDB, plus Web Push and APNs probe tooling.
- Push metrics, dashboard, benchmark, canary, and verification scripts for release-candidate operations.

### Changed

- Added `/live` and configurable `/up` subsystem timeout behavior for health checks.
- Improved horizontal presence and adapter performance with batched disconnect queries, local fast paths, per-node NATS delivery, and opt-in chunked presence sync.
- Started configured monolith push provider workers during server bootstrap.

### Fixed

- Prevent unsafe demo app and webhook configuration persistence during enabled-only app bootstrap.
- Send WebSocket error messages before closing status transitions.
- Replace per-request NATS inbox subscriptions with a shared wildcard subscription.
- Downgrade expected channel-closed adapter logs from warn/error to debug.

## [4.4.0] - 2026-04-29

### Added

- Protocol V2 message annotations with summary projections, raw annotation streams, HTTP annotation APIs, and operator metrics for reactions, receipts, moderation, and audit workflows.
- Annotation policy controls at app and namespace scope, including retained message-state requirements for annotated channels.
- Apache Iggy adapter and queue support, including durable transport configuration, operational docs, and local multinode verification tooling.

### Fixed

- Hardened Apache Iggy runtime lifecycle handling and broker partition semantics.
- Tightened annotation authorization, projection rebuilds, delivery behavior, and release-matrix test coverage.

## [4.3.1] - 2026-04-26

### Fixed

- Include `subscription_count` in filtered channel list responses when `info=subscription_count` is requested, instead of dropping matching channels with otherwise empty info maps.
- Use native WebSocket ping/pong frames for Protocol V2 idle heartbeats while preserving Protocol V1 `pusher:ping` / `pusher:pong` compatibility.
- Avoid attaching V2 recovery metadata to fallback heartbeat messages.

### Performance

- Use local socket counts for broadcast latency metrics when available, avoiding unnecessary distributed adapter round-trips.

### Tests / Hardening

- Added clustered Redis coverage for delta compression combined with wildcard subscriptions, tag filtering, durable message history, and presence history across multiple Sockudo nodes.
- Tightened clustered fanout waiting, namespace lookups, wildcard matching, presence-history dedupe, and in-memory cleanup paths related to V2 delivery.

## [4.3.0] - 2026-04-20

### Added

- Sockudo-native Protocol V2 mutable messages with stable message identity, preserved version history, and latest-visible history substitution.
- Realtime mutation delivery for `sockudo:message.update`, `sockudo:message.delete`, and `sockudo:message.append`.
- Own-versus-any mutation authorization tied to authenticated V2 identities, gated by new `message_update_own`/`message_update_any`/`message_delete_own`/`message_delete_any`/`message_append_own`/`message_append_any` connection capabilities.
- Client-facing mutable-message consumption guidance across in-repo SDKs, plus JS reducer helpers for replace-versus-concatenate handling.
- Durable history backends for mutable messages: MySQL, PostgreSQL, DynamoDB, ScyllaDB, and SurrealDB with full schema migrations under `ops/migrations/`.

### Fixed

- Include subscribing member in `subscription_succeeded` response for presence channels.
- Sync `active_channels` gauge from DashMap instead of increment/decrement to avoid drift under load.
- Cancel shutdown token on writer death in a way that does not break graceful shutdown or duplicate close frames (PR #220 reverted in #222).

### CI / Build

- Consolidated `cargo audit` ignores into `.cargo/audit.toml` (RUSTSEC-2023-0071, RUSTSEC-2023-0089, RUSTSEC-2025-0134, RUSTSEC-2026-0049).
- Fixed Docker `Test Docker Image` job on push by wiring `prepare` job outputs into its `needs:` list.
- Fixed Docker `Security Scan` job by granting `security-events: write` so SARIF uploads succeed.

### Compatibility Notes

- Release 4.3 mutable messages are V2-only Sockudo-native behavior.
- Protocol V1 remains strictly Pusher-compatible and never receives mutable-message mutation envelopes.
- Existing immutable history is not backfilled into mutable-message chains.

## [4.2.0] - 2026-04-11

### Added

- Durable channel history, rewind, and persistence-backed recovery across the HTTP API, runtime, metrics, and operator docs.
- Presence history and presence snapshot APIs, including retention/continuity metadata and multi-node history operations.
- Queue and app-manager coverage needed by the new history/recovery stack across Redis, SQL, DynamoDB, ScyllaDB, SurrealDB, and broker-backed deployments.
- Official client and server SDK support for presence history and presence snapshots, with proxy-backed client access and typed server-side helpers.

### Changed

- Docker, migration, and monitoring references were moved under `ops/` to match the repository layout used by the new history/recovery documentation.
- Release workflows now trigger from `master` as well as `main`.

## [4.0.0] - 2026-03-30

### Breaking Changes

#### Protocol & Event Naming
- **V2 clients receive `sockudo:` / `sockudo_internal:` event prefixes** instead of `pusher:`. V1 (default) remains fully Pusher-compatible — only connections opting in via `?protocol=2` are affected.
- **V2 message format includes `serial` and `message_id`** on every broadcast. V2 clients must handle these additional fields.
- **Binary wire-format negotiation is V2-only.** Clients may now negotiate JSON, MessagePack, or Protobuf encoding; V1 connections always use plain JSON.

#### Configuration Format
- **TOML is now the primary config format.** The server loads `config/config.toml` first and falls back to `config/config.json`. Existing JSON configs continue to work.
- **New config sections** for v4 features must be present (or set via env) for those features to activate:

```toml
[idempotency]
enabled = true
ttl_seconds = 120
max_key_length = 128

[connection_recovery]
enabled = false
buffer_ttl_seconds = 120
max_buffer_size = 100

[delta_compression]
enabled = false

[tag_filtering]
enabled = false
```

#### Cargo Features
- The `v2` meta-feature is **enabled by default**. Build a pure Pusher V1 server with `--no-default-features`.
- New flags: `delta`, `tag-filtering`, `recovery` (included in `v2` and `full`).

---

### New Features

#### Dual Protocol Model
Per-connection protocol negotiation via `?protocol=` query parameter:

| | V1 (default) | V2 |
|---|---|---|
| Event prefix | `pusher:` / `pusher_internal:` | `sockudo:` / `sockudo_internal:` |
| `serial` field | No | Yes |
| `message_id` field | No | Yes |
| Connection recovery | No | Yes |
| Delta compression | No | Yes |
| Tag filtering | No | Yes |
| Idempotent publish | No | Yes |
| Wire-format negotiation | No | Yes (JSON / MessagePack / Protobuf) |
| Compatible SDKs | Official Pusher SDKs | Sockudo client SDKs |

#### Connection Recovery (V2)
Serial-based replay buffer for exactly-once delivery on reconnect. Clients send `sockudo:resume` with their last known serial and the server replays missed messages.

- Config: `[connection_recovery]` — `enabled`, `buffer_ttl_seconds`, `max_buffer_size`
- Per-app policy override supported
- Build flag: `--features recovery`

#### Idempotent Publishing
Server-side deduplication on the REST publish API via an `idempotency_key` field. Duplicate publishes within the TTL window are silently dropped without re-broadcasting.

- Config: `[idempotency]` — `enabled`, `ttl_seconds`, `max_key_length`
- Per-app policy override supported
- Metrics: `idempotency_publish_total`, `idempotency_duplicates_total`

#### Wire-Format Negotiation (V2)
V2 connections can negotiate encoding at connect time:
- JSON (default)
- MessagePack
- Protobuf

Server-side encode/decode handled by `sockudo-protocol/src/wire.rs`.

#### Extended Publishing Semantics
- **Extras envelope** — attach arbitrary metadata to a published event
- **Echo control** — suppress event echo back to the publishing connection
- **Ephemeral messages** — fire-and-forget events not stored in the replay buffer
- **Event-name filtering** — per-subscription filter by event name
- **Batch publish** — publish multiple events in a single HTTP API call

#### New Horizontal Scaling Adapters
- **Kafka** adapter and transport (`--features kafka`)
- **RabbitMQ** adapter and transport (`--features rabbitmq`)
- **Google Pub/Sub** adapter and transport (`--features google-pubsub`)

#### New App Manager Backend
- **SurrealDB** app manager (`--features surrealdb`)

#### Richer V2 Connection State
- Connection capabilities negotiated at handshake
- Connection metadata carried per-socket
- Namespace-aware validation rules
- Signed-in user info updates propagated through WebSocket state

#### Delta Compression & Tag Filtering Improvements
- Protocol-aware delta support — deltas only applied on V2 connections
- Delta cluster-coordination documentation and config for multi-node deployments
- Tag-filtering improvements with zero-allocation evaluation (~12–94 ns per filter)

#### Observability
- `/stats` endpoint expanded
- Additional Prometheus metrics across idempotency, recovery, and wire-format paths
- Improved error-code surface documented in reference docs

#### Client SDK Updates
- **JS SDK**: protocol v2 runtime, `react` and `vue` framework entrypoints, live wire-format tests
- **Python SDK**: v4 protocol support
- **C# SDK**: v4 protocol support

#### Expanded Platform Support
Pre-built binaries and Docker images:
- Linux x86_64 GNU and musl
- Linux ARM64 GNU and musl
- macOS x86_64 (Intel) and ARM64 (Apple Silicon)
- Windows x86_64
- Docker multi-platform manifest (`linux/amd64` + `linux/arm64`)

---

## [3.4.2] - 2026-03-10

- fix: close idle HTTP API connections via `Connection: close` header

## [3.4.1] - 2026-02-XX

- fix: decrement `sockudo_connected` metric on activity timeout cleanup
- fix: resolve DashMap deadlocks in namespace cleanup

## [3.4.0] - 2026-01-XX

- add: Sockudo dashboard Vue app
- fix: DashMap lock contention in channel cleanup
- fix: CORS handling consistency
- add: 404 fallback handler
