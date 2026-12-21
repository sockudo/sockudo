# Sockudo LiveObjects

Sockudo V2 and the optional Ably interface use this channel-scoped engine when the server's
`live-objects` feature is enabled. `ably-compat` and `full` enable it automatically.
The [server guide](../../docs/content/docs/server/live-objects.mdx) covers API examples,
authentication, backend selection, expiry and bounds.

The engine journals mutations under a per-channel lock for local operation.
A failed batch rolls back touched entries. Snapshot creation and subscription
share a commit boundary. Receivers share encoded frames per wire format.
With the `shared` feature, remote writes use conditional replacement of a
single graph, retry ledger and operation tail. Conflicting writers re-evaluate
against the winning version. Readers skip the retry ledger and tail.
An active channel shares one observer per process. It polls every 100 ms.
Native subscribers can see coalesced snapshots. Ably subscribers receive
contiguous operations or a new object sync after a gap.

Storage cost grows with the graph and retained receipts. Database writes
serialize the entire document. The shared store is a single ordering point
per channel. Partition independent high-volume data across channels.

## Reproduce the benchmarks

```sh
cargo bench --locked -p sockudo-live-objects --bench live_objects -- \
  --noplot --warm-up-time 1 --measurement-time 2 --sample-size 30

# Use an isolated disposable instance. This writes a fresh prefixed record.
SOCKUDO_BENCH_REDIS_URL=redis://127.0.0.1:19397/ \
cargo bench --locked -p sockudo-adapter --features live-objects --bench live_objects_redis -- \
  --noplot --warm-up-time 1 --measurement-time 4 --sample-size 30
```

Local Criterion point estimates on macOS arm64 with Rust 1.100.0, optimized
build, one writer and no network clients. The shared measurements use Valkey
8.1.12 over loopback with a 32-batch operation tail. These are engine costs.
They exclude HTTP, WebSocket encoding, remote delivery and cross-host latency.

| Work per iteration | Time |
| --- | ---: |
| Increment a counter by ID | 1.10 µs |
| Set a map entry | 1.18 µs |
| Batch of 16 increments | 11.77 µs |
| Compact a 102-key map | 6.74 µs |
| Read a counter by path in that map | 112 ns |
| Increment and dequeue one Ably operation | 1.11 µs |
| Increment and dequeue both the Ably operation and native 102-key snapshot | 14.95 µs |
| Shared increment by path, including read and conditional write | 104.37 µs |
| Shared read by path | 41.72 µs |

## Verification

Run `cargo test -p sockudo-live-objects --features shared` for journal,
synchronization, ordering and isolation checks. The server test shard sets
`SOCKUDO_REQUIRE_LIVE_OBJECT_STORES=1` with the disposable services from
`docker-compose.test.yml`. It exercises the same storage contract on each backend.
For the external wire contract, see [Ably LiveObjects](https://ably.com/docs/liveobjects),
the [REST operations](https://ably.com/docs/liveobjects/rest-api-usage),
and the [upstream compatibility harness](../../tests/ably-compat/README.md).
