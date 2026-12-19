# LiveObjects distributed stress and recovery

Run from the repository root on Linux or macOS with Rust, Node.js 22 or newer and
a disposable Redis server. Each run starts three separate Sockudo processes with
the Redis adapter and cache, generates one temporary app, and binds listeners to
loopback. No npm install is needed. The test stops only its own Sockudo children.
Use a dedicated Redis instance because the test leaves object records until expiry.

```bash
CARGO_PROFILE_RELEASE_LTO=off CARGO_PROFILE_RELEASE_CODEGEN_UNITS=16 \
  cargo build --locked --release -p sockudo --no-default-features \
  --features local,v2,redis,ably-compat
docker run --rm --detach --name sockudo-object-test \
  -p 127.0.0.1:19283:6379 redis:7.4-alpine redis-server --save '' --appendonly no
SOCKUDO_TEST_REDIS_PORT=19283 node tests/load/live-objects/run.mjs smoke
SOCKUDO_TEST_REDIS_PORT=19283 node tests/load/live-objects/run.mjs stress > live-objects.json
docker stop sockudo-object-test
```

Set `SOCKUDO_BIN` to test a different server binary. The default Redis port is
6379. The [CI workflow](../../../.github/workflows/live-objects.yml) runs the
stress profile, checks correctness, and uploads the JSON report. It imposes no
timing thresholds on shared runners.

## Workload

Each batch increments a score by one and a checksum by the round number. Writers
alternate signed native HTTP requests and Ably HTTP requests across processes.
One in eight logical batches races a duplicate on a second process using the
other protocol and the same two operation IDs. A 503 retries those IDs on a new
process with capped exponential backoff and at most 12 total attempts.
All submitted IDs stay within the channel's 1,024-entry retry window.

For each channel, the test checks that duplicate receipts match, distinct
operations have distinct serials, the score equals the number of rounds, and the
checksum equals the sum of the round numbers. It reads through both APIs on all
three processes. The large graph case grows each channel by twelve 6 KiB strings,
updates it across multiple 32-record replay windows, and removes all twelve fields
to verify both directions of the transition between inline and checkpoint storage.

| Stress case | Channels | Concurrent workers | Unique batches |
| --- | ---: | ---: | ---: |
| Contended counter | 1 | 24 | 384 |
| Independent channels | 32 | 64 | 6,144 |
| 72 KiB per channel plus counters | 4 | 12 | 384 |

The closed-loop measurement starts immediately before dispatching writers and
ends when the last response arrives. It includes HTTP signing, transport,
deliberate duplicates and client retries. Throughput counts successful unique
batches, each worth two operations. Nearest-rank latency includes both responses
when a duplicate races. Server startup, graph initialization, verification,
subscriber recovery and teardown are outside the timed interval.

## Failure checks

1. Submit an invalid batch and reuse the rolled-back operation ID. Compare a
   native V2 snapshot subscriber with a second V2 subscriber applying JSON Patch.
   Check serial continuity and an escaped map key containing both `~` and `/`.
2. Pause the observer process with `SIGSTOP` for 48 committed updates. Resume it
   and require fresh Ably and native delta snapshots after the replay gap.
   Verify that incremental delivery resumes from the new serial.
3. Kill a writer after its acknowledgement. Start a replacement and retry that
   write through the other HTTP protocol. Verify the same operation serial.
4. Disconnect only the observer's Redis cache link using a loopback TCP relay.
   Both HTTP interfaces must reject writes with 503. Existing subscribers must
   disconnect or receive an Ably channel error. The two healthy processes keep
   writing. Restore the link, reconnect subscribers, and verify another increment
   on every interface. The server may need a reconciliation interval to notice
   the partition.
5. Remove the last link to a map. Without further writes, confirm the one-second
   test grace period ends with deletion notifications on both native and Ably sockets.

## Local sample

These are medians of three complete stress runs on an Apple M5 Pro, macOS arm64,
Node.js 26.13.1 and a single Redis 7.4 Alpine container with persistence disabled.
The build used the optimized profile above. Each column is aggregated separately
before rounding.

| Stress case | Batches/s | Operations/s | p50 ms | p95 ms | p99 ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| Contended counter | 438 | 876 | 21.49 | 149.92 | 165.19 |
| Independent channels | 1,401 | 2,803 | 31.81 | 128.94 | 179.21 |
| 72 KiB per channel plus counters | 722 | 1,444 | 14.18 | 40.75 | 61.77 |

Each run committed 6,912 unique batches with 864 deliberate duplicate requests.
The three timed workloads required zero client retries for 503 responses. All
three fault scenarios finished with the expected score of 53, two Ably syncs,
five native full snapshots and three incremental patches before reconnection.

These figures describe short, local runs. Production latency depends on network
distance, Redis durability, traffic distribution, object size and subscriber
count. The fault test covers process failure and loss of a cache connection.
Redis failover, full host loss and long-running saturation need separate tests.
