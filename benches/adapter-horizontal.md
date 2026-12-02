# Horizontal adapter benchmark

This benchmark compares Redis and Apache Iggy fanout through three Sockudo
nodes. It uses the production release profile (`lto = true`,
`codegen-units = 1`) and the same Sockudo image for both adapters.

## Workload

- 3 Sockudo nodes
- 900 WebSocket subscribers
- 100 public channels
- 3 subscribers per channel on each node (9 deliveries per publish)
- HTTP publishes distributed evenly across all nodes
- 10-second subscriber warmup
- 20-second measured publish window
- 10-12-second fanout drain
- 100-message Iggy poll batches

The Compose stack pins Redis and Iggy image digests. Run one rate against a
fresh stack so disconnect-time cluster requests from a previous run cannot
contaminate the next measurement:

```bash
docker build \
  --build-arg SOCKUDO_FEATURES=redis,iggy \
  -t sockudo-adapter-benchmark:local .

docker compose \
  -f docker-compose.adapter-benchmark.yml \
  --profile iggy \
  down -v --remove-orphans

ADAPTER_DRIVER=iggy docker compose \
  -f docker-compose.adapter-benchmark.yml \
  --profile iggy \
  up -d --wait

SUBSCRIBERS=900 \
CHANNELS=100 \
MESSAGES_PER_SECOND=5000 \
WARMUP_SECONDS=10 \
DURATION_SECONDS=20 \
DRAIN_SECONDS=12 \
RESULT_PATH=/tmp/iggy-5000.json \
k6 run --quiet benches/adapter-horizontal.js
```

Use `--profile redis` and `ADAPTER_DRIVER=redis` for Redis. Override
`IGGY_POLL_INTERVAL_MS` or `IGGY_POLL_BATCH_SIZE` on the Compose command to
test other Iggy settings.

## Rust load generator

`benches/horizontal-load` runs the same workload over plain HTTP and WebSocket
and writes the same JSON summary. It reads the k6 script's workload, app and
`RESULT_PATH` variables. `NODES` (`host:port` list) replaces `WS_URLS` and
`HTTP_URLS`, `CONNECTIONS` sets the keep-alive publish connections (default
48), and `WORKERS` the Tokio worker threads. Publishing starts once every
subscriber has joined; `WARMUP_SECONDS` is unmeasured publishing. The summary
reports `late_publishes` and `http_connections` instead of
`dropped_iterations`, and counts failures by kind in
`publish_failures_by_kind` and `websocket_errors_by_kind`. The first failure
of each kind goes to stderr.

With three nodes on three cores and the generator on three others, k6 needs
700 to 1,000 µs of CPU per publish, more than the three nodes together, and
tops out near 4,300 publishes/s. At 2,000 publishes/s it reports p99
delivery latency of 91 ms; the Rust generator reports 1.8 ms against the same
nodes. The Rust generator needs 230 to 310 µs per publish and stays under two
cores while Sockudo saturates. Pin nodes and generator to separate cores:

```bash
cargo build --release --manifest-path benches/horizontal-load/Cargo.toml

taskset -c 3-5 benches/horizontal-load/target/release/horizontal-load \
  --workers 3 \
  --rate 8000 \
  --result-path /tmp/horizontal-8000.json
```

## Iggy optimization results

Measured on Docker Desktop for Apple Silicon with 18 CPUs and an 8 GiB Docker
memory limit. Iggy used one partition, client 0.10.0, and the pinned 0.8.0
server image.

| Version / rate | Successful publishes | Dropped iterations | Delivery ratio | Delivery p95 | Delivery p99 |
| --- | ---: | ---: | ---: | ---: | ---: |
| Baseline, 1,000 msg/s, 50 ms polls | 20,003 | 0 | 100% | 49 ms | 51 ms |
| Optimized, 1,000 msg/s, 5 ms polls | 20,001 | 0 | 100% | 6 ms | 7 ms |
| Baseline, 4,000 msg/s, 50 ms polls | 78,399 | 1,602 | 81.73% | 14,343 ms | 15,752 ms |
| Optimized, 4,000 msg/s, 5 ms polls | 80,001 | 0 | 100% | 11 ms | 19 ms |
| Optimized, 5,000 msg/s, 5 ms polls | 100,000 | 0 | 100% | 39 ms | 56 ms |
| Optimized, 6,000 msg/s, 5 ms polls | 110,420 | 9,257 | 100% of accepted publishes | 3,001 ms | 3,499 ms |

The stable knee on this host is 5,000 publishes/s, producing 45,000 client
deliveries/s. At 6,000 publishes/s ingress queues and the load generator cannot
maintain the requested arrival rate.

## Redis comparison

The final Redis and optimized Iggy runs used fresh stacks and the same Sockudo
release image:

| Rate | Adapter | Successful publishes | Delivery ratio | Delivery p95 | Delivery p99 |
| --- | --- | ---: | ---: | ---: | ---: |
| 1,000 msg/s | Redis | 20,001 | 100% | 1 ms | 4 ms |
| 1,000 msg/s | Iggy | 20,001 | 100% | 6 ms | 7 ms |
| 5,000 msg/s | Redis | 100,001 | 100% | 35 ms | 46 ms |
| 5,000 msg/s | Iggy | 100,000 | 100% | 39 ms | 56 ms |

At light load Redis retains lower latency because pub/sub pushes messages
immediately, while Iggy polls and persists an ordered log. At the 5,000 msg/s
stable throughput point, their tail latency is within 10 ms in this workload.

The improvement comes from reducing the poll interval from 50 ms to 5 ms and
committing only the highest completed offset per partition after each polled
batch. The latter replaces as many as 100 synchronous offset-store requests
with one request for a one-partition, 100-message batch.
