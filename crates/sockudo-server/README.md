# Sockudo

Sockudo is a self-hosted WebSocket server written in Rust. Publish events over
HTTP and deliver them to connected clients through public, private, and presence
channels. Use Pusher-compatible clients or the Sockudo SDKs. Protocol V2 adds
history, recovery, and delta compression. Ably compatibility is opt-in.

## Install and run

```sh
cargo install sockudo --locked
sockudo --help
sockudo
```

The default build includes `local`, `v2`, and `opentelemetry`. It runs a single
node with in-memory backends. Enable the backends you need at install time.
For example, to build with Redis, PostgreSQL, and push support, run

```sh
cargo install sockudo --locked --features redis,postgres,push
sockudo --config /path/to/config.toml
```

See the [installation guide](https://sockudo.io/docs/getting-started/installation)
for build prerequisites and prebuilt binaries. Review the
[configuration reference](https://sockudo.io/docs/reference/configuration)
before deploying.

[Documentation](https://sockudo.io/docs) ·
[Protocol compatibility](https://sockudo.io/docs/reference/compatibility) ·
[Source and SDKs](https://github.com/sockudo/sockudo) ·
[Issues](https://github.com/sockudo/sockudo/issues)
