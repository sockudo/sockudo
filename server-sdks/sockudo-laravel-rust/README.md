# sockudo-laravel-rust

Sockudo for [Laravel Rust](https://github.com/laravel/rust-framework) (beta, `laravel-rust` 0.2).

- A `sockudo` broadcast connection for `#[event(broadcast(..))]` events, `to_others()`,
  and the `/broadcasting/auth` route.
- `Sockudo::publish` for Protocol V2 publishes with tags, headers, ephemeral delivery,
  and idempotency keys, plus the full [`sockudo-http`](../sockudo-http-rust) client.
- Protocol V2 capability tokens for `@sockudo/client`'s `authUrl`.

## Install

```shell
cargo add sockudo-laravel-rust
```

```rust
use laravel::Application;

Application::configure()
    .with_providers(|providers| {
        providers.add(sockudo_laravel::SockudoServiceProvider);
    })
```

```dotenv
BROADCAST_CONNECTION=sockudo
SOCKUDO_APP_ID=app-id
SOCKUDO_APP_KEY=app-key
SOCKUDO_APP_SECRET=app-secret
SOCKUDO_HOST=127.0.0.1
SOCKUDO_PORT=6001
SOCKUDO_SCHEME=http
```

## Publish with Protocol V2 metadata

```rust
use laravel::container::Inject;
use sockudo_laravel::Sockudo;

pub async fn ship(sockudo: Inject<Sockudo>) -> laravel::Result<()> {
    sockudo
        .publish("order.shipped", serde_json::json!({ "id": 42 }))
        .private("orders.42")
        .tag("region", "eu")
        .idempotency_key("order.shipped:42:v1")
        .message_id("msg_01HX")
        .send()
        .await?;

    Ok(())
}
```

On the frontend, use Laravel Echo with `SockudoConnector` from `@sockudo/client/echo`.

Full guide: <https://sockudo.io/docs/server-sdks/laravel-rust>

## Development

```shell
cargo fmt --all -- --check
cargo clippy --all-targets --all-features -- -D warnings
cargo test --all-features
```

This crate is released independently and is excluded from the root Sockudo workspace.

## LiveObjects

Access the [channel object](../sockudo-http-rust/README.md#liveobjects) through
the injected service's HTTP client. This checkout uses the sibling SDK by path.

```rust
let object = sockudo.client().object("room")?;
object.publish(&sonic_rs::json!({"path":"votes","counterCreate":{"count":0}})).await?;
let root = object.get(Default::default()).await?;
```
