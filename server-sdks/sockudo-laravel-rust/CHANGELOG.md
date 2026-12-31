# Changelog

## 0.2.0 - Unreleased

- Add `message_id` to the `Publish` builder for per-channel publish deduplication.
- Bump `laravel-rust` dependency to 0.2.

## 0.1.0 - Unreleased

- Add `SockudoServiceProvider`, which reads `SOCKUDO_*` variables into `SockudoConfig`,
  adds a `sockudo` broadcast connection, and registers the `Sockudo` service.
- Add `Sockudo::publish` for Protocol V2 publishes with tags, headers, ephemeral
  delivery, echo control, and idempotency keys.
- Add `CapabilityToken` and `Sockudo::capability_token` for Protocol V2 capability tokens.
