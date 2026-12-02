# Changelog

## 1.1.0 - 2026-12-02

- Add `InteractsWithSockudo` so broadcast events send Protocol V2 tags, headers,
  ephemeral delivery, idempotency keys, and message IDs; publishes split into chunks
  of 100 channels get one SHA-256 derived idempotency key per request.
- Add `Sockudo::capabilityToken()`, `Sockudo::capabilitiesUsing()`, and
  `CapabilityTokenController` for Protocol V2 capability tokens, with
  `SOCKUDO_TOKEN_TTL`.
- Document the Protocol V2 Laravel Echo connector from `@sockudo/client/echo`.
- Document the `terminateChannelConnections`, `terminateChannelConnectionsAsync` and
  `getConnectionCount` SDK methods on the facade. They need a PHP SDK release that includes them.

## 1.0.0 - 2026-08-26

- Add the auto-discovered `sockudo` Laravel broadcasting driver.
- Support queued and immediate events, socket exclusion, private channels,
  presence channels, encrypted channels, and user authentication.
- Bind the connection-aware Sockudo PHP SDK manager and facade.
- Add configuration publishing plus `sockudo:install` and `sockudo:check`.
- Test against maintained Laravel 12 and 13 releases.
