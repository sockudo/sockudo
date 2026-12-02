# Changelog

## 1.0.0 - Unreleased

- Add the auto-discovered `sockudo` Laravel broadcasting driver.
- Support queued and immediate events, socket exclusion, private channels,
  presence channels, encrypted channels, and user authentication.
- Bind the connection-aware Sockudo PHP SDK manager and facade.
- Add configuration publishing plus `sockudo:install` and `sockudo:check`.
- Test against maintained Laravel 12 and 13 releases.
- Document the `terminateChannelConnections`, `terminateChannelConnectionsAsync` and
  `getConnectionCount` SDK methods on the facade.
