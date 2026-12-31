# Changelog

## Unreleased

### Added

- Add `messageId` to `Event` in the Sockudo and Pusher compatibility modules, sent as `message_id` for per-channel publish deduplication.
- Add typed `terminateChannelConnections(for:)`, which closes every connection subscribed to a channel (close code `4009`) and returns a `TerminateChannelConnectionsResponse`.
- Add typed `connectionCount`, which returns the app's current connection count across the cluster as a `ConnectionCountResponse`.

## 2.2.0 - 2026-08-17

### Added

- Add typed `terminateUserConnections` and `forceReconnectUser` endpoints.
- Add request coverage and usage documentation for user connection management.

### Fixed

- Use the server's `X-Pusher-*` webhook signature headers.

## 2.1.0 - 2026-06-27

### Added

- Preserve unknown webhook event names and raw nested webhook payload fields for forward compatibility.

## [1.0.1](https://github.com/pusher/pusher-http-swift/compare/1.0.0...1.0.1) - 2021-12-30

### Fixed

- Regular error in md5 generation for the request body.

## [1.0.0](https://github.com/pusher/pusher-http-swift/compare/0.2.0...1.0.0) - 2021-07-05

### Changed

- This library is now officially out of BETA.

## [0.2.0](https://github.com/pusher/pusher-http-swift/compare/0.1.0...0.2.0) - 2021-06-03

### Added

- Support for tvOS (13.0 and above) and watchOS (6.0 and above).
- Support for Linux.

## [0.1.0](https://github.com/pusher/pusher-http-swift/compare/3f4c2e8...0.1.0) - 2021-05-25

- Initial public beta release.
