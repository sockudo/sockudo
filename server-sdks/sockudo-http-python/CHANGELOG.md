# Changelog

## Unreleased

- Added `TriggerOptions.message_id` and `Event.message_id`, sent as the `message_id` body field on
  `trigger` and `trigger_batch`. The server deduplicates retried publishes on it per channel while
  idempotency is enabled.
- Added synchronous and asynchronous `terminate_channel_connections` helpers for
  `POST /channels/{channelName}/terminate_connections`, which closes every connection subscribed to
  the channel on every node with close code `4009`.
- Added synchronous and asynchronous `get_connection_count` helpers for `GET /connections`.

## 2.2.0 - 2026-08-17

- Added synchronous and asynchronous `force_reconnect_user` helpers for
  `POST /users/{userId}/force_reconnect`.
- Added user connection management tests and usage documentation.

## 2.1.0 - 2026-06-27

- Preserved future webhook event names, fields, and nested payload values.
