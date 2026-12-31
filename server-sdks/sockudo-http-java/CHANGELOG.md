# Changelog

## Unreleased

- [ADDED] Add `messageId` to `trigger` overloads and batch `Event` for per-channel publish deduplication.
- [ADDED] Add `terminateChannelConnections`, which closes every connection subscribed to a channel (close code `4009`).
- [ADDED] Add `getConnectionCount`, which returns the app's current connection count across the cluster.

## 2.2.0 - 2026-08-17

- [ADDED] Add `terminateUserConnections` and `forceReconnectUser` helpers.
- [FIXED] Use the server's `X-Pusher-*` webhook signature headers.
- [ADDED] Add request coverage and usage documentation for user connection management.

## 2.1.0 - 2026-06-27

- [ADDED] Add tolerant webhook parsing that preserves unknown event names, future fields, nested JSON values, and raw event access.

## 1.3.5

- [CHANGED] Update async-http-client to 3.0.6.
- [CHANGED] Change dependency scopes to api.
- [CHANGED] Upgrade Netty to 4.1.129.Final.

## 1.3.4

- [CHANGED] Updated org.asynchttpclient:async-http-client to 3.0.1 to address a vulnerability
- [CHANGED] Updated CI matrix to remove Java 8 and add Java 21, reflecting current support policy
- [CHANGED] Replaced deprecated  constructor with  in 
- [REMOVED] Deprecated org.ajoberstar.github-pages plugin and associated configuration

## 1.3.1 2022-05-16

- [CHANGED] Use SecureRandom.nextBytes instead of SecureRandom.generateSeed

## 1.3.0 2021-09-02

- [ADDED] Add end-to-end encryption support

## 1.2.1 2021-04-19

- [CHANGED] Upgraded asynchttpclient to v2.12.13 (https://nvd.nist.gov/vuln/detail/CVE-2019-20444)

## 1.2.0 2020-04-20

- [ADDED] Support for asynchronous http calls
