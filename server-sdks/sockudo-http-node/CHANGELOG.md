# Changelog

## Unreleased

### Added

- Add `message_id` to `TriggerParams` and `BatchEvent`, sent as the top-level `message_id` field for per-channel publish deduplication.

## 3.1.0 - 2026-12-22

### Added

- Add LiveObjects support through `channel(name).object`, including typed object reads, operation
  publishing, object ID generation, binary/JSON data encoding, and full-object decoding.
- Add LiveObjects request-signing support for paths containing reserved URL characters such as
  `&`, `+`, and `#`.
- Add `channelPresenceSnapshot` and its parameter, member, and response TypeScript declarations.
- Add `idempotencyKey` and `idempotencyKeys` to publish response declarations.

### Changed

- Upgrade the development TypeScript dependency from 5.9.3 to 7.1.2 and migrate the compiler
  configuration to `NodeNext` module and resolution modes with explicit Node types.
- Refresh webpack and its locked transitive development dependencies, including webpack 5.114.0.
- Prepare single and batch publish payloads once before retrying, so every attempt reuses the same
  request body and idempotency key, including encrypted payloads.
- Generate `idempotency_key: true` once per logical publish call instead of once per HTTP attempt.
- Normalize batch items without mutating caller-owned arrays or event objects, and return the
  actual string idempotency keys sent in response metadata.
- Align README imports, configuration defaults, retry documentation, and examples with the runtime
  and the native `fetch` implementation.

### Fixed

- Align TypeScript declarations with runtime support for numeric `appId` and `port` values and the
  `maxRetries` option.
- Correct CommonJS, ESM, and TypeScript import examples to use the SDK's actual export shape.
- Preserve signed LiveObjects paths containing reserved URL characters.
- Reuse encrypted request bodies across retries instead of generating a new payload per attempt.
- Stop batch serialization and encryption from modifying caller-owned input.
- Return actual generated or explicit idempotency keys rather than `true` or incomplete batch
  metadata.

### Breaking

- `idempotency_key: true` now generates one UUID per logical publish call and reuses it across that
  call's SDK retries, rather than generating a new UUID for every HTTP attempt. Consumers that need
  a different key per attempt must supply explicit keys. Application-level retries across separate
  SDK calls still require a stable caller-supplied key; automatically generated keys remain unique
  per call.

## 3.0.0 - 2026-12-20

### Breaking

- Require Node.js 22 or newer. The SDK now uses the built-in `fetch` and `AbortController`
  implementations and no longer supports Node.js 16, 18, or 20.
- Replace the `agent` option with `dispatcher`. Native `fetch` uses an `undici` dispatcher rather
  than an `http.Agent`; install `undici` and pass `new ProxyAgent(url)` or `new Agent(options)` for
  proxies, keep-alive pools, or custom TLS settings. The option is typed `unknown` because the
  concrete dispatcher type differs between `undici` majors.
- Remove the runtime dependencies `node-fetch` and `abort-controller`. Methods now resolve to the
  runtime's `fetch` `Response` instead of `node-fetch`'s, so TypeScript consumers need
  `@types/node` 22 or newer (or the DOM lib) for the global `fetch` types.
- Stop compiling against the DOM lib. `tsconfig.json` now sets `"lib": ["ES2019"]`, so browser-only
  globals are no longer accepted in SDK source.

### Added

- Add `terminateChannelConnections(channel)` for
  `POST /channels/{channelName}/terminate_connections`, which closes every connection subscribed to
  the channel on every node with close code `4009`.
- Add `getConnectionCount()` for `GET /connections`, resolving to `{ connections: number }`.
- Add the optional push payload fields `subtitle`, `image`, `badge`, `threadId`, `category`,
  `channelId`, `tag`, `url`, `priority`, `contentAvailable`, `mutableContent` and
  `interruptionLevel` to the `PushPayload` type.

### Fixed

- Configure `examples/webhook_endpoint.js` from `SOCKUDO_APP_ID`, `SOCKUDO_KEY` and
  `SOCKUDO_SECRET` instead of the unsupported `url` option, so webhook signatures can actually
  validate, and reject invalid payloads with `401`.
- Cover the webhook endpoint example with an integration test that boots it and posts signed and
  tampered payloads.

### Changed

- Bump the development-only `express` dependency to 5.x.

### Security

- Redact the encryption master key value from `encryptionMasterKey` and `encryptionMasterKeyBase64`
  validation errors, so a misconfiguration cannot leak the key through logs, error trackers, or
  support responses.
- Stop echoing caller-supplied user data in `validateUserData` validation errors.

## 2.2.0 - 2026-08-17

- [ADDED] Add `forceReconnectUser` for `POST /users/{userId}/force_reconnect`.
- [ADDED] Add integration coverage and usage documentation for user connection management.
- [FIXED] Pin patched transitive development dependencies used by the release checks.

## 2.1.0 - 2026-06-27

- [CHANGED] Widen webhook typings for future event names and payload fields.
- [ADDED] Forward-compatibility coverage for nested webhook payload values.
- [ADDED] Optional mutation ack serial fields in TypeScript declarations.
