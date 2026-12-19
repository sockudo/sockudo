# Server SDKs

HTTP/server SDKs live here as imported monorepo packages. Directory names
preserve the original repository names to keep package metadata, docs, release
scripts, and issue references recognizable.

SDK CI and package publishing are managed from the monorepo root through
`.github/workflows/sdk-ci.yml` and `.github/workflows/sdk-release.yml`. See the
[2026 SDK publishing runbook](../docs/sdk-publishing-2026.md) before publishing
or changing registry setup. Most registry-native packages publish from this
monorepo directly; the PHP SDK is mirrored to `sockudo/sockudo-http-php`
because public Packagist expects `composer.json` at the repository root, and the
Swift server SDK is mirrored to `sockudo/sockudo-http-swift` because SwiftPM
expects `Package.swift` at the repository root.

## Packages

| Package | Directory |
| --- | --- |
| `SockudoServer` | `server-sdks/sockudo-http-dotnet` |
| `github.com/sockudo/sockudo/server-sdks/sockudo-http-go/v2` | `server-sdks/sockudo-http-go` |
| `io.sockudo:sockudo-http-java` | `server-sdks/sockudo-http-java` |
| `sockudo` | `server-sdks/sockudo-http-node` |
| `sockudo/sockudo-php-server` | `server-sdks/sockudo-http-php` |
| `sockudo/laravel` | `server-sdks/sockudo-laravel` |
| `github.com/sockudo/sockudo/server-sdks/sockudo-laravel-go` | `server-sdks/sockudo-laravel-go` |
| `sockudo-laravel-rust` | `server-sdks/sockudo-laravel-rust` |
| `sockudo-http-python` | `server-sdks/sockudo-http-python` |
| `sockudo` | `server-sdks/sockudo-http-ruby` |
| `sockudo-http` | `server-sdks/sockudo-http-rust` |
| `Sockudo` via SwiftPM (`sockudo/sockudo-http-swift`) | `server-sdks/sockudo-http-swift` |

## LiveObjects over signed HTTP

The native SDKs sign requests to `/apps/{appId}/channels/{channel}/object` using
the same application credentials as the other HTTP methods. Use a server with
LiveObjects enabled. These examples target the source packages in this repository.
The channel starts with a root map. Publishing a create operation with a path
links a new map or counter into that map. Omitting the path creates a detached
object whose ID is available in the publish result.

- Read the root, a dot-separated path, or a particular object ID. Compact reads
  return JSON values. Disable compact mode to inspect IDs, types, and map entries.
- Publish one operation or an array as an atomic batch. Target an existing object
  by path or ID. Give each operation a stable, distinct `id` when retrying writes.
- Generate an object ID locally when another operation must reference it before
  publishing. Pass the exact returned `initialValue` and `nonce` into
  `mapCreateWithObjectId` or `counterCreateWithObjectId`, with `objectId` on
  the outer operation. Generating an ID alone does not write state.

For example, the following batch initializes a counter and records its first vote.

```json
[
  { "path": "votes", "counterCreate": { "count": 0 } },
  { "path": "votes", "counterInc": { "number": 1 } },
  { "objectId": "root", "mapSet": { "key": "open", "value": { "boolean": true } } }
]
```

The other operation bodies include `mapCreate` with `semantics: 0` and optional
`entries`, `mapRemove` with a `key`, and empty objects for `mapClear` and
`objectDelete`. Map values use one of `string`, `number`, `boolean`, `objectId`,
`json`, or `bytes`. On the wire, JSON data is a serialized JSON string and bytes
are base64. Node, Python, PHP, and Ruby accept native JSON and binary values for
these fields and decode them for full reads. Go, Java, Rust, Swift, and .NET use
the wire representation. Compact reads preserve these strings to avoid guessing
their type. For realtime subscriptions use a [client SDK](../client-sdks/README.md).
