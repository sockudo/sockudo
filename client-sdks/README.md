# Client SDKs

Client SDKs live here as imported monorepo packages. Directory names preserve
the original repository names to keep package metadata, docs, release scripts,
and issue references recognizable.

SDK CI and package publishing are managed from the monorepo root through
`.github/workflows/sdk-ci.yml` and `.github/workflows/sdk-release.yml`. See the
[2026 SDK publishing runbook](../docs/sdk-publishing-2026.md) before publishing
or changing registry setup. SwiftPM distribution uses the
`sockudo/sockudo-swift` mirror because SwiftPM packages need `Package.swift` at
the repository root.

## Packages

| Package | Directory |
| --- | --- |
| `@sockudo/ai-transport` | `client-sdks/sockudo-ai-transport-js` |
| `Sockudo.Client` | `client-sdks/sockudo-dotnet` |
| `sockudo_flutter` | `client-sdks/sockudo-flutter` |
| `@sockudo/client` | `client-sdks/sockudo-js` |
| `io.sockudo:sockudo-kotlin` | `client-sdks/sockudo-kotlin` |
| `sockudo-python` | `client-sdks/sockudo-python` |
| `sockudo-client` (Rust) | `client-sdks/sockudo-rust` |
| `SockudoSwift` via SwiftPM (`sockudo/sockudo-swift`) | `client-sdks/sockudo-swift` |

## LiveObjects

The realtime SDKs in this checkout support [LiveObjects](../docs/content/docs/server/live-objects.mdx) on
unencrypted Protocol V2 channels. Subscribe to the channel and synchronize its root map
before reading a path or watching for updates. Use the source packages until your
installed SDK release includes these methods.

| Client | Synchronize the root |
| --- | --- |
| JavaScript, Python, Flutter | `await channel.object.get()` |
| Swift | `try await channel.object.get()` |
| Kotlin | `channel.liveObject.get()` |
| .NET | `await channel.Object.GetAsync()` |
| Rust | `channel.object().get().await?` |

Each client requests incremental updates after an initial snapshot and resynchronizes
if it misses a revision. The package guides cover synchronization state and deletion
notifications. A path tracks the current value at a key, including after replacement.
JavaScript also exposes `instance()` for tracking an object by ID, even while detached.
The AI Transport JavaScript wrapper forwards the underlying channel's object handle
when its realtime SDK supports it.
