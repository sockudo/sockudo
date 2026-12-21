# sockudo-kotlin

Official Kotlin client for Sockudo.

`sockudo-kotlin` is a Pusher-compatible realtime client for Android and JVM applications. It preserves the familiar subscribe/bind/channel model while adding Sockudo-native features such as filter-aware subscriptions, delta reconstruction, and encrypted channel handling.

## Features

- WebSocket-based `SockudoClient` built on OkHttp
- Public, private, presence, and encrypted channels
- Proxy-backed presence history and presence snapshot helpers
- Channel authorization and user authentication
- Client events on private channels
- Filter-aware subscriptions
- Fossil and Xdelta3/VCDIFF delta reconstruction
- User sign-in and watchlist event handling
- Continuity-aware connection recovery and subscribe-time rewind on Protocol V2
- Protocol V2 capability-token auth refresh, presence updates, channel history, and mutable-message proxy helpers
- Live integration tests against Sockudo on `127.0.0.1:6001`
- Gradle CI and Maven Central publication workflow

## Requirements

- Java 17 or higher
- Kotlin 1.9+
- Android API 26+ (Android 8.0+); the build fails on any JDK API missing from that level

## Installation

Install the published package from Maven Central:

```kotlin
dependencies {
    implementation("io.sockudo:sockudo-kotlin:2.3.4")
}
```

For Maven projects:

```xml
<dependency>
  <groupId>io.sockudo</groupId>
  <artifactId>sockudo-kotlin</artifactId>
  <version>2.3.4</version>
</dependency>
```

For local monorepo development, run `./gradlew :lib:publishToMavenLocal` from this directory.

## Quick Start

```kotlin
import io.sockudo.client.SockudoClient
import io.sockudo.client.SockudoOptions
import io.sockudo.client.SockudoTransport

val client =
    SockudoClient(
        "app-key",
        SockudoOptions(
            cluster = "local",
            forceTls = false,
            enabledTransports = listOf(SockudoTransport.ws),
            wsHost = "127.0.0.1",
            wsPort = 6001,
            wssPort = 6001,
        ),
    )

val channel = client.subscribe("public-updates")
channel.bindChannelListener(
    object : SockudoChannelEventListener {
        override fun onEvent(channel: SockudoChannel, event: SockudoEvent) {
            println("${event.event}: ${event.data}")
        }
    },
)

client.connect()
```

Connection state exposes the current value directly, plus a Pusher-style listener API for transitions and errors.
Listeners run on the client's dedicated `sockudo-event` thread (never on OkHttp's reader thread), and lifecycle calls
(`connect()`, `disconnect()`, `subscribe()`, `unsubscribe()`) enqueue onto `sockudo-event` without blocking the caller,
so UI consumers must still switch to the main thread before touching Android views.

```kotlin
client.bindConnectionListener(object : SockudoConnectionEventListener {
    override fun onConnectionStateChange(change: ConnectionStateChange) {
        println("${change.previous} -> ${change.current}")
    }

    override fun onError(error: SockudoError) {
        println("connection error: ${error.message}")
    }
})

val current = client.connectionState
```

Remove listeners with `unbindConnectionListener(token)`. The Pusher-compatible `bind("state_change", ...)` event remains
available for consumers that need the raw event API.

Heartbeat behavior:

- Protocol V1 uses `pusher:ping` / `pusher:pong`; the negotiated activity timeout is scoped to each socket, and `pongTimeout` bounds the pong wait.
- Protocol V2 uses OkHttp native WebSocket ping/pong frames with the configured `activityTimeout`; application-level fallback heartbeat messages are not sent.

MessagePack and Protobuf preserve `ByteArray` message data as native binary. The
MessagePack representation uses the additive `["binary", <bin>]` tagged value;
existing string and JSON variants are unchanged.

## Advanced Usage

### Channel Auth

```kotlin
import io.sockudo.client.*

val client =
    SockudoClient(
        "app-key",
        SockudoOptions(
            cluster = "local",
            forceTls = false,
            wsHost = "127.0.0.1",
            wsPort = 6001,
            channelAuthorization =
                ChannelAuthorizationOptions(
                    customHandler =
                        ChannelAuthorizationHandler { request ->
                            ChannelAuthorizationData(
                                auth = "signed-auth-token",
                                channelData = """{"user_id":"42"}""",
                            )
                        },
                ),
        ),
    )
```

### Filters and Delta Compression

```kotlin
val channel =
    client.subscribe(
        "price:btc",
        SubscriptionOptions(
            filter = Filter.eq("market", "spot"),
            events = listOf("price.updated"),
            expression = SubscriptionExpression.Source("data.price >= `100`"),
            delta = ChannelDeltaSettings(enabled = true, algorithm = DeltaAlgorithm.xdelta3),
        ),
)
```

### Recovery And Rewind

```kotlin
val client =
    SockudoClient(
        "app-key",
        SockudoOptions(
            cluster = "local",
            protocolVersion = 2,
            forceTls = false,
            wsHost = "127.0.0.1",
            wsPort = 6001,
            connectionRecovery = true,
        ),
    )

val channel =
    client.subscribe(
        "market:BTC",
        SubscriptionOptions(rewind = SubscriptionRewind.Seconds(30)),
    )

channel.bind("message") { _, _ ->
    println(client.getRecoveryPosition("market:BTC"))
}

client.bind("sockudo:resume_success") { data, _ ->
    println(data)
}

channel.bind("sockudo:rewind_complete") { data, _ ->
    println(data)
}
```

### Protocol V2 Auth And History

```kotlin
val client =
    SockudoClient(
        "app-key",
        SockudoOptions(
            cluster = "local",
            protocolVersion = 2,
            authTokenProvider =
                ClientAuthTokenProvider { request ->
                    fetchCapabilityToken(reason = request.reason, socketId = request.socketId)
                },
            appendRollupWindow = 100,
            versionedMessages =
                VersionedMessagesOptions(
                    endpoint = "https://api.example.com/sockudo/versioned",
                ),
        ),
    )

val channel = client.subscribe("chat:room-1")
val history = channel.channelHistory(ChannelHistoryParams(limit = 50, untilAttach = true))
println(channel.attachSerial)
```

For JWTs returned by `authTokenProvider`, the client reads `iat` / `exp` without validating the signature and schedules a proactive refresh at 80% of the token lifetime. When the server sends `sockudo:token_expired` or error code `40142`, the client asks `authTokenProvider` for a fresh token and sends it with `sockudo:auth`. Revocation code `40160` is surfaced without an in-place refresh.

The provider is called before every reconnect, including for opaque tokens.
Providers run on `Dispatchers.IO`, off `sockudo-event`, with at most two concurrent
executions; stale attempts cannot commit tokens to a replacement connection.
Static `authToken` values are never resent after expiry. Token auth configured
outside Protocol V2 throws `SockudoException.InvalidOptions`.

### Mutable Messages (Release 4.3)

Protocol V2 mutable messages use:

- `sockudo:message.update`
- `sockudo:message.delete`
- `sockudo:message.append`

Client rule:

- `message.update` replaces local content with the full event payload
- `message.delete` is the latest visible version and may carry `null` data
- `message.append` concatenates onto the current local string state

If you receive `message.append` before you have a string base, fetch the latest visible message first and seed local state before applying more appends.

For historical inspection, use:

- `GET /apps/{appId}/channels/{channelName}/messages/{messageSerial}` for the latest visible version
- `GET /apps/{appId}/channels/{channelName}/messages/{messageSerial}/versions` for preserved versions in `version_serial` order
- proxy-backed helpers: `createMessage`, `appendMessage`, `updateMessage`, and `deleteMessage`

```kotlin
import io.sockudo.client.*

val client =
    SockudoClient(
        "app-key",
        SockudoOptions(
            cluster = "local",
            ws_host = "127.0.0.1",
            ws_port = 6001,
            protocolVersion = 2,
        ),
    )

var state: MutableMessageState? = null

val channel = client.subscribe("chat:room-1")
channel.bindGlobal { eventName, data ->
    val event = data as? SockudoEvent ?: return@bindGlobal
    if (!isMutableMessageEvent(event)) return@bindGlobal
    try {
        state = reduceMutableMessageEvent(state, event)
        println("${state?.messageSerial} ${state?.action} ${state?.data}")
    } catch (e: IllegalStateException) {
        println("mutable message reduction failed: ${e.message}")
    }
}

client.connect()
```

Proxy-backed write helpers use `VersionedMessagesOptions.endpoint`; the mobile client still does not sign server REST requests directly.

```kotlin
val ack = channel.createMessage("chat-message", mapOf("text" to "hello"))
channel.appendMessage(ack.messageSerial, " world")
channel.updateMessage(ack.messageSerial, mapOf("text" to "edited"))
channel.deleteMessage(ack.messageSerial)
```

### Presence History

Client-side presence history is proxy-backed. The Kotlin client does not sign the server REST API directly; configure a backend endpoint that accepts `{channel, params, action}` and forwards the request with server credentials.

```kotlin
val client =
    SockudoClient(
        "app-key",
        SockudoOptions(
            cluster = "local",
            forceTls = false,
            wsHost = "127.0.0.1",
            wsPort = 6001,
            presenceHistory =
                PresenceHistoryOptions(
                    endpoint = "https://api.example.com/sockudo/presence-history",
                ),
        ),
    )

val channel = client.subscribe("presence-lobby") as PresenceChannel
channel.update(mapOf("status" to "typing"))

val page = channel.history(PresenceHistoryParams(limit = 50, direction = "newest_first"))
if (page.hasNext()) {
    val nextPage = page.next()
}

val snapshot = channel.snapshot(PresenceSnapshotParams(atSerial = 4))
```

### Push Proxy Helpers

Push registration and publish helpers are HTTP/proxy surfaces. Keep app secrets on your backend, not in the mobile client, and point the helper at your own proxy/admin endpoint.

- `publish()` and `publishBatch()` always force async delivery with `sync = false`
- expect `202 Accepted` responses with a `publish_id` for publish calls
- list helpers use cursor pagination via `limit` and `cursor`

```kotlin
import io.sockudo.client.PushRegistrationOptions
import io.sockudo.client.PushSubscriptionParams
import io.sockudo.client.SockudoPushRegistration
import kotlinx.coroutines.runBlocking

val push =
    SockudoPushRegistration(
        PushRegistrationOptions(
            endpoint = "https://api.example.com/sockudo/push",
            headers = mapOf("Authorization" to "Bearer session-token"),
        ),
    )

runBlocking {
    val publish =
        push.publish(
            mapOf(
                "recipients" to listOf(mapOf("type" to "channel", "channel" to "orders")),
                "payload" to mapOf("title" to "Order updated", "body" to "Ready for pickup"),
            ),
        )

    println(publish["publish_id"])

    val page = push.listChannelSubscriptions(PushSubscriptionParams(deviceId = "device-1", limit = 20))
    println(page["next_cursor"])
}
```

### Reconnection

Unexpected disconnects emit `ConnectionState.RECONNECTING` and retry with a
bounded quadratic delay of 0s, 1s, 4s, 9s, up to 120s. Protocol retry and
TLS-upgrade close codes reconnect immediately. The default limit is six
attempts; `null` enables unlimited retries.

```kotlin
val client =
    SockudoClient(
        "app-key",
        SockudoOptions(
            cluster = "local",
            maxReconnectAttempts = 10,
            maxReconnectGapInSeconds = 60.0,
            reconnectJitter = 0.5,
        ),
    )

client.bind("reconnecting") { _, _ -> println("reconnecting") }
```

`unavailableTimeout` bounds the full attempt, including token acquisition and
the WebSocket handshake. Stalled attempts are cancelled before retrying,
server-initiated close frames are acknowledged immediately, and stale socket
callbacks cannot disrupt a replacement connection.

The attempt counter resets after a successful connection and on explicit
`connect()` or `disconnect()` calls.

Because that delay is identical for every client, clients dropped by a single
event retry in lockstep. Set `reconnectJitter` to randomize each delay by that
fraction and spread the retries out — `0.5` picks uniformly from 50-100% of the
delay, `1.0` from 0-100%. It defaults to `0.0`, which keeps the delays exact.

### Encrypted Channels

`private-encrypted-*` channels use the `shared_secret` returned by your auth handler. Payload decryption is handled automatically.

## Testing

Standard tests:

```bash
./gradlew :lib:test
```

Live integration tests against a local Sockudo on port `6001`:

```bash
SOCKUDO_LIVE_TESTS=1 ./gradlew :lib:test --tests io.sockudo.client.LiveIntegrationTest
```

The live suite covers:

- public subscribe + publish round-trip
- delta-enabled channel delivery
- encrypted channel decryption

## Publishing

This package is configured for Maven-style publishing.

```bash
./gradlew :lib:publishToMavenLocal
./gradlew :lib:publish
```

GitHub Actions are managed from the monorepo root:

- CI: `.github/workflows/sdk-ci.yml`
- Publish: `.github/workflows/sdk-release.yml` with tag `client-kotlin-vX.Y.Z`
- Setup: see `docs/sdk-publishing-2026.md` for Maven Central credentials and signing.

## Status

The client currently covers the core Sockudo feature set used by the official JS and Swift clients, including encrypted channels and both supported delta algorithms.

## LiveObjects

Use a subscribed, unencrypted Protocol V2 channel on a server with native
LiveObjects enabled. Direct writes require a private or presence channel,
client messages enabled, and permission to publish objects. These examples
initialize a fresh channel. Repeating the setup replaces existing objects.

The `liveObject` property also has the escaped Kotlin alias `` `object` ``.

```kotlin
val root = channel.liveObject.get()
val score = root.get("score")
val unsubscribe = score.subscribe { println(it.value()) }
root.batch {
    set("score", LiveCounter())
    set("active", true)
}
score.increment()
unsubscribe()
```

Collect `channel.liveObject.state` to observe synchronization. Register
`channel.liveObject.onDeleted { id -> ... }` to receive deleted object IDs.
Call the returned function to stop listening.

Unsubscribing clears the local snapshot and cancels outstanding object
requests, including those waiting for the channel to attach. After
resubscribing, obtain the root from the newly subscribed channel.

The SDK starts with a full snapshot and requests incremental updates.
It ignores stale revisions and resynchronizes if a patch does not match
the local revision. The server may also send a full replacement. Persistence
depends on the configured object store. The in-memory store loses state on restart.
