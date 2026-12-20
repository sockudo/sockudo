# Sockudo.Client

Official .NET client SDK for Sockudo.

`Sockudo.Client` is a Pusher-compatible realtime client for .NET applications. It preserves the familiar subscribe/bind/channel model while adding Sockudo-native features such as filter-aware subscriptions, delta reconstruction, and encrypted channel handling.

## Features

- Protocol V2 by default, with V1 compatibility
- Public, private, presence, and encrypted channel types
- Proxy-backed presence history and presence snapshot helpers
- Protocol V2 capability-token URL auth and refresh events
- Presence member data updates without leave/rejoin flaps
- Tag filters and per-subscription event filters
- Continuity-aware connection recovery (`stream_id` + `serial`)
- Message deduplication
- User sign-in and watchlist event handling
- JSON, MessagePack, and Protobuf codecs
- Fossil and Xdelta3/VCDIFF delta support
- Encrypted channel shared-secret payload decryption

## Installation

Install the published NuGet package:

```bash
dotnet add package Sockudo.Client --version 2.2.0
```

Or add it directly to your project file:

```xml
<PackageReference Include="Sockudo.Client" Version="2.2.0" />
```

For local monorepo development, reference
`client-sdks/sockudo-dotnet/src/Sockudo.Client/Sockudo.Client.csproj` directly.

## Quick Start

```csharp
using Sockudo.Client;

var client = new SockudoClient(
    "app-key",
    new SockudoOptions
    {
        Cluster = "local",
        ForceTls = false,
        WsHost = "127.0.0.1",
        WsPort = 6001,
    }
);

var channel = client.Subscribe("public-updates");
channel.Bind("price-updated", (data, meta) => Console.WriteLine(data));

await client.ConnectAsync();
await Task.Delay(TimeSpan.FromSeconds(30));
await client.DisconnectAsync();
```

Protocol V2 heartbeat behavior:

- Sockudo servers use native WebSocket ping/pong frames for automatic heartbeat traffic
- .NET runtimes may still use lightweight `sockudo:ping` / `sockudo:pong` fallback messages for client-side activity checks when native ping APIs are not exposed through the active transport surface
- fallback heartbeat messages are intentionally excluded from V2 recovery metadata such as `message_id`, `serial`, and `stream_id`

MessagePack and Protobuf preserve `byte[]` message data as native binary. The
MessagePack representation uses the additive `["binary", <bin>]` tagged value;
existing string and JSON variants are unchanged.

## Advanced Usage

### Private Channel Authorization

Use an endpoint URL (the default) or supply a fully custom async handler:

```csharp
using Sockudo.Client;

var client = new SockudoClient(
    "app-key",
    new SockudoOptions
    {
        Cluster = "local",
        WsHost = "127.0.0.1",
        WsPort = 6001,
        ChannelAuthorization = new ChannelAuthorizationOptions(
            Endpoint: "https://api.example.com/sockudo/auth",
            // Or override entirely:
            CustomHandler: async request =>
            {
                // Call your own backend to produce a signed auth token.
                return new ChannelAuthorizationData(
                    Auth: "app-key:hmac-sha256-signature",
                    ChannelData: """{"user_id":"42"}"""
                );
            }
        ),
    }
);

var channel = client.Subscribe("private-orders");
channel.Bind("order-placed", (data, meta) => Console.WriteLine(data));

await client.ConnectAsync();
```

### Capability Token Auth

Protocol V2 connections can carry a Sockudo capability token in the initial WebSocket URL. Supply either a static token or an async provider:

```csharp
var client = new SockudoClient(
    "app-key",
    new SockudoOptions(
        Cluster: "local",
        WsHost: "127.0.0.1",
        WsPort: 6001,
        ForceTls: false,
        TokenAuthentication: new TokenAuthenticationOptions(
            TokenProvider: async cancellationToken =>
            {
                // Call your backend and return a fresh capability token.
                return await FetchSockudoTokenAsync(cancellationToken);
            }
        )
    )
);

client.Bind("sockudo:auth_success", (data, _) => Console.WriteLine(data));
client.Bind("error", (error, _) =>
{
    if (error is TokenExpiredException or TokenRevokedException)
    {
        Console.WriteLine(error);
    }
});

await client.ConnectAsync();
```

When `TokenProvider` returns a JWT with `exp`, the SDK parses `iat`/`exp` without validating the signature and schedules a `sockudo:auth` refresh at 80% of the token lifetime. If `iat` is missing, the schedule is based on the current time and `exp`. Opaque tokens, unparsable tokens, and static `Token` values without a provider are reactive/manual only. When the server emits `sockudo:token_expired` with code `40142`, the SDK still calls `TokenProvider` and sends a refresh frame; code `40160` is surfaced as `TokenRevokedException`.

Capability-token authentication requires Protocol V2. Configuring
`TokenAuthentication` with a V1 protocol version throws `UnsupportedFeature`
instead of opening an unauthenticated socket.

### Presence Channels

```csharp
var channel = client.Subscribe("presence-lobby");

channel.Bind("pusher:subscription_succeeded", (data, meta) =>
    Console.WriteLine($"members: {data}"));
channel.Bind("pusher:member_added", (data, meta) =>
    Console.WriteLine($"joined: {data}"));
channel.Bind("pusher:member_removed", (data, meta) =>
    Console.WriteLine($"left: {data}"));

await client.ConnectAsync();
```

Protocol V2 presence channels can update the current member data without a leave/rejoin cycle:

```csharp
var presence = (PresenceChannel)client.Subscribe("presence-lobby");
presence.Bind("sockudo:presence_update", (member, _) => Console.WriteLine(member));

await presence.UpdateAsync(new Dictionary<string, object?>
{
    ["status"] = "thinking",
});
```

### Presence History

Client-side presence history is proxy-backed. `Sockudo.Client` does not sign the server REST API directly; configure `PresenceHistory.Endpoint` to call your own backend proxy, which then signs and forwards the request to Sockudo.

```csharp
var client = new SockudoClient(
    "app-key",
    new SockudoOptions(
        Cluster: "local",
        WsHost: "127.0.0.1",
        WsPort: 6001,
        PresenceHistory: new PresenceHistoryOptions(
            Endpoint: "https://api.example.com/sockudo/presence-history"
        )
    )
);

var channel = (PresenceChannel)client.Subscribe("presence-lobby");
var page = await channel.HistoryAsync(
    new PresenceHistoryParams(Limit: 50, Direction: "newest_first")
);
if (page.HasNext())
{
    var nextPage = await page.NextAsync();
}

var snapshot = await channel.SnapshotAsync(
    new PresenceSnapshotParams(AtSerial: 4)
);
```

### Push Proxy Helpers

Push registration and publish helpers are HTTP/proxy surfaces. Keep Sockudo app secrets on your backend and point the client helper at your own proxy/admin endpoint.

- `PublishAsync` and `PublishBatchAsync` always send `sync = false`
- publish calls should expect `202 Accepted` responses with a `publish_id`
- list helpers use `limit` and `cursor` query parameters

```csharp
using Sockudo.Client;

var push = new SockudoPushRegistration(
    new PushRegistrationOptions(
        Endpoint: "https://api.example.com/sockudo/push",
        Headers: new Dictionary<string, string>
        {
            ["Authorization"] = "Bearer session-token",
        }
    )
);

var publish = await push.PublishAsync(
    new Dictionary<string, object?>
    {
        ["recipients"] = new[]
        {
            new Dictionary<string, object?> { ["type"] = "channel", ["channel"] = "orders" },
        },
        ["payload"] = new Dictionary<string, object?>
        {
            ["title"] = "Order updated",
            ["body"] = "Ready for pickup",
        },
    }
);
Console.WriteLine(publish["publish_id"]);

var page = await push.ListChannelSubscriptionsAsync(
    new PushSubscriptionParams(DeviceId: "device-1", Limit: 20)
);
Console.WriteLine(page["next_cursor"]);
```

#### Apple Live Activities

ActivityKit belongs to the iOS host application, because its APIs are generic over your app's own
`ActivityAttributes` and the Live Activity UI is a Swift Widget Extension. From .NET (for example a
.NET for iOS or MAUI app with a small Swift binding), observe every push-to-start and activity-token
rotation through your native bridge and upload the typed update to your authenticated backend:

```csharp
var update = ApnsLiveActivityTokenUpdate.Activity(activityId, ApnsLiveActivityTokenUpdate.EncodeHex(tokenBytes));
await backend.ReplaceLiveActivityTokenAsync(update.ToJson());
```

If an authenticated application proxy is allowed to publish only for the current user's activities,
use the validated request builder. Validation mirrors the server rules (`lowPower` is broadcast-only,
`start` requires `attributesType`, `attributes`, and `alert`, input push token and channel are
mutually exclusive) and throws `ArgumentException` before anything is sent:

```csharp
var accepted = await push.PublishLiveActivityAsync(
    new ApnsLiveActivityPublishRequest(
        PublishId: "ride-184-update-42",
        Recipient: new ApnsLiveActivityTokenRecipient(currentActivityToken),
        LiveActivity: new ApnsLiveActivityPayload(
            ApnsLiveActivityEvent.Update,
            Timestamp: DateTimeOffset.UtcNow.ToUnixTimeSeconds(),
            ContentState: new Dictionary<string, object?> { ["status"] = "arriving", ["etaMinutes"] = 1 },
            StaleDate: DateTimeOffset.UtcNow.ToUnixTimeSeconds() + 120,
            Priority: ApnsLiveActivityPriority.ConservePower)));
```

Broadcast requests use `ApnsLiveActivityBroadcastRecipient(channelId, ApnsChannelStoragePolicy.MostRecent)`
and should carry `ExpiresAtMs`. Never embed a Sockudo app secret, APNs provider key, or unrestricted
`push-admin` capability in the app. See the
[Apple Live Activities guide](../../docs/content/docs/server/apple-live-activities.mdx) for setup,
channel lifecycle, and payload rules.

### Tag Filter Subscriptions

Server-side tag filtering is a V2 feature. Only messages whose tags match the filter expression are delivered to this subscription.

```csharp
using Sockudo.Client;

var channel = client.Subscribe(
    "price:btc",
    new SubscriptionOptions(
        Filter: Filter.Eq("market", "spot"),
        Events: new[] { "price.updated" },
        Expression: "data.price >= `100`"
    )
);

// Compound filters
var channel2 = client.Subscribe(
    "price:btc",
    new SubscriptionOptions(
        Filter: Filter.And(
            Filter.Eq("market", "spot"),
            Filter.Gt("spread", "0")
        )
    )
);
```

### Delta Compression And Rewind

Request delta-compressed delivery to reduce bandwidth for channels that carry frequently-updated payloads:

```csharp
var channel = client.Subscribe(
    "orderbook:btc-usd",
    new SubscriptionOptions(
        Delta: new ChannelDeltaSettings(Enabled: true, Algorithm: DeltaAlgorithm.Xdelta3)
    )
);
channel.Bind("snapshot", (data, meta) => Console.WriteLine(data));

var rewindChannel = client.Subscribe(
    "market:btc",
    new SubscriptionOptions(
        Rewind: new SubscriptionRewind.Seconds(30)
    )
);

client.Bind("sockudo:resume_success", (data, _) => Console.WriteLine(data));
rewindChannel.Bind("sockudo:rewind_complete", (data, _) => Console.WriteLine(data));
```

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

```csharp
using Sockudo.Client;

var client = new SockudoClient(
    "app-key",
    new SockudoOptions { Cluster = "local", WsHost = "127.0.0.1", WsPort = 6001, ProtocolVersion = 2 }
);

MutableMessageState? state = null;

var channel = client.Subscribe("chat:room-1");
channel.BindGlobal((eventName, data) =>
{
    if (data is not SockudoEvent ev || !MutableMessageReducer.IsMutableMessageEvent(ev))
        return;
    try
    {
        state = MutableMessageReducer.ReduceMutableMessageEvent(state, ev);
        Console.WriteLine($"{state.MessageSerial} {state.Action} {state.Data}");
    }
    catch (InvalidOperationException ex)
    {
        Console.Error.WriteLine($"mutable message reduction failed: {ex.Message}");
    }
});

await client.ConnectAsync();
```

Proxy-backed write helpers are available when `VersionedMessages.Endpoint` is configured. The client posts to your backend with actions such as `publish_create`, `message_append`, `message_update`, and `message_delete`; the backend signs and forwards to Sockudo HTTP APIs.

```csharp
var channel = client.Subscribe("chat:room-1");

var created = await channel.CreateVersionedMessageAsync(
    "ai-output",
    "Hello",
    new VersionedMessageCreateOptions(MessageId: "turn-1-output")
);

await channel.AppendVersionedMessageAsync(created.MessageSerial, " world");
await channel.UpdateVersionedMessageAsync(
    created.MessageSerial,
    new VersionedMessageMutationOptions(Data: "Hello world!")
);
await channel.DeleteVersionedMessageAsync(created.MessageSerial);
```

For gap-free late-join backfills on V2, successful subscriptions expose `channel.AttachSerial` when the server includes `attach_serial`, and channel history accepts `UntilAttach`:

```csharp
var history = await channel.ChannelHistoryAsync(
    new ChannelHistoryParams(Limit: 100, UntilAttach: true)
);
```

### Encrypted Channels

`private-encrypted-*` channels decrypt payloads automatically using the `SharedSecret` returned by your auth endpoint or custom handler.

```csharp
var channel = client.Subscribe("private-encrypted-documents");
channel.Bind("doc-updated", (data, meta) => Console.WriteLine(data)); // data is already decrypted
```

Your auth handler must populate `SharedSecret` in `ChannelAuthorizationData`:

```csharp
CustomHandler: async request => new ChannelAuthorizationData(
    Auth: "app-key:hmac-sha256-signature",
    SharedSecret: "base64-encoded-32-byte-secret"
)
```

### User Sign-In

```csharp
var client = new SockudoClient(
    "app-key",
    new SockudoOptions
    {
        Cluster = "local",
        WsHost = "127.0.0.1",
        WsPort = 6001,
        UserAuthentication = new UserAuthenticationOptions(
            Endpoint: "https://api.example.com/sockudo/user-auth"
        ),
    }
);

await client.ConnectAsync();
await client.User.SignInAsync();
```

### Connection State Events

```csharp
var client = new SockudoClient(
    "app-key",
    new SockudoOptions(
        Cluster: "local",
        MaxReconnectAttempts: 10,
        MaxReconnectGapInSeconds: 60,
        ReconnectJitter: 0.5
    )
);

client.Bind("state_change", (value, _) =>
{
    var change = (StateChange)value!;
    Console.WriteLine($"connection: {change.Previous} -> {change.Current}");
});
client.Bind("reconnecting", (_, _) => Console.WriteLine("reconnecting..."));

await client.ConnectAsync();
```

Unexpected disconnects retry with a quadratic delay of 0s, 1s, 4s, 9s, up to
120s by default. Protocol retry and TLS-upgrade close codes reconnect
immediately. The default limit is six attempts; set `MaxReconnectAttempts` to
`null` for unlimited retries. The counter resets after a successful connection
and on explicit connect or disconnect calls.

Because that delay is identical for every client, clients dropped by a single
event retry in lockstep. Set `ReconnectJitter` to randomize each delay by that
fraction and spread the retries out - `0.5` picks uniformly from 50-100% of the
delay, `1.0` from 0-100%. It defaults to `0.0`, which keeps the delays exact.

### Protocol V2

V2 is the default. To explicitly request it or to downgrade to V1 for strict Pusher SDK compatibility:

```csharp
// V2 (default) — enables continuity tokens, message_id, recovery, filters, delta
var client = new SockudoClient("app-key", new SockudoOptions { Cluster = "local", ProtocolVersion = 2 });

// V1 — plain Pusher protocol, compatible with official Pusher SDKs
var client = new SockudoClient("app-key", new SockudoOptions { Cluster = "local", ProtocolVersion = 1 });
```

## Requirements

- .NET 6+ or .NET 8+

## Testing

Run the unit and integration test suite:

```bash
dotnet test client-sdks/sockudo-dotnet/tests/Sockudo.Client.Tests/Sockudo.Client.Tests.csproj
```

Live integration tests against a local Sockudo server on port `6001`:

```bash
SOCKUDO_LIVE_TESTS=1 dotnet test client-sdks/sockudo-dotnet/tests/Sockudo.Client.Tests/Sockudo.Client.Tests.csproj
```

The live suite covers:

- public subscribe + publish round-trip
- delta-enabled channel delivery
- encrypted channel decryption

## CI/CD

GitHub Actions are managed from the monorepo root:

- CI: `.github/workflows/sdk-ci.yml`
- Publish: `.github/workflows/sdk-release.yml` with tag `client-dotnet-vX.Y.Z`
- Setup: see `docs/sdk-publishing-2026.md` for NuGet trusted publishing.

## Status

The package covers the core Sockudo feature set, including encrypted channels and both supported delta algorithms, and is suitable for publishing as the official .NET SDK.

## LiveObjects

Use a subscribed, unencrypted Protocol V2 channel on a server with native
LiveObjects enabled. Direct writes require a private or presence channel,
client messages enabled, and permission to publish objects. These examples
initialize a fresh channel. Repeating the setup replaces existing objects.

Use `GetAsync()` to synchronize, then read the current value through a path.
Unsubscribing clears the snapshot and fails outstanding requests, including
those waiting for the subscription to attach. After resubscribing, call
`await channel.Object.GetAsync()` on the returned channel to read the new snapshot.

```csharp
var root = await channel.Object.GetAsync();
var score = root.Get("score");
var unsubscribe = score.Subscribe(path => Console.WriteLine(path.Value()));
await root.BatchAsync(batch =>
{
    batch.Set("score", new LiveCounter());
    batch.Set("active", true);
});
await score.IncrementAsync();
unsubscribe();
```

Read `channel.Object.State` for the current status. Subscribe to the
`StateChanged` and `ObjectDeleted` events to observe synchronization and
deleted object IDs.

The SDK starts with a full snapshot and requests incremental updates.
It ignores stale revisions and resynchronizes if a patch does not match
the local revision. The server may also send a full replacement. Persistence
depends on the configured object store. The in-memory store loses state on restart.
