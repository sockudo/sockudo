# sockudo

Official Node.js server SDK for [Sockudo](https://github.com/sockudo/sockudo) — a fast, self-hosted WebSocket server with full Pusher HTTP API compatibility.

## Supported Platforms

This SDK supports **Node.js 22+** and uses the built-in `fetch` implementation.

## Installation

For apps, install the published package:

```bash
npm install sockudo
# or: yarn add sockudo
# or: bun add sockudo
```

For contributors working inside this repository, build the SDK from its package directory:

```bash
cd server-sdks/sockudo-http-node
npm install
npm run build
```

## Importing

```javascript
// CommonJS
const Sockudo = require("sockudo")

// ESM
import Sockudo from "sockudo"
```

All external APIs have TypeScript definitions included — no separate `@types` package required.

## Configuration

```javascript
const sockudo = new Sockudo({
  appId: "your-app-id",
  key: "your-app-key",
  secret: "your-app-secret",
  host: "127.0.0.1",    // self-hosted Sockudo instance
  port: 6001,
  useTLS: false,
})
```

| Option | Type | Default | Description |
|--------|------|---------|-------------|
| `appId` | string \| number | — | Application ID |
| `key` | string | — | Application key |
| `secret` | string | — | Application secret |
| `host` | string | `localhost` | Sockudo server host |
| `port` | string \| number | `undefined` | Sockudo server port; omit to use the scheme default |
| `useTLS` | boolean | `false` | Use HTTPS/WSS |
| `timeout` | number | `undefined` | Request timeout in milliseconds, until response headers |
| `maxRetries` | number | `3` | Maximum total attempts for retryable `trigger` and `triggerBatch` failures |
| `dispatcher` | `undici` dispatcher | Node default | Custom `undici` dispatcher for keep-alive pools, proxies, or TLS settings. Requires installing `undici`. |

To route through a proxy, pass an `undici` dispatcher. `undici` is not bundled with this SDK, so
install it alongside the `undici` version bundled with your Node release (`npm install undici`):

```javascript
const { ProxyAgent } = require("undici")

const sockudo = new Sockudo({
  // ...
  dispatcher: new ProxyAgent("http://proxy.internal:8080"),
})
```

### Instantiation from URL

```javascript
const sockudo = Sockudo.forURL("http://key:secret@127.0.0.1:6001/apps/app-id")
```

## Publishing Events

### Single Channel

```javascript
await sockudo.trigger("my-channel", "my-event", { message: "hello world" })
```

### Multiple Channels

```javascript
await sockudo.trigger(
  ["channel-1", "channel-2", "channel-3"],
  "my-event",
  { message: "hello world" }
)
```

You can trigger on up to 100 channels in a single call.

### Batch Events

Send multiple events in a single HTTP request (up to 10 events per call):

```javascript
await sockudo.triggerBatch([
  { channel: "channel-1", name: "event-1", data: { x: 1 } },
  { channel: "channel-2", name: "event-2", data: { x: 2 } },
  { channel: "channel-3", name: "event-3", data: { x: 3 } },
])
```

### Excluding a Socket Recipient

Pass `socket_id` to prevent the triggering connection from receiving its own event:

```javascript
await sockudo.trigger("my-channel", "my-event", { message: "hello" }, {
  socket_id: "123.456",
})
```

### Idempotent Publishing

Use `idempotency_key` to safely retry publishes without causing duplicate deliveries. The server deduplicates events with the same key within the configured window.

#### Explicit key

```javascript
await sockudo.trigger("my-channel", "my-event", { message: "hello" }, {
  idempotency_key: "order-shipped-order-789",
})
```

#### Auto-generated UUID

Pass `true` to have the SDK generate a UUID once for this publish call. SDK retries reuse that
key and request body:

```javascript
await sockudo.trigger("my-channel", "my-event", { message: "hello" }, {
  idempotency_key: true,
})
```

For retries across separate calls, such as queue redeliveries, use an explicit stable key derived
from the logical operation, as shown above. A newly generated UUID does not deduplicate a later
call.

### LiveObjects

Create a counter and increment it in one signed batch. See the [operation formats](../README.md#liveobjects-over-signed-http) for maps, typed reads, and IDs.

```js
const object = sockudo.channel("room").object;
await object.publish([
  { path: "votes", counterCreate: { count: 0 } },
  { path: "votes", counterInc: { number: 1 } },
]);
const votes = await object.get({ path: "votes" });
const { objectId, ...mapCreateWithObjectId } = await object.generateObjectId({
  mapCreate: { semantics: "lww" },
});
await object.publish({ objectId, mapCreateWithObjectId });
```

## Channel Authorization

### Private Channel

```javascript
const auth = sockudo.authorizeChannel(socketId, channelName)
// Returns: { auth: "key:signature" }
```

### Presence Channel

Pass user data as the third argument to authorize a presence channel subscription:

```javascript
const auth = sockudo.authorizeChannel(socketId, channelName, {
  user_id: "user-123",
  user_info: {
    name: "Jane Doe",
    email: "jane@example.com",
  },
})
// Returns: { auth: "key:signature", channel_data: "..." }
```

## User Authentication

Authenticate a user connection for user-targeted events:

```javascript
const auth = sockudo.authenticateUser(socketId, {
  id: "user-123",
  user_info: {
    name: "Jane Doe",
    role: "admin",
  },
})
// Returns: { auth: "key:signature", user_data: "..." }
```

## Terminating User Connections

Disconnect all active connections for a given user:

```javascript
await sockudo.terminateUserConnections("user-123")
```

### Force Reconnect User

Close all active connections for a user with code `4200`, prompting clients to reconnect:

```javascript
await sockudo.forceReconnectUser("user-123");
```

## Terminating Channel Connections

Close every connection subscribed to a channel, across all nodes. Clients are closed with code
`4009`, so Pusher-compatible clients do not reconnect automatically:

```javascript
const response = await sockudo.terminateChannelConnections("private-room");
const { closed_connections } = await response.json();
```

## Connection Count

Get the app's current connection count across the cluster (`GET /apps/{appId}/connections`,
compatible with Laravel Reverb):

```javascript
const { connections } = await sockudo.getConnectionCount();
```

## Webhooks

Verify and parse incoming Sockudo webhooks:

```javascript
const webhook = sockudo.webhook({
  rawBody: req.rawBody,     // raw string body
  headers: req.headers,
})

if (webhook.isValid()) {
  const data = webhook.getData()
  const events = webhook.getEvents()
  const time = webhook.getTime()

  for (const event of events) {
    console.log(event.name, event.channel, event.data)
  }
}
```

`isValid()` also accepts additional tokens to check against (useful during key rotation):

```javascript
webhook.isValid([
  { key: "old-key", secret: "old-secret" },
])
```

## Application State

```javascript
// List all channels
const response = await sockudo.get({ path: "/channels", params: {} })
const body = await response.json()

// Get a specific channel
const response = await sockudo.get({ path: "/channels/my-channel", params: {} })

// List users in a presence channel
const response = await sockudo.get({ path: "/channels/presence-room/users" })
```

## Express Integration

### Channel Authorization Endpoint

```javascript
import express from "express"
import Sockudo from "sockudo"

const app = express()
const sockudo = new Sockudo({
  appId: process.env.SOCKUDO_APP_ID,
  key: process.env.SOCKUDO_KEY,
  secret: process.env.SOCKUDO_SECRET,
  host: "127.0.0.1",
  port: 6001,
})

app.post("/sockudo/auth", express.urlencoded({ extended: false }), (req, res) => {
  const { socket_id, channel_name } = req.body

  if (!isUserAuthorized(req, channel_name)) {
    return res.status(403).json({ error: "Forbidden" })
  }

  let presenceData
  if (channel_name.startsWith("presence-")) {
    presenceData = {
      user_id: req.user.id,
      user_info: { name: req.user.name },
    }
  }

  const auth = sockudo.authorizeChannel(socket_id, channel_name, presenceData)
  res.json(auth)
})
```

### Webhook Endpoint

```javascript
app.post(
  "/sockudo/webhook",
  express.raw({ type: "application/json" }),
  (req, res) => {
    const webhook = sockudo.webhook({
      rawBody: req.body.toString(),
      headers: req.headers,
    })

    if (!webhook.isValid()) {
      return res.status(401).send("Invalid signature")
    }

    for (const event of webhook.getEvents()) {
      console.log("Webhook event:", event)
    }

    res.sendStatus(200)
  }
)
```

A runnable version of this endpoint lives in
[`examples/webhook_endpoint.js`](examples/webhook_endpoint.js):

```bash
SOCKUDO_APP_ID=<app-id> SOCKUDO_KEY=<app-key> SOCKUDO_SECRET=<app-secret> \
  node examples/webhook_endpoint.js
```

## Fastify Integration

```javascript
import Fastify from "fastify"
import Sockudo from "sockudo"

const app = Fastify()
const sockudo = new Sockudo({
  appId: process.env.SOCKUDO_APP_ID,
  key: process.env.SOCKUDO_KEY,
  secret: process.env.SOCKUDO_SECRET,
})

app.addContentTypeParser(
  "application/x-www-form-urlencoded",
  { parseAs: "string" },
  (req, body, done) => {
    done(null, Object.fromEntries(new URLSearchParams(body)))
  }
)

app.post("/sockudo/auth", (req, reply) => {
  const { socket_id, channel_name } = req.body
  const auth = sockudo.authorizeChannel(socket_id, channel_name)
  reply.send(auth)
})
```

## TypeScript

```typescript
import Sockudo = require("sockudo")

const sockudo = new Sockudo({
  appId: process.env.SOCKUDO_APP_ID!,
  key: process.env.SOCKUDO_KEY!,
  secret: process.env.SOCKUDO_SECRET!,
  host: "127.0.0.1",
})

const options: Sockudo.TriggerParams = {
  socket_id: "123.456",
  idempotency_key: "my-idempotency-key",
}

await sockudo.trigger("my-channel", "my-event", { data: true }, options)

const batch: Sockudo.BatchEvent[] = [
  { channel: "ch-1", name: "event-a", data: { value: 1 } },
  { channel: "ch-2", name: "event-b", data: { value: 2 } },
]

await sockudo.triggerBatch(batch)
```

## Apple Live Activities

The push API supports ActivityKit start, update, end, and iOS 18 broadcast channels. Broadcast
publishing remains one APNs request regardless of channel subscriber count.

```typescript
const channel = await sockudo.createApnsLiveActivityChannel("mostRecent")

await sockudo.publishPush({
  publishId: "match-90-score-3-1",
  recipients: [{
    type: "recipient",
    recipient: {
      transportType: "apnsLiveActivityBroadcast",
      channelId: channel.channelId,
      storagePolicy: channel.storagePolicy,
    },
  }],
  payload: {},
  liveActivity: {
    event: "update",
    timestamp: Math.floor(Date.now() / 1000),
    contentState: { home: 3, away: 1 },
    priority: "conservePower",
  },
})
```

Use `apnsLiveActivity` with an `activityToken` for direct push-to-start and per-activity updates.
Delete channels with `deleteApnsLiveActivityChannel` when their audience is retired.

## Testing

```bash
npm install
npm test
```

## Channel History

```javascript
const page = await sockudo.channelHistory("my-channel", {
  limit: 50,
  direction: "newest_first",
})

const nextPage = await sockudo.channelHistory("my-channel", {
  cursor: "opaque-cursor-from-previous-page",
})
```

## Pusher SDK Compatibility

Sockudo implements the full Pusher HTTP API. If you prefer to use the official `pusher` npm package or are migrating from Pusher, point it at your Sockudo instance without any other changes:

```javascript
const Pusher = require("pusher")

const client = new Pusher({
  appId: "app-id",
  key: "app-key",
  secret: "app-secret",
  host: "127.0.0.1",
  port: "6001",
  useTLS: false,
})
```

All standard Pusher SDK calls work against a self-hosted Sockudo server without modification.

## License

MIT
