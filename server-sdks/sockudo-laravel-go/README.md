# sockudo-laravel-go

Sockudo integration for [Laravel Go](https://github.com/laravel/go-framework) (`go.laravel.com`).

Builds on the official Sockudo Go HTTP SDK
(`github.com/sockudo/sockudo/server-sdks/sockudo-http-go/v2`) and provides
Laravel Go-native package registration, env config, DI (`From(ctx)`), and
context-aware clients.

## Requirements

- Go 1.27+
- Laravel Go framework (`go.laravel.com`)
- A running Sockudo server

## Install

```sh
go get github.com/sockudo/sockudo/server-sdks/sockudo-laravel-go
```

## Configure

Environment variables (default connection):

```dotenv
SOCKUDO_APP_ID=app-id
SOCKUDO_APP_KEY=app-key
SOCKUDO_APP_SECRET=app-secret
SOCKUDO_HOST=127.0.0.1
SOCKUDO_PORT=6001
SOCKUDO_SCHEME=http
SOCKUDO_TIMEOUT=10
SOCKUDO_CONNECTION=default
```

## Register (Laravel Go)

```go
package main

import (
	sockudo "github.com/sockudo/sockudo/server-sdks/sockudo-laravel-go"
	"go.laravel.com"
)

func main() {
	laravel.Run(laravel.Options{
		Packages: []laravel.Package{sockudo.New()},
	})
}
```

Explicit config (multi-connection):

```go
pkg := sockudo.New(sockudo.WithConfig(sockudo.Config{
	Default: "primary",
	Connections: []sockudo.ConnectionConfig{
		{Name: "primary", AppID: "app-id", Key: "app-key", Secret: "app-secret", Host: "127.0.0.1", Port: 6001, Scheme: "http"},
		{Name: "eu", AppID: "eu-id", Key: "eu-key", Secret: "eu-secret", Host: "eu.example.com", Port: 443, Scheme: "https"},
	},
}))
```

## Usage

```go
client := sockudo.From(ctx)

err := client.Trigger(ctx, "orders", "order.updated", map[string]any{"id": 42})
```

### Multiple connections

```go
mgr := sockudo.From(ctx)
eu, err := mgr.Connection("eu")
if err != nil {
	return err
}
_ = eu.Trigger(ctx, "orders", "order.updated", payload)
```

### Auth / webhooks

```go
resp, err := sockudo.From(ctx).AuthorizePrivateChannel(params)
resp, err := sockudo.From(ctx).AuthorizePresenceChannel(params, sdk.MemberData{UserID: "u1"})
resp, err := sockudo.From(ctx).AuthenticateUser(params, map[string]any{"id": "u1"})
hook, err := sockudo.From(ctx).Webhook(r.Header, body)
```

### Broadcast (Laravel Go native)

Sockudo is Pusher-protocol compatible. Prefer the native Laravel Go Reverb connection
for broadcaster/channel-auth integration:

```go
reverb, err := sockudo.From(ctx).Reverb() // *broadcast.Reverb
_ = reverb
```

Publish-only adapter:

```go
conn, err := sockudo.From(ctx).BroadcastConnection() // implements broadcast.Connection
_ = conn
```

### Capability token (Protocol V2)

```go
token, err := sockudo.From(ctx).CapabilityToken(map[string][]string{
	"private-orders.*": {"subscribe", "publish"},
}, "user-1", time.Hour)
```

### Check command

The package registers `sockudo:check`:

```sh
go run . artisan sockudo:check
go run . artisan sockudo:check --config-only
go run . artisan sockudo:check --connection=eu
```

### Native Sockudo Go SDK APIs

For SDK-native APIs, use `SDK()`:

```go
c, _ := sockudo.From(ctx).Default()
raw, err := c.SDK()
if err != nil {
	return err
}
_ = raw
```

## Notes

- Context is propagated to HTTP requests (cancellation/timeout).
- Clients are safe for concurrent use.
- Do not expose `SOCKUDO_APP_SECRET` to browsers.

## Development

```sh
go test ./...
```

## LiveObjects

Use the matching [Go HTTP SDK](../sockudo-http-go/README.md#liveobjects) from this
checkout. Until a release includes these methods, use a local Go workspace with both
modules and override the pinned HTTP dependency with the sibling module.

```go
raw, err := c.SDKWithContext(ctx)
if err != nil { return err }
object := raw.Object("room")
_, err = object.Publish(map[string]any{"path": "votes", "counterCreate": map[string]int{"count": 0}})
if err != nil { return err }
```
