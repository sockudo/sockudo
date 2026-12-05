package sockudo

import (
	"context"
	"fmt"

	sdk "github.com/sockudo/sockudo/server-sdks/sockudo-http-go/v2"
	"go.laravel.com/broadcast"
)

var emptyJSONPayload = []byte("{}")

// BroadcastConnection publishes Laravel Go broadcast messages to Sockudo.
// It implements go.laravel.com/broadcast.Connection.
type BroadcastConnection struct {
	client *Client
}

// NewBroadcastConnection creates a broadcast connection backed by a Sockudo client.
func NewBroadcastConnection(client *Client) *BroadcastConnection {
	return &BroadcastConnection{client: client}
}

// Publish sends a broadcast message to Sockudo.
func (b *BroadcastConnection) Publish(ctx context.Context, message broadcast.Message) error {
	if b.client == nil {
		return fmt.Errorf("sockudo: broadcast connection has no client")
	}

	n := len(message.Channels)
	if n == 0 {
		return nil
	}

	channels := make([]string, n)
	for i, ch := range message.Channels {
		channels[i] = ch.String()
	}

	data := any(emptyJSONPayload)
	if len(message.Data) > 0 {
		// jsontext.Value is []byte-backed; conversion shares backing array (no copy).
		data = []byte(message.Data)
	}

	var params sdk.TriggerParams
	if message.Socket != "" {
		params.SocketID = &message.Socket
	}

	_, err := b.client.TriggerMultiWithParams(ctx, channels, message.Name, data, params)
	return err
}
