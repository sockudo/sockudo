package sockudo

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"

	"go.laravel.com/broadcast"
)

func TestBroadcastConnectionPublish(t *testing.T) {
	tests := []struct {
		name      string
		nilClient bool
		message   broadcast.Message
		wantErr   bool
		wantBody  []string
		wantNoReq bool
	}{
		{
			name:     "publishes raw json payload without decode",
			message:  broadcast.Message{Name: "order.updated", Channels: []broadcast.Channel{broadcast.Public("orders")}, Data: []byte(`{"id":1}`), Socket: "123.456"},
			wantBody: []string{`"name":"order.updated"`, `"channels":["orders"]`, `"socket_id":"123.456"`},
		},
		{
			name:      "empty channels is no-op",
			message:   broadcast.Message{Name: "evt"},
			wantNoReq: true,
		},
		{
			name:      "nil client returns error",
			nilClient: true,
			message:   broadcast.Message{Name: "evt", Channels: []broadcast.Channel{broadcast.Public("orders")}, Data: []byte(`{}`)},
			wantErr:   true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var body string
			httpClient := mockHTTPClient(func(r *http.Request) (*http.Response, error) {
				b, err := io.ReadAll(r.Body)
				if err != nil {
					return nil, err
				}
				body = string(b)
				return jsonResponse(200, "{}"), nil
			})

			var conn *BroadcastConnection
			if tt.nilClient {
				conn = &BroadcastConnection{}
			} else {
				c, err := NewClient(ConnectionConfig{AppID: "app-id", Key: "app-key", Secret: "app-secret", Host: "127.0.0.1", Port: 6001, Scheme: "http", HTTPClient: httpClient})
				if err != nil {
					t.Fatal(err)
				}
				conn = NewBroadcastConnection(c)
			}

			err := conn.Publish(context.Background(), tt.message)
			if tt.wantErr {
				if err == nil {
					t.Fatal("expected error")
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if tt.wantNoReq && body != "" {
				t.Fatalf("expected no request, got %s", body)
			}
			for _, want := range tt.wantBody {
				if !strings.Contains(body, want) {
					t.Fatalf("missing %q in body: %s", want, body)
				}
			}
		})
	}
}
