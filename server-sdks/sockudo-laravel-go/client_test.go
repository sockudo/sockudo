package sockudo

import (
	"context"
	"errors"
	"net/http"
	"testing"

	sdk "github.com/sockudo/sockudo/server-sdks/sockudo-http-go/v2"
)

func TestNewClient(t *testing.T) {
	tests := []struct {
		name    string
		cfg     ConnectionConfig
		wantErr bool
	}{
		{name: "valid", cfg: ConnectionConfig{AppID: "app-id", Key: "app-key", Secret: "app-secret", Host: "127.0.0.1", Port: 6001, Scheme: "http", HTTPClient: okJSONClient(`{}`)}},
		{name: "invalid config", cfg: ConnectionConfig{}, wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := NewClient(tt.cfg)
			if tt.wantErr {
				if err == nil {
					t.Fatal("expected error")
				}
				return
			}

			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
		})
	}
}

func TestClientBasics(t *testing.T) {
	httpClient := okJSONClient(`{"channels":{"presence-ch":{"user_count":1}},"occupied":true,"user_count":1,"subscription_count":1}`)
	c, err := NewClient(ConnectionConfig{AppID: "app-id", Key: "app-key", Secret: "app-secret", Host: "127.0.0.1", Port: 6001, Scheme: "http", HTTPClient: httpClient})
	if err != nil {
		t.Fatal(err)
	}

	var nilClient *Client
	empty := &Client{}

	tests := []struct {
		name    string
		action  string
		wantErr bool
		wantNil bool
	}{
		{name: "config", action: "config"},
		{name: "broadcast", action: "broadcast"},
		{name: "reverb", action: "reverb"},
		{name: "reverb nil client", action: "reverb_nil", wantNil: true},
		{name: "sdk success", action: "sdk"},
		{name: "sdk nil base", action: "sdk_nil_base", wantErr: true},
		{name: "new sdk client nil client", action: "new_sdk_nil_client", wantErr: true},
		{name: "new sdk client nil base", action: "new_sdk_nil_base", wantErr: true},
		{name: "new sdk client nil transport uses default", action: "new_sdk_nil_transport"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var gotErr error
			var gotNil bool

			switch tt.action {
			case "config":
				if c.Config().AppID != "app-id" {
					gotErr = errors.New("bad config")
				}
			case "broadcast":
				if c.Broadcast() == nil {
					gotErr = errors.New("nil broadcast")
				}
			case "reverb":
				if c.Reverb() == nil || c.Reverb().URL == "" {
					gotErr = errors.New("nil reverb")
				}
			case "reverb_nil":
				gotNil = nilClient.Reverb() == nil
			case "sdk":
				raw, err := c.SDK()
				gotErr = err
				if err == nil && raw == nil {
					gotErr = errors.New("nil sdk")
				}
			case "sdk_nil_base":
				_, gotErr = empty.SDK()
			case "new_sdk_nil_client":
				_, gotErr = nilClient.newSDKClient(context.Background())
			case "new_sdk_nil_base":
				_, gotErr = empty.newSDKClient(context.Background())
			case "new_sdk_nil_transport":
				cc, err := NewClient(ConnectionConfig{AppID: "a", Key: "k", Secret: "s", Host: "127.0.0.1", Port: 6001, Scheme: "http"})
				if err != nil {
					gotErr = err
					break
				}
				cc.base.Transport = nil
				cli, err := cc.SDKWithContext(context.Background())
				if err != nil || cli == nil || cli.HTTPClient == nil {
					gotErr = errors.New("unexpected")
				}
			}

			if tt.wantNil {
				if !gotNil {
					t.Fatal("expected nil")
				}
				return
			}

			if tt.wantErr {
				if gotErr == nil {
					t.Fatal("expected error")
				}
				return
			}

			if gotErr != nil {
				t.Fatalf("unexpected error: %v", gotErr)
			}
		})
	}
}

func TestClientMethods(t *testing.T) {
	httpClient := okJSONClient(`{"channels":{"presence-ch":{"user_count":1}},"occupied":true,"user_count":1,"subscription_count":1}`)
	c, err := NewClient(ConnectionConfig{AppID: "app-id", Key: "app-key", Secret: "app-secret", Host: "127.0.0.1", Port: 6001, Scheme: "http", HTTPClient: httpClient})
	if err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()

	tests := []struct {
		name   string
		action string
	}{
		{name: "trigger", action: "trigger"},
		{name: "trigger with params", action: "trigger_with_params"},
		{name: "trigger multi", action: "trigger_multi"},
		{name: "trigger multi with params", action: "trigger_multi_params"},
		{name: "trigger batch", action: "trigger_batch"},
		{name: "send to user", action: "send_to_user"},
		{name: "authorize private", action: "auth_private"},
		{name: "authenticate private", action: "authenticate_private"},
		{name: "authorize presence", action: "auth_presence"},
		{name: "authenticate presence", action: "authenticate_presence"},
		{name: "authenticate user", action: "authenticate_user"},
		{name: "webhook", action: "webhook"},
		{name: "channels", action: "channels"},
		{name: "channel", action: "channel"},
		{name: "channel users", action: "channel_users"},
		{name: "channel history", action: "channel_history"},
		{name: "terminate user connections", action: "terminate_user"},
		{name: "force reconnect user", action: "force_reconnect"},
		{name: "terminate channel connections", action: "terminate_channel"},
		{name: "connection count", action: "connection_count"},
		{name: "capability token default ttl", action: "capability_token"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var gotErr error
			switch tt.action {
			case "trigger":
				gotErr = c.Trigger(ctx, "ch", "ev", map[string]string{"a": "b"})
			case "trigger_with_params":
				_, gotErr = c.TriggerWithParams(ctx, "ch", "ev", map[string]string{"a": "b"}, sdk.TriggerParams{})
			case "trigger_multi":
				gotErr = c.TriggerMulti(ctx, []string{"ch1", "ch2"}, "ev", "data")
			case "trigger_multi_params":
				_, gotErr = c.TriggerMultiWithParams(ctx, []string{"ch1"}, "ev", "data", sdk.TriggerParams{})
			case "trigger_batch":
				_, gotErr = c.TriggerBatch(ctx, []sdk.Event{{Channel: "ch", Name: "ev", Data: "d"}})
			case "send_to_user":
				gotErr = c.SendToUser(ctx, "user-1", "ev", "data")
			case "auth_private":
				_, gotErr = c.AuthorizePrivateChannel([]byte("channel_name=private-ch&socket_id=1.1"))
			case "authenticate_private":
				_, gotErr = c.AuthenticatePrivateChannel([]byte("channel_name=private-ch&socket_id=1.1"))
			case "auth_presence":
				_, gotErr = c.AuthorizePresenceChannel([]byte("channel_name=presence-ch&socket_id=1.1"), sdk.MemberData{UserID: "u1"})
			case "authenticate_presence":
				_, gotErr = c.AuthenticatePresenceChannel([]byte("channel_name=presence-ch&socket_id=1.1"), sdk.MemberData{UserID: "u1"})
			case "authenticate_user":
				_, gotErr = c.AuthenticateUser([]byte("socket_id=1.1"), map[string]any{"id": "u1"})
			case "webhook":
				_, _ = c.Webhook(http.Header{}, []byte("{}"))
			case "channels":
				_, gotErr = c.Channels(ctx, sdk.ChannelsParams{})
			case "channel":
				_, gotErr = c.Channel(ctx, "presence-ch", sdk.ChannelParams{})
			case "channel_users":
				_, gotErr = c.ChannelUsers(ctx, "presence-ch")
			case "channel_history":
				_, gotErr = c.ChannelHistory(ctx, "ch", sdk.HistoryParams{})
			case "terminate_user":
				gotErr = c.TerminateUserConnections(ctx, "user-1")
			case "force_reconnect":
				gotErr = c.ForceReconnectUser(ctx, "user-1")
			case "terminate_channel":
				_, gotErr = c.TerminateChannelConnections(ctx, "ch")
			case "connection_count":
				_, gotErr = c.ConnectionCount(ctx)
			case "capability_token":
				_, gotErr = c.CapabilityToken(map[string][]string{"ch": {"subscribe"}}, "u1", 0)
			}

			if gotErr != nil {
				t.Fatalf("unexpected error: %v", gotErr)
			}
		})
	}
}

func TestClientUninitializedErrors(t *testing.T) {
	empty := &Client{}
	ctx := context.Background()

	tests := []struct {
		name   string
		action string
	}{
		{name: "trigger with params", action: "trigger_with_params"},
		{name: "trigger multi", action: "trigger_multi"},
		{name: "trigger multi params", action: "trigger_multi_params"},
		{name: "trigger batch", action: "trigger_batch"},
		{name: "send to user", action: "send_to_user"},
		{name: "authorize private", action: "auth_private"},
		{name: "authenticate private", action: "authenticate_private"},
		{name: "authorize presence", action: "auth_presence"},
		{name: "authenticate presence", action: "authenticate_presence"},
		{name: "authenticate user", action: "authenticate_user"},
		{name: "webhook", action: "webhook"},
		{name: "channels", action: "channels"},
		{name: "channel", action: "channel"},
		{name: "channel users", action: "channel_users"},
		{name: "channel history", action: "channel_history"},
		{name: "terminate user", action: "terminate_user"},
		{name: "force reconnect", action: "force_reconnect"},
		{name: "terminate channel", action: "terminate_channel"},
		{name: "connection count", action: "connection_count"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var gotErr error
			switch tt.action {
			case "trigger_with_params":
				_, gotErr = empty.TriggerWithParams(ctx, "c", "e", "d", sdk.TriggerParams{})
			case "trigger_multi":
				gotErr = empty.TriggerMulti(ctx, []string{"c"}, "e", "d")
			case "trigger_multi_params":
				_, gotErr = empty.TriggerMultiWithParams(ctx, []string{"c"}, "e", "d", sdk.TriggerParams{})
			case "trigger_batch":
				_, gotErr = empty.TriggerBatch(ctx, nil)
			case "send_to_user":
				gotErr = empty.SendToUser(ctx, "u", "e", "d")
			case "auth_private":
				_, gotErr = empty.AuthorizePrivateChannel(nil)
			case "authenticate_private":
				_, gotErr = empty.AuthenticatePrivateChannel(nil)
			case "auth_presence":
				_, gotErr = empty.AuthorizePresenceChannel(nil, sdk.MemberData{})
			case "authenticate_presence":
				_, gotErr = empty.AuthenticatePresenceChannel(nil, sdk.MemberData{})
			case "authenticate_user":
				_, gotErr = empty.AuthenticateUser(nil, nil)
			case "webhook":
				_, gotErr = empty.Webhook(http.Header{}, nil)
			case "channels":
				_, gotErr = empty.Channels(ctx, sdk.ChannelsParams{})
			case "channel":
				_, gotErr = empty.Channel(ctx, "c", sdk.ChannelParams{})
			case "channel_users":
				_, gotErr = empty.ChannelUsers(ctx, "c")
			case "channel_history":
				_, gotErr = empty.ChannelHistory(ctx, "c", sdk.HistoryParams{})
			case "terminate_user":
				gotErr = empty.TerminateUserConnections(ctx, "u")
			case "force_reconnect":
				gotErr = empty.ForceReconnectUser(ctx, "u")
			case "terminate_channel":
				_, gotErr = empty.TerminateChannelConnections(ctx, "c")
			case "connection_count":
				_, gotErr = empty.ConnectionCount(ctx)
			}

			if gotErr == nil {
				t.Fatal("expected error")
			}
		})
	}
}

func TestClientContextAndHTTPErrors(t *testing.T) {
	tests := []struct {
		name      string
		action    string
		cancelCtx bool
	}{
		{name: "context canceled trigger", action: "trigger", cancelCtx: true},
		{name: "trigger multi http error", action: "trigger_multi"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			httpClient := mockHTTPClient(func(r *http.Request) (*http.Response, error) {
				if tt.cancelCtx {
					return nil, r.Context().Err()
				}
				return nil, errors.New("boom")
			})

			c, err := NewClient(ConnectionConfig{AppID: "app-id", Key: "app-key", Secret: "app-secret", Host: "127.0.0.1", Port: 6001, Scheme: "http", HTTPClient: httpClient})
			if err != nil {
				t.Fatal(err)
			}

			ctx := context.Background()
			if tt.cancelCtx {
				var cancel context.CancelFunc
				ctx, cancel = context.WithCancel(context.Background())
				cancel()
			}

			var gotErr error
			switch tt.action {
			case "trigger":
				gotErr = c.Trigger(ctx, "orders", "order.updated", "x")
			case "trigger_multi":
				gotErr = c.TriggerMulti(ctx, []string{"ch"}, "ev", "d")
			}

			if gotErr == nil {
				t.Fatal("expected error")
			}
		})
	}
}
