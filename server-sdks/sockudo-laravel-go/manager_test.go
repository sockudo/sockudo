package sockudo

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	sdk "github.com/sockudo/sockudo/server-sdks/sockudo-http-go/v2"
)

func TestNewManager(t *testing.T) {
	tests := []struct {
		name    string
		cfg     Config
		wantErr bool
	}{
		{
			name: "valid",
			cfg:  Config{Connections: []ConnectionConfig{{Name: "default", AppID: "a", Key: "k", Secret: "s"}}},
		},
		{
			name:    "invalid config",
			cfg:     Config{Connections: []ConnectionConfig{{Name: "default"}}},
			wantErr: true,
		},
		{
			name: "factory success",
			cfg: Config{Connections: []ConnectionConfig{{Name: "default", AppID: "a", Key: "k", Secret: "s"}}, NewClient: func(cfg ConnectionConfig) (*Client, error) {
				return NewClient(cfg)
			}},
		},
		{
			name: "factory error",
			cfg: Config{Connections: []ConnectionConfig{{Name: "default", AppID: "a", Key: "k", Secret: "s"}}, NewClient: func(ConnectionConfig) (*Client, error) {
				return nil, errors.New("boom")
			}},
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := NewManager(tt.cfg)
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

func TestManagerConnections(t *testing.T) {
	httpClient := mockHTTPClient(func(*http.Request) (*http.Response, error) {
		return jsonResponse(200, `{}`), nil
	})

	mgr, err := NewManager(Config{Connections: []ConnectionConfig{{Name: "default", AppID: "a", Key: "k", Secret: "s", Host: "127.0.0.1", Port: 6001, Scheme: "http", HTTPClient: httpClient}}})
	if err != nil {
		t.Fatal(err)
	}

	bad := &Manager{defaultName: "missing", conns: map[string]*Client{}}
	var nilMgr *Manager

	tests := []struct {
		name      string
		action    string
		wantErr   bool
		wantPanic bool
	}{
		{name: "connection names", action: "names"},
		{name: "must connection ok", action: "must_ok"},
		{name: "must connection panic", action: "must_panic", wantPanic: true},
		{name: "connection by name default", action: "connection_by_name"},
		{name: "broadcast connection default", action: "broadcast_default"},
		{name: "broadcast connection named", action: "broadcast_named"},
		{name: "broadcast connection missing", action: "broadcast_missing", wantErr: true},
		{name: "reverb default", action: "reverb_default"},
		{name: "reverb named", action: "reverb_named"},
		{name: "reverb missing", action: "reverb_missing", wantErr: true},
		{name: "register and purge", action: "register_purge"},
		{name: "register invalid", action: "register_invalid", wantErr: true},
		{name: "default nil manager", action: "nil_default", wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if tt.wantPanic {
				defer func() {
					if recover() == nil {
						t.Fatal("expected panic")
					}
				}()
			}

			var gotErr error
			switch tt.action {
			case "names":
				if names := mgr.ConnectionNames(); len(names) != 1 || names[0] != "default" {
					gotErr = errors.New("bad names")
				}
			case "must_ok":
				if mgr.MustConnection("default") == nil {
					gotErr = errors.New("nil")
				}
			case "must_panic":
				bad.MustConnection("missing")
			case "connection_by_name":
				_, gotErr = mgr.connectionByName("")
			case "broadcast_default":
				_, gotErr = mgr.BroadcastConnection()
			case "broadcast_named":
				_, gotErr = mgr.BroadcastConnection("default")
			case "broadcast_missing":
				_, gotErr = bad.BroadcastConnection("nope")
			case "reverb_default":
				_, gotErr = mgr.Reverb()
			case "reverb_named":
				_, gotErr = mgr.Reverb("default")
			case "reverb_missing":
				_, gotErr = bad.Reverb("nope")
			case "register_purge":
				if err := mgr.RegisterConnection(ConnectionConfig{Name: "eu", AppID: "a2", Key: "k2", Secret: "s2", Host: "127.0.0.1", Port: 6002, Scheme: "http"}); err != nil {
					gotErr = err
					break
				}
				if _, err := mgr.Connection("eu"); err != nil {
					gotErr = err
					break
				}
				mgr.Purge("eu")
				if _, err := mgr.Connection("eu"); err == nil {
					gotErr = errors.New("expected missing after purge")
					break
				}
				mgr.Purge("")
				if _, err := mgr.Connection("default"); err == nil {
					gotErr = errors.New("expected missing after default purge")
					break
				}
				gotErr = mgr.RegisterConnection(ConnectionConfig{Name: "default", AppID: "a", Key: "k", Secret: "s", Host: "127.0.0.1", Port: 6001, Scheme: "http", HTTPClient: httpClient})
			case "register_invalid":
				gotErr = bad.RegisterConnection(ConnectionConfig{Name: "bad"})
			case "nil_default":
				_, gotErr = nilMgr.Default()
			}

			if tt.wantPanic {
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

func TestManagerDelegation(t *testing.T) {
	httpClient := mockHTTPClient(func(r *http.Request) (*http.Response, error) {
		if strings.Contains(r.URL.Path, "/channels") {
			return jsonResponse(200, `{"channels":{}}`), nil
		}
		return jsonResponse(200, `{}`), nil
	})

	mgr, err := NewManager(Config{Connections: []ConnectionConfig{{Name: "default", AppID: "a", Key: "k", Secret: "s", Host: "127.0.0.1", Port: 6001, Scheme: "http", HTTPClient: httpClient}}})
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
		{name: "channel history", action: "channel_history"},
		{name: "connection count", action: "connection_count"},
		{name: "channel users", action: "channel_users"},
		{name: "terminate user connections", action: "terminate_user"},
		{name: "force reconnect user", action: "force_reconnect"},
		{name: "terminate channel connections", action: "terminate_channel"},
		{name: "capability token", action: "capability_token"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var gotErr error
			switch tt.action {
			case "trigger":
				gotErr = mgr.Trigger(ctx, "ch", "ev", "d")
			case "trigger_with_params":
				_, gotErr = mgr.TriggerWithParams(ctx, "ch", "ev", "d", sdk.TriggerParams{})
			case "trigger_multi":
				gotErr = mgr.TriggerMulti(ctx, []string{"ch"}, "ev", "d")
			case "trigger_multi_params":
				_, gotErr = mgr.TriggerMultiWithParams(ctx, []string{"ch"}, "ev", "d", sdk.TriggerParams{})
			case "trigger_batch":
				_, gotErr = mgr.TriggerBatch(ctx, []sdk.Event{{Channel: "ch", Name: "ev", Data: "d"}})
			case "send_to_user":
				gotErr = mgr.SendToUser(ctx, "u1", "ev", "d")
			case "auth_private":
				_, gotErr = mgr.AuthorizePrivateChannel([]byte("channel_name=private-ch&socket_id=1.1"))
			case "authenticate_private":
				_, gotErr = mgr.AuthenticatePrivateChannel([]byte("channel_name=private-ch&socket_id=1.1"))
			case "auth_presence":
				_, gotErr = mgr.AuthorizePresenceChannel([]byte("channel_name=presence-ch&socket_id=1.1"), sdk.MemberData{UserID: "u1"})
			case "authenticate_presence":
				_, gotErr = mgr.AuthenticatePresenceChannel([]byte("channel_name=presence-ch&socket_id=1.1"), sdk.MemberData{UserID: "u1"})
			case "authenticate_user":
				_, gotErr = mgr.AuthenticateUser([]byte("socket_id=1.1"), map[string]any{"id": "u1"})
			case "webhook":
				_, _ = mgr.Webhook(http.Header{}, []byte("{}"))
			case "channels":
				_, gotErr = mgr.Channels(ctx, sdk.ChannelsParams{})
			case "channel":
				_, gotErr = mgr.Channel(ctx, "presence-ch", sdk.ChannelParams{})
			case "channel_history":
				_, gotErr = mgr.ChannelHistory(ctx, "ch", sdk.HistoryParams{})
			case "connection_count":
				_, gotErr = mgr.ConnectionCount(ctx)
			case "channel_users":
				_, gotErr = mgr.ChannelUsers(ctx, "presence-ch")
			case "terminate_user":
				gotErr = mgr.TerminateUserConnections(ctx, "u1")
			case "force_reconnect":
				gotErr = mgr.ForceReconnectUser(ctx, "u1")
			case "terminate_channel":
				_, gotErr = mgr.TerminateChannelConnections(ctx, "ch")
			case "capability_token":
				_, gotErr = mgr.CapabilityToken(map[string][]string{"ch": {"subscribe"}}, "u1", time.Hour)
			}

			if gotErr != nil {
				t.Fatalf("unexpected error: %v", gotErr)
			}
		})
	}
}

func TestManagerDelegationMissingDefault(t *testing.T) {
	bad := &Manager{defaultName: "missing", conns: map[string]*Client{}}
	ctx := context.Background()

	tests := []struct {
		name   string
		action string
	}{
		{name: "trigger", action: "trigger"},
		{name: "trigger with params", action: "trigger_with_params"},
		{name: "trigger multi", action: "trigger_multi"},
		{name: "trigger multi params", action: "trigger_multi_params"},
		{name: "trigger batch", action: "trigger_batch"},
		{name: "send to user", action: "send_to_user"},
		{name: "auth private", action: "auth_private"},
		{name: "authenticate private", action: "authenticate_private"},
		{name: "auth presence", action: "auth_presence"},
		{name: "authenticate presence", action: "authenticate_presence"},
		{name: "authenticate user", action: "authenticate_user"},
		{name: "webhook", action: "webhook"},
		{name: "channels", action: "channels"},
		{name: "channel", action: "channel"},
		{name: "history", action: "channel_history"},
		{name: "connection count", action: "connection_count"},
		{name: "channel users", action: "channel_users"},
		{name: "terminate user", action: "terminate_user"},
		{name: "force reconnect", action: "force_reconnect"},
		{name: "terminate channel", action: "terminate_channel"},
		{name: "capability token", action: "capability_token"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var gotErr error
			switch tt.action {
			case "trigger":
				gotErr = bad.Trigger(ctx, "ch", "ev", "d")
			case "trigger_with_params":
				_, gotErr = bad.TriggerWithParams(ctx, "ch", "ev", "d", sdk.TriggerParams{})
			case "trigger_multi":
				gotErr = bad.TriggerMulti(ctx, []string{"ch"}, "ev", "d")
			case "trigger_multi_params":
				_, gotErr = bad.TriggerMultiWithParams(ctx, []string{"ch"}, "ev", "d", sdk.TriggerParams{})
			case "trigger_batch":
				_, gotErr = bad.TriggerBatch(ctx, nil)
			case "send_to_user":
				gotErr = bad.SendToUser(ctx, "u", "ev", "d")
			case "auth_private":
				_, gotErr = bad.AuthorizePrivateChannel(nil)
			case "authenticate_private":
				_, gotErr = bad.AuthenticatePrivateChannel(nil)
			case "auth_presence":
				_, gotErr = bad.AuthorizePresenceChannel(nil, sdk.MemberData{})
			case "authenticate_presence":
				_, gotErr = bad.AuthenticatePresenceChannel(nil, sdk.MemberData{})
			case "authenticate_user":
				_, gotErr = bad.AuthenticateUser(nil, nil)
			case "webhook":
				_, gotErr = bad.Webhook(http.Header{}, nil)
			case "channels":
				_, gotErr = bad.Channels(ctx, sdk.ChannelsParams{})
			case "channel":
				_, gotErr = bad.Channel(ctx, "c", sdk.ChannelParams{})
			case "channel_history":
				_, gotErr = bad.ChannelHistory(ctx, "c", sdk.HistoryParams{})
			case "connection_count":
				_, gotErr = bad.ConnectionCount(ctx)
			case "channel_users":
				_, gotErr = bad.ChannelUsers(ctx, "c")
			case "terminate_user":
				gotErr = bad.TerminateUserConnections(ctx, "u")
			case "force_reconnect":
				gotErr = bad.ForceReconnectUser(ctx, "u")
			case "terminate_channel":
				_, gotErr = bad.TerminateChannelConnections(ctx, "c")
			case "capability_token":
				_, gotErr = bad.CapabilityToken(map[string][]string{"c": {"subscribe"}}, "u", time.Hour)
			}

			if gotErr == nil {
				t.Fatal("expected error")
			}
		})
	}
}

func TestManagerRegisterConnectionUsesFactory(t *testing.T) {
	custom := okJSONClient(`{"channels":{}}`)
	factoryCalls := 0
	mgr, err := NewManager(Config{
		Connections: []ConnectionConfig{{Name: "default", AppID: "a", Key: "k", Secret: "s", Host: "127.0.0.1", Port: 6001, Scheme: "http", HTTPClient: custom}},
		NewClient: func(cfg ConnectionConfig) (*Client, error) {
			factoryCalls++
			cfg.HTTPClient = custom
			return NewClient(cfg)
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if factoryCalls != 1 {
		t.Fatalf("factory calls after NewManager: got %d want 1", factoryCalls)
	}

	if err := mgr.RegisterConnection(ConnectionConfig{Name: "eu", AppID: "a2", Key: "k2", Secret: "s2", Host: "127.0.0.1", Port: 6002, Scheme: "http"}); err != nil {
		t.Fatal(err)
	}
	if factoryCalls != 2 {
		t.Fatalf("factory calls after RegisterConnection: got %d want 2", factoryCalls)
	}

	c, err := mgr.Connection("eu")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.Channels(context.Background(), sdk.ChannelsParams{}); err != nil {
		t.Fatalf("registered connection did not use custom factory client: %v", err)
	}
}
