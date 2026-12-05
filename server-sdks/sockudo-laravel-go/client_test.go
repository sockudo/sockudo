package sockudo

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"go.laravel.com"
	"go.laravel.com/broadcast"
	"go.laravel.com/laraveltest"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func mockHTTPClient(fn roundTripFunc) *http.Client {
	return &http.Client{Transport: fn}
}

func jsonResponse(status int, body string) *http.Response {
	return &http.Response{
		StatusCode: status,
		Header:     http.Header{"Content-Type": []string{"application/json"}},
		Body:       io.NopCloser(strings.NewReader(body)),
	}
}

func TestConnectionConfig(t *testing.T) {
	tests := []struct {
		name    string
		cfg     ConnectionConfig
		wantErr bool
		addr    string
		secure  bool
	}{
		{
			name: "valid defaulted",
			cfg: ConnectionConfig{
				AppID: "app-id", Key: "app-key", Secret: "app-secret",
			},
			addr:   "127.0.0.1:6001",
			secure: false,
		},
		{
			name: "valid https host with port",
			cfg: ConnectionConfig{
				AppID: "app-id", Key: "app-key", Secret: "app-secret",
				Host: "api.example.com:8443", Scheme: "https", Port: 8443,
			},
			addr:   "api.example.com:8443",
			secure: true,
		},
		{
			name:    "missing credentials",
			cfg:     ConnectionConfig{Host: "127.0.0.1"},
			wantErr: true,
		},
		{
			name: "invalid scheme",
			cfg: ConnectionConfig{
				AppID: "app-id", Key: "app-key", Secret: "app-secret", Scheme: "ftp",
			},
			wantErr: true,
		},
		{
			name: "invalid timeout",
			cfg: ConnectionConfig{
				AppID: "app-id", Key: "app-key", Secret: "app-secret", Timeout: -1,
			},
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.cfg.Validate()
			if tt.wantErr {
				if err == nil {
					t.Fatal("expected error")
				}
				return
			}

			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}

			if got := tt.cfg.Address(); got != tt.addr {
				t.Fatalf("address: got %q want %q", got, tt.addr)
			}

			if got := tt.cfg.Secure(); got != tt.secure {
				t.Fatalf("secure: got %v want %v", got, tt.secure)
			}
		})
	}
}

func TestConfigFromEnv(t *testing.T) {
	tests := []struct {
		name    string
		env     map[string]string
		wantDef string
		wantErr bool
	}{
		{
			name: "defaults",
			env: map[string]string{
				"SOCKUDO_APP_ID": "id", "SOCKUDO_APP_KEY": "key", "SOCKUDO_APP_SECRET": "secret",
			},
			wantDef: "default",
		},
		{
			name: "custom connection name",
			env: map[string]string{
				"SOCKUDO_APP_ID": "id", "SOCKUDO_APP_KEY": "key", "SOCKUDO_APP_SECRET": "secret",
				"SOCKUDO_CONNECTION": "eu",
			},
			wantDef: "eu",
		},
		{
			name: "invalid port becomes validation error",
			env: map[string]string{
				"SOCKUDO_APP_ID": "id", "SOCKUDO_APP_KEY": "key", "SOCKUDO_APP_SECRET": "secret",
				"SOCKUDO_PORT": "abc",
			},
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for k, v := range tt.env {
				t.Setenv(k, v)
			}

			cfg := ConfigFromEnv()
			err := cfg.Validate()
			if tt.wantErr {
				if err == nil {
					t.Fatal("expected error")
				}
				return
			}

			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}

			if cfg.Default != tt.wantDef {
				t.Fatalf("default: got %q want %q", cfg.Default, tt.wantDef)
			}
		})
	}
}

func TestNewClientGuards(t *testing.T) {
	tests := []struct {
		name string
		fn   func() error
	}{
		{
			name: "newSDKClient nil client",
			fn: func() error {
				var c *Client
				_, err := c.newSDKClient(context.Background())
				return err
			},
		},
		{
			name: "SDK nil client",
			fn: func() error {
				var c *Client
				_, err := c.SDK()
				return err
			},
		},
		{
			name: "newSDKClient nil base",
			fn: func() error {
				c := &Client{}
				_, err := c.newSDKClient(context.Background())
				return err
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if err := tt.fn(); err == nil {
				t.Fatal("expected error")
			}
		})
	}
}

func TestClientTriggerAndConnectionCount(t *testing.T) {
	type captured struct {
		method string
		path   string
		body   string
		auth   string
	}

	tests := []struct {
		name   string
		call   func(*Client) error
		assert func(*testing.T, captured)
	}{
		{
			name: "trigger sends event payload",
			call: func(c *Client) error {
				return c.Trigger(context.Background(), "orders", "order.updated", map[string]string{"id": "1"})
			},
			assert: func(t *testing.T, got captured) {
				t.Helper()
				if got.method != http.MethodPost {
					t.Fatalf("method: %s", got.method)
				}
				if !strings.Contains(got.path, "/apps/app-id/events") {
					t.Fatalf("path: %s", got.path)
				}
				if !strings.Contains(got.body, "\"name\":\"order.updated\"") {
					t.Fatalf("body: %s", got.body)
				}
				if !strings.Contains(got.body, "\"orders\"") {
					t.Fatalf("body: %s", got.body)
				}
			},
		},
		{
			name: "trigger respects context cancellation",
			call: func(c *Client) error {
				ctx, cancel := context.WithCancel(context.Background())
				cancel()
				return c.Trigger(ctx, "orders", "order.updated", map[string]string{"id": "1"})
			},
			assert: func(t *testing.T, got captured) {
				t.Helper()
				_ = got
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var got captured
			httpClient := mockHTTPClient(func(r *http.Request) (*http.Response, error) {
				got.method = r.Method
				got.path = r.URL.Path
				got.auth = r.Header.Get("Authorization")
				b, _ := io.ReadAll(r.Body)
				got.body = string(b)

				select {
				case <-r.Context().Done():
					return nil, r.Context().Err()
				default:
				}

				return jsonResponse(200, "{}"), nil
			})

			c, err := NewClient(ConnectionConfig{
				AppID: "app-id", Key: "app-key", Secret: "app-secret",
				Host: "127.0.0.1", Port: 6001, Scheme: "http", HTTPClient: httpClient,
			})
			if err != nil {
				t.Fatal(err)
			}

			err = tt.call(c)
			if tt.name == "trigger respects context cancellation" {
				if err == nil {
					t.Fatal("expected context error")
				}
				if !errors.Is(err, context.Canceled) && !strings.Contains(err.Error(), "context canceled") {
					t.Fatalf("unexpected error: %v", err)
				}
				return
			}

			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}

			tt.assert(t, got)
		})
	}
}

func TestManager(t *testing.T) {
	newMgr := func(t *testing.T) *Manager {
		t.Helper()
		mgr, err := NewManager(Config{
			Default: "primary",
			Connections: []ConnectionConfig{
				{Name: "primary", AppID: "a1", Key: "k1", Secret: "s1", Host: "127.0.0.1", Port: 6001, Scheme: "http", HTTPClient: mockHTTPClient(func(r *http.Request) (*http.Response, error) {
					return jsonResponse(200, "{}"), nil
				})},
				{Name: "secondary", AppID: "a2", Key: "k2", Secret: "s2", Host: "127.0.0.1", Port: 6002, Scheme: "http", HTTPClient: mockHTTPClient(func(r *http.Request) (*http.Response, error) {
					return jsonResponse(200, "{}"), nil
				})},
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		return mgr
	}

	tests := []struct {
		name    string
		run     func(*Manager) error
		wantErr bool
	}{
		{
			name: "default connection",
			run: func(m *Manager) error {
				c, err := m.Default()
				if err != nil {
					return err
				}
				if c.Config().Name != "primary" {
					return errors.New("unexpected default")
				}
				return nil
			},
		},
		{
			name: "named connection",
			run: func(m *Manager) error {
				c, err := m.Connection("secondary")
				if err != nil {
					return err
				}
				if c.Config().Name != "secondary" {
					return errors.New("unexpected connection")
				}
				return nil
			},
		},
		{
			name: "missing connection",
			run: func(m *Manager) error {
				_, err := m.Connection("missing")
				return err
			},
			wantErr: true,
		},
		{
			name: "register and purge",
			run: func(m *Manager) error {
				if err := m.RegisterConnection(ConnectionConfig{Name: "third", AppID: "a3", Key: "k3", Secret: "s3", Host: "127.0.0.1", Port: 6003, Scheme: "http"}); err != nil {
					return err
				}
				if _, err := m.Connection("third"); err != nil {
					return err
				}
				m.Purge("third")
				_, err := m.Connection("third")
				if err == nil {
					return errors.New("expected missing after purge")
				}
				return nil
			},
		},
		{
			name: "trigger via default",
			run: func(m *Manager) error {
				return m.Trigger(context.Background(), "orders", "order.updated", map[string]string{"id": "1"})
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.run(newMgr(t))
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

func TestBroadcastConnectionPublish(t *testing.T) {
	tests := []struct {
		name      string
		message   broadcast.Message
		nilClient bool
		wantErr   bool
		assert    func(*testing.T, string)
	}{
		{
			name: "publishes raw json payload without decode",
			message: broadcast.Message{
				Name:     "order.updated",
				Channels: []broadcast.Channel{broadcast.Public("orders")},
				Data:     []byte(`{"id":1}`),
				Socket:   "123.456",
			},
			assert: func(t *testing.T, body string) {
				t.Helper()
				if !strings.Contains(body, `"name":"order.updated"`) {
					t.Fatalf("body: %s", body)
				}
				if !strings.Contains(body, `"channels":["orders"]`) {
					t.Fatalf("body: %s", body)
				}
				if !strings.Contains(body, `"data":"{\"id\":1}"`) {
					t.Fatalf("body: %s", body)
				}
				if !strings.Contains(body, `"socket_id":"123.456"`) {
					t.Fatalf("body: %s", body)
				}
			},
		},
		{
			name: "empty channels is no-op",
			message: broadcast.Message{
				Name: "evt",
			},
			assert: func(t *testing.T, body string) {
				t.Helper()
				if body != "" {
					t.Fatalf("expected no request, got body: %s", body)
				}
			},
		},
		{
			name:      "nil client returns error",
			nilClient: true,
			message: broadcast.Message{
				Name:     "evt",
				Channels: []broadcast.Channel{broadcast.Public("orders")},
				Data:     []byte(`{}`),
			},
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var body string
			httpClient := mockHTTPClient(func(r *http.Request) (*http.Response, error) {
				b, _ := io.ReadAll(r.Body)
				body = string(b)
				return jsonResponse(200, "{}"), nil
			})

			var conn *BroadcastConnection
			if tt.nilClient {
				conn = &BroadcastConnection{}
			} else {
				c, err := NewClient(ConnectionConfig{
					AppID: "app-id", Key: "app-key", Secret: "app-secret",
					Host: "127.0.0.1", Port: 6001, Scheme: "http", HTTPClient: httpClient,
				})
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

			if tt.assert != nil {
				tt.assert(t, body)
			}
		})
	}
}

func TestCapabilityToken(t *testing.T) {
	tests := []struct {
		name       string
		cfg        ConnectionConfig
		capability map[string][]string
		clientID   string
		ttl        time.Duration
		wantErr    bool
	}{
		{
			name: "issues token",
			cfg:  ConnectionConfig{AppID: "app-id", Key: "app-key", Secret: "app-secret", Host: "127.0.0.1"},
			capability: map[string][]string{
				"private-orders": {"subscribe"},
			},
			clientID: "user-1",
			ttl:      time.Hour,
		},
		{
			name:       "missing capability",
			cfg:        ConnectionConfig{AppID: "app-id", Key: "app-key", Secret: "app-secret", Host: "127.0.0.1"},
			capability: map[string][]string{},
			clientID:   "user-1",
			ttl:        time.Hour,
			wantErr:    true,
		},
		{
			name: "missing client id",
			cfg:  ConnectionConfig{AppID: "app-id", Key: "app-key", Secret: "app-secret", Host: "127.0.0.1"},
			capability: map[string][]string{
				"private-orders": {"subscribe"},
			},
			clientID: "",
			ttl:      time.Hour,
			wantErr:  true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c, err := NewClient(tt.cfg)
			if err != nil {
				t.Fatal(err)
			}

			tok, err := c.CapabilityToken(tt.capability, tt.clientID, tt.ttl)
			if tt.wantErr {
				if err == nil {
					t.Fatal("expected error")
				}
				return
			}

			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}

			parts := strings.Split(tok.Token, ".")
			if len(parts) != 3 {
				t.Fatalf("token format: %q", tok.Token)
			}

			if tok.ExpiresAt <= 0 || tok.JTI == "" {
				t.Fatalf("unexpected issued token: %+v", tok)
			}
		})
	}
}

func TestCapabilityTokenHandler(t *testing.T) {
	mgr, err := NewManager(Config{Connections: []ConnectionConfig{{Name: "default", AppID: "app-id", Key: "app-key", Secret: "app-secret", Host: "127.0.0.1", Port: 6001, Scheme: "http"}}})
	if err != nil {
		t.Fatal(err)
	}

	tests := []struct {
		name       string
		manager    *Manager
		resolve    func(*http.Request) (map[string][]string, string, time.Duration, error)
		wantStatus int
	}{
		{
			name:    "success",
			manager: mgr,
			resolve: func(r *http.Request) (map[string][]string, string, time.Duration, error) {
				return map[string][]string{"orders": {"subscribe"}}, "user-1", time.Hour, nil
			},
			wantStatus: http.StatusOK,
		},
		{
			name:       "nil manager",
			manager:    nil,
			resolve:    func(r *http.Request) (map[string][]string, string, time.Duration, error) { return nil, "", 0, nil },
			wantStatus: http.StatusInternalServerError,
		},
		{
			name:       "nil resolver",
			manager:    mgr,
			resolve:    nil,
			wantStatus: http.StatusInternalServerError,
		},
		{
			name:    "resolver error forbidden",
			manager: mgr,
			resolve: func(r *http.Request) (map[string][]string, string, time.Duration, error) {
				return nil, "", 0, errors.New("nope")
			},
			wantStatus: http.StatusForbidden,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := CapabilityTokenHandler(tt.manager, tt.resolve)
			req := httptest.NewRequest(http.MethodPost, "/sockudo/token", nil)
			rec := httptest.NewRecorder()

			h(rec, req)

			if rec.Code != tt.wantStatus {
				t.Fatalf("status: got %d want %d body=%s", rec.Code, tt.wantStatus, rec.Body.String())
			}

			if tt.wantStatus != http.StatusOK {
				return
			}

			var body map[string]any
			if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
				t.Fatalf("decode body: %v", err)
			}

			token, _ := body["token"].(string)
			if len(strings.Split(token, ".")) != 3 {
				t.Fatalf("token: %#v", body)
			}
		})
	}
}

func TestPackageRegisterAndFrom(t *testing.T) {
	tests := []struct {
		name string
		env  map[string]string
	}{
		{
			name: "registers manager and resolves from context",
			env: map[string]string{
				"SOCKUDO_APP_ID":     "app-id",
				"SOCKUDO_APP_KEY":    "app-key",
				"SOCKUDO_APP_SECRET": "app-secret",
				"SOCKUDO_HOST":       "127.0.0.1",
				"SOCKUDO_PORT":       "6001",
				"SOCKUDO_SCHEME":     "http",
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			app := laraveltest.New(t, laravel.Options{
				Packages: []laravel.Package{New()},
			}, laraveltest.Env(tt.env))

			mgr := From(app.Context())
			if mgr == nil {
				t.Fatal("expected manager")
			}

			c, err := mgr.Default()
			if err != nil {
				t.Fatal(err)
			}

			if c.Config().AppID != "app-id" || c.Config().Key != "app-key" {
				t.Fatalf("unexpected config: %+v", c.Config())
			}

			reverb, err := mgr.Reverb()
			if err != nil {
				t.Fatal(err)
			}

			if reverb.AppID != "app-id" || reverb.Key != "app-key" || reverb.URL == "" {
				t.Fatalf("unexpected reverb: %+v", reverb)
			}
		})
	}
}

func TestCheckCommand(t *testing.T) {
	httpClient := mockHTTPClient(func(r *http.Request) (*http.Response, error) {
		return jsonResponse(200, `{"channels":{}}`), nil
	})

	tests := []struct {
		name string
		args string
		want string
	}{
		{name: "config only", args: "sockudo:check --config-only", want: "valid"},
		{name: "api check", args: "sockudo:check", want: "healthy"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			app := laraveltest.New(t, laravel.Options{
				Packages: []laravel.Package{New(WithConfig(Config{
					Connections: []ConnectionConfig{{
						AppID: "app-id", Key: "app-key", Secret: "app-secret",
						Host: "127.0.0.1", Port: 6001, Scheme: "http", HTTPClient: httpClient,
					}},
				}))},
			})

			app.Command(tt.args).AssertSuccessful().AssertErrorOutputContains(tt.want)
		})
	}
}
