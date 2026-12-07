package sockudo

import (
	"context"
	"flag"
	"net/http"
	"testing"

	laravel "go.laravel.com"
	"go.laravel.com/console"
	"go.laravel.com/laraveltest"
)

type ioDiscard struct{}

func (ioDiscard) Write(p []byte) (int, error) { return len(p), nil }

func TestCheckCommandMetadata(t *testing.T) {
	cmd := &CheckCommand{}

	if cmd.Name() != "sockudo:check" {
		t.Fatalf("name: got %q", cmd.Name())
	}

	if cmd.Description() == "" {
		t.Fatal("expected description")
	}

	fs := flag.NewFlagSet("test", flag.ContinueOnError)
	cmd.Flags(fs)

	if fs.Lookup("config-only") == nil || fs.Lookup("connection") == nil {
		t.Fatal("expected flags")
	}
}

func TestCheckCommandRun(t *testing.T) {
	validHTTP := mockHTTPClient(func(*http.Request) (*http.Response, error) {
		return jsonResponse(200, `{"channels":{}}`), nil
	})
	failHTTP := mockHTTPClient(func(*http.Request) (*http.Response, error) {
		return jsonResponse(500, `{"error":"boom"}`), nil
	})

	validMgr, err := NewManager(Config{Connections: []ConnectionConfig{{Name: "default", AppID: "a", Key: "k", Secret: "s", Host: "127.0.0.1", Port: 6001, Scheme: "http", HTTPClient: validHTTP}}})
	if err != nil {
		t.Fatal(err)
	}

	failMgr, err := NewManager(Config{Connections: []ConnectionConfig{{Name: "default", AppID: "a", Key: "k", Secret: "s", Host: "127.0.0.1", Port: 6001, Scheme: "http", HTTPClient: failHTTP}}})
	if err != nil {
		t.Fatal(err)
	}

	invalidCfgMgr := &Manager{defaultName: "default", conns: map[string]*Client{"default": {config: ConnectionConfig{Name: "default", Host: "127.0.0.1", Port: 6001, Scheme: "http", Timeout: 1}, base: validHTTP}}}

	tests := []struct {
		name       string
		manager    *Manager
		connection string
		configOnly bool
		wantErr    bool
	}{
		{name: "nil manager", manager: nil, wantErr: true},
		{name: "missing connection", manager: validMgr, connection: "nope", wantErr: true},
		{name: "invalid config", manager: invalidCfgMgr, configOnly: true, wantErr: true},
		{name: "config only", manager: validMgr, configOnly: true},
		{name: "api success", manager: validMgr},
		{name: "api failure", manager: failMgr, wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cmd := &CheckCommand{Manager: tt.manager, connection: tt.connection, configOnly: tt.configOnly}

			err := cmd.Run(context.Background(), console.New(nil, ioDiscard{}, ioDiscard{}))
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

func TestCheckCommandLaravelTest(t *testing.T) {
	validHTTP := mockHTTPClient(func(*http.Request) (*http.Response, error) {
		return jsonResponse(200, `{"channels":{}}`), nil
	})

	tests := []struct {
		name      string
		args      string
		wantError string
	}{
		{name: "config only", args: "sockudo:check --config-only", wantError: "valid"},
		{name: "api check", args: "sockudo:check", wantError: "healthy"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			app := laraveltest.New(t, laravel.Options{Packages: []laravel.Package{New(WithConfig(Config{Connections: []ConnectionConfig{{AppID: "app-id", Key: "app-key", Secret: "app-secret", Host: "127.0.0.1", Port: 6001, Scheme: "http", HTTPClient: validHTTP}}}))}})
			app.Command(tt.args).AssertSuccessful().AssertErrorOutputContains(tt.wantError)
		})
	}
}
