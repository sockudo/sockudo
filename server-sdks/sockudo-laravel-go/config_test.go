package sockudo

import (
	"net/http"
	"testing"
	"time"
)

func TestConnectionConfigValidation(t *testing.T) {
	tests := []struct {
		name    string
		cfg     ConnectionConfig
		wantErr bool
	}{
		{name: "valid", cfg: ConnectionConfig{AppID: "app-id", Key: "app-key", Secret: "app-secret"}},
		{name: "https with port", cfg: ConnectionConfig{AppID: "app-id", Key: "app-key", Secret: "app-secret", Host: "api.example.com:8443", Scheme: "https", Port: 8443}},
		{name: "https default port", cfg: ConnectionConfig{AppID: "app-id", Key: "app-key", Secret: "app-secret", Scheme: "https"}},
		{name: "missing credentials", cfg: ConnectionConfig{Host: "127.0.0.1"}, wantErr: true},
		{name: "invalid scheme", cfg: ConnectionConfig{AppID: "a", Key: "k", Secret: "s", Scheme: "ftp"}, wantErr: true},
		{name: "invalid timeout", cfg: ConnectionConfig{AppID: "a", Key: "k", Secret: "s", Timeout: -1}, wantErr: true},
		{name: "invalid port", cfg: ConnectionConfig{AppID: "a", Key: "k", Secret: "s", Port: 70000}, wantErr: true},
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
		})
	}
}

func TestConnectionConfigAddressAndSecure(t *testing.T) {
	tests := []struct {
		name       string
		cfg        ConnectionConfig
		wantAddr   string
		wantSecure bool
	}{
		{name: "defaulted http", cfg: ConnectionConfig{AppID: "app-id", Key: "app-key", Secret: "app-secret"}, wantAddr: "127.0.0.1:6001", wantSecure: false},
		{name: "https explicit", cfg: ConnectionConfig{AppID: "app-id", Key: "app-key", Secret: "app-secret", Host: "api.example.com:8443", Scheme: "https", Port: 8443}, wantAddr: "api.example.com:8443", wantSecure: true},
		{name: "https default port", cfg: ConnectionConfig{AppID: "app-id", Key: "app-key", Secret: "app-secret", Scheme: "https"}, wantAddr: "127.0.0.1:443", wantSecure: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.cfg.Address(); got != tt.wantAddr {
				t.Fatalf("address: got %q want %q", got, tt.wantAddr)
			}
			if got := tt.cfg.Secure(); got != tt.wantSecure {
				t.Fatalf("secure: got %v want %v", got, tt.wantSecure)
			}
			if tt.cfg.httpClient() == nil {
				t.Fatal("expected http client")
			}
		})
	}
}

func TestConfigValidationAndDefaults(t *testing.T) {
	tests := []struct {
		name        string
		cfg         Config
		wantErr     bool
		wantDefault string
		wantConns   int
		checkCustom bool
	}{
		{name: "valid", cfg: Config{Default: "default", Connections: []ConnectionConfig{{Name: "default", AppID: "a", Key: "k", Secret: "s", Host: "127.0.0.1", Port: 6001, Scheme: "http", Timeout: time.Second}}}},
		{name: "duplicate", cfg: Config{Default: "a", Connections: []ConnectionConfig{{Name: "a", AppID: "a", Key: "k", Secret: "s"}, {Name: "a", AppID: "a2", Key: "k2", Secret: "s2"}}}, wantErr: true},
		{name: "missing default", cfg: Config{Default: "prod", Connections: []ConnectionConfig{{Name: "default", AppID: "a", Key: "k", Secret: "s"}}}, wantErr: true},
		{name: "nested invalid", cfg: Config{Default: "default", Connections: []ConnectionConfig{{Name: "default"}}}, wantErr: true},
		{name: "empty defaults", cfg: Config{}, wantDefault: "default", wantConns: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := tt.cfg.withDefaults()
			if tt.wantDefault != "" && got.Default != tt.wantDefault {
				t.Fatalf("default: got %q want %q", got.Default, tt.wantDefault)
			}
			if tt.wantConns != 0 && len(got.Connections) != tt.wantConns {
				t.Fatalf("connections: got %d want %d", len(got.Connections), tt.wantConns)
			}

			err := tt.cfg.Validate()
			if tt.wantErr {
				if err == nil {
					t.Fatal("expected error")
				}
				return
			}
			if tt.wantDefault != "default" || tt.wantConns != 0 {
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
		})
	}
}

func TestConfigFromEnv(t *testing.T) {
	tests := []struct {
		name       string
		env        map[string]string
		wantErr    bool
		wantDef    string
		wantPort   int
		wantScheme string
		wantTO     time.Duration
	}{
		{name: "defaults", env: map[string]string{"SOCKUDO_APP_ID": "id", "SOCKUDO_APP_KEY": "key", "SOCKUDO_APP_SECRET": "secret"}, wantDef: "default"},
		{name: "custom connection", env: map[string]string{"SOCKUDO_APP_ID": "id", "SOCKUDO_APP_KEY": "key", "SOCKUDO_APP_SECRET": "secret", "SOCKUDO_CONNECTION": "eu"}, wantDef: "eu"},
		{name: "invalid port", env: map[string]string{"SOCKUDO_APP_ID": "id", "SOCKUDO_APP_KEY": "key", "SOCKUDO_APP_SECRET": "secret", "SOCKUDO_PORT": "abc"}, wantErr: true},
		{name: "invalid timeout", env: map[string]string{"SOCKUDO_APP_ID": "id", "SOCKUDO_APP_KEY": "key", "SOCKUDO_APP_SECRET": "secret", "SOCKUDO_TIMEOUT": "abc"}, wantErr: true},
		{name: "connection config from env", env: map[string]string{"SOCKUDO_APP_ID": "id", "SOCKUDO_APP_KEY": "key", "SOCKUDO_APP_SECRET": "secret", "SOCKUDO_HOST": "localhost", "SOCKUDO_PORT": "7001", "SOCKUDO_SCHEME": "https", "SOCKUDO_TIMEOUT": "5"}, wantDef: "default", wantPort: 7001, wantScheme: "https", wantTO: 5 * time.Second},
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
			if tt.wantDef != "" && cfg.Default != tt.wantDef {
				t.Fatalf("default: got %q want %q", cfg.Default, tt.wantDef)
			}

			conn := ConnectionConfigFromEnv()
			if tt.wantPort != 0 && conn.Port != tt.wantPort {
				t.Fatalf("port: got %d want %d", conn.Port, tt.wantPort)
			}
			if tt.wantScheme != "" && conn.Scheme != tt.wantScheme {
				t.Fatalf("scheme: got %q want %q", conn.Scheme, tt.wantScheme)
			}
			if tt.wantTO != 0 && conn.Timeout != tt.wantTO {
				t.Fatalf("timeout: got %v want %v", conn.Timeout, tt.wantTO)
			}
		})
	}
}

func TestConnectionConfigHTTPClient(t *testing.T) {
	custom := &http.Client{Timeout: 2 * time.Second}
	tests := []struct {
		name     string
		cfg      ConnectionConfig
		wantSame bool
	}{
		{name: "custom", cfg: ConnectionConfig{AppID: "a", Key: "k", Secret: "s", HTTPClient: custom}, wantSame: true},
		{name: "default", cfg: ConnectionConfig{AppID: "a", Key: "k", Secret: "s"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := tt.cfg.httpClient()
			if got == nil {
				t.Fatal("expected client")
			}
			if tt.wantSame && got != custom {
				t.Fatal("expected custom client")
			}
			if !tt.wantSame && got == custom {
				t.Fatal("expected new client")
			}
		})
	}
}
