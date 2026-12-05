package sockudo

import (
	"testing"

	"go.laravel.com"
	"go.laravel.com/laraveltest"
)

func TestPackageRegistration(t *testing.T) {
	tests := []struct {
		name string
		env  map[string]string
	}{
		{
			name: "registers manager and resolves from context",
			env:  map[string]string{"SOCKUDO_APP_ID": "app-id", "SOCKUDO_APP_KEY": "app-key", "SOCKUDO_APP_SECRET": "app-secret", "SOCKUDO_HOST": "127.0.0.1", "SOCKUDO_PORT": "6001", "SOCKUDO_SCHEME": "http"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			app := laraveltest.New(t, laravel.Options{Packages: []laravel.Package{New()}}, laraveltest.Env(tt.env))

			mgr := From(app.Context())
			c, err := mgr.Default()
			if err != nil {
				t.Fatalf("default: %v", err)
			}

			if c.Config().AppID != "app-id" || c.Config().Key != "app-key" {
				t.Fatalf("unexpected config: %+v", c.Config())
			}

			reverb, err := mgr.Reverb()
			if err != nil {
				t.Fatalf("reverb: %v", err)
			}

			if reverb.AppID != "app-id" || reverb.Key != "app-key" || reverb.URL == "" {
				t.Fatalf("unexpected reverb: %+v", reverb)
			}
		})
	}
}

func TestPackageConfigValidation(t *testing.T) {
	tests := []struct {
		name    string
		cfg     Config
		wantErr bool
	}{
		{
			name: "valid explicit config",
			cfg:  Config{Connections: []ConnectionConfig{{AppID: "a", Key: "k", Secret: "s"}}},
		},
		{
			name:    "invalid explicit config",
			cfg:     Config{Connections: []ConnectionConfig{{Name: "default"}}},
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := laravel.New(laravel.Options{Packages: []laravel.Package{New(WithConfig(tt.cfg))}})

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
