package sockudo

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
)

func BenchmarkClientNewSDKClient(b *testing.B) {
	c, err := NewClient(ConnectionConfig{AppID: "app-id", Key: "app-key", Secret: "app-secret", Host: "127.0.0.1:6001", Scheme: "http"})
	if err != nil {
		b.Fatal(err)
	}
	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		cli, err := c.newSDKClient(ctx)
		if err != nil {
			b.Fatal(err)
		}
		if cli == nil {
			b.Fatal("nil client")
		}
	}
}

func BenchmarkClientTrigger(b *testing.B) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte("{}"))
	}))
	defer srv.Close()
	u, _ := url.Parse(srv.URL)

	c, err := NewClient(ConnectionConfig{AppID: "app-id", Key: "app-key", Secret: "app-secret", Host: u.Host, Scheme: "http", HTTPClient: srv.Client()})
	if err != nil {
		b.Fatal(err)
	}

	ctx := context.Background()
	payload := map[string]string{"id": "1"}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if err := c.Trigger(ctx, "orders", "order.updated", payload); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkManagerTrigger(b *testing.B) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte("{}"))
	}))
	defer srv.Close()
	u, _ := url.Parse(srv.URL)

	mgr, err := NewManager(Config{Connections: []ConnectionConfig{{AppID: "app-id", Key: "app-key", Secret: "app-secret", Host: u.Host, Scheme: "http", HTTPClient: srv.Client()}}})
	if err != nil {
		b.Fatal(err)
	}

	ctx := context.Background()
	payload := map[string]string{"id": "1"}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if err := mgr.Trigger(ctx, "orders", "order.updated", payload); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkConnectionLookup(b *testing.B) {
	mgr, err := NewManager(Config{Default: "primary", Connections: []ConnectionConfig{
		{Name: "primary", AppID: "a1", Key: "k1", Secret: "s1", Host: "127.0.0.1", Port: 6001, Scheme: "http"},
		{Name: "secondary", AppID: "a2", Key: "k2", Secret: "s2", Host: "127.0.0.1", Port: 6002, Scheme: "http"},
	}})
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		c, err := mgr.Connection("secondary")
		if err != nil {
			b.Fatal(err)
		}
		if c == nil {
			b.Fatal("nil")
		}
	}
}

func BenchmarkCapabilityTokenIssue(b *testing.B) {
	c, err := NewClient(ConnectionConfig{AppID: "app-id", Key: "app-key", Secret: "app-secret", Host: "127.0.0.1:6001", Scheme: "http"})
	if err != nil {
		b.Fatal(err)
	}

	capability := map[string][]string{"private-orders.*": {"subscribe", "publish"}}
	b.ReportAllocs()
	b.ResetTimer()

	for b.Loop() {
		tok, err := c.CapabilityToken(capability, "user-1", 3600_000_000_000)
		if err != nil {
			b.Fatal(err)
		}

		if tok.Token == "" {
			b.Fatal("empty token")
		}
	}
}

func BenchmarkClientSDK(b *testing.B) {
	c, err := NewClient(ConnectionConfig{AppID: "app-id", Key: "app-key", Secret: "app-secret", Host: "127.0.0.1:6001", Scheme: "http"})
	if err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()

	for b.Loop() {
		sdkClient, err := c.SDK()
		if err != nil {
			b.Fatal(err)
		}

		if sdkClient == nil {
			b.Fatal("nil sdk client")
		}
	}
}
