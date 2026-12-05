package sockudo

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"hash"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

type failWriter struct {
	header http.Header
}

func (f *failWriter) Header() http.Header {
	if f.header == nil {
		f.header = make(http.Header)
	}

	return f.header
}

func (f *failWriter) Write([]byte) (int, error) { return 0, errors.New("write failed") }
func (f *failWriter) WriteHeader(int)           {}

type fakeIssuer struct{}

func (fakeIssuer) CapabilityToken(map[string][]string, string, time.Duration) (IssuedToken, error) {
	return IssuedToken{Token: "a.b.c", ExpiresAt: 1, JTI: "j"}, nil
}

type failHash struct{}

func (failHash) Write([]byte) (int, error) { return 0, errors.New("write fail") }
func (failHash) Sum([]byte) []byte         { return []byte("x") }
func (failHash) Reset()                    {}
func (failHash) Size() int                 { return 0 }
func (failHash) BlockSize() int            { return 0 }

func TestCapabilityTokenIssue(t *testing.T) {
	tests := []struct {
		name      string
		key       string
		secret    string
		pattern   string
		ops       []string
		clientID  string
		ttl       time.Duration
		jti       string
		now       int64
		setNow    bool
		wantJTI   string
		wantParts int
	}{
		{
			name:      "issues token with fixed jti and issued at",
			key:       "key",
			secret:    "secret",
			pattern:   "orders",
			ops:       []string{"subscribe", "publish"},
			clientID:  "user-1",
			ttl:       time.Hour,
			jti:       "fixed-jti",
			now:       1700000000,
			setNow:    true,
			wantJTI:   "fixed-jti",
			wantParts: 3,
		},
		{
			name:      "issues token with generated jti",
			key:       "key",
			secret:    "secret",
			pattern:   "private-orders",
			ops:       []string{"subscribe"},
			clientID:  "user-1",
			ttl:       time.Hour,
			wantParts: 3,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			b := NewCapabilityToken(tt.key, tt.secret).
				Allow(tt.pattern, tt.ops...).
				WithClientID(tt.clientID).
				WithTTL(tt.ttl)

			if tt.jti != "" {
				b.WithJTI(tt.jti)
			}

			if tt.setNow {
				b.WithIssuedAt(tt.now)
			}

			tok, err := b.Issue()
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}

			if got := len(strings.Split(tok.Token, ".")); got != tt.wantParts {
				t.Fatalf("token parts: got %d want %d", got, tt.wantParts)
			}

			if tt.wantJTI != "" && tok.JTI != tt.wantJTI {
				t.Fatalf("jti: got %q want %q", tok.JTI, tt.wantJTI)
			}

			if tok.ExpiresAt <= 0 {
				t.Fatalf("expiresAt: got %d", tok.ExpiresAt)
			}
		})
	}
}

func TestCapabilityTokenIssueValidation(t *testing.T) {
	tests := []struct {
		name       string
		key        string
		secret     string
		capability map[string][]string
		useAllow   bool
		pattern    string
		ops        []string
		clientID   string
		ttl        time.Duration
		jti        string
	}{
		{name: "missing key secret", key: "", secret: "", useAllow: true, pattern: "c", ops: []string{"s"}, clientID: "u", ttl: time.Hour},
		{name: "bad ttl", key: "k", secret: "s", useAllow: true, pattern: "c", ops: []string{"s"}, clientID: "u", ttl: 0},
		{name: "missing capability", key: "k", secret: "s", capability: nil, clientID: "u", ttl: time.Hour},
		{name: "empty pattern", key: "k", secret: "s", capability: map[string][]string{"": {"s"}}, clientID: "u", ttl: time.Hour},
		{name: "empty op", key: "k", secret: "s", capability: map[string][]string{"c": {""}}, clientID: "u", ttl: time.Hour},
		{name: "missing client id", key: "k", secret: "s", capability: map[string][]string{"c": {"s"}}, clientID: "", ttl: time.Hour},
		{name: "client id too long", key: "k", secret: "s", capability: map[string][]string{"c": {"s"}}, clientID: strings.Repeat("u", 200), ttl: time.Hour},
		{name: "bad jti length", key: "k", secret: "s", capability: map[string][]string{"c": {"s"}}, clientID: "u", ttl: time.Hour, jti: strings.Repeat("x", 200)},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			b := NewCapabilityToken(tt.key, tt.secret)
			if tt.useAllow {
				b.Allow(tt.pattern, tt.ops...)
			} else {
				b.WithCapability(tt.capability)
			}

			b.WithClientID(tt.clientID).WithTTL(tt.ttl)
			if tt.jti != "" {
				b.WithJTI(tt.jti)
			}

			_, err := b.Issue()
			if err == nil {
				t.Fatal("expected error")
			}
		})
	}
}

func TestCapabilityTokenIssueTooManyPatterns(t *testing.T) {
	caps := make(map[string][]string, 101)
	for i := range 101 {
		caps[strings.Repeat("c", i+1)] = []string{"subscribe"}
	}

	_, err := NewCapabilityToken("k", "s").
		WithCapability(caps).
		WithClientID("u").
		WithTTL(time.Hour).
		Issue()
	if err == nil {
		t.Fatal("expected error")
	}
}

func TestCapabilityTokenOptions(t *testing.T) {
	tests := []struct {
		name        string
		useSigner   bool
		nilSigner   bool
		useHashNew  bool
		nilHashNew  bool
		useRandRead bool
		nilRandRead bool
		useMarshal  bool
		nilMarshal  bool
		maxBytes    int
	}{
		{name: "custom signer option", useSigner: true},
		{name: "nil signer keeps default", nilSigner: true},
		{name: "custom hash new option", useHashNew: true},
		{name: "nil hash new keeps default", nilHashNew: true},
		{name: "custom rand read and marshal and max bytes", useRandRead: true, useMarshal: true, maxBytes: 8192},
		{name: "nil rand marshal and zero max bytes keep defaults", nilRandRead: true, nilMarshal: true, maxBytes: 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			opts := []CapabilityTokenOption{nil}
			if tt.useSigner {
				opts = append(opts, WithSigner(func(secret, data []byte) ([]byte, error) {
					return []byte("sig"), nil
				}))
			}

			if tt.nilSigner {
				opts = append(opts, WithSigner(nil))
			}

			if tt.useHashNew {
				opts = append(opts, WithHashNew(func(h func() hash.Hash, key []byte) hash.Hash {
					return hmac.New(h, key)
				}))
			}

			if tt.nilHashNew {
				opts = append(opts, WithHashNew(nil))
			}

			if tt.useRandRead {
				opts = append(opts, WithRandRead(func(b []byte) (int, error) {
					for i := range b {
						b[i] = byte(i)
					}
					return len(b), nil
				}))
			}

			if tt.nilRandRead {
				opts = append(opts, WithRandRead(nil))
			}

			if tt.useMarshal {
				opts = append(opts, WithMarshal(json.Marshal))
			}

			if tt.nilMarshal {
				opts = append(opts, WithMarshal(nil))
			}

			opts = append(opts, WithMaxBytes(tt.maxBytes))

			_, err := NewCapabilityToken("key", "secret", opts...).
				WithCapability(map[string][]string{"c": {"subscribe"}}).
				WithClientID("user-1").
				WithTTL(time.Hour).
				Issue()
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
		})
	}
}

func TestCapabilityTokenIssueErrors(t *testing.T) {
	tests := []struct {
		name         string
		randErr      bool
		maxBytes     int
		marshalErrAt int
		signerErr    bool
		hashWriteErr bool
	}{
		{name: "rand read error", randErr: true},
		{name: "token too large", maxBytes: 10},
		{name: "header marshal error", marshalErrAt: 1},
		{name: "claims marshal error", marshalErrAt: 2},
		{name: "signer error", signerErr: true},
		{name: "hash write error", hashWriteErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			opts := []CapabilityTokenOption{}
			if tt.randErr {
				opts = append(opts, WithRandRead(func([]byte) (int, error) {
					return 0, errors.New("rand fail")
				}))
			}

			if tt.maxBytes > 0 {
				opts = append(opts, WithMaxBytes(tt.maxBytes))
			}

			if tt.marshalErrAt > 0 {
				calls := 0
				opts = append(opts, WithMarshal(func(v any) ([]byte, error) {
					calls++
					if calls == tt.marshalErrAt {
						return nil, errors.New("marshal fail")
					}
					return json.Marshal(v)
				}))
			}

			if tt.signerErr {
				opts = append(opts, WithSigner(func(secret, data []byte) ([]byte, error) {
					return nil, errors.New("sign fail")
				}))
			}

			if tt.hashWriteErr {
				opts = append(opts, WithHashNew(func(func() hash.Hash, []byte) hash.Hash {
					return failHash{}
				}))
			}

			_, err := NewCapabilityToken("key", "secret", opts...).
				WithCapability(map[string][]string{"c": {"subscribe"}}).
				WithClientID("user-1").
				WithTTL(time.Hour).
				Issue()
			if err == nil {
				t.Fatal("expected error")
			}
		})
	}
}

func TestCapabilityTokenHTTPHandlerServeHTTP(t *testing.T) {
	mgr, err := NewManager(Config{Connections: []ConnectionConfig{{Name: "default", AppID: "app-id", Key: "app-key", Secret: "app-secret", Host: "127.0.0.1", Port: 6001, Scheme: "http"}}})
	if err != nil {
		t.Fatal(err)
	}

	var nilMgr *Manager

	tests := []struct {
		name       string
		issuer     TokenIssuer
		resolveNil bool
		resolveErr bool
		emptyCap   bool
		marshalErr bool
		writeFail  bool
		wantStatus int
		wantToken  bool
	}{
		{name: "success", issuer: mgr, wantStatus: http.StatusOK, wantToken: true},
		{name: "nil issuer interface", issuer: nil, wantStatus: http.StatusInternalServerError},
		{name: "typed nil manager", issuer: nilMgr, wantStatus: http.StatusInternalServerError},
		{name: "nil resolver", issuer: mgr, resolveNil: true, wantStatus: http.StatusInternalServerError},
		{name: "resolver error", issuer: mgr, resolveErr: true, wantStatus: http.StatusForbidden},
		{name: "issue error", issuer: mgr, emptyCap: true, wantStatus: http.StatusForbidden},
		{name: "marshal error", issuer: mgr, marshalErr: true, wantStatus: http.StatusInternalServerError},
		{name: "write error", issuer: mgr, writeFail: true, wantStatus: 0},
		{name: "non-manager issuer", issuer: fakeIssuer{}, wantStatus: http.StatusOK, wantToken: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := CapabilityTokenHTTPHandler{Issuer: tt.issuer}

			switch {
			case tt.resolveNil:
				h.Resolve = nil
			case tt.resolveErr:
				h.Resolve = func(*http.Request) (map[string][]string, string, time.Duration, error) {
					return nil, "", 0, http.ErrAbortHandler
				}
			case tt.emptyCap:
				h.Resolve = func(*http.Request) (map[string][]string, string, time.Duration, error) {
					return nil, "", 0, nil
				}
			default:
				h.Resolve = func(*http.Request) (map[string][]string, string, time.Duration, error) {
					return map[string][]string{"orders": {"subscribe"}}, "user-1", time.Hour, nil
				}
			}

			if tt.marshalErr {
				h.Marshal = func(any) ([]byte, error) {
					return nil, errors.New("marshal fail")
				}
			}

			var w http.ResponseWriter
			rec := httptest.NewRecorder()
			if tt.writeFail {
				w = &failWriter{}
			} else {
				w = rec
			}

			req := httptest.NewRequest(http.MethodPost, "/sockudo/token", nil)
			h.ServeHTTP(w, req)

			if tt.writeFail {
				return
			}

			if rec.Code != tt.wantStatus {
				t.Fatalf("status: got %d want %d body=%s", rec.Code, tt.wantStatus, rec.Body.String())
			}

			if !tt.wantToken {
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

func TestCapabilityTokenHandler(t *testing.T) {
	mgr, err := NewManager(Config{Connections: []ConnectionConfig{{Name: "default", AppID: "app-id", Key: "app-key", Secret: "app-secret", Host: "127.0.0.1", Port: 6001, Scheme: "http"}}})
	if err != nil {
		t.Fatal(err)
	}

	h := CapabilityTokenHandler(mgr, func(*http.Request) (map[string][]string, string, time.Duration, error) {
		return map[string][]string{"orders": {"subscribe"}}, "user-1", time.Hour, nil
	})

	req := httptest.NewRequest(http.MethodPost, "/sockudo/token", nil)
	rec := httptest.NewRecorder()
	h(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status: got %d want %d", rec.Code, http.StatusOK)
	}
}

func TestCapabilityTokenIssueSignedClaims(t *testing.T) {
	tok, err := NewCapabilityToken("app-key", "app-secret").
		Allow("orders", "subscribe", "publish").
		WithClientID("user-1").
		WithTTL(time.Hour).
		WithJTI("fixed-jti").
		WithIssuedAt(1700000000).
		Issue()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	parts := strings.Split(tok.Token, ".")
	if len(parts) != 3 {
		t.Fatalf("token parts: got %d want 3", len(parts))
	}

	decode := func(s string) []byte {
		t.Helper()
		b, err := base64.RawURLEncoding.DecodeString(s)
		if err != nil {
			t.Fatalf("decode: %v", err)
		}
		return b
	}

	var header map[string]string
	if err := json.Unmarshal(decode(parts[0]), &header); err != nil {
		t.Fatalf("decode header: %v", err)
	}
	if header["alg"] != "HS256" || header["typ"] != "JWT" || header["kid"] != "app-key" {
		t.Fatalf("header: %#v", header)
	}

	var claims map[string]any
	if err := json.Unmarshal(decode(parts[1]), &claims); err != nil {
		t.Fatalf("decode claims: %v", err)
	}
	if claims["x-sockudo-client-id"] != "user-1" {
		t.Fatalf("client id: %#v", claims["x-sockudo-client-id"])
	}
	if claims["jti"] != "fixed-jti" {
		t.Fatalf("jti: %#v", claims["jti"])
	}
	if claims["iat"] != float64(1700000000) {
		t.Fatalf("iat: %#v", claims["iat"])
	}
	if claims["exp"] != float64(1700003600) {
		t.Fatalf("exp: %#v", claims["exp"])
	}

	cap, ok := claims["x-sockudo-capability"].(map[string]any)
	if !ok {
		t.Fatalf("capability type: %T", claims["x-sockudo-capability"])
	}
	ops, ok := cap["orders"].([]any)
	if !ok || len(ops) != 2 || ops[0] != "subscribe" || ops[1] != "publish" {
		t.Fatalf("capability: %#v", cap)
	}

	signing := parts[0] + "." + parts[1]
	mac := hmac.New(sha256.New, []byte("app-secret"))
	mac.Write([]byte(signing))
	wantSig := base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
	if parts[2] != wantSig {
		t.Fatalf("signature: got %s want %s", parts[2], wantSig)
	}

	if tok.ExpiresAt != 1700003600 {
		t.Fatalf("expiresAt: got %d", tok.ExpiresAt)
	}
}
