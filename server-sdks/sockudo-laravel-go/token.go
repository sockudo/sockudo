package sockudo

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"net/http"
	"slices"
	"sort"
	"time"
)

const (
	maxTokenTTLSeconds = 86_400
	maxTokenPatterns   = 100
	maxIdentifierBytes = 128

	defaultMaxTokenBytes = 8 * 1024
)

// CapabilityToken builds a signed Protocol V2 capability token.
type CapabilityToken struct {
	key        string
	secret     string
	capability map[string][]string
	clientID   string
	ttl        time.Duration
	jti        string
	now        int64
	hasNow     bool

	randRead func([]byte) (int, error)
	marshal  func(any) ([]byte, error)
	maxBytes int
	sign     func(secret, data []byte) ([]byte, error)
	hashNew  func(func() hash.Hash, []byte) hash.Hash
}

// IssuedToken is a signed capability token.
type IssuedToken struct {
	Token     string `json:"token"`
	ExpiresAt int64  `json:"expiresAt"`
	JTI       string `json:"-"`
}

// NewCapabilityToken starts a token builder for an app key/secret.
// CapabilityTokenOption configures a CapabilityToken builder.
type CapabilityTokenOption func(*CapabilityToken)

// WithRandRead sets the random source used to generate token IDs.
func WithRandRead(fn func([]byte) (int, error)) CapabilityTokenOption {
	return func(t *CapabilityToken) {
		if fn != nil {
			t.randRead = fn
		}
	}
}

// WithMarshal sets the JSON marshal function.
func WithMarshal(fn func(any) ([]byte, error)) CapabilityTokenOption {
	return func(t *CapabilityToken) {
		if fn != nil {
			t.marshal = fn
		}
	}
}

// WithMaxBytes sets the maximum encoded token size.
func WithMaxBytes(n int) CapabilityTokenOption {
	return func(t *CapabilityToken) {
		if n > 0 {
			t.maxBytes = n
		}
	}
}

// WithHashNew sets the HMAC hash constructor.
func WithHashNew(fn func(func() hash.Hash, []byte) hash.Hash) CapabilityTokenOption {
	return func(t *CapabilityToken) {
		if fn != nil {
			t.hashNew = fn
		}
	}
}

// WithSigner sets the signing function.
func WithSigner(fn func(secret, data []byte) ([]byte, error)) CapabilityTokenOption {
	return func(t *CapabilityToken) {
		if fn != nil {
			t.sign = fn
		}
	}
}

func (t *CapabilityToken) defaultSigner(secret, data []byte) ([]byte, error) {
	mac := t.hashNew(sha256.New, secret)
	if _, err := mac.Write(data); err != nil {
		return nil, err
	}
	return mac.Sum(nil), nil
}

func NewCapabilityToken(key, secret string, opts ...CapabilityTokenOption) *CapabilityToken {
	t := &CapabilityToken{
		key:        key,
		secret:     secret,
		capability: map[string][]string{},
		ttl:        time.Hour,
		randRead:   rand.Read,
		marshal:    json.Marshal,
		maxBytes:   defaultMaxTokenBytes,
		hashNew:    hmac.New,
	}
	t.sign = t.defaultSigner
	for _, opt := range opts {
		if opt != nil {
			opt(t)
		}
	}
	return t
}

func (t *CapabilityToken) Allow(pattern string, operations ...string) *CapabilityToken {
	t.capability[pattern] = append(t.capability[pattern], operations...)
	return t
}

func (t *CapabilityToken) WithCapability(capability map[string][]string) *CapabilityToken {
	t.capability = capability
	return t
}

func (t *CapabilityToken) WithClientID(clientID string) *CapabilityToken {
	t.clientID = clientID
	return t
}

func (t *CapabilityToken) WithTTL(ttl time.Duration) *CapabilityToken {
	t.ttl = ttl
	return t
}

func (t *CapabilityToken) WithJTI(jti string) *CapabilityToken {
	t.jti = jti
	return t
}

func (t *CapabilityToken) WithIssuedAt(now int64) *CapabilityToken {
	t.now = now
	t.hasNow = true
	return t
}

func (t *CapabilityToken) Issue() (IssuedToken, error) {
	if t.key == "" || t.secret == "" {
		return IssuedToken{}, errors.New("sockudo: token requires app key and secret")
	}

	ttl := int64(t.ttl.Seconds())
	if ttl <= 0 || ttl > maxTokenTTLSeconds {
		return IssuedToken{}, errors.New("sockudo: token ttl must be between 1 second and 24 hours")
	}

	if len(t.capability) == 0 {
		return IssuedToken{}, errors.New("sockudo: token requires at least one channel pattern")
	}

	if len(t.capability) > maxTokenPatterns {
		return IssuedToken{}, fmt.Errorf("sockudo: token allows at most %d channel patterns", maxTokenPatterns)
	}

	patterns := make([]string, 0, len(t.capability))
	for p := range t.capability {
		patterns = append(patterns, p)
	}
	sort.Strings(patterns)

	ordered := make(map[string][]string, len(t.capability))
	for _, p := range patterns {
		ops := t.capability[p]
		if p == "" || len(ops) == 0 {
			return IssuedToken{}, fmt.Errorf("sockudo: channel pattern %q needs a name and at least one operation", p)
		}

		if slices.Contains(ops, "") {
			return IssuedToken{}, fmt.Errorf("sockudo: channel pattern %q needs a name and at least one operation", p)
		}

		ordered[p] = ops
	}

	if t.clientID == "" || len(t.clientID) > maxIdentifierBytes {
		return IssuedToken{}, errors.New("sockudo: token client ID must be 1 to 128 bytes")
	}

	jti := t.jti
	if jti == "" {
		var b [16]byte
		if _, err := t.randRead(b[:]); err != nil {
			return IssuedToken{}, fmt.Errorf("sockudo: generate token id: %w", err)
		}

		jti = hex.EncodeToString(b[:])
	}

	if jti == "" || len(jti) > maxIdentifierBytes {
		return IssuedToken{}, errors.New("sockudo: token jti must be 1 to 128 bytes")
	}

	now := t.now
	if !t.hasNow {
		now = time.Now().Unix()
	}
	exp := now + ttl

	headerJSON, err := t.marshal(map[string]string{"alg": "HS256", "typ": "JWT", "kid": t.key})
	if err != nil {
		return IssuedToken{}, err
	}

	claimsJSON, err := t.marshal(map[string]any{
		"x-sockudo-capability": ordered,
		"x-sockudo-client-id":  t.clientID,
		"iat":                  now,
		"exp":                  exp,
		"jti":                  jti,
	})
	if err != nil {
		return IssuedToken{}, err
	}

	enc := base64.RawURLEncoding.EncodeToString
	signing := enc(headerJSON) + "." + enc(claimsJSON)

	sig, err := t.sign([]byte(t.secret), []byte(signing))
	if err != nil {
		return IssuedToken{}, fmt.Errorf("sockudo: sign token: %w", err)
	}

	token := signing + "." + enc(sig)
	if len(token) > t.maxBytes {
		return IssuedToken{}, errors.New("sockudo: token is larger than 8 KiB")
	}

	return IssuedToken{Token: token, ExpiresAt: exp, JTI: jti}, nil
}

// TokenIssuer issues capability tokens.
type TokenIssuer interface {
	CapabilityToken(capability map[string][]string, clientID string, ttl time.Duration) (IssuedToken, error)
}

// CapabilityTokenHTTPHandler issues Protocol V2 capability tokens over HTTP.
type CapabilityTokenHTTPHandler struct {
	Issuer  TokenIssuer
	Resolve func(*http.Request) (map[string][]string, string, time.Duration, error)
	Marshal func(any) ([]byte, error)
}

func (h CapabilityTokenHTTPHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if h.Issuer == nil {
		http.Error(w, "sockudo: token issuer is not configured", http.StatusInternalServerError)
		return
	}
	if v, ok := h.Issuer.(*Manager); ok && v == nil {
		http.Error(w, "sockudo: token issuer is not configured", http.StatusInternalServerError)
		return
	}

	if h.Resolve == nil {
		http.Error(w, "sockudo: capability resolver is required", http.StatusInternalServerError)
		return
	}

	capability, clientID, ttl, err := h.Resolve(r)
	if err != nil {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}

	token, err := h.Issuer.CapabilityToken(capability, clientID, ttl)
	if err != nil {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}

	marshal := h.Marshal
	if marshal == nil {
		marshal = json.Marshal
	}

	payload, err := marshal(token)
	if err != nil {
		http.Error(w, "sockudo: encode token response", http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	if _, err := w.Write(payload); err != nil {
		return
	}
}

// CapabilityTokenHandler returns an HTTP handler that issues Protocol V2 capability tokens.
// The resolver returns the granted capability, client ID, and TTL. Return an error to reject.
func CapabilityTokenHandler(issuer TokenIssuer, resolve func(*http.Request) (map[string][]string, string, time.Duration, error)) http.HandlerFunc {
	return CapabilityTokenHTTPHandler{Issuer: issuer, Resolve: resolve}.ServeHTTP
}
