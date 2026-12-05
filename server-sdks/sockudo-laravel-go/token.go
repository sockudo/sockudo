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
	"net/http"
	"sort"
	"time"
)

const (
	maxTokenTTLSeconds = 86_400
	maxTokenPatterns   = 100
	maxIdentifierBytes = 128
	maxTokenBytes      = 8 * 1024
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
}

// IssuedToken is a signed capability token.
type IssuedToken struct {
	Token     string `json:"token"`
	ExpiresAt int64  `json:"expiresAt"`
	JTI       string `json:"-"`
}

// NewCapabilityToken starts a token builder for an app key/secret.
func NewCapabilityToken(key, secret string) *CapabilityToken {
	return &CapabilityToken{
		key:        key,
		secret:     secret,
		capability: map[string][]string{},
		ttl:        time.Hour,
	}
}

func (t *CapabilityToken) Allow(pattern string, operations ...string) *CapabilityToken {
	t.capability[pattern] = append(t.capability[pattern], operations...)
	return t
}

func (t *CapabilityToken) Capability(capability map[string][]string) *CapabilityToken {
	t.capability = capability
	return t
}

func (t *CapabilityToken) ClientID(clientID string) *CapabilityToken {
	t.clientID = clientID
	return t
}

func (t *CapabilityToken) TTL(ttl time.Duration) *CapabilityToken {
	t.ttl = ttl
	return t
}

func (t *CapabilityToken) JTI(jti string) *CapabilityToken {
	t.jti = jti
	return t
}

func (t *CapabilityToken) IssuedAt(now int64) *CapabilityToken {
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

		for _, op := range ops {
			if op == "" {
				return IssuedToken{}, fmt.Errorf("sockudo: channel pattern %q needs a name and at least one operation", p)
			}
		}

		ordered[p] = ops
	}

	if t.clientID == "" || len(t.clientID) > maxIdentifierBytes {
		return IssuedToken{}, errors.New("sockudo: token client ID must be 1 to 128 bytes")
	}

	jti := t.jti
	if jti == "" {
		var b [16]byte
		if _, err := rand.Read(b[:]); err != nil {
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

	headerJSON, err := json.Marshal(map[string]string{"alg": "HS256", "typ": "JWT", "kid": t.key})
	if err != nil {
		return IssuedToken{}, err
	}

	claimsJSON, err := json.Marshal(map[string]any{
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

	mac := hmac.New(sha256.New, []byte(t.secret))
	if _, err := mac.Write([]byte(signing)); err != nil {
		return IssuedToken{}, fmt.Errorf("sockudo: sign token: %w", err)
	}

	token := signing + "." + enc(mac.Sum(nil))
	if len(token) > maxTokenBytes {
		return IssuedToken{}, errors.New("sockudo: token is larger than 8 KiB")
	}

	return IssuedToken{Token: token, ExpiresAt: exp, JTI: jti}, nil
}

// CapabilityTokenHandler returns an HTTP handler that issues Protocol V2 capability tokens.
// The resolver returns the granted capability, client ID, and TTL. Return an error to reject.
func CapabilityTokenHandler(m *Manager, resolve func(*http.Request) (map[string][]string, string, time.Duration, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if m == nil {
			http.Error(w, "sockudo: manager is not configured", http.StatusInternalServerError)
			return
		}

		if resolve == nil {
			http.Error(w, "sockudo: capability resolver is required", http.StatusInternalServerError)
			return
		}

		capability, clientID, ttl, err := resolve(r)
		if err != nil {
			http.Error(w, "forbidden", http.StatusForbidden)
			return
		}

		token, err := m.CapabilityToken(capability, clientID, ttl)
		if err != nil {
			http.Error(w, "forbidden", http.StatusForbidden)
			return
		}

		payload, err := json.Marshal(token)
		if err != nil {
			http.Error(w, "sockudo: encode token response", http.StatusInternalServerError)
			return
		}

		w.Header().Set("Content-Type", "application/json")
		if _, err := w.Write(payload); err != nil {
			return
		}
	}
}
