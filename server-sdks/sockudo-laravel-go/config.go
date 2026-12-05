package sockudo

import (
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"
)

const (
	defaultConnectionName = "default"
	defaultHost           = "127.0.0.1"
	defaultPort           = 6001
	defaultScheme         = "http"
	defaultTimeout        = 10 * time.Second
)

// ConnectionConfig configures one Sockudo application connection.
type ConnectionConfig struct {
	// Name identifies the connection when using multiple connections.
	// The default connection is named "default".
	Name string

	// AppID is the Sockudo application ID.
	AppID string
	// Key is the Sockudo application key.
	Key string
	// Secret is the Sockudo application secret. Keep it server-side.
	Secret string

	// Host is the Sockudo HTTP host or host:port.
	// When Host already includes a port, that port is used.
	Host string
	// Port is the Sockudo HTTP port. Zero uses the scheme default (443 for https, 6001 for http).
	Port int
	// Scheme is "http" or "https".
	Scheme string

	// Timeout is the HTTP request timeout.
	Timeout time.Duration

	// HTTPClient is an optional custom HTTP client used for API requests.
	// When nil, a client with Timeout is created.
	HTTPClient *http.Client
}

func (c ConnectionConfig) withDefaults() ConnectionConfig {
	out := c

	if out.Name == "" {
		out.Name = defaultConnectionName
	}

	if strings.TrimSpace(out.Host) == "" {
		out.Host = defaultHost
	}

	out.Scheme = strings.ToLower(strings.TrimSpace(out.Scheme))
	if out.Scheme == "" {
		out.Scheme = defaultScheme
	}

	if out.Port == 0 {
		if out.Scheme == "https" {
			out.Port = 443
		} else {
			out.Port = defaultPort
		}
	}

	if out.Timeout == 0 {
		out.Timeout = defaultTimeout
	}

	return out
}

// Address returns host:port for the Sockudo HTTP API.
func (c ConnectionConfig) Address() string {
	return c.withDefaults().address()
}

func (c ConnectionConfig) address() string {
	host := c.Host

	if _, _, err := net.SplitHostPort(host); err == nil {
		return host
	}

	return net.JoinHostPort(strings.Trim(host, "[]"), strconv.Itoa(c.Port))
}

// Secure reports whether HTTPS should be used.
func (c ConnectionConfig) Secure() bool {
	return c.withDefaults().Scheme == "https"
}

// Validate checks required settings.
func (c ConnectionConfig) Validate() error {
	cfg := c.withDefaults()

	if strings.TrimSpace(cfg.AppID) == "" || strings.TrimSpace(cfg.Key) == "" || strings.TrimSpace(cfg.Secret) == "" {
		return errors.New("sockudo: SOCKUDO_APP_ID, SOCKUDO_APP_KEY, and SOCKUDO_APP_SECRET are required")
	}

	if cfg.Scheme != "http" && cfg.Scheme != "https" {
		return fmt.Errorf("sockudo: SOCKUDO_SCHEME must be http or https, got %q", cfg.Scheme)
	}

	if cfg.Timeout <= 0 {
		return errors.New("sockudo: timeout must be greater than zero")
	}

	if cfg.Port <= 0 || cfg.Port > 65535 {
		return fmt.Errorf("sockudo: port must be between 1 and 65535, got %d", cfg.Port)
	}

	return nil
}

func (c ConnectionConfig) httpClient() *http.Client {
	if c.HTTPClient != nil {
		return c.HTTPClient
	}

	return &http.Client{Timeout: c.withDefaults().Timeout}
}

// ClientFactory creates a Client from a connection config.
type ClientFactory func(ConnectionConfig) (*Client, error)

// Config configures the Sockudo package.
type Config struct {
	// Default is the connection name used by From(ctx) when no name is selected.
	// When empty, "default" is used.
	Default string

	// Connections contains named Sockudo connections.
	// When empty, a single default connection is read from environment variables.
	Connections []ConnectionConfig

	// NewClient optionally overrides how clients are constructed.
	// When nil, NewClient is used.
	NewClient ClientFactory
}

func (c Config) withDefaults() Config {
	out := c

	if strings.TrimSpace(out.Default) == "" {
		out.Default = defaultConnectionName
	}

	if len(out.Connections) == 0 {
		out.Connections = []ConnectionConfig{ConnectionConfigFromEnv()}
	}

	conns := make([]ConnectionConfig, 0, len(out.Connections))
	for _, conn := range out.Connections {
		conns = append(conns, conn.withDefaults())
	}

	out.Connections = conns

	return out
}

// Validate checks the configuration.
func (c Config) Validate() error {
	cfg := c.withDefaults()

	seen := make(map[string]struct{}, len(cfg.Connections))
	hasDefault := false

	for _, conn := range cfg.Connections {
		if _, ok := seen[conn.Name]; ok {
			return fmt.Errorf("sockudo: duplicate connection name %q", conn.Name)
		}

		seen[conn.Name] = struct{}{}
		if conn.Name == cfg.Default {
			hasDefault = true
		}

		if err := conn.Validate(); err != nil {
			return fmt.Errorf("sockudo: connection %q: %w", conn.Name, err)
		}
	}

	if !hasDefault {
		return fmt.Errorf("sockudo: default connection %q is not configured", cfg.Default)
	}

	return nil
}

// ConnectionConfigFromEnv reads a single connection from SOCKUDO_* environment variables.
func ConnectionConfigFromEnv() ConnectionConfig {
	return connectionConfigFromLookup("", os.Getenv)
}

func connectionConfigFromLookup(name string, lookup func(string) string) ConnectionConfig {
	scheme := strings.ToLower(strings.TrimSpace(lookup("SOCKUDO_SCHEME")))
	if scheme == "" {
		scheme = defaultScheme
	}

	port := 0
	if raw := strings.TrimSpace(lookup("SOCKUDO_PORT")); raw != "" {
		v, err := strconv.Atoi(raw)
		if err != nil || v <= 0 || v > 65535 {
			port = -1
		} else {
			port = v
		}
	}

	timeout := defaultTimeout
	if raw := strings.TrimSpace(lookup("SOCKUDO_TIMEOUT")); raw != "" {
		v, err := strconv.Atoi(raw)
		if err != nil || v <= 0 {
			timeout = -1
		} else {
			timeout = time.Duration(v) * time.Second
		}
	}

	return ConnectionConfig{
		Name:    name,
		AppID:   strings.TrimSpace(lookup("SOCKUDO_APP_ID")),
		Key:     strings.TrimSpace(lookup("SOCKUDO_APP_KEY")),
		Secret:  strings.TrimSpace(lookup("SOCKUDO_APP_SECRET")),
		Host:    strings.TrimSpace(lookup("SOCKUDO_HOST")),
		Port:    port,
		Scheme:  scheme,
		Timeout: timeout,
	}.withDefaults()
}

// ConfigFromEnv reads package configuration from SOCKUDO_* environment variables.
// It creates a single default connection.
func ConfigFromEnv() Config {
	name := os.Getenv("SOCKUDO_CONNECTION")
	if strings.TrimSpace(name) == "" {
		name = defaultConnectionName
	}

	return Config{
		Default:     name,
		Connections: []ConnectionConfig{connectionConfigFromLookup(name, os.Getenv)},
	}
}
