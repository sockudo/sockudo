package sockudo

import (
	"context"
	"fmt"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"

	sdk "github.com/sockudo/sockudo/server-sdks/sockudo-http-go/v2"
	laravel "go.laravel.com"
	"go.laravel.com/broadcast"
)

// Manager manages one or more named Sockudo connections.
// It is safe for concurrent use.
type Manager struct {
	defaultName string

	mu        sync.RWMutex
	conns     map[string]*Client
	newClient ClientFactory
}

// NewManager builds a manager from config.
func NewManager(cfg Config) (*Manager, error) {
	cfg = cfg.withDefaults()
	if err := cfg.Validate(); err != nil {
		return nil, err
	}

	factory := cfg.NewClient
	if factory == nil {
		factory = NewClient
	}

	m := &Manager{
		defaultName: cfg.Default,
		conns:       make(map[string]*Client, len(cfg.Connections)),
		newClient:   factory,
	}

	for _, connCfg := range cfg.Connections {
		client, err := m.newClient(connCfg)
		if err != nil {
			return nil, err
		}

		m.conns[connCfg.Name] = client
	}

	return m, nil
}

// From returns the Sockudo manager registered in the Laravel application context.
//
// It panics if ctx does not carry a Laravel application scope, matching Laravel Go
// conventions (see broadcast.From/mail.From).
func From(ctx context.Context) *Manager {
	return laravel.ServicesOf[*Manager](ctx)
}

// Default returns the default connection.
func (m *Manager) Default() (*Client, error) {
	if m == nil {
		return nil, fmt.Errorf("sockudo: manager is not configured")
	}
	return m.Connection(m.defaultName)
}

// Connection returns a named connection.
func (m *Manager) Connection(name string) (*Client, error) {
	m.mu.RLock()
	c, ok := m.conns[name]
	m.mu.RUnlock()

	if !ok {
		return nil, fmt.Errorf("sockudo: connection %q is not configured", name)
	}

	return c, nil
}

// MustConnection returns a named connection or panics.
func (m *Manager) MustConnection(name string) *Client {
	c, err := m.Connection(name)
	if err != nil {
		panic(err)
	}

	return c
}

// ConnectionNames returns configured connection names in sorted order.
func (m *Manager) ConnectionNames() []string {
	m.mu.RLock()
	names := make([]string, 0, len(m.conns))
	for name := range m.conns {
		names = append(names, name)
	}
	m.mu.RUnlock()

	sort.Strings(names)

	return names
}

// RegisterConnection adds or replaces a named connection at runtime.
func (m *Manager) RegisterConnection(cfg ConnectionConfig) error {
	factory := m.newClient
	if factory == nil {
		factory = NewClient
	}

	client, err := factory(cfg.withDefaults())
	if err != nil {
		return err
	}

	m.mu.Lock()
	m.conns[client.config.Name] = client
	m.mu.Unlock()

	return nil
}

// Purge removes a named connection (or the default connection when name is empty).
func (m *Manager) Purge(name ...string) {
	connName := m.defaultName
	if len(name) > 0 && strings.TrimSpace(name[0]) != "" {
		connName = name[0]
	}

	m.mu.Lock()
	delete(m.conns, connName)
	m.mu.Unlock()
}

// BroadcastConnection returns a Laravel Go broadcast.Connection adapter for the named connection.
// When no name is provided, the default connection is used.
func (m *Manager) BroadcastConnection(name ...string) (*BroadcastConnection, error) {
	c, err := m.connectionByName(name...)
	if err != nil {
		return nil, err
	}

	return c.Broadcast(), nil
}

// Reverb returns a Laravel Go native Reverb/Pusher-compatible connection for the named
// Sockudo connection (or default). This is the preferred integration when you need
// Laravel Go broadcaster/channel-authorization compatibility.
func (m *Manager) Reverb(name ...string) (*broadcast.Reverb, error) {
	c, err := m.connectionByName(name...)
	if err != nil {
		return nil, err
	}

	return c.Reverb(), nil
}

func (m *Manager) connectionByName(name ...string) (*Client, error) {
	connName := m.defaultName
	if len(name) > 0 && strings.TrimSpace(name[0]) != "" {
		connName = name[0]
	}

	return m.Connection(connName)
}

func (m *Manager) defaultClient() (*Client, error) {
	return m.Default()
}

// Trigger publishes an event using the default connection.
func (m *Manager) Trigger(ctx context.Context, channel string, event string, data any) error {
	c, err := m.defaultClient()
	if err != nil {
		return err
	}

	return c.Trigger(ctx, channel, event, data)
}

// TriggerWithParams publishes an event using the default connection.
func (m *Manager) TriggerWithParams(ctx context.Context, channel string, event string, data any, params sdk.TriggerParams) (*sdk.TriggerChannelsList, error) {
	c, err := m.defaultClient()
	if err != nil {
		return nil, err
	}

	return c.TriggerWithParams(ctx, channel, event, data, params)
}

// TriggerMulti publishes an event to multiple channels using the default connection.
func (m *Manager) TriggerMulti(ctx context.Context, channels []string, event string, data any) error {
	c, err := m.defaultClient()
	if err != nil {
		return err
	}

	return c.TriggerMulti(ctx, channels, event, data)
}

// TriggerMultiWithParams publishes an event to multiple channels using the default connection.
func (m *Manager) TriggerMultiWithParams(ctx context.Context, channels []string, event string, data any, params sdk.TriggerParams) (*sdk.TriggerChannelsList, error) {
	c, err := m.defaultClient()
	if err != nil {
		return nil, err
	}

	return c.TriggerMultiWithParams(ctx, channels, event, data, params)
}

// TriggerBatch publishes multiple events using the default connection.
func (m *Manager) TriggerBatch(ctx context.Context, batch []sdk.Event) (*sdk.TriggerBatchChannelsList, error) {
	c, err := m.defaultClient()
	if err != nil {
		return nil, err
	}

	return c.TriggerBatch(ctx, batch)
}

// SendToUser publishes an event to a user using the default connection.
func (m *Manager) SendToUser(ctx context.Context, userID string, event string, data any) error {
	c, err := m.defaultClient()
	if err != nil {
		return err
	}

	return c.SendToUser(ctx, userID, event, data)
}

// AuthorizePrivateChannel signs a private channel authorization using the default connection.
func (m *Manager) AuthorizePrivateChannel(params []byte) ([]byte, error) {
	c, err := m.defaultClient()
	if err != nil {
		return nil, err
	}

	return c.AuthorizePrivateChannel(params)
}

// AuthenticatePrivateChannel signs a private channel authorization using the default connection.
func (m *Manager) AuthenticatePrivateChannel(params []byte) ([]byte, error) {
	return m.AuthorizePrivateChannel(params)
}

// AuthorizePresenceChannel signs a presence channel authorization using the default connection.
func (m *Manager) AuthorizePresenceChannel(params []byte, member sdk.MemberData) ([]byte, error) {
	c, err := m.defaultClient()
	if err != nil {
		return nil, err
	}

	return c.AuthorizePresenceChannel(params, member)
}

// AuthenticatePresenceChannel signs a presence channel authorization using the default connection.
func (m *Manager) AuthenticatePresenceChannel(params []byte, member sdk.MemberData) ([]byte, error) {
	return m.AuthorizePresenceChannel(params, member)
}

// AuthenticateUser signs a user authentication response using the default connection.
func (m *Manager) AuthenticateUser(params []byte, userData map[string]any) ([]byte, error) {
	c, err := m.defaultClient()
	if err != nil {
		return nil, err
	}

	return c.AuthenticateUser(params, userData)
}

// Webhook validates and parses an incoming webhook using the default connection.
func (m *Manager) Webhook(header http.Header, body []byte) (*sdk.Webhook, error) {
	c, err := m.defaultClient()
	if err != nil {
		return nil, err
	}

	return c.Webhook(header, body)
}

// Channels lists channels using the default connection.
func (m *Manager) Channels(ctx context.Context, params sdk.ChannelsParams) (*sdk.ChannelsList, error) {
	c, err := m.defaultClient()
	if err != nil {
		return nil, err
	}

	return c.Channels(ctx, params)
}

// Channel fetches one channel using the default connection.
func (m *Manager) Channel(ctx context.Context, name string, params sdk.ChannelParams) (*sdk.Channel, error) {
	c, err := m.defaultClient()
	if err != nil {
		return nil, err
	}

	return c.Channel(ctx, name, params)
}

// ChannelHistory fetches channel history using the default connection.
func (m *Manager) ChannelHistory(ctx context.Context, name string, params sdk.HistoryParams) (*sdk.HistoryPage, error) {
	c, err := m.defaultClient()
	if err != nil {
		return nil, err
	}

	return c.ChannelHistory(ctx, name, params)
}

// ConnectionCount returns current connection count using the default connection.
func (m *Manager) ConnectionCount(ctx context.Context) (*sdk.ConnectionCountResponse, error) {
	c, err := m.defaultClient()
	if err != nil {
		return nil, err
	}

	return c.ConnectionCount(ctx)
}

// CapabilityToken signs a Protocol V2 capability token using the default connection.
func (m *Manager) CapabilityToken(capability map[string][]string, clientID string, ttl time.Duration) (IssuedToken, error) {
	c, err := m.Default()
	if err != nil {
		return IssuedToken{}, err
	}

	return c.CapabilityToken(capability, clientID, ttl)
}

// ChannelUsers fetches users in a presence channel using the default connection.
func (m *Manager) ChannelUsers(ctx context.Context, name string) (*sdk.Users, error) {
	c, err := m.defaultClient()
	if err != nil {
		return nil, err
	}

	return c.ChannelUsers(ctx, name)
}

// TerminateUserConnections terminates all connections for a user using the default connection.
func (m *Manager) TerminateUserConnections(ctx context.Context, userID string) error {
	c, err := m.defaultClient()
	if err != nil {
		return err
	}

	return c.TerminateUserConnections(ctx, userID)
}

// ForceReconnectUser forces all connections for a user to reconnect using the default connection.
func (m *Manager) ForceReconnectUser(ctx context.Context, userID string) error {
	c, err := m.defaultClient()
	if err != nil {
		return err
	}

	return c.ForceReconnectUser(ctx, userID)
}

// TerminateChannelConnections terminates all connections subscribed to a channel using the default connection.
func (m *Manager) TerminateChannelConnections(ctx context.Context, channel string) (*sdk.TerminateChannelConnectionsResponse, error) {
	c, err := m.defaultClient()
	if err != nil {
		return nil, err
	}

	return c.TerminateChannelConnections(ctx, channel)
}
