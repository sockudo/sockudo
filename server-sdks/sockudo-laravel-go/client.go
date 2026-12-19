package sockudo

import (
	"context"
	"fmt"
	"net/http"
	"time"

	sdk "github.com/sockudo/sockudo/server-sdks/sockudo-http-go/v2"
	"go.laravel.com/broadcast"
)

// Client is a concurrency-safe Sockudo client bound to one app connection.
// It builds on the official Sockudo Go SDK and adds context propagation.
type Client struct {
	config ConnectionConfig
	base   *http.Client
}

// NewClient creates a client for a single connection.
func NewClient(cfg ConnectionConfig) (*Client, error) {
	cfg = cfg.withDefaults()
	if err := cfg.Validate(); err != nil {
		return nil, err
	}

	return &Client{config: cfg, base: cfg.httpClient()}, nil
}

type roundTripperFunc func(*http.Request) (*http.Response, error)

func (f roundTripperFunc) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

func (c *Client) newSDKClient(ctx context.Context) (*sdk.Client, error) {
	if c == nil || c.base == nil {
		return nil, fmt.Errorf("sockudo: client is not initialized")
	}

	cfg := c.config.withDefaults()
	// Fresh client per call: no shared mutable counters, safe for concurrent use.
	hc := *c.base

	baseTransport := hc.Transport
	if baseTransport == nil {
		baseTransport = http.DefaultTransport
	}

	hc.Transport = roundTripperFunc(func(req *http.Request) (*http.Response, error) {
		return baseTransport.RoundTrip(req.WithContext(ctx))
	})

	return &sdk.Client{
		AppID:      cfg.AppID,
		Key:        cfg.Key,
		Secret:     cfg.Secret,
		Host:       cfg.address(),
		Secure:     cfg.Scheme == "https",
		HTTPClient: &hc,
	}, nil
}

// Config returns the connection configuration.
func (c *Client) Config() ConnectionConfig {
	return c.config
}

// SDK returns a fresh underlying Sockudo Go SDK client configured for this connection.
// The returned client does not inherit a caller context; prefer Client methods for HTTP calls.
func (c *Client) SDK() (*sdk.Client, error) {
	if c == nil || c.base == nil {
		return nil, fmt.Errorf("sockudo: client is not initialized")
	}

	cfg := c.config.withDefaults()

	return &sdk.Client{
		AppID:      cfg.AppID,
		Key:        cfg.Key,
		Secret:     cfg.Secret,
		Host:       cfg.address(),
		Secure:     cfg.Scheme == "https",
		HTTPClient: c.base,
	}, nil
}

// Broadcast returns a Laravel Go broadcast.Connection adapter backed by this client.
func (c *Client) Broadcast() *BroadcastConnection {
	return NewBroadcastConnection(c)
}

// Reverb returns a Laravel Go native Reverb/Pusher-compatible broadcast connection
// configured for this Sockudo app. This integrates with Laravel Go's broadcaster,
// including channel authorization (which requires *broadcast.Reverb).
func (c *Client) Reverb() *broadcast.Reverb {
	if c == nil {
		return nil
	}

	cfg := c.config.withDefaults()

	return &broadcast.Reverb{
		AppID:   cfg.AppID,
		Key:     cfg.Key,
		Secret:  cfg.Secret,
		URL:     fmt.Sprintf("%s://%s", cfg.Scheme, cfg.address()),
		Timeout: cfg.Timeout,
		Client:  c.base,
	}
}

// Trigger publishes an event to a channel.
func (c *Client) Trigger(ctx context.Context, channel string, event string, data any) error {
	_, err := c.TriggerWithParams(ctx, channel, event, data, sdk.TriggerParams{})
	if err != nil {
		return err
	}

	return nil
}

// TriggerWithParams publishes an event to a channel with params.
func (c *Client) TriggerWithParams(ctx context.Context, channel string, event string, data any, params sdk.TriggerParams) (*sdk.TriggerChannelsList, error) {
	client, err := c.newSDKClient(ctx)
	if err != nil {
		return nil, err
	}

	return client.TriggerWithParams(channel, event, data, params)
}

// TriggerMulti publishes an event to multiple channels.
func (c *Client) TriggerMulti(ctx context.Context, channels []string, event string, data any) error {
	client, err := c.newSDKClient(ctx)
	if err != nil {
		return err
	}

	_, err = client.TriggerMultiWithParams(channels, event, data, sdk.TriggerParams{})
	if err != nil {
		return err
	}

	return nil
}

// TriggerMultiWithParams publishes an event to multiple channels with params.
func (c *Client) TriggerMultiWithParams(ctx context.Context, channels []string, event string, data any, params sdk.TriggerParams) (*sdk.TriggerChannelsList, error) {
	client, err := c.newSDKClient(ctx)
	if err != nil {
		return nil, err
	}

	return client.TriggerMultiWithParams(channels, event, data, params)
}

// TriggerBatch publishes multiple events in one request.
func (c *Client) TriggerBatch(ctx context.Context, batch []sdk.Event) (*sdk.TriggerBatchChannelsList, error) {
	client, err := c.newSDKClient(ctx)
	if err != nil {
		return nil, err
	}

	return client.TriggerBatch(batch)
}

// SendToUser publishes an event to a specific user.
func (c *Client) SendToUser(ctx context.Context, userID string, event string, data any) error {
	client, err := c.newSDKClient(ctx)
	if err != nil {
		return err
	}

	return client.SendToUser(userID, event, data)
}

// AuthorizePrivateChannel signs a private channel authorization response.
func (c *Client) AuthorizePrivateChannel(params []byte) ([]byte, error) {
	client, err := c.SDK()
	if err != nil {
		return nil, err
	}

	return client.AuthorizePrivateChannel(params)
}

// AuthenticatePrivateChannel signs a private channel authorization response.
// It is an alias for AuthorizePrivateChannel.
func (c *Client) AuthenticatePrivateChannel(params []byte) ([]byte, error) {
	return c.AuthorizePrivateChannel(params)
}

// AuthorizePresenceChannel signs a presence channel authorization response.
func (c *Client) AuthorizePresenceChannel(params []byte, member sdk.MemberData) ([]byte, error) {
	client, err := c.SDK()
	if err != nil {
		return nil, err
	}

	return client.AuthorizePresenceChannel(params, member)
}

// AuthenticatePresenceChannel signs a presence channel authorization response.
// It is an alias for AuthorizePresenceChannel.
func (c *Client) AuthenticatePresenceChannel(params []byte, member sdk.MemberData) ([]byte, error) {
	return c.AuthorizePresenceChannel(params, member)
}

// AuthenticateUser signs a user authentication response.
func (c *Client) AuthenticateUser(params []byte, userData map[string]any) ([]byte, error) {
	client, err := c.SDK()
	if err != nil {
		return nil, err
	}

	return client.AuthenticateUser(params, userData)
}

// Webhook validates and parses an incoming webhook.
func (c *Client) Webhook(header http.Header, body []byte) (*sdk.Webhook, error) {
	client, err := c.SDK()
	if err != nil {
		return nil, err
	}

	return client.Webhook(header, body)
}

// Channels lists channels.
func (c *Client) Channels(ctx context.Context, params sdk.ChannelsParams) (*sdk.ChannelsList, error) {
	client, err := c.newSDKClient(ctx)
	if err != nil {
		return nil, err
	}

	return client.Channels(params)
}

// Channel fetches one channel.
func (c *Client) Channel(ctx context.Context, name string, params sdk.ChannelParams) (*sdk.Channel, error) {
	client, err := c.newSDKClient(ctx)
	if err != nil {
		return nil, err
	}

	return client.Channel(name, params)
}

// ChannelUsers fetches users in a presence channel.
func (c *Client) ChannelUsers(ctx context.Context, name string) (*sdk.Users, error) {
	client, err := c.newSDKClient(ctx)
	if err != nil {
		return nil, err
	}

	return client.GetChannelUsers(name)
}

// ChannelHistory fetches channel history.
func (c *Client) ChannelHistory(ctx context.Context, name string, params sdk.HistoryParams) (*sdk.HistoryPage, error) {
	client, err := c.newSDKClient(ctx)
	if err != nil {
		return nil, err
	}

	return client.ChannelHistory(name, params)
}

// TerminateUserConnections terminates all connections for a user.
func (c *Client) TerminateUserConnections(ctx context.Context, userID string) error {
	client, err := c.newSDKClient(ctx)
	if err != nil {
		return err
	}

	return client.TerminateUserConnections(userID)
}

// ForceReconnectUser forces all connections for a user to reconnect.
func (c *Client) ForceReconnectUser(ctx context.Context, userID string) error {
	client, err := c.newSDKClient(ctx)
	if err != nil {
		return err
	}

	return client.ForceReconnectUser(userID)
}

// TerminateChannelConnections terminates all connections subscribed to a channel.
func (c *Client) TerminateChannelConnections(ctx context.Context, channel string) (*sdk.TerminateChannelConnectionsResponse, error) {
	client, err := c.newSDKClient(ctx)
	if err != nil {
		return nil, err
	}

	return client.TerminateChannelConnections(channel)
}

// ConnectionCount returns the app's current connection count.
func (c *Client) ConnectionCount(ctx context.Context) (*sdk.ConnectionCountResponse, error) {
	client, err := c.newSDKClient(ctx)
	if err != nil {
		return nil, err
	}

	return client.ConnectionCount()
}

// CapabilityToken signs a Protocol V2 capability token using this connection's credentials.
func (c *Client) CapabilityToken(capability map[string][]string, clientID string, ttl time.Duration) (IssuedToken, error) {
	if ttl <= 0 {
		ttl = time.Hour
	}

	return NewCapabilityToken(c.config.Key, c.config.Secret).
		WithCapability(capability).
		WithClientID(clientID).
		WithTTL(ttl).
		Issue()
}

// SDKWithContext returns the signed SDK client with context propagation for
// channel LiveObjects operations and other HTTP features.
func (c *Client) SDKWithContext(ctx context.Context) (*sdk.Client, error) {
	return c.newSDKClient(ctx)
}
