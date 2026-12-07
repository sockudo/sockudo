package sockudo

import (
	"fmt"
	"sync"
	"time"

	"go.laravel.com"
)

// Package registers Sockudo into a Laravel Go application.
type Package struct {
	config    Config
	hasConfig bool

	mu      sync.Mutex
	manager *Manager
}

// Option configures the package.
type Option func(*Package)

// WithConfig sets an explicit configuration.
func WithConfig(cfg Config) Option {
	return func(p *Package) {
		p.config = cfg
		p.hasConfig = true
	}
}

// New creates a Sockudo package for laravel.Options.Packages.
// Without WithConfig, configuration is read from SOCKUDO_* environment variables.
func New(opts ...Option) *Package {
	p := &Package{}
	for _, opt := range opts {
		opt(p)
	}

	return p
}

// Register registers the Sockudo manager in the application service container.
func (p *Package) Register(app *laravel.Registrar) error {
	p.mu.Lock()
	if p.manager == nil {
		cfg := p.config
		if !p.hasConfig {
			cfg = configFromRegistrarEnv(app)
		}

		manager, err := NewManager(cfg)
		if err != nil {
			p.mu.Unlock()
			return fmt.Errorf("sockudo: %w", err)
		}

		p.manager = manager
	}
	manager := p.manager
	p.mu.Unlock()

	app.Services(manager)
	app.Commands(&CheckCommand{Manager: manager})

	return nil
}

func configFromRegistrarEnv(app *laravel.Registrar) Config {
	env := app.Env()

	name := env.String("SOCKUDO_CONNECTION", defaultConnectionName)
	scheme := env.String("SOCKUDO_SCHEME", defaultScheme)
	port := env.Int("SOCKUDO_PORT", 0)
	timeoutSeconds := env.Int("SOCKUDO_TIMEOUT", int(defaultTimeout/time.Second))
	host := env.String("SOCKUDO_HOST", defaultHost)

	conn := ConnectionConfig{
		Name:    name,
		AppID:   env.String("SOCKUDO_APP_ID", ""),
		Key:     env.String("SOCKUDO_APP_KEY", ""),
		Secret:  env.String("SOCKUDO_APP_SECRET", ""),
		Host:    host,
		Port:    port,
		Scheme:  scheme,
		Timeout: time.Duration(timeoutSeconds) * time.Second,
	}.withDefaults()

	return Config{
		Default:     name,
		Connections: []ConnectionConfig{conn},
	}
}
