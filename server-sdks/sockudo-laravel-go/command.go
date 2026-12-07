package sockudo

import (
	"context"
	"flag"
	"fmt"
	"strings"

	sdk "github.com/sockudo/sockudo/server-sdks/sockudo-http-go/v2"
	"go.laravel.com/console"
)

// CheckCommand validates Sockudo configuration and optionally checks API connectivity.
type CheckCommand struct {
	Manager *Manager

	configOnly bool
	connection string
}

// Name returns the command name.
func (*CheckCommand) Name() string { return "sockudo:check" }

// Description returns the command description.
func (*CheckCommand) Description() string {
	return "Validate Sockudo configuration and API connection"
}

// Flags declares CLI flags.
func (c *CheckCommand) Flags(flags *flag.FlagSet) {
	flags.BoolVar(&c.configOnly, "config-only", false, "Validate configuration without contacting Sockudo")
	flags.StringVar(&c.connection, "connection", "", "Named Sockudo connection to check")
}

// Run executes the command.
func (c *CheckCommand) Run(ctx context.Context, out *console.Console) error {
	if c.Manager == nil {
		return fmt.Errorf("sockudo: manager is not configured")
	}

	name := c.connection
	if strings.TrimSpace(name) == "" {
		name = c.Manager.defaultName
	}

	client, err := c.Manager.Connection(name)
	if err != nil {
		return err
	}

	if err := client.Config().Validate(); err != nil {
		return fmt.Errorf("sockudo: invalid configuration: %w", err)
	}

	if c.configOnly {
		out.Success("Sockudo configuration is valid.")
		return nil
	}

	if _, err := client.Channels(ctx, sdk.ChannelsParams{}); err != nil {
		return fmt.Errorf("sockudo: API check failed: %w", err)
	}

	out.Success("Sockudo API connection is healthy.")

	return nil
}
