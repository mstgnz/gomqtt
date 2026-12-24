// Command gomqtt-cli shows the configuration of the broker.
package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"

	"github.com/spf13/cobra"

	"github.com/mstgnz/gomqtt/config"
)

func main() {
	if err := newRootCommand().Execute(); err != nil {
		os.Exit(1)
	}
}

func newRootCommand() *cobra.Command {
	root := &cobra.Command{
		Use:          "gomqtt-cli",
		Short:        "Command line tool for the GoMQTT broker",
		SilenceUsage: true,
	}
	path := root.PersistentFlags().StringP("config", "c", "config/default.json", "configuration file")

	show := &cobra.Command{
		Use:   "show",
		Short: "Show the configuration without its secrets",
		Args:  cobra.NoArgs,
	}
	format := show.Flags().StringP("format", "f", "text", "output format, text or json")
	show.RunE = func(cmd *cobra.Command, _ []string) error {
		cfg, err := config.LoadConfig(*path)
		if err != nil {
			return err
		}
		return showConfig(cmd.OutOrStdout(), cfg, *format)
	}
	configCommand := &cobra.Command{Use: "config", Short: "Work with the configuration"}
	configCommand.AddCommand(show)

	client := &cobra.Command{Use: "client", Short: "Manage MQTT clients"}
	client.AddCommand(
		planned("list", "List connected clients", "use GET /api/clients"),
		planned("disconnect [clientID]", "Disconnect a client", "delete the user with DELETE /api/users/{username} to end its connections"),
	)
	topic := &cobra.Command{Use: "topic", Short: "Work with topics"}
	topic.AddCommand(planned("publish [topic] [message]", "Publish a message", "use POST /api/publish"))
	user := &cobra.Command{Use: "user", Short: "Manage users"}
	user.AddCommand(
		planned("create [username]", "Create a user", "run gomqtt user create on the host of the broker, or use POST /api/users"),
		planned("list", "List users", "use GET /api/users"),
	)
	root.AddCommand(configCommand, client, topic, user)
	return root
}

// planned is a command that does not work yet. It fails, so that no script takes it for done.
func planned(use, short, instead string) *cobra.Command {
	return &cobra.Command{
		Use:                use,
		Short:              short + " (planned)",
		DisableFlagParsing: true,
		RunE: func(*cobra.Command, []string) error {
			return errors.New("this command does not work yet: " + instead)
		},
	}
}

func showConfig(out io.Writer, cfg *config.Config, format string) error {
	switch format {
	case "json":
		encoder := json.NewEncoder(out)
		encoder.SetIndent("", "  ")
		return encoder.Encode(cfg.Redacted())
	case "text":
		secret := "missing"
		if cfg.Auth.JWTSecret != "" {
			secret = "set"
		}
		_, err := fmt.Fprintf(out, "MQTT:       %s\nWebSocket:  %t\nTLS:        %t\nAnonymous:  %t\nAPI:        %t, %s\nAdmin:      %t, %s\nStorage:    %t, %s\nJWT secret: %s\nRBAC:       %t\nOAuth2:     %t\nCluster:    %t\n",
			config.Addr(cfg.MQTT.Host, cfg.MQTT.Port), cfg.MQTT.WebSocket.Enabled, cfg.MQTT.TLS.Enabled, cfg.MQTT.AllowAnonymous,
			cfg.API.Enabled, cfg.API.Addr(), cfg.Admin.Enabled, cfg.Admin.Addr(), cfg.Storage.Enabled, cfg.Storage.Type,
			secret, cfg.Auth.RBAC.Enabled, cfg.Auth.OAuth2.Enabled, cfg.Cluster.Enabled)
		return err
	default:
		return fmt.Errorf("format %q must be text or json", format)
	}
}
