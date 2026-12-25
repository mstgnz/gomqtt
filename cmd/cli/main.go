// Command gomqtt-cli works with a running broker through its REST API and shows configurations.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/spf13/cobra"

	"github.com/mstgnz/gomqtt/v2/auth"
	"github.com/mstgnz/gomqtt/v2/config"
	"github.com/mstgnz/gomqtt/v2/mqtt"
	"github.com/mstgnz/gomqtt/v2/prompt"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	err := newRootCommand().ExecuteContext(ctx)
	stop()
	if err != nil {
		os.Exit(1)
	}
}

func newRootCommand() *cobra.Command {
	root := &cobra.Command{
		Use:          "gomqtt-cli",
		Short:        "Command line tool for the GoMQTT broker",
		SilenceUsage: true,
	}
	address := root.PersistentFlags().String("url", "", "address of the REST API (default GOMQTT_URL, then "+defaultURL+")")

	// withAPI gives the command a client for the API.
	withAPI := func(command *cobra.Command, run func(cmd *cobra.Command, api *apiClient, args []string) error) *cobra.Command {
		command.RunE = func(cmd *cobra.Command, args []string) error {
			api, err := newAPIClient(*address, cmd.ErrOrStderr())
			if err != nil {
				return err
			}
			return run(cmd, api, args)
		}
		return command
	}

	login := withAPI(&cobra.Command{
		Use:   "login NAME",
		Short: "Ask for the password and print a token",
		Long:  "Ask for the password and print a token. The other commands read it from GOMQTT_TOKEN:\n\n  export GOMQTT_TOKEN=$(gomqtt-cli login NAME)",
		Args:  cobra.ExactArgs(1),
	}, runLogin)

	client := &cobra.Command{Use: "client", Short: "Manage MQTT clients"}
	client.AddCommand(
		withAPI(&cobra.Command{Use: "list", Short: "List the connected clients", Args: cobra.NoArgs}, listClients),
		withAPI(&cobra.Command{
			Use:   "disconnect ID",
			Short: "Close the connection of a client",
			Long:  "Close the connection of a client. It may connect again: delete its user to keep it out.",
			Args:  cobra.ExactArgs(1),
		}, disconnectClient),
	)

	publish := &cobra.Command{Use: "publish TOPIC MESSAGE", Short: "Publish a text message", Args: cobra.ExactArgs(2)}
	qos := publish.Flags().Int("qos", 0, "QoS level, 0 to 2")
	retain := publish.Flags().Bool("retain", false, "keep the message for later subscribers")
	withAPI(publish, func(cmd *cobra.Command, api *apiClient, args []string) error {
		if !utf8.ValidString(args[1]) {
			return errors.New("the message must be UTF-8 text")
		}
		body := map[string]any{"topic": args[0], "payload": args[1], "qos": *qos, "retained": *retain}
		if err := api.call(cmd.Context(), http.MethodPost, "/api/publish", body, nil); err != nil {
			return err
		}
		return say(cmd, "message published")
	})
	topic := &cobra.Command{Use: "topic", Short: "Work with topics"}
	topic.AddCommand(publish)

	create := &cobra.Command{Use: "create NAME", Short: "Create a user, ask for the password", Args: cobra.ExactArgs(1)}
	isAdmin := create.Flags().Bool("admin", false, "give the user all rights")
	withAPI(create, func(cmd *cobra.Command, api *apiClient, args []string) error {
		password, err := prompt.Password(cmd.Context(), cmd.InOrStdin(), cmd.ErrOrStderr(), true)
		if err != nil {
			return err
		}
		body := map[string]any{"username": args[0], "password": password, "is_admin": *isAdmin}
		if err := api.call(cmd.Context(), http.MethodPost, "/api/users", body, nil); err != nil {
			return err
		}
		return say(cmd, "user "+printable(args[0])+" created")
	})
	user := &cobra.Command{Use: "user", Short: "Manage users"}
	user.AddCommand(create, withAPI(&cobra.Command{Use: "list", Short: "List the users", Args: cobra.NoArgs}, listUsers))

	root.AddCommand(newConfigCommand(), login, client, topic, user)
	return root
}

func newConfigCommand() *cobra.Command {
	show := &cobra.Command{Use: "show", Short: "Show the configuration without its secrets", Args: cobra.NoArgs}
	path := show.Flags().StringP("config", "c", "config/default.json", "configuration file")
	format := show.Flags().StringP("format", "f", "text", "output format, text or json")
	show.RunE = func(cmd *cobra.Command, _ []string) error {
		cfg, err := config.LoadConfig(*path)
		if err != nil {
			return err
		}
		return showConfig(cmd.OutOrStdout(), cfg, *format)
	}
	command := &cobra.Command{Use: "config", Short: "Work with the configuration"}
	command.AddCommand(show)
	return command
}

func runLogin(cmd *cobra.Command, api *apiClient, args []string) error {
	password, err := prompt.Password(cmd.Context(), cmd.InOrStdin(), cmd.ErrOrStderr(), false)
	if err != nil {
		return err
	}
	api.token = "" // an old token is of no use here
	var answer struct {
		Token string `json:"token"`
	}
	if err := api.call(cmd.Context(), http.MethodPost, "/api/login", map[string]string{"username": args[0], "password": password}, &answer); err != nil {
		return err
	}
	if answer.Token == "" {
		return errors.New("the answer has no token")
	}
	return say(cmd, printable(answer.Token))
}

func listClients(cmd *cobra.Command, api *apiClient, _ []string) error {
	var clients []mqtt.ConnectedClient
	if err := api.call(cmd.Context(), http.MethodGet, "/api/clients", nil, &clients); err != nil {
		return err
	}
	rows := make([][]string, 0, len(clients))
	for _, c := range clients {
		rows = append(rows, []string{c.ID, c.Username, c.ConnectedAt.Format(time.RFC3339), strconv.Itoa(c.Subscriptions)})
	}
	return table(cmd.OutOrStdout(), []string{"ID", "USER", "CONNECTED", "SUBSCRIPTIONS"}, rows)
}

func disconnectClient(cmd *cobra.Command, api *apiClient, args []string) error {
	if err := api.call(cmd.Context(), http.MethodDelete, "/api/clients/"+url.PathEscape(args[0]), nil, nil); err != nil {
		return err
	}
	return say(cmd, "client "+printable(args[0])+" disconnected")
}

func listUsers(cmd *cobra.Command, api *apiClient, _ []string) error {
	var users []auth.User
	if err := api.call(cmd.Context(), http.MethodGet, "/api/users", nil, &users); err != nil {
		return err
	}
	rows := make([][]string, 0, len(users))
	for _, u := range users {
		rows = append(rows, []string{u.Username, strconv.FormatBool(u.IsAdmin), strings.Join(u.Roles, ",")})
	}
	return table(cmd.OutOrStdout(), []string{"NAME", "ADMIN", "ROLES"}, rows)
}

func say(cmd *cobra.Command, line string) error {
	_, err := fmt.Fprintln(cmd.OutOrStdout(), line)
	return err
}

func table(out io.Writer, header []string, rows [][]string) error {
	w := tabwriter.NewWriter(out, 0, 0, 2, ' ', 0)
	_, _ = fmt.Fprintln(w, strings.Join(header, "\t")) // Flush returns the error
	for _, row := range rows {
		for i := range row {
			row[i] = printable(row[i])
		}
		_, _ = fmt.Fprintln(w, strings.Join(row, "\t"))
	}
	return w.Flush()
}

// printable quotes text with control characters: a client chooses its own ID, and an escape
// sequence in it could change what the terminal shows.
func printable(s string) string {
	if strings.ContainsFunc(s, func(r rune) bool { return !unicode.IsPrint(r) }) {
		return strconv.Quote(s)
	}
	return s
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
