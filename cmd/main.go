// Command gomqtt runs the broker. "gomqtt user create" adds a user on the host of the broker.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/mstgnz/gomqtt/v2/config"
)

const (
	defaultConfigPath = "config/default.json"
	stopTimeout       = 8 * time.Second // Docker kills a container 10 seconds after SIGTERM
	httpStopTimeout   = time.Second     // for each of the three HTTP servers, part of stopTimeout
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	context.AfterFunc(ctx, stop) // a second signal ends the process at once
	err := run(ctx, os.Args[1:], os.Stdin, os.Stdout)
	stop()
	if err != nil && !errors.Is(err, flag.ErrHelp) {
		fmt.Fprintln(os.Stderr, "gomqtt:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string, in io.Reader, out io.Writer) error {
	if len(args) > 0 && args[0] == "user" {
		return runUser(ctx, args[1:], in, out)
	}
	flags := flag.NewFlagSet("gomqtt", flag.ContinueOnError)
	path := flags.String("config", defaultConfigPath, "configuration file")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() > 0 {
		return fmt.Errorf("unknown command %q", flags.Arg(0))
	}
	cfg, err := loadConfig(flags, *path)
	if err != nil {
		return err
	}
	if err := cfg.Validate(); err != nil {
		return fmt.Errorf("configuration:\n%w", err)
	}
	closeLog, err := setupLogging(cfg.Logging)
	if err != nil {
		return err
	}
	defer closeLog()

	b, err := startBroker(ctx, cfg)
	if err != nil {
		return err
	}
	slog.Info("broker started")
	<-ctx.Done()
	slog.Info("broker stops")
	return b.stop()
}

// loadConfig accepts a missing file only when the user did not name one.
func loadConfig(flags *flag.FlagSet, path string) (*config.Config, error) {
	cfg, err := config.LoadConfig(path)
	if !errors.Is(err, fs.ErrNotExist) {
		return cfg, err
	}
	named := false
	flags.Visit(func(f *flag.Flag) { named = named || f.Name == "config" })
	if named {
		return nil, err
	}
	slog.Info("no configuration file, using defaults and environment", "path", path)
	return config.LoadConfig("")
}

func setupLogging(settings config.Logging) (closeLog func(), err error) {
	var level slog.Level
	if err := level.UnmarshalText([]byte(settings.Level)); err != nil {
		return nil, fmt.Errorf("logging.level: %w", err)
	}
	out := os.Stderr
	closeLog = func() {}
	if settings.File != "" {
		if out, err = os.OpenFile(settings.File, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600); err != nil {
			return nil, fmt.Errorf("logging.file: %w", err)
		}
		closeLog = func() { _ = out.Close() }
	}
	options := &slog.HandlerOptions{Level: level}
	switch settings.Format {
	case "json":
		slog.SetDefault(slog.New(slog.NewJSONHandler(out, options)))
	case "text":
		slog.SetDefault(slog.New(slog.NewTextHandler(out, options)))
	default:
		closeLog()
		return nil, fmt.Errorf("logging.format %q must be text or json", settings.Format)
	}
	return closeLog, nil
}
