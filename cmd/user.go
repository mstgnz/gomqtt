package main

import (
	"context"
	"crypto/rand"
	"errors"
	"flag"
	"fmt"
	"io"

	"github.com/mstgnz/gomqtt/v2/auth"
	"github.com/mstgnz/gomqtt/v2/prompt"
)

const userUsage = "usage: gomqtt user create [-config file] [-admin] NAME"

// runUser is how the first admin is created: whoever can run it has the database access already.
func runUser(ctx context.Context, args []string, in io.Reader, out io.Writer) error {
	if len(args) == 0 || args[0] != "create" {
		return errors.New(userUsage)
	}
	flags := flag.NewFlagSet("gomqtt user create", flag.ContinueOnError)
	path := flags.String("config", defaultConfigPath, "configuration file")
	isAdmin := flags.Bool("admin", false, "give the user all rights")
	if err := flags.Parse(args[1:]); err != nil {
		return err
	}
	if flags.NArg() != 1 {
		return errors.New(userUsage)
	}
	cfg, err := loadConfig(flags, *path)
	if err != nil {
		return err
	}
	if !cfg.Storage.Enabled {
		return errors.New("users need a database: enable storage first")
	}
	store, err := openStorage(ctx, cfg)
	if err != nil {
		return err
	}
	defer func() { _ = store.Close() }()
	// This command makes no tokens, so it works without the real secret.
	users, err := openAuth(ctx, cfg, store, rand.Text()+rand.Text())
	if err != nil {
		return err
	}
	password, err := prompt.Password(ctx, in, out, true)
	if err != nil {
		return err
	}
	user, err := users.CreateUser(ctx, auth.NewUser{Username: flags.Arg(0), Password: password, IsAdmin: *isAdmin})
	if err != nil {
		return err
	}
	_, err = fmt.Fprintf(out, "user %s created\n", user.Username)
	return err
}
