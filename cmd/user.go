package main

import (
	"bufio"
	"context"
	"crypto/rand"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"

	"golang.org/x/term"

	"github.com/mstgnz/gomqtt/auth"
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
	password, err := readPassword(in, out)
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

// readPassword asks twice on a terminal and reads one line from a pipe. The password is never an
// argument, because other users of the host can see those.
func readPassword(in io.Reader, out io.Writer) (string, error) {
	file, ok := in.(*os.File)
	if !ok || !term.IsTerminal(int(file.Fd())) {
		line, err := bufio.NewReader(in).ReadString('\n')
		if err != nil && !errors.Is(err, io.EOF) {
			return "", fmt.Errorf("read password: %w", err)
		}
		return strings.TrimRight(line, "\r\n"), nil
	}
	ask := func(prompt string) (string, error) {
		_, _ = fmt.Fprint(out, prompt)
		password, err := term.ReadPassword(int(file.Fd()))
		_, _ = fmt.Fprintln(out)
		if err != nil {
			return "", fmt.Errorf("read password: %w", err)
		}
		return string(password), nil
	}
	first, err := ask("Password: ")
	if err != nil {
		return "", err
	}
	second, err := ask("Repeat password: ")
	if err != nil {
		return "", err
	}
	if first != second {
		return "", errors.New("the passwords are not the same")
	}
	return first, nil
}
