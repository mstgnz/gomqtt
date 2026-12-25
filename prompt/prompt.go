// Package prompt reads passwords for the command line tools.
package prompt

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"

	"golang.org/x/term"
)

// Password asks on a terminal, twice when repeat is set, and reads one line from a pipe. A password
// is never an argument, because other users of the host can see those. The end of ctx ends the
// question; the program must exit then, because the read of in goes on in the background.
func Password(ctx context.Context, in io.Reader, out io.Writer, repeat bool) (string, error) {
	file, ok := in.(*os.File)
	if !ok || !term.IsTerminal(int(file.Fd())) {
		line, err := wait(ctx, func() (string, error) { return bufio.NewReader(in).ReadString('\n') })
		if err != nil && !errors.Is(err, io.EOF) {
			return "", fmt.Errorf("read password: %w", err)
		}
		return strings.TrimRight(line, "\r\n"), nil
	}
	fd := int(file.Fd())
	state, err := term.GetState(fd)
	if err != nil {
		return "", fmt.Errorf("read password: %w", err)
	}
	ask := func(text string) (string, error) {
		_, _ = fmt.Fprint(out, text)
		password, err := wait(ctx, func() ([]byte, error) { return term.ReadPassword(fd) })
		_, _ = fmt.Fprintln(out)
		if err != nil {
			// ReadPassword switches the echo on again only when it returns.
			return "", errors.Join(fmt.Errorf("read password: %w", err), term.Restore(fd, state))
		}
		return string(password), nil
	}
	first, err := ask("Password: ")
	if err != nil || !repeat {
		return first, err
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

// wait returns the result of read, or the error of ctx when that ends first.
func wait[T any](ctx context.Context, read func() (T, error)) (T, error) {
	type result struct {
		value T
		err   error
	}
	var none T
	if err := ctx.Err(); err != nil {
		return none, err
	}
	done := make(chan result, 1) // a late read must not block
	go func() {
		value, err := read()
		done <- result{value, err}
	}()
	select {
	case <-ctx.Done():
		return none, ctx.Err()
	case r := <-done:
		return r.value, r.err
	}
}
