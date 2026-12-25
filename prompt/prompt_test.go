package prompt

import (
	"context"
	"errors"
	"io"
	"strings"
	"testing"
	"time"
)

func TestPasswordFromPipe(t *testing.T) {
	for input, want := range map[string]string{"secret word\n": "secret word", "a\r\nb": "a", "last": "last", "": ""} {
		if got, err := Password(t.Context(), strings.NewReader(input), io.Discard, true); err != nil || got != want {
			t.Errorf("Password(%q) = %q, %v", input, got, err)
		}
	}
}

// Ctrl-C ends the context. The question went on until somebody pressed Enter.
func TestPasswordEndsWithTheContext(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	in, writer := io.Pipe()
	defer func() { _ = writer.Close() }()
	done := make(chan error, 1)
	go func() {
		_, err := Password(ctx, in, io.Discard, false)
		done <- err
	}()
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Errorf("err = %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("still waiting for a password")
	}
}
