package main

import (
	"bytes"
	"strings"
	"testing"
)

func execute(t *testing.T, args ...string) (string, error) {
	t.Helper()
	var out bytes.Buffer
	root := newRootCommand()
	root.SetOut(&out)
	root.SetErr(&out)
	root.SetArgs(append(args, "--config", "../../config/default.json"))
	err := root.Execute()
	return out.String(), err
}

func TestConfigShowHidesSecrets(t *testing.T) {
	const secret = "a value that must not be printed"
	t.Setenv("GOMQTT_AUTH_JWT_SECRET", secret)
	t.Setenv("GOMQTT_DATABASE_PASSWORD", secret)
	for _, format := range []string{"text", "json"} {
		out, err := execute(t, "config", "show", "--format", format)
		if err != nil || !strings.Contains(out, "1883") {
			t.Errorf("%s: %v: %s", format, err, out)
		}
		if strings.Contains(out, secret) || strings.Contains(out, secret[:4]) {
			t.Errorf("%s shows a secret", format)
		}
	}
	if _, err := execute(t, "config", "show", "--format", "xml"); err == nil {
		t.Error("no error for an unknown format")
	}
}

func TestPlannedCommandsFail(t *testing.T) {
	for _, args := range [][]string{{"client", "list"}, {"client", "disconnect", "x"}, {"topic", "publish", "a", "b"}, {"user", "create", "x"}, {"user", "list"}} {
		if _, err := execute(t, args...); err == nil {
			t.Errorf("%v reports success, but does nothing", args)
		}
	}
}
