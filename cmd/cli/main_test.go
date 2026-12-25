package main

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/mstgnz/gomqtt/v2/api"
	"github.com/mstgnz/gomqtt/v2/auth"
	"github.com/mstgnz/gomqtt/v2/mqtt"
)

func execute(t *testing.T, input string, args ...string) (stdout, stderr string, err error) {
	t.Helper()
	var out, errOut bytes.Buffer
	root := newRootCommand()
	root.SetIn(strings.NewReader(input))
	root.SetOut(&out)
	root.SetErr(&errOut)
	root.SetArgs(args)
	err = root.ExecuteContext(t.Context())
	return out.String(), errOut.String(), err
}

func TestConfigShowHidesSecrets(t *testing.T) {
	const secret = "a value that must not be printed"
	t.Setenv("GOMQTT_AUTH_JWT_SECRET", secret)
	t.Setenv("GOMQTT_DATABASE_PASSWORD", secret)
	show := func(format string) (string, error) {
		out, _, err := execute(t, "", "config", "show", "--format", format, "--config", "../../config/default.json")
		return out, err
	}
	for _, format := range []string{"text", "json"} {
		out, err := show(format)
		if err != nil || !strings.Contains(out, "1883") {
			t.Errorf("%s: %v: %s", format, err, out)
		}
		if strings.Contains(out, secret) || strings.Contains(out, secret[:4]) {
			t.Errorf("%s shows a secret", format)
		}
	}
	if _, err := show("xml"); err == nil {
		t.Error("no error for an unknown format")
	}
}

type fakeBroker struct {
	published    []mqtt.Message
	disconnected string
}

func (f *fakeBroker) PublishMessage(publisher, topic string, payload []byte, qos byte, retain bool) error {
	f.published = append(f.published, mqtt.Message{ClientID: publisher, Topic: topic, Payload: payload, QoS: qos, Retain: retain})
	return nil
}

func (f *fakeBroker) ListClients() []mqtt.ConnectedClient {
	return []mqtt.ConnectedClient{{ID: "dev/1", Username: "ann", ConnectedAt: time.Now()}, {ID: "evil\x1b[2J"}}
}

func (f *fakeBroker) DisconnectClient(id string) bool {
	f.disconnected = id
	return id == "dev/1"
}

// The commands run against the real API, with the user "root".
func TestCommandsWithTheAPI(t *testing.T) {
	const password = "correct horse"
	users, err := auth.New(strings.Repeat("s", 32), nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := users.CreateUser(t.Context(), auth.NewUser{Username: "root", Password: password, IsAdmin: true}); err != nil {
		t.Fatal(err)
	}
	broker := &fakeBroker{}
	server := httptest.NewServer(api.New(api.Config{Auth: users, Broker: broker, TokenLifetime: time.Hour}))
	defer server.Close()
	t.Setenv("GOMQTT_URL", server.URL+"/")
	t.Setenv("GOMQTT_TOKEN", "")
	run := func(input string, args ...string) string {
		t.Helper()
		out, _, err := execute(t, input, args...)
		if err != nil {
			t.Fatalf("%v: %v", args, err)
		}
		return out
	}
	refused := func(want, input string, args ...string) {
		t.Helper()
		if _, _, err := execute(t, input, args...); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%v: error = %v, want %q", args, err, want)
		}
	}

	refused("gomqtt-cli login", "", "client", "list")
	refused("invalid", "wrong\n", "login", "root")
	token := run(password+"\n", "login", "root")
	if strings.Count(token, "\n") != 1 || strings.Count(token, ".") != 2 {
		t.Fatal("login prints more than the token")
	}
	t.Setenv("GOMQTT_TOKEN", strings.TrimSpace(token))

	if out := run("", "client", "list"); !strings.Contains(out, "dev/1") || !strings.Contains(out, "ann") || strings.Contains(out, "\x1b") {
		t.Errorf("client list = %q", out)
	}
	run("", "client", "disconnect", "dev/1")
	if broker.disconnected != "dev/1" {
		t.Errorf("disconnected %q", broker.disconnected)
	}
	refused("not connected", "", "client", "disconnect", "other")

	run("", "topic", "publish", "a/b", `say "hi"`, "--qos", "1", "--retain")
	if len(broker.published) != 1 || string(broker.published[0].Payload) != `say "hi"` || broker.published[0].QoS != 1 || !broker.published[0].Retain {
		t.Errorf("published %+v", broker.published)
	}
	refused("qos", "", "topic", "publish", "a", "b", "--qos", "3")
	refused("UTF-8", "", "topic", "publish", "a", "\xff")

	run(password+"\n", "user", "create", "ann")
	run(password+"\n", "user", "create", "boss", "--admin")
	refused("exists", password+"\n", "user", "create", "ann")
	if out := run("", "user", "list"); !strings.Contains(out, "ann   false") || !strings.Contains(out, "boss  true") {
		t.Errorf("user list = %q", out)
	}
}

func TestAddress(t *testing.T) {
	for _, address := range []string{"localhost:8080", "ftp://x", "http://", "http://user:pw@x", "http://x?a=b", "::"} {
		if _, err := newAPIClient(address, &bytes.Buffer{}); err == nil {
			t.Errorf("%q was accepted", address)
		}
	}
	for address, warn := range map[string]bool{
		"http://localhost:8080": false, "http://127.0.0.1": false, "http://[::1]:80": false,
		"https://broker.example.com": false, "http://broker.example.com": true, "http://localhost.example.com": true,
	} {
		var warnings bytes.Buffer
		if _, err := newAPIClient(address, &warnings); err != nil || (warnings.Len() > 0) != warn {
			t.Errorf("%s: error %v, warning %q", address, err, warnings.String())
		}
	}
}

func TestRedirectDoesNotGetTheToken(t *testing.T) {
	called := false
	other := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { called = true }))
	defer other.Close()
	server := httptest.NewServer(http.RedirectHandler(other.URL, http.StatusTemporaryRedirect))
	defer server.Close()
	t.Setenv("GOMQTT_TOKEN", "a token")
	if _, _, err := execute(t, "", "client", "list", "--url", server.URL); err == nil || called {
		t.Errorf("error %v, the other server was called: %t", err, called)
	}
}
