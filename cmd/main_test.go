package main

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/jackc/pgx/v5"

	"github.com/mstgnz/gomqtt/v2/auth"
	"github.com/mstgnz/gomqtt/v2/config"
	"github.com/mstgnz/gomqtt/v2/httpserver"
	"github.com/mstgnz/gomqtt/v2/mqtt"
)

const waitTimeout = 10 * time.Second

var httpClient = &http.Client{
	Timeout:       waitTimeout,
	CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
}

type object = map[string]any

// setup writes a configuration file with free ports on 127.0.0.1 and returns its path.
func setup(t *testing.T, change func(cfg object)) (path string, ports map[string]int) {
	t.Helper()
	ports = make(map[string]int)
	for _, name := range []string{"mqtt", "ws", "api", "admin", "metrics"} {
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = listener.Close() }()
		ports[name] = listener.Addr().(*net.TCPAddr).Port
	}
	const host = "127.0.0.1"
	cfg := object{
		"mqtt": object{"host": host, "port": ports["mqtt"], "rate_limiting": object{"enabled": false},
			"websocket": object{"enabled": true, "host": host, "port": ports["ws"]}},
		"api":     object{"enabled": true, "host": host, "port": ports["api"]},
		"admin":   object{"enabled": true, "host": host, "port": ports["admin"]},
		"metrics": object{"enabled": true, "host": host, "port": ports["metrics"]},
		"auth":    object{"rbac": object{"enabled": true, "default_role": "user", "predefined_roles_file": "../config/roles.json"}},
		"storage": object{"enabled": false},
	}
	change(cfg)
	encoded, err := json.Marshal(cfg)
	if err != nil {
		t.Fatal(err)
	}
	path = filepath.Join(t.TempDir(), "config.json")
	if err := os.WriteFile(path, encoded, 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("GOMQTT_AUTH_JWT_SECRET", rand.Text()+rand.Text())
	return path, ports
}

// begin runs the broker like main does. The returned function sends the stop signal and waits.
func begin(t *testing.T, path string, port int) (stop func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- run(ctx, []string{"-config", path}, nil, io.Discard) }()
	for deadline := time.Now().Add(waitTimeout); ; time.Sleep(10 * time.Millisecond) {
		conn, err := net.Dial("tcp", address(port))
		if err == nil {
			_ = conn.Close()
			break
		}
		select {
		case err := <-done:
			t.Fatalf("the broker ended: %v", err)
		default:
		}
		if time.Now().After(deadline) {
			t.Fatal("the broker does not start")
		}
	}
	stopped := false
	stop = func() {
		t.Helper()
		if stopped {
			return
		}
		stopped = true
		start := time.Now()
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("stop: %v", err)
			}
		case <-time.After(waitTimeout):
			t.Fatal("the broker does not stop")
		}
		if took := time.Since(start); took > 3*time.Second {
			t.Errorf("stop took %s", took)
		}
	}
	t.Cleanup(stop)
	return stop
}

func address(port int) string { return net.JoinHostPort("127.0.0.1", strconv.Itoa(port)) }

type mqttClient struct {
	t *testing.T
	net.Conn
}

func dial(t *testing.T, port int, id, username, password string, want byte) *mqttClient {
	t.Helper()
	conn, err := net.Dial("tcp", address(port))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	c := &mqttClient{t, conn}
	c.send(mqtt.NewConnectPacket(id, username, []byte(password), true))
	if got := c.expect(mqtt.CONNACK).ReturnCode; got != want {
		t.Fatalf("CONNACK for %q = %d, want %d", username, got, want)
	}
	return c
}

func (c *mqttClient) send(p *mqtt.Packet) {
	c.t.Helper()
	encoded, err := p.Encode()
	if err == nil {
		_, err = c.Write(encoded)
	}
	if err != nil {
		c.t.Fatal(err)
	}
}

func (c *mqttClient) expect(packetType byte) *mqtt.Packet {
	c.t.Helper()
	_ = c.SetReadDeadline(time.Now().Add(waitTimeout))
	p, err := mqtt.ReadPacket(c)
	if err != nil || p.PacketType != packetType {
		c.t.Fatalf("want packet type %d, got %+v, error %v", packetType, p, err)
	}
	return p
}

func (c *mqttClient) subscribe(filter string) byte {
	c.t.Helper()
	c.send(mqtt.NewSubscribePacket([]string{filter}, []byte{1}, 1))
	return c.expect(mqtt.SUBACK).QoSs[0]
}

func call(t *testing.T, method string, port int, path, token, body string, want int) []byte {
	t.Helper()
	request, err := http.NewRequestWithContext(t.Context(), method, "http://"+address(port)+path, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	if token != "" {
		request.Header.Set("Authorization", "Bearer "+token)
	}
	response, err := httpClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = response.Body.Close() }()
	answer, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatal(err)
	}
	if response.StatusCode != want {
		t.Fatalf("%s %s = %d, want %d: %s", method, path, response.StatusCode, want, answer)
	}
	return answer
}

// newDatabase creates an empty database next to the one of GOMQTT_TEST_POSTGRES.
func newDatabase(t *testing.T) object {
	t.Helper()
	dsn := os.Getenv("GOMQTT_TEST_POSTGRES")
	if dsn == "" {
		t.Skip("GOMQTT_TEST_POSTGRES is not set")
	}
	conn, err := pgx.Connect(t.Context(), dsn)
	if err != nil {
		t.Fatal(err)
	}
	name := "gomqtt_test_" + strings.ToLower(rand.Text())
	if _, err := conn.Exec(t.Context(), "CREATE DATABASE "+name); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
		defer cancel()
		if _, err := conn.Exec(ctx, "DROP DATABASE "+name+" WITH (FORCE)"); err != nil {
			t.Error(err)
		}
		_ = conn.Close(ctx)
	})
	settings := conn.Config()
	t.Setenv("GOMQTT_DATABASE_PASSWORD", settings.Password)
	return object{"host": settings.Host, "port": settings.Port, "user": settings.User, "db_name": name, "ssl_mode": "disable"}
}

// newMySQLDatabase does the same with GOMQTT_TEST_MYSQL, whose user must be allowed to do it.
func newMySQLDatabase(t *testing.T) object {
	t.Helper()
	dsn := os.Getenv("GOMQTT_TEST_MYSQL")
	if dsn == "" {
		t.Skip("GOMQTT_TEST_MYSQL is not set")
	}
	settings, err := mysql.ParseDSN(dsn)
	if err != nil {
		t.Fatal("GOMQTT_TEST_MYSQL is invalid")
	}
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatal("GOMQTT_TEST_MYSQL is invalid")
	}
	name := "gomqtt_test_" + strings.ToLower(rand.Text())
	if _, err := db.ExecContext(t.Context(), "CREATE DATABASE "+name); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
		defer cancel()
		if _, err := db.ExecContext(ctx, "DROP DATABASE "+name); err != nil {
			t.Error(err)
		}
		_ = db.Close()
	})
	host, port, err := net.SplitHostPort(settings.Addr)
	if err != nil {
		t.Fatal(err)
	}
	number, err := strconv.Atoi(port)
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("GOMQTT_DATABASE_PASSWORD", settings.Passwd)
	return object{"host": host, "port": number, "user": settings.User, "db_name": name}
}

// A client without a clean session gets what it missed, also when the broker was restarted.
func TestSessionsSurviveARestart(t *testing.T) {
	for kind, database := range map[string]func(*testing.T) object{config.Postgres: newDatabase, config.MySQL: newMySQLDatabase} {
		t.Run(kind, func(t *testing.T) {
			path, ports := setup(t, func(cfg object) {
				cfg["database"] = database(t)
				cfg["storage"] = object{"enabled": true, "type": kind}
			})
			password := rand.Text()
			if err := run(t.Context(), []string{"user", "create", "-config", path, "-admin", "root"}, strings.NewReader(password+"\n"), io.Discard); err != nil {
				t.Fatal(err)
			}
			device := func(username string, wantPresent byte) *mqttClient {
				t.Helper()
				conn, err := net.Dial("tcp", address(ports["mqtt"]))
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = conn.Close() })
				c := &mqttClient{t, conn}
				c.send(mqtt.NewConnectPacket(username+"-device", username, []byte(password), false))
				if ack := c.expect(mqtt.CONNACK); ack.ReturnCode != mqtt.ConnAccepted || ack.ConnectFlags != wantPresent {
					t.Fatalf("CONNACK code %d, session present %d, want %d", ack.ReturnCode, ack.ConnectFlags, wantPresent)
				}
				return c
			}
			connected := func() string {
				t.Helper()
				for line := range strings.Lines(string(call(t, "GET", ports["metrics"], "/metrics", "", "", http.StatusOK))) {
					if count, ok := strings.CutPrefix(line, "gomqtt_connected_clients "); ok {
						return count
					}
				}
				t.Fatal("no metric for the connected clients")
				return ""
			}
			leave := func(c *mqttClient) {
				t.Helper()
				before := connected()
				c.send(mqtt.NewDisconnectPacket())
				_ = c.SetReadDeadline(time.Now().Add(waitTimeout))
				if _, err := io.Copy(io.Discard, c); err != nil && errors.Is(err, os.ErrDeadlineExceeded) {
					t.Fatal("the broker does not close the connection")
				}
				// The session loses its client after that. A message in between counts as sent.
				for deadline := time.Now().Add(waitTimeout); connected() == before; time.Sleep(5 * time.Millisecond) {
					if time.Now().After(deadline) {
						t.Fatal("the broker does not forget the connection")
					}
				}
			}

			stop := begin(t, path, ports["metrics"])
			c := device("root", 0)
			c.subscribe("alarm/#")
			sender := dial(t, ports["mqtt"], "sender", "root", password, mqtt.ConnAccepted)
			sender.send(mqtt.NewPublishPacket("alarm/1", []byte("sent"), 1, 1, false, false))
			sender.expect(mqtt.PUBACK)
			sender.send(mqtt.NewPublishPacket("status", []byte("on"), 1, 3, false, true))
			sender.expect(mqtt.PUBACK)
			sent := c.expect(mqtt.PUBLISH) // not acknowledged
			leave(c)
			sender.send(mqtt.NewPublishPacket("alarm/2", []byte("missed"), 1, 2, false, false))
			sender.expect(mqtt.PUBACK)
			stop()

			stop = begin(t, path, ports["metrics"])
			c = device("root", 1)
			if p := c.expect(mqtt.PUBLISH); !p.Dup || p.MessageID != sent.MessageID || string(p.Payload) != "sent" {
				t.Errorf("unacknowledged message after the restart: %+v", p)
			}
			missed := c.expect(mqtt.PUBLISH)
			if missed.Dup || string(missed.Payload) != "missed" {
				t.Errorf("missed message after the restart: %+v", missed)
			}
			c.send(mqtt.NewPubAckPacket(sent.MessageID))
			c.send(mqtt.NewPubAckPacket(missed.MessageID))
			leave(c)

			// The session of a deleted user does not wait for a new user with the same name.
			var login struct{ Token string }
			if err := json.Unmarshal(call(t, "POST", ports["api"], "/api/login", "", `{"username":"root","password":"`+password+`"}`, http.StatusOK), &login); err != nil {
				t.Fatal(err)
			}
			ann := `{"username":"ann","password":"` + password + `"}`
			call(t, "POST", ports["api"], "/api/users", login.Token, ann, http.StatusCreated)
			leave(device("ann", 0))
			leave(device("ann", 1))
			call(t, "DELETE", ports["api"], "/api/users/ann", login.Token, "", http.StatusNoContent)
			call(t, "POST", ports["api"], "/api/users", login.Token, ann, http.StatusCreated)
			leave(device("ann", 0))

			// A retained message from before the restart is kept like any other one.
			c = device("root", 1)
			c.subscribe("status")
			retained := c.expect(mqtt.PUBLISH) // not acknowledged
			leave(c)
			stop()

			begin(t, path, ports["metrics"])
			c = device("root", 1)
			if p := c.expect(mqtt.PUBLISH); !p.Dup || !p.Retain || p.MessageID != retained.MessageID || p.TopicName != "status" {
				t.Errorf("retained message after the restart: %+v", p)
			}
			c.send(mqtt.NewPubAckPacket(retained.MessageID))
			c.send(mqtt.NewPingReqPacket())
			c.expect(mqtt.PINGRESP) // nothing is sent a second time
		})
	}
}

func TestBrokerWithEverything(t *testing.T) {
	webhooks := make(chan string, 10)
	receiver := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		webhooks <- string(body)
	}))
	defer receiver.Close()
	path, ports := setup(t, func(cfg object) {
		cfg["database"] = newDatabase(t)
		cfg["storage"] = object{"enabled": true, "batch_size": 1}
		cfg["plugins"] = object{"webhook": object{"enabled": true, "endpoints": []object{{"url": receiver.URL, "topic_filter": "#", "enabled": true}}},
			"dos_protection": object{"enabled": true, "byte_rate": 1000}}
	})

	password := rand.Text()
	create := func(name string) error {
		return run(t.Context(), []string{"user", "create", "-config", path, "-admin", name}, strings.NewReader(password+"\n"), io.Discard)
	}
	if err := create("root"); err != nil {
		t.Fatal(err)
	}
	if err := create("root"); !errors.Is(err, auth.ErrUserExists) {
		t.Errorf("second create = %v", err)
	}

	stop := begin(t, path, ports["metrics"]) // the last port that opens
	dial(t, ports["mqtt"], "x", "root", "wrong", mqtt.ConnRefusedBadUsernameOrPassword)
	dial(t, ports["mqtt"], "x", "", "", mqtt.ConnRefusedNotAuthorized)
	root := dial(t, ports["mqtt"], "root-1", "root", password, mqtt.ConnAccepted)
	if level := root.subscribe("#"); level != 1 {
		t.Fatalf("SUBACK for the admin = %#x", level)
	}
	message := mqtt.NewPublishPacket("a/b", []byte("hello"), 0, 0, false, true)
	root.send(message)
	if got := root.expect(mqtt.PUBLISH); got.TopicName != "a/b" || string(got.Payload) != "hello" {
		t.Errorf("received %+v", got)
	}
	select {
	case body := <-webhooks:
		if !strings.Contains(body, "a/b") {
			t.Errorf("webhook = %s", body)
		}
	case <-time.After(waitTimeout):
		t.Error("no webhook")
	}

	// A user added while the broker runs can log in at once.
	if err := create("second"); err != nil {
		t.Fatal(err)
	}
	dial(t, ports["mqtt"], "second-1", "second", password, mqtt.ConnAccepted)

	var login struct{ Token string }
	if err := json.Unmarshal(call(t, "POST", ports["api"], "/api/login", "", `{"username":"root","password":"`+password+`"}`, http.StatusOK), &login); err != nil {
		t.Fatal(err)
	}
	api := func(method, path, body string, want int) string {
		t.Helper()
		return string(call(t, method, ports["api"], path, login.Token, body, want))
	}
	call(t, "GET", ports["api"], "/health", "", "", http.StatusOK)
	call(t, "GET", ports["api"], "/api/users", "", "", http.StatusUnauthorized)
	for deadline := time.Now().Add(waitTimeout); !strings.Contains(api("GET", "/api/messages", "", http.StatusOK), "a/b"); time.Sleep(20 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the message is not in the history")
		}
	}
	if clients := api("GET", "/api/clients", "", http.StatusOK); !strings.Contains(clients, "root-1") {
		t.Errorf("clients = %s", clients)
	}

	// The protection drops what is over its limit, and the webhook does not get it.
	large := dial(t, ports["mqtt"], "large", "root", password, mqtt.ConnAccepted)
	large.send(mqtt.NewPublishPacket("too/large", make([]byte, 1001), 1, 1, false, false))
	large.expect(mqtt.PUBACK)
	api("DELETE", "/api/clients/large", "", http.StatusNoContent)
	_ = large.SetReadDeadline(time.Now().Add(waitTimeout))
	if _, err := io.Copy(io.Discard, large); err != nil && errors.Is(err, os.ErrDeadlineExceeded) {
		t.Error("the client is still connected")
	}
	root.send(mqtt.NewPublishPacket("after", nil, 0, 0, false, false))
	if got := root.expect(mqtt.PUBLISH); got.TopicName != "after" {
		t.Errorf("a refused message was delivered: %s", got.TopicName)
	}
	select {
	case body := <-webhooks:
		if !strings.Contains(body, `"after"`) {
			t.Errorf("webhook = %.200s", body)
		}
	case <-time.After(waitTimeout):
		t.Error("no webhook")
	}

	// Rights from the API reach the running broker, and a deleted user loses its connection.
	api("POST", "/api/users", `{"username":"ann","password":"`+password+`"}`, http.StatusCreated)
	ann := dial(t, ports["mqtt"], "ann-1", "ann", password, mqtt.ConnAccepted)
	if level := ann.subscribe("a/#"); level != 0x80 {
		t.Errorf("SUBACK without a permission = %#x", level)
	}
	api("POST", "/api/permissions", `{"username":"ann","topic_pattern":"a/#","access_level":"read"}`, http.StatusCreated)
	if level := ann.subscribe("a/#"); level != 1 {
		t.Errorf("SUBACK with the permission = %#x", level)
	}
	ann.expect(mqtt.PUBLISH) // the retained message
	api("DELETE", "/api/users/ann", "", http.StatusNoContent)
	_ = ann.SetReadDeadline(time.Now().Add(waitTimeout))
	if _, err := io.Copy(io.Discard, ann); err != nil && errors.Is(err, os.ErrDeadlineExceeded) {
		t.Error("the deleted user is still connected")
	}

	form := url.Values{"username": {"root"}, "password": {password}}
	response, err := httpClient.PostForm("http://"+address(ports["admin"])+"/login", form)
	if err != nil {
		t.Fatal(err)
	}
	_ = response.Body.Close()
	if response.StatusCode != http.StatusSeeOther || len(response.Cookies()) != 1 {
		t.Errorf("admin login = %d", response.StatusCode)
	}
	call(t, "GET", ports["admin"], "/", "", "", http.StatusSeeOther)
	metrics := strings.Split(string(call(t, "GET", ports["metrics"], "/metrics", "", "", http.StatusOK)), "\n")
	for _, want := range []string{
		"gomqtt_connections_total 4", "gomqtt_auth_failure_total 1", "gomqtt_messages_received_total 3",
		"gomqtt_message_size_bytes_count 2", "gomqtt_retained_messages 1",
	} {
		if !slices.Contains(metrics, want) {
			t.Errorf("metric %q is missing", want)
		}
	}

	stop()
	if conn, err := net.Dial("tcp", address(ports["mqtt"])); err == nil {
		_ = conn.Close()
		t.Error("the MQTT port is open after the stop")
	}

	// Users and retained messages survive the restart.
	begin(t, path, ports["metrics"])
	root = dial(t, ports["mqtt"], "root-2", "root", password, mqtt.ConnAccepted)
	root.subscribe("a/b")
	if got := root.expect(mqtt.PUBLISH); string(got.Payload) != "hello" || !got.Retain {
		t.Errorf("retained message after the restart: %+v", got)
	}
}

func TestVisitorsBehindAProxy(t *testing.T) {
	path, ports := setup(t, func(cfg object) {
		cfg["database"] = newDatabase(t)
		cfg["storage"] = object{"enabled": true}
		cfg["trusted_proxies"] = []string{"127.0.0.1"}
	})
	password := rand.Text()
	if err := run(t.Context(), []string{"user", "create", "-config", path, "-admin", "root"}, strings.NewReader(password+"\n"), io.Discard); err != nil {
		t.Fatal(err)
	}
	begin(t, path, ports["metrics"])

	post := func(port int, path, contentType, visitor, body string) (int, []byte) {
		t.Helper()
		request, err := http.NewRequestWithContext(t.Context(), http.MethodPost, "http://"+address(port)+path, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		request.Header.Set("Content-Type", contentType)
		request.Header.Set("X-Forwarded-For", visitor)
		response, err := httpClient.Do(request)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = response.Body.Close() }()
		answer, err := io.ReadAll(response.Body)
		if err != nil {
			t.Fatal(err)
		}
		return response.StatusCode, answer
	}
	credentials, err := json.Marshal(object{"username": "root", "password": password})
	if err != nil {
		t.Fatal(err)
	}
	form := url.Values{"username": {"root"}, "password": {password}}.Encode()
	for _, c := range []struct {
		port              int
		path, contentType string
		wrong, right      string
		want              int
	}{
		{ports["api"], "/api/login", "application/json", `{}`, string(credentials), http.StatusOK},
		{ports["admin"], "/login", "application/x-www-form-urlencoded", "", form, http.StatusSeeOther},
	} {
		blocked := false
		for i := 0; i < 20 && !blocked; i++ {
			// The visitor invents another address each time. The proxy appends the real one.
			status, _ := post(c.port, c.path, c.contentType, "198.51.100."+strconv.Itoa(i)+", 192.0.2.1", c.wrong)
			blocked = status == http.StatusTooManyRequests
		}
		if !blocked {
			t.Errorf("%s: one visitor has no limit", c.path)
		}
		if status, answer := post(c.port, c.path, c.contentType, "192.0.2.2", c.right); status != c.want {
			t.Errorf("%s: another visitor got %d: %s", c.path, status, answer)
		}
	}

	_, answer := post(ports["api"], "/api/login", "application/json", "192.0.2.3", string(credentials))
	var login struct{ Token string }
	if err := json.Unmarshal(answer, &login); err != nil {
		t.Fatal(err)
	}
	audit := string(call(t, "GET", ports["api"], "/api/audit", login.Token, "", http.StatusOK))
	if strings.Count(audit, `"192.0.2.2"`) != 2 || !strings.Contains(audit, `"192.0.2.3"`) {
		t.Errorf("the audit log does not name the visitors: %s", audit)
	}
}

func TestAnonymousBrokerWithoutDatabase(t *testing.T) {
	path, ports := setup(t, func(cfg object) { cfg["mqtt"].(object)["allow_anonymous"] = true })
	begin(t, path, ports["metrics"])
	c := dial(t, ports["mqtt"], "c", "", "", mqtt.ConnAccepted)
	if level := c.subscribe("#"); level != 1 {
		t.Errorf("SUBACK = %#x", level)
	}
	for _, name := range []string{"api", "admin"} {
		if conn, err := net.Dial("tcp", address(ports[name])); err == nil {
			_ = conn.Close()
			t.Errorf("the %s runs without users", name)
		}
	}
}

func TestBrokerRefusesToStart(t *testing.T) {
	for name, c := range map[string]struct {
		change func(cfg object)
		secret string
		want   string
	}{
		"no secret":      {func(object) {}, "", "jwt_secret"},
		"example secret": {func(object) {}, "change-me-in-production-change-me-in-production", "jwt_secret"},
		"no users":       {func(object) {}, "ok", "allow_anonymous"},
		"database is down": {func(cfg object) {
			cfg["storage"] = object{"enabled": true}
			cfg["database"] = object{"host": "127.0.0.1", "port": 1}
		}, "ok", "database cannot be used"},
		"log level": {func(cfg object) {
			cfg["mqtt"].(object)["allow_anonymous"] = true
			cfg["logging"] = object{"level": "loud"}
		}, "ok", "logging.level"},
		"log format": {func(cfg object) {
			cfg["mqtt"].(object)["allow_anonymous"] = true
			cfg["logging"] = object{"format": "xml"}
		}, "ok", "logging.format"},
		"certificate": {func(cfg object) {
			cfg["mqtt"].(object)["allow_anonymous"] = true
			cfg["mqtt"].(object)["tls"] = object{"enabled": true, "cert_file": "none", "key_file": "none"}
		}, "ok", "mqtt.tls"},
	} {
		t.Run(name, func(t *testing.T) {
			path, _ := setup(t, c.change)
			if c.secret != "ok" {
				t.Setenv("GOMQTT_AUTH_JWT_SECRET", c.secret)
			}
			ctx, cancel := context.WithTimeout(t.Context(), waitTimeout)
			defer cancel()
			if err := run(ctx, []string{"-config", path}, nil, io.Discard); err == nil || !strings.Contains(err.Error(), c.want) {
				t.Errorf("error = %v, want %q", err, c.want)
			}
		})
	}
}

func TestStartFailureClosesWhatIsOpen(t *testing.T) {
	path, ports := setup(t, func(cfg object) { cfg["mqtt"].(object)["allow_anonymous"] = true })
	busy, err := net.Listen("tcp", address(ports["metrics"]))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = busy.Close() }()
	if err := run(t.Context(), []string{"-config", path}, nil, io.Discard); err == nil {
		t.Fatal("no error for a busy port")
	}
	if conn, err := net.Dial("tcp", address(ports["mqtt"])); err == nil {
		_ = conn.Close()
		t.Error("the MQTT port is still open")
	}
}

// The MQTT server stops after the HTTP servers and needs time to store its last messages.
func TestSlowRequestDoesNotUseTheWholeStopTime(t *testing.T) {
	b := &broker{}
	var left time.Duration
	b.onStop(func(ctx context.Context) error {
		deadline, _ := ctx.Deadline()
		left = time.Until(deadline)
		return nil
	})
	entered, release := make(chan struct{}), make(chan struct{})
	defer close(release)
	server := httpserver.New("slow", "127.0.0.1:0", http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		close(entered)
		<-release
	}))
	if err := b.serve(server); err != nil {
		t.Fatal(err)
	}
	conn, err := net.Dial("tcp", server.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	if _, err := conn.Write([]byte("GET / HTTP/1.1\r\nHost: x\r\n\r\n")); err != nil {
		t.Fatal(err)
	}
	<-entered
	if err := b.stop(); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("stop = %v, want the ended wait for the request", err)
	}
	if left < stopTimeout-2*httpStopTimeout {
		t.Errorf("%v left for the other parts", left)
	}
}

func TestCommandLine(t *testing.T) {
	path, _ := setup(t, func(object) {})
	for name, args := range map[string][]string{
		"unknown command":         {"serve"},
		"missing named file":      {"-config", "none.json"},
		"user without action":     {"user"},
		"user without name":       {"user", "create", "-config", path},
		"user without a database": {"user", "create", "-config", path, "ann"},
		"unknown flag":            {"-none"},
	} {
		if err := run(t.Context(), args, strings.NewReader(""), io.Discard); err == nil {
			t.Errorf("%s: no error", name)
		}
	}
	path, _ = setup(t, func(cfg object) {
		cfg["storage"] = object{"enabled": true, "type": "mysq"}
		cfg["database"] = object{"host": "127.0.0.1", "port": 1}
	})
	if err := run(t.Context(), []string{"user", "create", "-config", path, "ann"}, strings.NewReader(""), io.Discard); err == nil || !strings.Contains(err.Error(), "storage.type") {
		t.Errorf("user create with a misspelled storage type: %v", err)
	}
}

func TestLogFile(t *testing.T) {
	file := filepath.Join(t.TempDir(), "broker.log")
	path, ports := setup(t, func(cfg object) {
		cfg["mqtt"].(object)["allow_anonymous"] = true
		cfg["logging"] = object{"file": file, "format": "json"}
	})
	begin(t, path, ports["metrics"])()
	content, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(content), `"msg":"broker started"`) || strings.Contains(string(content), os.Getenv("GOMQTT_AUTH_JWT_SECRET")) {
		t.Errorf("log = %s", content)
	}
	if closeLog, err := setupLogging(config.Logging{Level: "info", Format: "text"}); err != nil {
		t.Error(err)
	} else {
		closeLog()
	}
}
