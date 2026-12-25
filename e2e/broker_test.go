// Package e2e starts the compiled broker with a real configuration and a real database, and talks
// to it with the Paho client. It is a module of its own, so the broker does not depend on Paho.
package e2e

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	paho "github.com/eclipse/paho.mqtt.golang"
	"github.com/jackc/pgx/v5"
)

const waitTime = 20 * time.Second

type object = map[string]any

// binary is the broker, built like the release. The tests in cmd run it with the race detector.
var binary string

func TestMain(m *testing.M) {
	os.Exit(buildAndRun(m))
}

func buildAndRun(m *testing.M) int {
	dir, err := os.MkdirTemp("", "gomqtt-e2e-")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	defer func() { _ = os.RemoveAll(dir) }()
	binary = filepath.Join(dir, "gomqtt")
	build := exec.Command("go", "-C", "..", "build", "-o", binary, "./cmd")
	build.Stdout, build.Stderr = os.Stdout, os.Stderr
	if err := build.Run(); err != nil {
		fmt.Fprintln(os.Stderr, "build the broker:", err)
		return 1
	}
	return m.Run()
}

// output collects what the broker writes. A command writes to it from its own goroutine.
type output struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (o *output) Write(p []byte) (int, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.buf.Write(p)
}

func (o *output) String() string {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.buf.String()
}

// broker is a configured broker, which can be started and stopped more than once.
type broker struct {
	t        *testing.T
	config   string
	env      []string
	password string // of every user
	token    string
	ports    map[string]int
	roots    *x509.CertPool
	command  *exec.Cmd
	log      *output
	exited   chan error
}

// newBroker prepares an empty database, a certificate, a configuration and the admin "root".
func newBroker(t *testing.T) *broker {
	t.Helper()
	b := &broker{t: t, password: rand.Text(), ports: freePorts(t, "mqtt", "tls", "ws", "wss", "api", "admin", "metrics")}
	database, databasePassword := newDatabase(t)
	dir := t.TempDir()
	certFile, keyFile := b.writeCertificate(dir)
	const host = "127.0.0.1"
	cfg := object{
		"mqtt": object{
			"host": host, "port": b.ports["mqtt"], "max_queue_size": 1000, "rate_limiting": object{"enabled": false},
			"tls": object{"enabled": true, "port": b.ports["tls"], "cert_file": certFile, "key_file": keyFile},
			"websocket": object{
				"enabled": true, "host": host, "port": b.ports["ws"],
				"tls": object{"enabled": true, "port": b.ports["wss"], "cert_file": certFile, "key_file": keyFile},
			},
		},
		"api":      object{"enabled": true, "host": host, "port": b.ports["api"]},
		"admin":    object{"enabled": true, "host": host, "port": b.ports["admin"]},
		"metrics":  object{"enabled": true, "host": host, "port": b.ports["metrics"]},
		"database": database,
	}
	encoded, err := json.Marshal(cfg)
	if err != nil {
		t.Fatal(err)
	}
	b.config = filepath.Join(dir, "config.json")
	if err := os.WriteFile(b.config, encoded, 0o600); err != nil {
		t.Fatal(err)
	}
	// Only these settings reach the broker, whatever the shell of the developer has.
	b.env = []string{"GOMQTT_AUTH_JWT_SECRET=" + rand.Text() + rand.Text(), "GOMQTT_DATABASE_PASSWORD=" + databasePassword}

	create := exec.CommandContext(t.Context(), binary, "user", "create", "-config", b.config, "-admin", "root")
	create.Env, create.Stdin = b.env, strings.NewReader(b.password+"\n")
	if out, err := create.CombinedOutput(); err != nil {
		t.Fatalf("user create: %v\n%s", err, out)
	}
	t.Cleanup(func() {
		b.stop()
		if t.Failed() {
			t.Logf("log of the broker:\n%s", b.log)
		}
	})
	b.start()
	return b
}

func freePorts(t *testing.T, names ...string) map[string]int {
	t.Helper()
	ports := make(map[string]int)
	for _, name := range names {
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = listener.Close() }()
		ports[name] = listener.Addr().(*net.TCPAddr).Port
	}
	return ports
}

// newDatabase creates an empty database next to the one of GOMQTT_TEST_POSTGRES.
func newDatabase(t *testing.T) (settings object, password string) {
	t.Helper()
	dsn := os.Getenv("GOMQTT_TEST_POSTGRES")
	if dsn == "" {
		t.Skip("GOMQTT_TEST_POSTGRES is not set")
	}
	conn, err := pgx.Connect(t.Context(), dsn)
	if err != nil {
		t.Fatal(err)
	}
	name := "gomqtt_e2e_" + strings.ToLower(rand.Text())
	if _, err := conn.Exec(t.Context(), "CREATE DATABASE "+name); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), waitTime)
		defer cancel()
		if _, err := conn.Exec(ctx, "DROP DATABASE "+name+" WITH (FORCE)"); err != nil {
			t.Error(err)
		}
		_ = conn.Close(ctx)
	})
	c := conn.Config()
	return object{"host": c.Host, "port": c.Port, "user": c.User, "db_name": name, "ssl_mode": "disable"}, c.Password
}

func (b *broker) writeCertificate(dir string) (certFile, keyFile string) {
	b.t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		b.t.Fatal(err)
	}
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "gomqtt e2e"}, NotAfter: time.Now().Add(time.Hour),
		IPAddresses: []net.IP{net.IPv4(127, 0, 0, 1)}, IsCA: true, BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		b.t.Fatal(err)
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		b.t.Fatal(err)
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	certFile, keyFile = filepath.Join(dir, "cert"), filepath.Join(dir, "key")
	if err := errors.Join(
		os.WriteFile(certFile, certPEM, 0o600),
		os.WriteFile(keyFile, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER}), 0o600),
	); err != nil {
		b.t.Fatal(err)
	}
	b.roots = x509.NewCertPool()
	b.roots.AppendCertsFromPEM(certPEM)
	return certFile, keyFile
}

func (b *broker) address(name string) string {
	return net.JoinHostPort("127.0.0.1", strconv.Itoa(b.ports[name]))
}

func (b *broker) start() {
	b.t.Helper()
	b.log = &output{}
	b.command = exec.Command(binary, "-config", b.config)
	b.command.Env, b.command.Stdout, b.command.Stderr = b.env, b.log, b.log
	if err := b.command.Start(); err != nil {
		b.t.Fatal(err)
	}
	b.exited = make(chan error, 1)
	go func(command *exec.Cmd, exited chan<- error) { exited <- command.Wait() }(b.command, b.exited)
	for deadline := time.Now().Add(waitTime); ; time.Sleep(20 * time.Millisecond) {
		conn, err := net.Dial("tcp", b.address("metrics")) // the last port that opens
		if err == nil {
			_ = conn.Close()
			return
		}
		select {
		case err := <-b.exited:
			b.command = nil
			b.t.Fatalf("the broker ended: %v\n%s", err, b.log)
		default:
		}
		if time.Now().After(deadline) {
			b.t.Fatalf("the broker does not start\n%s", b.log)
		}
	}
}

// stop sends SIGTERM like Docker does and expects a clean exit.
func (b *broker) stop() {
	b.t.Helper()
	if b.command == nil {
		return
	}
	command := b.command
	b.command = nil
	if err := command.Process.Signal(syscall.SIGTERM); err != nil {
		b.t.Error(err)
	}
	select {
	case err := <-b.exited:
		if err != nil {
			b.t.Errorf("the broker ended with %v\n%s", err, b.log)
		}
	case <-time.After(waitTime):
		_ = command.Process.Kill()
		b.t.Errorf("the broker does not stop\n%s", b.log)
	}
}

func (b *broker) api(method, path, body string, want int) []byte {
	b.t.Helper()
	request, err := http.NewRequestWithContext(b.t.Context(), method, "http://"+b.address("api")+path, strings.NewReader(body))
	if err != nil {
		b.t.Fatal(err)
	}
	if b.token != "" {
		request.Header.Set("Authorization", "Bearer "+b.token)
	}
	response, err := (&http.Client{Timeout: waitTime}).Do(request)
	if err != nil {
		b.t.Fatal(err)
	}
	defer func() { _ = response.Body.Close() }()
	answer, err := io.ReadAll(response.Body)
	if err != nil {
		b.t.Fatal(err)
	}
	if response.StatusCode != want {
		b.t.Fatalf("%s %s = %d, want %d: %s", method, path, response.StatusCode, want, answer)
	}
	return answer
}

// createUser adds a user that may read and write the topics below its own name.
func (b *broker) createUser(name string) {
	b.t.Helper()
	if b.token == "" {
		var login struct{ Token string }
		if err := json.Unmarshal(b.api("POST", "/api/login", fmt.Sprintf(`{"username":"root","password":%q}`, b.password), http.StatusOK), &login); err != nil {
			b.t.Fatal(err)
		}
		b.token = login.Token
	}
	b.api("POST", "/api/users", fmt.Sprintf(`{"username":%q,"password":%q}`, name, b.password), http.StatusCreated)
	b.api("POST", "/api/permissions", fmt.Sprintf(`{"username":%q,"topic_pattern":"{username}/#","access_level":"readwrite"}`, name), http.StatusCreated)
}

// client is a Paho client that keeps what it receives.
type client struct {
	t *testing.T
	paho.Client
	messages chan paho.Message
	present  bool // the broker had a session when the client connected first
	online   chan struct{}

	mu   sync.Mutex
	conn net.Conn // the current one, only over TCP
}

// newClient prepares a client with the login root over TCP. It does not reconnect.
func (b *broker) newClient(t *testing.T, id string, change func(o *paho.ClientOptions)) *client {
	t.Helper()
	c := &client{t: t, messages: make(chan paho.Message, 1000), online: make(chan struct{}, 100)}
	options := paho.NewClientOptions().AddBroker("tcp://" + b.address("mqtt")).SetClientID(id).
		SetUsername("root").SetPassword(b.password).
		SetProtocolVersion(4).SetConnectTimeout(waitTime).SetAutoReconnect(false).
		SetMaxReconnectInterval(200 * time.Millisecond).
		SetTLSConfig(&tls.Config{RootCAs: b.roots}).
		SetDefaultPublishHandler(func(_ paho.Client, m paho.Message) { c.messages <- m }).
		SetOnConnectHandler(func(paho.Client) { c.online <- struct{}{} })
	if change != nil {
		change(options)
	}
	if options.Servers[0].Scheme == "tcp" {
		options.SetCustomOpenConnectionFn(c.open)
	}
	c.Client = paho.NewClient(options)
	return c
}

func (b *broker) connect(t *testing.T, id string, change func(o *paho.ClientOptions)) *client {
	t.Helper()
	c := b.newClient(t, id, change)
	token := c.Connect()
	c.wait(token)
	c.present = token.(*paho.ConnectToken).SessionPresent()
	c.waitOnline()
	t.Cleanup(func() { c.Disconnect(0) })
	return c
}

func (c *client) open(uri *url.URL, _ paho.ClientOptions) (net.Conn, error) {
	conn, err := net.DialTimeout("tcp", uri.Host, waitTime)
	if err != nil {
		return nil, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.conn = conn
	return conn, nil
}

// cut ends the network connection without a DISCONNECT. Paho sees a read that timed out: it would
// not report a connection that was closed on its own side.
func (c *client) cut() {
	c.t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.conn.SetReadDeadline(time.Now()); err != nil {
		c.t.Fatal(err)
	}
}

func (c *client) wait(token paho.Token) {
	c.t.Helper()
	if !token.WaitTimeout(waitTime) {
		c.t.Fatal("no answer from the broker")
	}
	if err := token.Error(); err != nil {
		c.t.Fatal(err)
	}
}

func (c *client) waitOnline() {
	c.t.Helper()
	select {
	case <-c.online:
	case <-time.After(waitTime):
		c.t.Fatal("the client is not connected")
	}
}

func (c *client) subscribe(filter string, qos byte) {
	c.t.Helper()
	token := c.Subscribe(filter, qos, nil)
	c.wait(token)
	if got := token.(*paho.SubscribeToken).Result()[filter]; got != qos {
		c.t.Fatalf("SUBACK for %s = %#x, want %d", filter, got, qos)
	}
}

func (c *client) publish(topic string, qos byte, retained bool, payload string) {
	c.t.Helper()
	c.wait(c.Publish(topic, qos, retained, payload))
}

func (c *client) receive() paho.Message {
	c.t.Helper()
	select {
	case m := <-c.messages:
		return m
	case <-time.After(waitTime):
		c.t.Fatal("no message")
		return nil
	}
}

func (c *client) expect(topic, payload string, qos byte, retained bool) {
	c.t.Helper()
	if m := c.receive(); m.Topic() != topic || string(m.Payload()) != payload || m.Qos() != qos || m.Retained() != retained {
		c.t.Fatalf("received %s %q QoS %d retained %v, want %s %q QoS %d retained %v",
			m.Topic(), m.Payload(), m.Qos(), m.Retained(), topic, payload, qos, retained)
	}
}

// expectNothingBefore proves with a last message that nothing else was on its way.
func (c *client) expectNothingBefore(topic string) {
	c.t.Helper()
	c.publish(topic, 1, false, "end")
	if m := c.receive(); m.Topic() != topic || string(m.Payload()) != "end" {
		c.t.Fatalf("received %s %q, want nothing", m.Topic(), m.Payload())
	}
}

func payloads(count int) []string {
	return slices.Collect(func(yield func(string) bool) {
		for i := range count {
			if !yield(strconv.Itoa(i)) {
				return
			}
		}
	})
}
