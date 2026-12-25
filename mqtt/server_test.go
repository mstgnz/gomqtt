package mqtt

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"io"
	"math/big"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"github.com/mstgnz/gomqtt/v2/plugin"
	"github.com/mstgnz/gomqtt/v2/proxy"
)

func TestNewServerRefusesUselessConfig(t *testing.T) {
	auth := newFakeAuth()
	for name, test := range map[string]struct {
		config   Config
		services Services
	}{
		"nobody could connect":      {Config{}, Services{}},
		"authenticator alone":       {Config{}, Services{Authenticator: auth}},
		"authorizer alone":          {Config{AllowAnonymous: true}, Services{Authorizer: auth}},
		"TLS without certificate":   {Config{AllowAnonymous: true, TLSAddr: ":0"}, Services{}},
		"WSS without a certificate": {Config{AllowAnonymous: true, WSSAddr: ":0"}, Services{}},
	} {
		if _, err := NewServer(test.config, test.services); err == nil {
			t.Errorf("%s: no error", name)
		}
	}
}

func TestFirstPacketRules(t *testing.T) {
	s := startServer(t, Config{ConnectTimeout: 200 * time.Millisecond, MaxPacketSize: 1000}, Services{})
	for name, raw := range map[string][]byte{
		"ping before CONNECT":         {0xC0, 0},
		"huge length":                 {0x10, 0xFF, 0xFF, 0xFF, 0x7F},
		"nothing":                     {},
		"half a packet":               {0x10, 20, 0, 4, 'M'},
		"will topic with a wildcard":  encode(t, NewWillConnectPacket("w", "a/#", nil, 0, false)),
		"wrong protocol name":         encode(t, &Packet{PacketType: CONNECT, ProtocolName: "MQTX", ProtocolVersion: 4, ClientID: "c", CleanSession: true}),
		"password without a username": {0x10, 15, 0, 4, 'M', 'Q', 'T', 'T', 4, 0x42, 0, 0, 0, 1, 'c', 0, 0},
		"reserved flag":               {0x10, 13, 0, 4, 'M', 'Q', 'T', 'T', 4, 0x03, 0, 0, 0, 1, 'c'},
		"will QoS 3":                  {0x10, 17, 0, 4, 'M', 'Q', 'T', 'T', 4, 0x1E, 0, 0, 0, 1, 'c', 0, 0, 0, 0},
		"bytes after the last field":  {0x10, 14, 0, 4, 'M', 'Q', 'T', 'T', 4, 0x02, 0, 0, 0, 1, 'c', 9},
	} {
		t.Run(name, func(t *testing.T) {
			c := dial(t, s)
			if len(raw) > 0 {
				c.sendRaw(raw...)
			}
			c.expectClosed()
		})
	}
	eventually(t, "all connections released", func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		return len(s.conns) == 0
	})
}

func encode(t testing.TB, p *Packet) []byte {
	t.Helper()
	b, err := p.Encode()
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestConnectCodes(t *testing.T) {
	s := startServer(t, Config{MaxPacketSize: 1000}, Services{})
	v6 := NewConnectPacket("c", "", nil, true)
	v6.ProtocolVersion = 6
	for name, test := range map[string]struct {
		packet *Packet
		code   byte
	}{
		"an unknown version":               {v6, ConnRefusedUnacceptableProtocol},
		"empty ID without a clean session": {NewConnectPacket("", "", nil, false), ConnRefusedIdentifierRejected},
		"long ID":                          {NewConnectPacket(strings.Repeat("x", 256), "", nil, true), ConnRefusedIdentifierRejected},
		"empty ID":                         {NewConnectPacket("", "", nil, true), ConnAccepted},
	} {
		t.Run(name, func(t *testing.T) {
			c := dial(t, s)
			c.login(test.packet, test.code)
			if test.code != ConnAccepted {
				c.expectClosed()
			}
		})
	}
}

// Every text field of every packet: MQTT-1.5.3-1 and MQTT-1.5.3-2 ask for a closed connection.
// PostgreSQL also refuses U+0000, so one such client ID would lose a whole batch of the history.
func TestInvalidTextClosesTheConnection(t *testing.T) {
	s := startServer(t, Config{}, Services{})
	for _, bad := range []string{"a\x00b", "\xff", "\xed\xa0\x80"} { // the last one is a surrogate
		for name, p := range map[string]*Packet{
			"client ID":  NewConnectPacket(bad, "", nil, true),
			"username":   NewConnectPacket("c", bad, []byte("p"), true),
			"will topic": NewWillConnectPacket("c", bad, nil, 0, false),
		} {
			t.Run(name, func(t *testing.T) {
				c := dial(t, s)
				c.send(p)
				c.expectClosed()
			})
		}
		for name, p := range map[string]*Packet{
			"publish":     NewPublishPacket(bad, nil, 0, 0, false, false),
			"subscribe":   NewSubscribePacket([]string{bad}, []byte{0}, 1),
			"unsubscribe": NewUnsubscribePacket([]string{bad}, 1),
		} {
			t.Run(name, func(t *testing.T) {
				c := connect(t, s, "c")
				c.send(p)
				c.expectClosed()
			})
		}
	}
}

func TestProtocolErrorsCloseTheConnection(t *testing.T) {
	s := startServer(t, Config{MaxPacketSize: 100}, Services{})
	for name, raw := range map[string][]byte{
		"second CONNECT":           encode(t, NewConnectPacket("c", "", nil, true)),
		"CONNACK from a client":    encode(t, NewConnAckPacket(false, 0)),
		"publish to a wildcard":    encode(t, NewPublishPacket("a/#", nil, 0, 0, false, false)),
		"publish without a topic":  encode(t, NewPublishPacket("", nil, 0, 0, false, false)),
		"publish with QoS 3":       {0x36, 5, 0, 1, 'a', 0, 1},
		"QoS 1 with ID 0":          encode(t, NewPublishPacket("a", nil, 1, 0, false, false)),
		"too large":                encode(t, NewPublishPacket("a", make([]byte, 200), 0, 0, false, false)),
		"subscribe without topics": encode(t, NewSubscribePacket(nil, nil, 1)),
		"subscribe with QoS 3":     {0x82, 6, 0, 1, 0, 1, 'a', 3},
		"subscribe flags":          {0x80, 6, 0, 1, 0, 1, 'a', 0},
		"unsubscribe from nothing": encode(t, NewUnsubscribePacket(nil, 1)),
	} {
		t.Run(name, func(t *testing.T) {
			c := connect(t, s, "bad")
			c.sendRaw(raw...)
			c.expectClosed()
		})
	}
}

// The limits count network connections, so a peer that never sends CONNECT, a TLS handshake or an
// HTTP upgrade takes a place too.
func TestConnectionLimitsOnEveryListener(t *testing.T) {
	certFile, keyFile, _ := writeCertificate(t)
	certificate, err := LoadTLSConfig(certFile, keyFile, "")
	if err != nil {
		t.Fatal(err)
	}
	all := func(config Config) Config {
		config.TLSAddr, config.WSAddr, config.WSSAddr = "127.0.0.1:0", "127.0.0.1:0", "127.0.0.1:0"
		config.TLSConfig, config.WSSConfig = certificate, certificate
		return config
	}
	dialAt := func(t *testing.T, s *Server, i int) *testClient {
		t.Helper()
		conn, err := net.Dial("tcp", s.Addrs()[i].String())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = conn.Close() })
		return &testClient{t: t, Conn: conn}
	}
	open := func(s *Server, want int) func() bool {
		return func() bool {
			s.mu.Lock()
			defer s.mu.Unlock()
			return len(s.conns) == want
		}
	}
	for i, name := range []string{"TCP", "TLS", "WS", "WSS"} {
		t.Run(name, func(t *testing.T) {
			s := startServer(t, all(Config{MaxConnections: 1}), Services{})
			silent := dialAt(t, s, i)
			eventually(t, "the connection is counted", open(s, 1))
			for other := range s.Addrs() {
				dialAt(t, s, other).expectClosed()
			}
			_ = silent.Close()
			eventually(t, "the place is free again", open(s, 0))
			connect(t, s, "next")

			limited := startServer(t, all(Config{Limits: Limits{Connect: 0.001}}), Services{})
			dialAt(t, limited, i)
			eventually(t, "the connection is counted", open(limited, 1))
			dialAt(t, limited, i).expectClosed()

			slow := startServer(t, all(Config{ConnectTimeout: 100 * time.Millisecond}), Services{})
			dialAt(t, slow, i)
			eventually(t, "the connection is counted", open(slow, 1))
			eventually(t, "a silent peer loses its place", open(slow, 0))

			stopped := startServer(t, all(Config{}), Services{})
			waiting := dialAt(t, stopped, i)
			eventually(t, "the connection is counted", open(stopped, 1))
			ctx, cancel := context.WithTimeout(t.Context(), testTimeout)
			defer cancel()
			if err := stopped.Stop(ctx); err != nil {
				t.Fatal(err)
			}
			waiting.expectClosed()
		})
	}
}

func TestWebSocketClientsBehindAProxy(t *testing.T) {
	proxies, err := proxy.Parse([]string{"127.0.0.1"})
	if err != nil {
		t.Fatal(err)
	}
	events := make(chan string, 10)
	registry := plugin.NewPluginRegistry()
	observer := plugin.NewPlugin("observer", "", "1", "")
	observer.OnEvent(plugin.EventClientConnect, func(ctx *plugin.Context) error {
		events <- ctx.IP()
		return nil
	})
	if err := registry.Register(observer); err != nil {
		t.Fatal(err)
	}
	config := Config{WSAddr: "127.0.0.1:0", Limits: Limits{Connect: 0.001}, TrustedProxies: proxies}
	s := startServer(t, config, Services{Events: registry})
	url := "ws://" + s.Addrs()[1].String() + "/mqtt"
	open := func(visitor string) (*websocket.Conn, int) {
		t.Helper()
		ws, response, err := (&websocket.Dialer{}).Dial(url, http.Header{"X-Forwarded-For": {visitor}}) //nolint:bodyclose // Dial has read it
		if err != nil {
			if response == nil {
				t.Fatalf("visitor %s: %v", visitor, err)
			}
			return nil, response.StatusCode
		}
		t.Cleanup(func() { _ = ws.Close() })
		return ws, response.StatusCode
	}

	for _, visitor := range []string{"192.0.2.1", "192.0.2.2"} {
		ws, status := open(visitor)
		if ws == nil {
			t.Fatalf("visitor %s got status %d", visitor, status)
		}
		c := &testClient{t: t, Conn: &webSocketConn{Conn: ws}}
		c.login(NewConnectPacket(visitor, "", nil, true), ConnAccepted)
		if ip := <-events; ip != visitor {
			t.Errorf("the plugins see %s, want %s", ip, visitor)
		}
	}
	if _, status := open("192.0.2.1"); status != http.StatusTooManyRequests {
		t.Errorf("second connection of one visitor: status %d, want 429", status)
	}

	// Without the header, and on the TCP port, the proxy itself is the peer that has the limit.
	dial(t, s).login(NewConnectPacket("tcp", "", nil, true), ConnAccepted)
	dial(t, s).expectClosed()
}

func TestWebSocketPortServesOneRequestPerConnection(t *testing.T) {
	s := startServer(t, Config{WSAddr: "127.0.0.1:0"}, Services{})
	conn, err := net.Dial("tcp", s.Addrs()[1].String())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	_ = conn.SetDeadline(time.Now().Add(testTimeout))
	if _, err := conn.Write([]byte("GET /other HTTP/1.1\r\nHost: x\r\n\r\n")); err != nil {
		t.Fatal(err)
	}
	if answer, err := io.ReadAll(conn); err != nil || !strings.HasPrefix(string(answer), "HTTP/1.1 404") {
		t.Errorf("answer %q, error %v, want 404 and a closed connection", answer, err)
	}
}

func TestPublishLimitSlowsDownAndLosesNothing(t *testing.T) {
	s := startServer(t, Config{Limits: Limits{Publish: 50, Burst: 1}}, Services{})
	sub, pub := connect(t, s, "sub"), connect(t, s, "pub")
	sub.subscribe(QoS0, "#")
	start := time.Now()
	for range 60 {
		pub.send(NewPublishPacket("t", []byte("x"), QoS0, 0, false, false))
	}
	for range 60 {
		sub.expectMessage("t", "x")
	}
	if d := time.Since(start); d < 150*time.Millisecond {
		t.Errorf("60 messages at 50 per second took %v", d)
	}
}

func TestPanicEndsOneConnectionOnly(t *testing.T) {
	auth := newFakeAuth()
	auth.panicOn = "boom"
	s := startServer(t, Config{AllowAnonymous: true}, Services{Authenticator: auth, Authorizer: auth})
	other := dial(t, s)
	other.login(NewConnectPacket("other", "ann", []byte("secret"), true), ConnAccepted)
	c := dial(t, s)
	c.login(NewConnectPacket("c", "ann", []byte("secret"), true), ConnAccepted)
	c.send(NewPublishPacket("boom", nil, 0, 0, false, false))
	c.expectClosed()
	other.expectNothing()
	eventually(t, "client removed", func() bool { return s.ClientCount() == 1 })
}

func TestStop(t *testing.T) {
	store := &fakeStore{}
	s := startServer(t, Config{}, Services{Messages: store, Clients: store})
	c := connect(t, s, "c")
	c.send(NewPublishPacket("t", []byte("last"), QoS0, 0, false, false))
	c.expectNothing()
	addr := s.Addrs()[0].String()

	ctx, cancel := context.WithTimeout(t.Context(), testTimeout)
	defer cancel()
	if err := s.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	c.expectClosed()
	if _, err := net.Dial("tcp", addr); err == nil {
		t.Error("listener is still open")
	}
	if len(store.messages) != 1 {
		t.Errorf("%d messages in the history, want 1", len(store.messages))
	}
	if store.clients["c"].Connected {
		t.Error("client is still stored as connected")
	}
	if err := s.PublishMessage("api", "t", nil, 0, false); err != nil {
		t.Error(err)
	}
	if err := errors.Join(s.Stop(ctx)); err != nil {
		t.Errorf("second Stop: %v", err)
	}
	if s.Start() == nil {
		t.Error("a stopped server starts again")
	}
}

func TestStartReportsABusyPort(t *testing.T) {
	first := startServer(t, Config{}, Services{})
	second := newTestServer(t, Config{Addr: first.Addrs()[0].String()}, Services{})
	if second.Start() == nil {
		t.Error("no error for a busy port")
	}
}

func TestListClients(t *testing.T) {
	s := startServer(t, Config{}, Services{})
	connect(t, s, "c").subscribe(QoS0, "a", "b")
	list := s.ListClients()
	if len(list) != 1 || list[0].ID != "c" || list[0].Subscriptions != 2 || list[0].LastSeen.IsZero() {
		t.Errorf("clients = %+v", list)
	}
}

// writeCertificate creates a self-signed certificate for 127.0.0.1.
func writeCertificate(t *testing.T) (certFile, keyFile string, pool *x509.CertPool) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1), NotAfter: time.Now().Add(time.Hour),
		IPAddresses: []net.IP{net.IPv4(127, 0, 0, 1)}, IsCA: true, BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	dir := t.TempDir()
	certFile, keyFile = filepath.Join(dir, "cert"), filepath.Join(dir, "key")
	if err := errors.Join(
		os.WriteFile(certFile, certPEM, 0o600),
		os.WriteFile(keyFile, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER}), 0o600),
	); err != nil {
		t.Fatal(err)
	}
	pool = x509.NewCertPool()
	pool.AppendCertsFromPEM(certPEM)
	return certFile, keyFile, pool
}

func TestTLS(t *testing.T) {
	certFile, keyFile, pool := writeCertificate(t)
	config, err := LoadTLSConfig(certFile, keyFile, certFile)
	if err != nil {
		t.Fatal(err)
	}
	s := startServer(t, Config{TLSAddr: "127.0.0.1:0", TLSConfig: config}, Services{})
	addr := s.Addrs()[1].String()

	conn, err := tls.Dial("tcp", addr, &tls.Config{RootCAs: pool, Certificates: config.Certificates})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	(&testClient{t: t, Conn: conn}).login(NewConnectPacket("c", "", nil, true), ConnAccepted)

	conn, err = tls.Dial("tcp", addr, &tls.Config{RootCAs: pool})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	_ = conn.SetDeadline(time.Now().Add(testTimeout))
	_, _ = conn.Write(encode(t, NewConnectPacket("c", "", nil, true)))
	if _, err := ReadPacket(conn); err == nil {
		t.Error("a client without a certificate got an answer")
	}

	for _, files := range [][3]string{{"missing", keyFile, ""}, {certFile, keyFile, "missing"}, {certFile, keyFile, keyFile}} {
		if _, err := LoadTLSConfig(files[0], files[1], files[2]); err == nil {
			t.Errorf("no error for %v", files)
		}
	}
}

func TestWebSocket(t *testing.T) {
	s := startServer(t, Config{WSAddr: "127.0.0.1:0", AllowedOrigins: []string{"https://good.example"}}, Services{})
	url := "ws://" + s.Addrs()[1].String() + "/mqtt"
	dialer := &websocket.Dialer{Subprotocols: []string{"mqtt"}}

	for origin, allowed := range map[string]bool{"": true, "https://good.example": true, "https://evil.example": false} {
		header := http.Header{}
		if origin != "" {
			header.Set("Origin", origin)
		}
		ws, response, err := dialer.Dial(url, header) //nolint:bodyclose // Dial has read it
		if (err == nil) != allowed {
			t.Fatalf("origin %q: error %v", origin, err)
		}
		if err != nil {
			continue
		}
		if ws.Subprotocol() != "mqtt" {
			t.Errorf("subprotocol %q, headers %v", ws.Subprotocol(), response.Header)
		}
		c := &testClient{t: t, Conn: &webSocketConn{Conn: ws}}
		packet := encode(t, NewConnectPacket("ws"+origin, "", nil, true))
		c.sendRaw(packet[:3]...) // one packet in two messages
		c.sendRaw(packet[3:]...)
		c.expect(CONNACK)
		c.sendRaw(0xC0, 0, 0xC0, 0) // two packets in one message
		c.expect(PINGRESP)
		c.expect(PINGRESP)
		if err := ws.WriteMessage(websocket.TextMessage, []byte{0xC0, 0}); err != nil {
			t.Fatal(err)
		}
		_ = c.SetDeadline(time.Now().Add(testTimeout))
		if _, err := ReadPacket(c); err == nil {
			t.Error("a text message got an answer")
		}
	}
}
