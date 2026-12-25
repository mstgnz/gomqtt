package mqtt

import (
	"context"
	"errors"
	"io"
	"net"
	"os"
	"strconv"
	"testing"
	"time"
)

const testTimeout = 5 * time.Second

// startServer runs a real server on a free port and stops it at the end of the test.
func startServer(t testing.TB, config Config, services Services) *Server {
	t.Helper()
	s := newTestServer(t, config, services)
	if err := s.Start(); err != nil {
		t.Fatal(err)
	}
	return s
}

func newTestServer(t testing.TB, config Config, services Services) *Server {
	t.Helper()
	if config.Addr == "" {
		config.Addr = "127.0.0.1:0"
	}
	if services.Authenticator == nil {
		config.AllowAnonymous = true
	}
	config.RetainAvailable = true
	s, err := NewServer(config, services)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
		defer cancel()
		if err := s.Stop(ctx); err != nil {
			t.Error(err)
		}
	})
	return s
}

// testClient speaks raw MQTT, so a test can also send what a good library never sends.
type testClient struct {
	t testing.TB
	net.Conn
	version byte // 0 is MQTT 3.1.1
}

func dial(t testing.TB, s *Server) *testClient {
	t.Helper()
	conn, err := net.Dial("tcp", s.Addrs()[0].String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return &testClient{t: t, Conn: conn}
}

func connect(t testing.TB, s *Server, id string) *testClient {
	t.Helper()
	c := dial(t, s)
	c.login(NewConnectPacket(id, "", nil, true), ConnAccepted)
	return c
}

func (c *testClient) login(p *Packet, want byte) {
	c.t.Helper()
	c.send(p)
	if got := c.expect(CONNACK).ReturnCode; got != want {
		c.t.Fatalf("CONNACK code = %d, want %d", got, want)
	}
}

func (c *testClient) send(p *Packet) {
	c.t.Helper()
	if p.PacketType != CONNECT {
		p.ProtocolVersion = c.version
	}
	encoded, err := p.Encode()
	if err != nil {
		c.t.Fatal(err)
	}
	c.sendRaw(encoded...)
}

func (c *testClient) sendRaw(b ...byte) {
	c.t.Helper()
	if _, err := c.Write(b); err != nil {
		c.t.Fatal(err)
	}
}

func (c *testClient) expect(packetType byte) *Packet {
	c.t.Helper()
	_ = c.SetReadDeadline(time.Now().Add(testTimeout))
	p, err := ReadPacketLimit(c, maxRemainingLength, c.version)
	if err != nil {
		c.t.Fatalf("waiting for packet type %d: %v", packetType, err)
	}
	if p.PacketType != packetType {
		c.t.Fatalf("packet type = %d, want %d", p.PacketType, packetType)
	}
	return p
}

func (c *testClient) expectMessage(topic, payload string) *Packet {
	c.t.Helper()
	p := c.expect(PUBLISH)
	if p.TopicName != topic || string(p.Payload) != payload {
		c.t.Fatalf("message = %q %q, want %q %q", p.TopicName, p.Payload, topic, payload)
	}
	return p
}

// expectNothing proves with a ping that no other packet is on the way.
func (c *testClient) expectNothing() {
	c.t.Helper()
	c.send(NewPingReqPacket())
	c.expect(PINGRESP)
}

func (c *testClient) expectClosed() {
	c.t.Helper()
	_ = c.SetReadDeadline(time.Now().Add(testTimeout))
	if n, err := io.Copy(io.Discard, c); n > 0 {
		c.t.Fatalf("got %d bytes, want a closed connection", n)
	} else if errors.Is(err, os.ErrDeadlineExceeded) {
		c.t.Fatal("connection is still open")
	}
}

func (c *testClient) subscribe(qos byte, filters ...string) []byte {
	c.t.Helper()
	levels := make([]byte, len(filters))
	for i := range levels {
		levels[i] = qos
	}
	c.send(NewSubscribePacket(filters, levels, 1))
	return c.expect(SUBACK).QoSs
}

func eventually(t testing.TB, what string, ok func() bool) {
	t.Helper()
	for end := time.Now().Add(testTimeout); time.Now().Before(end); time.Sleep(2 * time.Millisecond) {
		if ok() {
			return
		}
	}
	t.Fatalf("timeout: %s", what)
}

func TestPublishReachesSubscribers(t *testing.T) {
	s := startServer(t, Config{}, Services{})
	sub, pub := connect(t, s, "sub"), connect(t, s, "pub")
	sub.subscribe(QoS2, "a/+")

	pub.send(NewPublishPacket("a/0", []byte("zero"), QoS0, 0, false, false))
	sub.expectMessage("a/0", "zero")

	pub.send(NewPublishPacket("a/1", []byte("one"), QoS1, 7, false, false))
	if id := pub.expect(PUBACK).MessageID; id != 7 {
		t.Errorf("PUBACK for %d", id)
	}
	m := sub.expectMessage("a/1", "one")
	if m.Qos != QoS1 || m.MessageID == 0 {
		t.Errorf("QoS %d with ID %d", m.Qos, m.MessageID)
	}
	sub.send(NewPubAckPacket(m.MessageID))

	pub.send(NewPublishPacket("a/2", []byte("two"), QoS2, 8, false, false))
	pub.expect(PUBREC)
	m = sub.expectMessage("a/2", "two")
	pub.send(NewPublishPacket("a/2", []byte("two"), QoS2, 8, true, false)) // a repeat is not a second message
	pub.expect(PUBREC)
	pub.send(NewPubRelPacket(8))
	pub.expect(PUBCOMP)
	sub.send(NewPubRecPacket(m.MessageID))
	sub.expect(PUBREL)
	sub.send(NewPubCompPacket(m.MessageID))
	sub.expectNothing()

	pub.send(NewPublishPacket("other", nil, QoS0, 0, false, false))
	pub.expectNothing()
	sub.expectNothing()
}

func TestQoS2MessagesOfTwoClientsDoNotCollide(t *testing.T) {
	s := startServer(t, Config{}, Services{})
	sub, a, b := connect(t, s, "sub"), connect(t, s, "a"), connect(t, s, "b")
	sub.subscribe(QoS0, "#")
	for _, c := range []*testClient{a, b} {
		c.send(NewPublishPacket("t", []byte("same id"), QoS2, 1, false, false))
		c.expect(PUBREC)
	}
	for _, c := range []*testClient{a, b} {
		c.send(NewPubRelPacket(1))
		c.expect(PUBCOMP)
		sub.expectMessage("t", "same id")
	}
}

func TestSubscriptionRules(t *testing.T) {
	s := startServer(t, Config{}, Services{})
	c := connect(t, s, "c")
	if codes := c.subscribe(QoS1, "ok", "bad/#/x", "bad+", "$share/x"); string(codes) != "\x01\x80\x80\x80" {
		t.Errorf("SUBACK codes = %x", codes)
	}

	c.subscribe(QoS0, "ok") // replaces the first one
	c.subscribe(QoS0, "+")  // overlaps, still one delivery
	c.send(NewPublishPacket("ok", []byte("x"), QoS1, 5, false, false))
	if m := c.expectMessage("ok", "x"); m.Qos != QoS0 {
		t.Errorf("QoS = %d, the new subscription has 0", m.Qos)
	}
	c.expect(PUBACK) // directly after the one message
	if n := s.SubscriptionCount(); n != 2 {
		t.Errorf("%d subscriptions, want 2", n)
	}

	c.send(NewUnsubscribePacket([]string{"ok", "+", "never"}, 9))
	c.expect(UNSUBACK)
	c.send(NewPublishPacket("ok", []byte("x"), QoS0, 0, false, false))
	c.expectNothing()

	c.subscribe(QoS0, "#")
	if err := s.PublishMessage("api", "$SYS/x", []byte("x"), QoS0, false); err != nil {
		t.Fatal(err)
	}
	c.expectNothing()
}

func TestRetainedMessages(t *testing.T) {
	s := startServer(t, Config{}, Services{})
	pub := connect(t, s, "pub")
	live := connect(t, s, "live")
	live.subscribe(QoS0, "r/#")
	pub.send(NewPublishPacket("r/2", []byte("two"), QoS2, 1, false, true))
	pub.expect(PUBREC)
	pub.send(NewPubRelPacket(1))
	pub.expect(PUBCOMP)
	if live.expectMessage("r/2", "two").Retain {
		t.Error("a live message has the retain flag")
	}

	sub := connect(t, s, "sub")
	sub.subscribe(QoS1, "r/#")
	m := sub.expectMessage("r/2", "two")
	if !m.Retain || m.Qos != QoS1 || m.MessageID == 0 {
		t.Errorf("retained message: retain %v, QoS %d, ID %d", m.Retain, m.Qos, m.MessageID)
	}

	pub.send(NewPublishPacket("r/2", nil, QoS0, 0, false, true))
	pub.expectNothing()
	if n := s.RetainedMessageCount(); n != 0 {
		t.Errorf("%d retained messages after the empty one", n)
	}
	late := connect(t, s, "late")
	late.subscribe(QoS0, "r/2")
	late.expectNothing()
}

func TestManyRetainedMessagesReachTheSubscriber(t *testing.T) {
	const count = 1000
	s := startServer(t, Config{MaxQueue: 5}, Services{})
	for i := range count {
		s.ApplyRetained(Message{Topic: "r/" + strconv.Itoa(i), Payload: []byte("x"), QoS: QoS1})
	}
	c := connect(t, s, "c")
	c.send(NewSubscribePacket([]string{"r/#"}, []byte{QoS1}, 1))
	c.expect(SUBACK)
	seen := map[string]bool{}
	for range count {
		m := c.expect(PUBLISH)
		seen[m.TopicName] = true
		c.send(NewPubAckPacket(m.MessageID))
	}
	if len(seen) != count {
		t.Errorf("%d different topics, want %d", len(seen), count)
	}
}

func TestWill(t *testing.T) {
	s := startServer(t, Config{}, Services{})
	sub := connect(t, s, "sub")
	sub.subscribe(QoS0, "will/#")

	polite := dial(t, s)
	polite.login(NewWillConnectPacket("polite", "will/polite", []byte("gone"), QoS0, false), ConnAccepted)
	polite.send(NewDisconnectPacket())
	polite.expectClosed()

	lost := dial(t, s)
	lost.login(NewWillConnectPacket("lost", "will/lost", nil, QoS0, false), ConnAccepted)
	_ = lost.Close()
	sub.expectMessage("will/lost", "") // an empty will is a message too
}

func TestTakeover(t *testing.T) {
	s := startServer(t, Config{}, Services{})
	first := connect(t, s, "same")
	first.subscribe(QoS0, "#")
	second := connect(t, s, "same")
	first.expectClosed()
	eventually(t, "old subscription removed", func() bool { return s.SubscriptionCount() == 0 })
	second.expectNothing()
	if n := s.ClientCount(); n != 1 {
		t.Errorf("%d clients, want 1", n)
	}
}

func TestKeepAlive(t *testing.T) {
	s := startServer(t, Config{}, Services{})
	c := dial(t, s)
	p := NewConnectPacket("quiet", "", nil, true)
	p.KeepAlive = 1
	c.login(p, ConnAccepted)
	start := time.Now()
	c.expectClosed()
	if d := time.Since(start); d < 1400*time.Millisecond {
		t.Errorf("closed after %v, before 1.5 times the keepalive", d)
	}
}
