package e2e

import (
	"crypto/tls"
	"errors"
	"io"
	"net"
	"strconv"
	"testing"
	"time"

	"github.com/eclipse/paho.golang/packets"
	paho5 "github.com/eclipse/paho.golang/paho"
	"github.com/gorilla/websocket"
)

// webSocketConn makes a net.Conn of a WebSocket.
type webSocketConn struct {
	*websocket.Conn
	message io.Reader
}

func (w *webSocketConn) Read(b []byte) (int, error) {
	for {
		if w.message == nil {
			_, message, err := w.NextReader()
			if err != nil {
				return 0, err
			}
			w.message = message
		}
		n, err := w.message.Read(b)
		if errors.Is(err, io.EOF) {
			w.message, err = nil, nil
		}
		if n > 0 || err != nil {
			return n, err
		}
	}
}

func (w *webSocketConn) Write(b []byte) (int, error) {
	return len(b), w.WriteMessage(websocket.BinaryMessage, b)
}

func (w *webSocketConn) SetDeadline(t time.Time) error {
	return errors.Join(w.SetReadDeadline(t), w.SetWriteDeadline(t))
}

// clientV5 is a Paho client for MQTT 5 that keeps what it receives.
type clientV5 struct {
	*paho5.Client
	t        *testing.T
	messages chan *paho5.Publish
	ended    chan byte // reason codes of DISCONNECT packets
	ack      *paho5.Connack
}

func (b *broker) dialV5(t *testing.T, transport string) net.Conn {
	t.Helper()
	config := &tls.Config{RootCAs: b.roots}
	var conn net.Conn
	var err error
	switch transport {
	case "tls":
		conn, err = tls.Dial("tcp", b.address("tls"), config)
	case "ws", "wss":
		dialer := &websocket.Dialer{Subprotocols: []string{"mqtt"}, TLSClientConfig: config}
		ws, _, dialError := dialer.Dial(transport+"://"+b.address(transport)+"/mqtt", nil) //nolint:bodyclose // Dial has read it
		conn, err = &webSocketConn{Conn: ws}, dialError
	default:
		conn, err = net.Dial("tcp", b.address("mqtt"))
	}
	if err != nil {
		t.Fatal(err)
	}
	return packets.NewThreadSafeConn(conn)
}

// tryV5 logs in as root with a clean start, unless change says something else.
func (b *broker) tryV5(t *testing.T, transport, id string, change func(p *paho5.Connect)) (*clientV5, error) {
	t.Helper()
	c := &clientV5{t: t, messages: make(chan *paho5.Publish, 1000), ended: make(chan byte, 1)}
	c.Client = paho5.NewClient(paho5.ClientConfig{
		Conn: b.dialV5(t, transport), PacketTimeout: waitTime,
		OnPublishReceived: []func(paho5.PublishReceived) (bool, error){func(m paho5.PublishReceived) (bool, error) {
			c.messages <- m.Packet
			return true, nil
		}},
		OnServerDisconnect: func(d *paho5.Disconnect) { c.ended <- d.ReasonCode },
	})
	connect := &paho5.Connect{
		ClientID: id, CleanStart: true, KeepAlive: 30, Properties: &paho5.ConnectProperties{},
		Username: "root", UsernameFlag: true, Password: []byte(b.password), PasswordFlag: true,
	}
	if change != nil {
		change(connect)
	}
	var err error
	c.ack, err = c.Connect(t.Context(), connect)
	if err == nil {
		t.Cleanup(func() { _ = c.Disconnect(&paho5.Disconnect{}) })
	}
	return c, err
}

func (b *broker) connectV5(t *testing.T, id string, change func(p *paho5.Connect)) *clientV5 {
	t.Helper()
	c, err := b.tryV5(t, "tcp", id, change)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func (c *clientV5) subscribe(id int, options paho5.SubscribeOptions) {
	c.t.Helper()
	p := &paho5.Subscribe{Subscriptions: []paho5.SubscribeOptions{options}}
	if id > 0 {
		p.Properties = &paho5.SubscribeProperties{SubscriptionIdentifier: &id}
	}
	ack, err := c.Subscribe(c.t.Context(), p)
	if err != nil || ack.Reasons[0] != options.QoS {
		c.t.Fatalf("subscribe to %s: %+v, %v", options.Topic, ack, err)
	}
}

func (c *clientV5) publish(p *paho5.Publish) {
	c.t.Helper()
	if _, err := c.Publish(c.t.Context(), p); err != nil {
		c.t.Fatal(err)
	}
}

func (c *clientV5) expect(topic, payload string, qos byte) *paho5.Publish {
	c.t.Helper()
	select {
	case m := <-c.messages:
		if m.Topic != topic || string(m.Payload) != payload || m.QoS != qos {
			c.t.Fatalf("received %s %q QoS %d, want %s %q QoS %d", m.Topic, m.Payload, m.QoS, topic, payload, qos)
		}
		return m
	case <-time.After(waitTime):
		c.t.Fatalf("no message on %s", topic)
		return nil
	}
}

func (c *clientV5) expectEnd(code byte) {
	c.t.Helper()
	select {
	case got := <-c.ended:
		if got != code {
			c.t.Fatalf("DISCONNECT code %#x, want %#x", got, code)
		}
	case <-time.After(waitTime):
		c.t.Fatal("no DISCONNECT from the broker")
	}
}

func lasting(p *paho5.Connect) {
	p.CleanStart, p.Properties.SessionExpiryInterval = false, new(uint32(600))
}

func TestBrokerV5(t *testing.T) {
	b := newBroker(t)
	b.createUser("ann")
	for name, test := range map[string]func(t *testing.T, b *broker){
		"transports": testTransportsV5, "both versions": testBothVersions, "access": testAccessV5,
		"session": testSessionV5, "will": testWillV5, "takeover": testTakeoverV5,
	} {
		t.Run(name, func(t *testing.T) { test(t, b) })
	}
}

func testTransportsV5(t *testing.T, b *broker) {
	const count = 300 // more than the Receive Maximum of the broker
	for _, transport := range []string{"tcp", "tls", "ws", "wss"} {
		t.Run(transport, func(t *testing.T) {
			c, err := b.tryV5(t, transport, "v5-"+transport, nil)
			if err != nil {
				t.Fatal(err)
			}
			topic := "v5/" + transport
			c.subscribe(0, paho5.SubscribeOptions{Topic: topic, QoS: 2})
			for qos := range byte(3) {
				for _, payload := range payloads(count) {
					p := &paho5.Publish{Topic: topic, QoS: qos, Payload: []byte(payload)}
					if _, err := c.PublishWithOptions(t.Context(), p, paho5.PublishOptions{Method: paho5.PublishMethod_AsyncSend}); err != nil {
						t.Fatal(err)
					}
				}
				for _, payload := range payloads(count) {
					c.expect(topic, payload, qos)
				}
			}
		})
	}
}

// Clients of both versions talk to each other. Properties reach only those that know them.
func testBothVersions(t *testing.T, b *broker) {
	old, current := b.connect(t, "both-old", nil), b.connectV5(t, "both-new", nil)
	old.subscribe("both/#", 1)
	current.subscribe(7, paho5.SubscribeOptions{Topic: "both/#", QoS: 1, NoLocal: true, RetainAsPublished: true})
	old.publish("both/old", 1, true, "from 3.1.1")
	old.expect("both/old", "from 3.1.1", 1, false)
	if m := current.expect("both/old", "from 3.1.1", 1); !m.Retain || *m.Properties.SubscriptionIdentifier != 7 {
		t.Errorf("message = %+v", m)
	}

	watcher := b.connectV5(t, "both-watcher", nil)
	watcher.subscribe(0, paho5.SubscribeOptions{Topic: "both/#", QoS: 2, RetainHandling: 2})
	properties := &paho5.PublishProperties{
		ContentType: "text/plain", ResponseTopic: "both/answer", CorrelationData: []byte{0, 255}, MessageExpiry: new(uint32(60)),
		TopicAlias: new(uint16(1)), User: paho5.UserProperties{{Key: "b", Value: "1"}, {Key: "a", Value: "2"}, {Key: "b", Value: "3"}},
	}
	current.publish(&paho5.Publish{Topic: "both/new", QoS: 2, Payload: []byte("first"), Properties: properties})
	current.publish(&paho5.Publish{QoS: 1, Payload: []byte("by alias"), Properties: &paho5.PublishProperties{TopicAlias: new(uint16(1))}})
	old.expect("both/new", "first", 1, false)
	old.expect("both/new", "by alias", 1, false)
	got := watcher.expect("both/new", "first", 2).Properties
	if got.ContentType != "text/plain" || got.ResponseTopic != "both/answer" || string(got.CorrelationData) != "\x00\xff" ||
		*got.MessageExpiry != 60 || got.TopicAlias != nil || len(got.User) != 3 || got.User[1] != properties.User[1] || got.User[2] != properties.User[2] {
		t.Errorf("properties = %+v", got)
	}
	watcher.expect("both/new", "by alias", 1)
	old.publish("both/end", 1, false, "end")
	current.expect("both/end", "end", 1) // nothing of its own came before
}

func testAccessV5(t *testing.T, b *broker) {
	for name, change := range map[string]func(p *paho5.Connect){
		"wrong password": func(p *paho5.Connect) { p.Password = []byte("wrong") },
		"no username":    func(p *paho5.Connect) { p.Username, p.UsernameFlag = "", false },
	} {
		if c, err := b.tryV5(t, "tcp", "v5-access", change); err == nil || c.ack == nil || c.ack.ReasonCode != 0x86 {
			t.Errorf("%s: CONNACK %+v, error %v", name, c.ack, err)
		}
	}
	ann := b.connectV5(t, "", func(p *paho5.Connect) { p.Username = "ann" })
	if ann.ack.Properties.AssignedClientID == "" || *ann.ack.Properties.TopicAliasMaximum != 10 || *ann.ack.Properties.ReceiveMaximum != 100 {
		t.Errorf("CONNACK properties = %+v", ann.ack.Properties)
	}
	answer, err := ann.Subscribe(t.Context(), &paho5.Subscribe{Subscriptions: []paho5.SubscribeOptions{{Topic: "ann/#", QoS: 1}, {Topic: "bob/#"}, {Topic: "a/#/b"}}})
	if answer == nil || string(answer.Reasons) != "\x01\x87\x8f" {
		t.Errorf("SUBACK = %+v, error %v", answer, err)
	}
	for _, qos := range []byte{1, 2} {
		response, err := ann.Publish(t.Context(), &paho5.Publish{Topic: "bob/a", QoS: qos, Payload: []byte("x")})
		if err == nil || response == nil || response.ReasonCode != 0x87 {
			t.Errorf("forbidden publish with QoS %d: %+v, error %v", qos, response, err)
		}
	}
	ann.publish(&paho5.Publish{Topic: "ann/a", QoS: 1, Payload: []byte("allowed")})
	ann.expect("ann/a", "allowed", 1)
}

// The session is used by both versions in turn.
func testSessionV5(t *testing.T, b *broker) {
	publisher := b.connect(t, "v5-session-publisher", nil)
	c := b.connectV5(t, "v5-session", lasting)
	c.subscribe(0, paho5.SubscribeOptions{Topic: "v5-session/#", QoS: 2})
	_ = c.Disconnect(&paho5.Disconnect{})
	for i, payload := range payloads(200) {
		publisher.publish("v5-session/a", byte(1+i%2), false, payload)
	}
	c = b.connectV5(t, "v5-session", func(p *paho5.Connect) { lasting(p); p.Properties.ReceiveMaximum = new(uint16(5)) })
	if !c.ack.SessionPresent {
		t.Error("the session is gone")
	}
	for i, payload := range payloads(200) {
		c.expect("v5-session/a", payload, byte(1+i%2))
	}
	_ = c.Disconnect(&paho5.Disconnect{})

	publisher.publish("v5-session/a", 1, false, "for 3.1.1")
	old := b.connect(t, "v5-session", nil) // clean: the session ends
	old.subscribe("v5-session/#", 1)
	old.expectNothingBefore("v5-session/end")
}

func testWillV5(t *testing.T, b *broker) {
	watcher := b.connectV5(t, "v5-will-watcher", nil)
	watcher.subscribe(0, paho5.SubscribeOptions{Topic: "v5-will/#", QoS: 1})
	withWill := func(id string, delay uint32) *clientV5 {
		return b.connectV5(t, id, func(p *paho5.Connect) {
			lasting(p)
			p.WillMessage = &paho5.WillMessage{Topic: "v5-will/" + id, Payload: []byte("gone"), QoS: 1}
			p.WillProperties = &paho5.WillProperties{WillDelayInterval: &delay, User: paho5.UserProperties{{Key: "k", Value: id}}}
		})
	}
	withWill("back", 1).TerminateConnectionForTest()
	time.Sleep(200 * time.Millisecond)
	withWill("back", 600)
	start := time.Now()
	withWill("late", 2).TerminateConnectionForTest()
	if m := watcher.expect("v5-will/late", "gone", 1); m.Properties.User.Get("k") != "late" { // nothing from "back" before
		t.Errorf("properties = %+v", m.Properties)
	}
	if took := time.Since(start); took < 2*time.Second {
		t.Errorf("the will came after %v", took)
	}
	_ = withWill("asks", 0).Disconnect(&paho5.Disconnect{ReasonCode: 4})
	watcher.expect("v5-will/asks", "gone", 1)
}

func testTakeoverV5(t *testing.T, b *broker) {
	first := b.connectV5(t, "v5-takeover", nil)
	second := b.connect(t, "v5-takeover", nil)
	first.expectEnd(0x8E)
	if !second.IsConnected() {
		t.Error("the wrong connection was closed")
	}
	b.connectV5(t, "v5-takeover", nil)
}

func TestRestartV5(t *testing.T) {
	b := newBroker(t)
	stays := map[string]*clientV5{}
	for _, transport := range []string{"tcp", "tls", "ws", "wss"} {
		c, err := b.tryV5(t, transport, "stays-"+transport, lasting)
		if err != nil {
			t.Fatal(err)
		}
		stays[transport] = c
	}
	stays["tcp"].subscribe(300, paho5.SubscribeOptions{Topic: "restart/#", QoS: 2, RetainAsPublished: true})
	away := b.connectV5(t, "away", lasting)
	away.subscribe(0, paho5.SubscribeOptions{Topic: "restart/#", QoS: 1})
	_ = away.Disconnect(&paho5.Disconnect{})
	b.connectV5(t, "vanished", func(p *paho5.Connect) {
		lasting(p)
		p.WillMessage = &paho5.WillMessage{Topic: "restart/will", Payload: []byte("gone"), QoS: 1}
		p.WillProperties = &paho5.WillProperties{WillDelayInterval: new(uint32(3))}
	}).TerminateConnectionForTest()
	publisher := b.connectV5(t, "publisher", nil)
	publisher.publish(&paho5.Publish{Topic: "restart/a", QoS: 1, Retain: true, Payload: []byte("before"), Properties: &paho5.PublishProperties{
		MessageExpiry: new(uint32(600)), User: paho5.UserProperties{{Key: "k", Value: "v"}},
	}})
	stays["tcp"].expect("restart/a", "before", 1)

	start := time.Now()
	b.stop()
	if took := time.Since(start); took > 5*time.Second {
		t.Errorf("the broker took %v to stop", took)
	}
	for transport, c := range stays {
		t.Log(transport)
		c.expectEnd(0x8B)
	}
	b.start()

	c := b.connectV5(t, "stays-tcp", lasting)
	if m := c.expect("restart/will", "gone", 1); *m.Properties.SubscriptionIdentifier != 300 {
		t.Errorf("properties = %+v", m.Properties)
	}
	away = b.connectV5(t, "away", lasting)
	if !away.ack.SessionPresent {
		t.Error("the session did not survive the restart")
	}
	check := func(m *paho5.Publish) {
		t.Helper()
		if left := m.Properties.MessageExpiry; left == nil || *left >= 600 || *left < 500 || m.Properties.User.Get("k") != "v" {
			t.Errorf("properties after the restart = %+v", m.Properties)
		}
	}
	check(away.expect("restart/a", "before", 1))
	late := b.connectV5(t, "late", nil)
	late.subscribe(0, paho5.SubscribeOptions{Topic: "restart/a", QoS: 1})
	check(late.expect("restart/a", "before", 1))
	for i := range 3 {
		late.publish(&paho5.Publish{Topic: "restart/b", QoS: byte(i), Payload: []byte(strconv.Itoa(i))})
		c.expect("restart/b", strconv.Itoa(i), byte(i))
	}
}
