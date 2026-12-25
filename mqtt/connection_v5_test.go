package mqtt

import (
	"context"
	"errors"
	"log"
	"log/slog"
	"math"
	"net"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func connectV5(id string, clean bool, change ...func(p *Packet)) *Packet {
	p := NewConnectPacket(id, "", nil, clean)
	p.ProtocolVersion = protocolLevel5
	for _, f := range change {
		f(p)
	}
	return p
}

func expiresAfter(seconds uint32) func(p *Packet) {
	return func(p *Packet) { p.Properties.SessionExpiry = new(seconds) }
}

func withWill(name string, retain bool, properties Properties) func(p *Packet) {
	return func(p *Packet) {
		p.WillTopic, p.WillMessage, p.WillRetain, p.WillProperties = name, []byte("gone"), retain, properties
	}
}

// loginV5 returns the CONNACK of an accepted client too.
func loginV5(t testing.TB, s *Server, p *Packet) (*testClient, *Packet) {
	t.Helper()
	c := dial(t, s)
	c.version = protocolLevel5
	c.send(p)
	ack := c.expect(CONNACK)
	if ack.ReturnCode != ReasonSuccess {
		t.Fatalf("CONNACK code %#x", ack.ReturnCode)
	}
	return c, ack
}

// loginWebSocketV5 needs a server with a WebSocket listener.
func loginWebSocketV5(t *testing.T, s *Server, p *Packet) *testClient {
	t.Helper()
	conn, _, err := websocket.DefaultDialer.Dial("ws://"+s.Addrs()[1].String()+"/mqtt", nil) //nolint:bodyclose // Dial has read it
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	c := &testClient{t: t, Conn: &webSocketConn{Conn: conn}, version: protocolLevel5}
	c.send(p)
	c.expectCode(CONNACK, ReasonSuccess)
	return c
}

func (c *testClient) expectDisconnect(code byte) {
	c.t.Helper()
	if got := c.expect(DISCONNECT).ReturnCode; got != code {
		c.t.Fatalf("DISCONNECT code = %#x, want %#x", got, code)
	}
	c.expectClosed()
}

func (c *testClient) expectCode(packetType, code byte) {
	c.t.Helper()
	if got := c.expect(packetType).ReturnCode; got != code {
		c.t.Fatalf("code of packet type %d = %#x, want %#x", packetType, got, code)
	}
}

func (c *testClient) expectCodes(packetType byte, codes ...byte) {
	c.t.Helper()
	if got := c.expect(packetType).QoSs; string(got) != string(codes) {
		c.t.Fatalf("codes of packet type %d = %x, want %x", packetType, got, codes)
	}
}

// ask sends a SUBSCRIBE with options for one filter and returns its code.
func (c *testClient) ask(filter string, qos byte, options SubscribeOptions, ids ...uint32) byte {
	c.t.Helper()
	p := NewSubscribePacket([]string{filter}, []byte{qos}, 1)
	p.Options, p.Properties.SubscriptionIDs = []SubscribeOptions{options}, ids
	c.send(p)
	return c.expect(SUBACK).QoSs[0]
}

func publishV5(name, payload string, qos byte, id uint16, properties Properties) *Packet {
	p := NewPublishPacket(name, []byte(payload), qos, id, false, false)
	p.Properties = properties
	return p
}

func TestRefusedConnectV5(t *testing.T) {
	auth := newFakeAuth()
	auth.set("ann", "will/ok", true)
	login := func(name, password string) func(p *Packet) {
		return func(p *Packet) { p.Username, p.Password = name, []byte(password) }
	}
	s := startServer(t, Config{MaxPacketSize: 1000}, Services{Authenticator: auth, Authorizer: auth})
	open := startServer(t, Config{}, Services{})
	open.config.RetainAvailable = false
	broken := newFakeAuth()
	broken.broken = errors.New("database is away")
	away := startServer(t, Config{}, Services{Authenticator: broken, Authorizer: broken})
	malformed := encode(t, connectV5("c", true))
	malformed[9] |= flagReserved
	for name, test := range map[string]struct {
		server *Server
		raw    []byte
		code   byte
	}{
		"malformed, MQTT-3.1.2-3":        {open, malformed, ReasonMalformedPacket},
		"needless length bytes":          {open, append([]byte{0x10, 0x8E, 0x00}, encode(t, connectV5("c", true))[2:]...), ReasonMalformedPacket},
		"enhanced authentication":        {open, encode(t, connectV5("c", true, func(p *Packet) { p.Properties.AuthMethod = new("SCRAM") })), ReasonBadAuthMethod},
		"password without a username":    {open, encode(t, connectV5("c", true, login("", "secret"))), ReasonBadUsernameOrPassword},
		"long client ID, MQTT-3.1.3-8":   {open, encode(t, connectV5(strings.Repeat("x", 256), true)), ReasonClientIDNotValid},
		"retained will, MQTT-3.2.2-13":   {open, encode(t, connectV5("c", true, withWill("w", true, Properties{}))), ReasonRetainNotSupported},
		"will topic with a wildcard":     {open, encode(t, connectV5("c", true, withWill("w/#", false, Properties{}))), ReasonTopicNameInvalid},
		"wrong password":                 {s, encode(t, connectV5("c", true, login("ann", "wrong"))), ReasonBadUsernameOrPassword},
		"anonymous":                      {s, encode(t, connectV5("c", true)), ReasonNotAuthorized},
		"will without a right":           {s, encode(t, connectV5("c", true, login("ann", "secret"), withWill("will/no", false, Properties{}))), ReasonNotAuthorized},
		"login check fails":              {away, encode(t, connectV5("c", true, login("ann", "secret"))), ReasonServerUnavailable},
		"token without a username, open": {open, encode(t, connectV5("", true, login("", "token"))), ReasonBadUsernameOrPassword},
	} {
		t.Run(name, func(t *testing.T) {
			c := dial(t, test.server)
			c.version = protocolLevel5
			c.sendRaw(test.raw...)
			ack := c.expect(CONNACK)
			if ack.ReturnCode != test.code || ack.ConnectFlags != 0 { // MQTT-3.2.2-6
				t.Errorf("CONNACK code %#x, flags %d, want code %#x", ack.ReturnCode, ack.ConnectFlags, test.code)
			}
			c.expectClosed() // MQTT-3.2.2-7
		})
	}
	t.Run("no packet fits", func(t *testing.T) {
		c := dial(t, open)
		c.send(connectV5("c", true, func(p *Packet) { p.Properties.MaximumPacketSize = 4 }))
		c.expectClosed()
		eventually(t, "client removed", func() bool { return open.ClientCount() == 0 })
	})
	t.Run("another user", func(t *testing.T) {
		loginV5(t, s, connectV5("same", false, login("ann", "secret"), expiresAfter(60)))
		c := dial(t, s)
		c.version = protocolLevel5
		c.send(connectV5("same", true, login("mallory", "secret")))
		c.expectCode(CONNACK, ReasonClientIDNotValid)
	})
}

func TestConnAckV5(t *testing.T) {
	const hour = 3600
	for name, test := range map[string]struct {
		setting time.Duration
		change  func(p *Packet)
		want    uint32 // session expiry in CONNACK, 0 is none
	}{
		"nothing asked":                  {time.Hour, func(*Packet) {}, 0},
		"less than the setting":          {time.Hour, expiresAfter(hour), 0},
		"more than the setting":          {time.Hour, expiresAfter(hour + 1), hour},
		"forever":                        {time.Hour, expiresAfter(neverExpires), hour},
		"forever without a setting":      {0, expiresAfter(neverExpires), 0},
		"a setting that no packet holds": {200 * 365 * 24 * time.Hour, expiresAfter(neverExpires), 0},
	} {
		t.Run(name, func(t *testing.T) {
			s := startServer(t, Config{MaxPacketSize: 1000, Sessions: Sessions{Expiry: test.setting}}, Services{})
			c, ack := loginV5(t, s, connectV5("", false, test.change)) // an empty ID is fine without Clean Start
			p := ack.Properties
			got := uint32(0)
			if p.SessionExpiry != nil {
				got = *p.SessionExpiry
			}
			if got != test.want || p.ReceiveMaximum != maxInflight || p.TopicAliasMaximum != maxTopicAlias || p.MaximumPacketSize != 1003 || p.RetainUnavailable {
				t.Errorf("CONNACK properties = %+v, session expiry %d, want %d", p, got, test.want)
			}
			if s.sessionOf(p.AssignedClientID) == nil { // MQTT-3.1.3-7
				t.Errorf("the assigned client ID %q has no session", p.AssignedClientID)
			}
			c.expectNothing()
		})
	}

	t.Run("the packet size is exact", func(t *testing.T) {
		s := startServer(t, Config{MaxPacketSize: 1000}, Services{})
		s.config.RetainAvailable = false
		c, ack := loginV5(t, s, connectV5("c", true))
		if ack.Properties.AssignedClientID != "" || !ack.Properties.RetainUnavailable {
			t.Errorf("CONNACK properties = %+v", ack.Properties)
		}
		largest := publishV5("t", strings.Repeat("x", 996), QoS0, 0, Properties{})
		c.send(largest)
		if n := len(encode(t, largest)); n != int(ack.Properties.MaximumPacketSize) {
			t.Fatalf("the test packet has %d bytes", n)
		}
		c.expectNothing()
		c.send(publishV5("t", strings.Repeat("x", 997), QoS0, 0, Properties{}))
		c.expectDisconnect(ReasonPacketTooLarge)
	})
}

// Each case is one wrong packet, or the last of a few, and the code of the DISCONNECT for it.
func TestErrorsEndTheConnectionV5(t *testing.T) {
	s := startServer(t, Config{}, Services{})
	noRetain := startServer(t, Config{}, Services{})
	noRetain.config.RetainAvailable = false
	text := func(packetType byte, body ...byte) []byte { return frame(packetType, body...) }
	v5 := func(p *Packet) []byte {
		p.ProtocolVersion = protocolLevel5
		return encode(t, p)
	}
	noLocal := func(filter string) []byte {
		p := NewSubscribePacket([]string{filter}, []byte{0}, 1)
		p.Options = []SubscribeOptions{{NoLocal: true}}
		return v5(p)
	}
	retained := NewPublishPacket("t", nil, QoS0, 0, false, true)
	for name, test := range map[string]struct {
		server *Server
		raw    []byte
		code   byte
	}{
		"second CONNECT, MQTT-3.1.0-2":                 {s, v5(connectV5("c", true)), ReasonProtocolError},
		"CONNACK from a client":                        {s, v5(NewConnAckPacket(false, 0)), ReasonProtocolError},
		"AUTH without a method":                        {s, v5(&Packet{PacketType: AUTH, ReturnCode: ReasonReauthenticate}), ReasonProtocolError},
		"packet type 0":                                {s, []byte{0, 0}, ReasonMalformedPacket},
		"wildcard in a topic, MQTT-3.3.2-2":            {s, v5(NewPublishPacket("a/#", nil, 0, 0, false, false)), ReasonTopicNameInvalid},
		"no topic and no alias, MQTT-3.3.2-1":          {s, v5(NewPublishPacket("", nil, 0, 0, false, false)), ReasonProtocolError},
		"QoS 3, MQTT-3.3.1-4":                          {s, []byte{0x36, 5, 0, 1, 'a', 0, 0}, ReasonMalformedPacket},
		"alias 0, MQTT-3.3.2-8":                        {s, text(PUBLISH, 0, 1, 'a', 3, propTopicAlias, 0, 0), ReasonTopicAliasInvalid},
		"alias over the maximum, MQTT-3.3.2-9":         {s, v5(publishV5("a", "", 0, 0, Properties{TopicAlias: maxTopicAlias + 1})), ReasonTopicAliasInvalid},
		"unknown alias":                                {s, v5(publishV5("", "", 0, 0, Properties{TopicAlias: 1})), ReasonProtocolError},
		"subscription ID in PUBLISH, MQTT-3.3.4-6":     {s, v5(publishV5("a", "", 0, 0, Properties{SubscriptionIDs: []uint32{1}})), ReasonProtocolError},
		"retained message, MQTT-3.2.2-14":              {noRetain, v5(retained), ReasonRetainNotSupported},
		"no filter, MQTT-3.8.3-2":                      {s, v5(NewSubscribePacket(nil, nil, 1)), ReasonProtocolError},
		"No Local on a shared filter, MQTT-3.8.3-4":    {s, noLocal("$share/g/t"), ReasonProtocolError},
		"reserved subscribe option, MQTT-3.8.3-5":      {s, text(SUBSCRIBE, 0, 1, 0, 0, 1, 'a', 0x40), ReasonMalformedPacket},
		"nothing to unsubscribe, MQTT-3.10.3-2":        {s, v5(NewUnsubscribePacket(nil, 1)), ReasonProtocolError},
		"DISCONNECT keeps a session without an expiry": {s, v5(&Packet{PacketType: DISCONNECT, Properties: Properties{SessionExpiry: new(uint32(1))}}), ReasonProtocolError},
	} {
		t.Run(name, func(t *testing.T) {
			c, _ := loginV5(t, test.server, connectV5("bad", true))
			c.sendRaw(test.raw...)
			c.expectDisconnect(test.code)
		})
	}
}

func TestKeepAliveV5(t *testing.T) {
	s := startServer(t, Config{WSAddr: "127.0.0.1:0"}, Services{})
	keepAlive := func(p *Packet) { p.KeepAlive = 1 }
	tcp, _ := loginV5(t, s, connectV5("tcp", true, keepAlive))
	ws := loginWebSocketV5(t, s, connectV5("ws", true, keepAlive))
	half := loginWebSocketV5(t, s, connectV5("half", true, keepAlive))
	frame := []byte{0x82, 0x82, 0, 0, 0, 0, 0xC0} // announces two bytes and has one
	if _, err := half.Conn.(*webSocketConn).NetConn().Write(frame); err != nil {
		t.Fatal(err)
	}
	for _, c := range []*testClient{tcp, ws, half} {
		c.expectDisconnect(ReasonKeepAliveTimeout) // MQTT-3.1.2-22
	}
}

func TestTopicAlias(t *testing.T) {
	s := startServer(t, Config{}, Services{})
	sub := connect(t, s, "sub")
	sub.subscribe(QoS0, "#")
	c, _ := loginV5(t, s, connectV5("c", true))
	for _, step := range []struct {
		topic string
		alias uint16
		want  string
	}{{"a", 1, "a"}, {"b", maxTopicAlias, "b"}, {"", 1, "a"}, {"c", 1, "c"}, {"", 1, "c"}, {"", maxTopicAlias, "b"}} {
		c.send(publishV5(step.topic, "x", QoS0, 0, Properties{TopicAlias: step.alias}))
		sub.expectMessage(step.want, "x")
	}
	c.leaveV5(s, 0)
	c, _ = loginV5(t, s, connectV5("c", false)) // MQTT-3.3.2-7
	c.send(publishV5("", "x", QoS0, 0, Properties{TopicAlias: 1}))
	c.expectDisconnect(ReasonProtocolError)
}

func (c *testClient) leaveV5(s *Server, code byte) {
	c.t.Helper()
	before := s.ClientCount()
	c.send(&Packet{PacketType: DISCONNECT, ReturnCode: code})
	c.expectClosed()
	eventually(c.t, "client removed", func() bool { return s.ClientCount() < before })
}

func TestPropertiesReachTheReceivers(t *testing.T) {
	s := startServer(t, Config{}, Services{})
	new5, _ := loginV5(t, s, connectV5("new", true))
	old := connect(t, s, "old")
	old.subscribe(QoS1, "t")
	if code := new5.ask("t", QoS1, SubscribeOptions{}, 7); code != ReasonGrantedQoS1 {
		t.Fatalf("SUBACK code %#x", code)
	}
	if code := new5.ask("+", QoS0, SubscribeOptions{}, 300); code != ReasonSuccess {
		t.Fatalf("SUBACK code %#x", code)
	}

	raw := "\x01\x01" + "\x26\x00\x01b\x00\x012" + "\x08\x00\x01r" + "\x26\x00\x01a\x00\x011" + "\x09\x00\x02\x00\xff" + "\x03\x00\x01j"
	pub, _ := loginV5(t, s, connectV5("pub", true))
	pub.send(publishV5("t", "x", QoS1, 9, Properties{MessageExpiry: new(uint32(60)), TopicAlias: 2, Raw: []byte(raw)}))
	pub.expectCode(PUBACK, ReasonSuccess)

	m := new5.expectMessage("t", "x")
	ids := m.Properties.SubscriptionIDs
	if string(m.Properties.Raw) != raw || m.Properties.TopicAlias != 0 || *m.Properties.MessageExpiry != 60 {
		t.Errorf("properties = %+v", m.Properties)
	}
	if len(ids) != 2 || ids[0]+ids[1] != 307 { // MQTT-3.3.4-4, in any order
		t.Errorf("subscription identifiers = %v", ids)
	}
	old.expectMessage("t", "x") // the parser refuses anything that 3.1.1 does not have
	new5.expectNothing()
	old.expectNothing()
}

func TestSecondsLeft(t *testing.T) {
	now := time.Now()
	for left, want := range map[time.Duration]uint32{
		-time.Second: 0, 0: 0, 1: 1, time.Second: 1, 1500 * time.Millisecond: 2, math.MaxUint32 * time.Second: math.MaxUint32, math.MaxUint32*time.Second + 1: math.MaxUint32,
	} {
		if got := (&Message{ValidUntil: now.Add(left)}).secondsLeft(now); got == nil || *got != want {
			t.Errorf("%v: %v seconds, want %d", left, got, want)
		}
	}
	if got := (&Message{}).secondsLeft(now); got != nil {
		t.Errorf("%d seconds without an expiry", *got)
	}
}

// MQTT-3.3.2-6: the waiting time of the message goes off its expiry.
func TestWaitingTimeCounts(t *testing.T) {
	s := startServer(t, Config{}, Services{})
	c, _ := loginV5(t, s, connectV5("c", false, expiresAfter(600)))
	c.ask("t", QoS1, SubscribeOptions{})
	c.leaveV5(s, 0)
	m := Message{Topic: "t", Payload: []byte("x"), QoS: QoS1, Retain: true, Timestamp: time.Now().Add(-40 * time.Second)}
	m.expireAfter(new(uint32(60)))
	if err := s.publish(nil, m); err != nil {
		t.Fatal(err)
	}
	c, ack := loginV5(t, s, connectV5("c", false, expiresAfter(600)))
	if ack.ConnectFlags != 1 {
		t.Error("no session present")
	}
	check := func(m *Packet) {
		t.Helper()
		if left := m.Properties.MessageExpiry; left == nil || *left < 15 || *left > 20 {
			t.Errorf("message expiry = %v", m.Properties.MessageExpiry)
		}
		c.send(NewPubAckPacket(m.MessageID))
	}
	check(c.expectMessage("t", "x"))
	c.ask("t", QoS1, SubscribeOptions{})
	check(c.expectMessage("t", "x")) // the retained one
}

func TestDeniedPublishV5(t *testing.T) {
	auth := newFakeAuth()
	auth.set("ann", "ok", true)
	s := startServer(t, Config{}, Services{Authenticator: auth, Authorizer: auth})
	c, _ := loginV5(t, s, connectV5("c", true, func(p *Packet) { p.Username, p.Password = "ann", []byte("secret") }))
	c.ask("ok", QoS0, SubscribeOptions{})
	c.send(NewPublishPacket("no", nil, QoS0, 0, false, false))
	c.expectNothing()
	c.send(NewPublishPacket("no", nil, QoS1, 1, false, false))
	c.expectCode(PUBACK, ReasonNotAuthorized)
	for _, name := range []string{"no", ""} { // an alias gives no right to its topic
		c.send(publishV5(name, "x", QoS1, 1, Properties{TopicAlias: 1}))
		c.expectCode(PUBACK, ReasonNotAuthorized)
	}
	for range maxInflight + 1 { // a refused message does not count as unfinished
		c.send(NewPublishPacket("no", nil, QoS2, 2, false, false))
		c.expectCode(PUBREC, ReasonNotAuthorized)
	}
	c.send(NewPublishPacket("ok", []byte("x"), QoS2, 2, false, false)) // the ID is free
	c.expectMessage("ok", "x")
	c.expectCode(PUBREC, ReasonSuccess)
	c.send(NewPubRelPacket(2))
	c.expectCode(PUBCOMP, ReasonSuccess)
	c.send(NewPubRelPacket(2))
	c.expectCode(PUBCOMP, ReasonPacketIDNotFound)
}

func TestReceiveMaximumOfTheServer(t *testing.T) {
	s := startServer(t, Config{}, Services{})
	full := func() *testClient {
		c, _ := loginV5(t, s, connectV5("c", false, expiresAfter(60)))
		for id := range uint16(maxInflight) {
			c.send(NewPublishPacket("t", nil, QoS2, id+1, id > 0, false))
			c.expectCode(PUBREC, ReasonSuccess)
		}
		c.send(NewPublishPacket("t", nil, QoS2, 5, true, false)) // a repeat is not one more
		c.expectCode(PUBREC, ReasonSuccess)
		c.send(NewPublishPacket("t", nil, QoS0, 0, false, false))
		c.expectNothing()
		return c
	}
	c := full()
	c.send(NewPubRelPacket(1))
	c.expectCode(PUBCOMP, ReasonSuccess)
	c.send(NewPublishPacket("t", nil, QoS1, 1, false, false))
	c.expectCode(PUBACK, ReasonSuccess)
	c.send(NewPublishPacket("t", nil, QoS2, 500, false, false)) // PUBREL has made a place for a new ID
	c.expectCode(PUBREC, ReasonSuccess)
	for _, qos := range []byte{QoS1, QoS2} {
		c.send(NewPublishPacket("t", nil, qos, 1000, false, false))
		c.expectDisconnect(ReasonReceiveMaximumExceeded) // MQTT-3.3.4-7
		eventually(t, "client removed", func() bool { return s.ClientCount() == 0 })
		c = full() // the count starts again with each connection
	}
}

func TestReceiveMaximumOfTheClient(t *testing.T) {
	s := startServer(t, Config{}, Services{})
	c, _ := loginV5(t, s, connectV5("c", true, func(p *Packet) { p.Properties.ReceiveMaximum = 1 }))
	c.ask("t", QoS2, SubscribeOptions{})
	for i := range 4 {
		publishQoS(t, s, "t", strconv.Itoa(i), QoS2)
	}
	publishQoS(t, s, "t", "live", QoS0)
	first := c.expectMessage("t", "0")
	c.expectMessage("t", "live") // MQTT-3.3.4-10
	c.expectNothing()            // MQTT-3.3.4-9
	c.send(withReason(NewPubRecPacket(first.MessageID), ReasonQuotaExceeded))
	second := c.expectMessage("t", "1") // no PUBREL for a refused message
	c.send(NewPubRecPacket(second.MessageID))
	c.expectCode(PUBREL, ReasonSuccess)
	c.send(NewPubRecPacket(second.MessageID)) // once more
	c.expectCode(PUBREL, ReasonSuccess)
	c.expectNothing()
	c.send(withReason(NewPubCompPacket(second.MessageID), ReasonPacketIDNotFound))
	third := c.expectMessage("t", "2")
	c.send(NewPubRecPacket(9999))
	c.expectCode(PUBREL, ReasonPacketIDNotFound)
	c.send(NewPubRecPacket(third.MessageID))
	c.expect(PUBREL)
	c.send(NewPubCompPacket(third.MessageID))
	c.expectMessage("t", "3")
}

// MQTT-3.1.2-24 and MQTT-3.1.2-25: too large counts as delivered.
func TestPacketSizeOfTheClient(t *testing.T) {
	s := startServer(t, Config{}, Services{})
	small := func(size uint32) *testClient {
		c, _ := loginV5(t, s, connectV5("c", false, expiresAfter(60), func(p *Packet) {
			p.Properties.MaximumPacketSize, p.Properties.ReceiveMaximum = size, 1
		}))
		return c
	}
	c := small(50)
	c.ask("t", QoS1, SubscribeOptions{})
	large := strings.Repeat("x", 100)
	for _, qos := range []byte{QoS0, QoS1, QoS1} {
		publishQoS(t, s, "t", large, qos)
	}
	publishQoS(t, s, "t", strings.Repeat("y", 30), QoS1)
	c.expectMessage("t", strings.Repeat("y", 30))
	c.vanish(s)
	publishQoS(t, s, "t", large, QoS1)
	publishQoS(t, s, "t", "z", QoS1)
	c = small(20) // the message that was sent before is too large now, and so is a waiting one
	c.send(NewPubAckPacket(c.expectMessage("t", "z").MessageID))
	c.expectNothing()
	if n := s.sessionMemory.used(""); n != 0 {
		t.Errorf("%d bytes for messages that nobody gets", n)
	}
	c.send(NewSubscribePacket(make([]string, 0), nil, 1))
	c.expectDisconnect(ReasonProtocolError)

	c = small(20)
	filters := strings.Split(strings.Repeat("f,", 30)+"f", ",")
	c.send(NewSubscribePacket(filters, make([]byte, len(filters)), 1))
	c.expectDisconnect(ReasonPacketTooLarge) // the SUBACK does not fit
}

func TestSubscribeCodesV5(t *testing.T) {
	auth := newFakeAuth()
	for _, filter := range []string{"a", "b", "$share/g/a"} {
		auth.set("ann", filter, true)
	}
	store := newSessionStore()
	s := startServer(t, Config{}, Services{Authenticator: auth, Authorizer: auth, Sessions: store})
	c, _ := loginV5(t, s, connectV5("c", false, expiresAfter(60), func(p *Packet) { p.Username, p.Password = "ann", []byte("secret") }))
	c.send(NewSubscribePacket([]string{"a", "no", "a/#/b", "b", "$share/g/a"}, []byte{0, 1, 1, 2, 1}, 1))
	c.expectCodes(SUBACK, ReasonSuccess, ReasonNotAuthorized, ReasonTopicFilterInvalid, ReasonGrantedQoS2, ReasonGrantedQoS1)
	c.send(NewUnsubscribePacket([]string{"b", "b", "never", "", "a"}, 2))
	c.expectCodes(UNSUBACK, ReasonSuccess, ReasonNoSubscriptionExisted, ReasonNoSubscriptionExisted, ReasonTopicFilterInvalid, ReasonSuccess)
	if n := s.SubscriptionCount(); n != 1 {
		t.Errorf("%d subscriptions, want 1", n)
	}

	// The store fails: both answers say so, and the connection stays.
	store.fail(errors.New("database is away"))
	c.send(NewSubscribePacket([]string{"a", "no"}, []byte{0, 0}, 3))
	c.expectCodes(SUBACK, ReasonUnspecifiedError, ReasonNotAuthorized)
	c.send(NewUnsubscribePacket([]string{"$share/g/a", "a"}, 4))
	c.expectCodes(UNSUBACK, ReasonUnspecifiedError, ReasonNoSubscriptionExisted)
	store.fail(nil)
	if n := s.SubscriptionCount(); n != 1 {
		t.Errorf("%d subscriptions after the store error, want 1", n)
	}
}

func TestTooManySubscriptionsV5(t *testing.T) {
	s := startServer(t, Config{}, Services{})
	c, _ := loginV5(t, s, connectV5("c", true))
	subs := make([]Subscription, maxSubscriptions)
	for i := range subs {
		subs[i].Filter = strconv.Itoa(i)
	}
	subscribeWith(t, s, "c", subs...)
	c.send(NewSubscribePacket([]string{"one more", "7"}, []byte{0, 0}, 1))
	c.expectCodes(SUBACK, ReasonQuotaExceeded, ReasonSuccess)
}

func TestRetainHandling(t *testing.T) {
	s := startServer(t, Config{}, Services{})
	c, _ := loginV5(t, s, connectV5("c", true))
	publish := NewPublishPacket("r", []byte("x"), QoS0, 0, false, true)
	publish.Properties.Raw = []byte("\x03\x00\x01j")
	c.send(publish)
	for i, step := range []struct {
		handling byte
		want     bool
	}{{2, false}, {1, false}, {0, true}, {0, true}} { // MQTT-3.3.1-9 to MQTT-3.3.1-11
		if code := c.ask("r", QoS1, SubscribeOptions{RetainHandling: step.handling}, 5); code != ReasonGrantedQoS1 {
			t.Fatalf("SUBACK code %#x", code)
		}
		if step.want {
			m := c.expectMessage("r", "x")
			if !m.Retain || string(m.Properties.Raw) != "\x03\x00\x01j" || len(m.Properties.SubscriptionIDs) != 1 {
				t.Errorf("step %d: %+v", i, m)
			}
		}
		c.expectNothing()
	}
	if c.ask("+", QoS0, SubscribeOptions{RetainHandling: 1}); c.expectMessage("r", "x").Qos != QoS0 { // a new subscription
		t.Error("wrong QoS")
	}
	c.ask("#", QoS0, SubscribeOptions{NoLocal: true}) // MQTT-3.8.3-3
	c.expectNothing()

	twice := NewSubscribePacket([]string{"r/#", "r/#"}, []byte{0, 0}, 1)
	twice.Options = []SubscribeOptions{{RetainHandling: 1}, {RetainHandling: 1}}
	c.send(twice)
	c.expectCodes(SUBACK, 0, 0)
	c.expectMessage("r", "x") // the second filter was there already
	c.expectNothing()
}

func TestOptionsOfASubscribePacket(t *testing.T) {
	s := startServer(t, Config{}, Services{})
	c, _ := loginV5(t, s, connectV5("c", true))
	c.ask("own", QoS0, SubscribeOptions{NoLocal: true})
	c.ask("flag", QoS0, SubscribeOptions{RetainAsPublished: true})
	for _, name := range []string{"own", "flag"} {
		c.send(NewPublishPacket(name, []byte("x"), QoS0, 0, false, true))
	}
	if m := c.expectMessage("flag", "x"); !m.Retain {
		t.Error("the retain flag is gone")
	}
	c.expectNothing()
}

func TestWhyTheConnectionEndsV5(t *testing.T) {
	auth := newFakeAuth()
	auth.set("ann", "will/c", true)
	auth.set("ann", "boom", true)
	auth.set("mallory", "will/#", true)
	s := startServer(t, Config{MaxQueue: 1}, Services{Authenticator: auth, Authorizer: auth})
	watcher := dial(t, s)
	watcher.login(NewConnectPacket("watcher", "mallory", []byte("secret"), true), ConnAccepted)
	watcher.subscribe(QoS0, "will/#")
	login := func() *testClient {
		c, _ := loginV5(t, s, connectV5("c", true, withWill("will/c", false, Properties{Raw: []byte("\x01\x01")}), func(p *Packet) {
			p.Username, p.Password = "ann", []byte("secret")
		}))
		return c
	}

	c := login()
	if list := s.ListClients(); len(list) != 2 || list[0].ProtocolVersion+list[1].ProtocolVersion != 4+5 {
		t.Errorf("clients = %+v", list)
	}
	if !s.DisconnectClient("c") {
		t.Fatal("no client")
	}
	c.expectDisconnect(ReasonAdministrativeAction)
	watcher.expectMessage("will/c", "gone")

	c = login()
	next := login()
	c.expectDisconnect(ReasonSessionTakenOver) // MQTT-3.1.4-3
	watcher.expectMessage("will/c", "gone")
	next.leaveV5(s, ReasonDisconnectWithWill)
	watcher.expectMessage("will/c", "gone")
	login().leaveV5(s, ReasonSuccess) // MQTT-3.14.4-3
	watcher.expectNothing()

	auth.mu.Lock()
	auth.panicOn = "boom"
	auth.mu.Unlock()
	c = login()
	c.send(NewPublishPacket("boom", nil, QoS0, 0, false, false))
	c.expectDisconnect(ReasonUnspecifiedError)
	watcher.expectMessage("will/c", "gone")

	c = login()
	s.RemoveUser("ann")
	c.expectDisconnect(ReasonNotAuthorized)
}

func TestSlowClientV5(t *testing.T) {
	s := startServer(t, Config{MaxQueue: 1}, Services{})
	c, _ := loginV5(t, s, connectV5("c", true, func(p *Packet) { p.Properties.ReceiveMaximum = 1 }))
	c.ask("t", QoS1, SubscribeOptions{})
	for range 3 {
		publishQoS(t, s, "t", "x", QoS1)
	}
	c.expectMessage("t", "x")
	c.expectDisconnect(ReasonQuotaExceeded)
}

// logCounter counts the records with one message and drops all records.
type logCounter struct {
	slog.Handler
	message string
	count   atomic.Int64
}

func (l *logCounter) Enabled(context.Context, slog.Level) bool { return true }

func (l *logCounter) Handle(_ context.Context, r slog.Record) error {
	if r.Message == l.message {
		l.count.Add(1)
	}
	return nil
}

func countLogs(t *testing.T, message string) *logCounter {
	t.Helper()
	counter := &logCounter{Handler: slog.DiscardHandler, message: message}
	before, writer, flags := slog.Default(), log.Writer(), log.Flags()
	slog.SetDefault(slog.New(counter)) // it also redirects package log
	t.Cleanup(func() {
		slog.SetDefault(before)
		log.SetOutput(writer)
		log.SetFlags(flags)
	})
	return counter
}

// The session keeps its client until the goodbye is over. Messages that come before that are kept,
// and they do not fill the log.
func TestSlowClientIsLoggedOnce(t *testing.T) {
	s := newTestServer(t, Config{MaxQueue: 1}, Services{})
	conn, peer := net.Pipe()
	defer func() { _, _ = conn.Close(), peer.Close() }()
	c := newClient(conn, s.config, &s.counters.sent)
	c.version, c.window = protocolLevel5, 0
	sess := s.newSession("slow", "", true)
	sess.client = c
	logs := countLogs(t, "client is too slow, connection closed")
	for range 100 {
		sess.deliver(Message{Topic: "t", QoS: QoS1})
	}
	if n := logs.count.Load(); n != 1 {
		t.Errorf("%d warnings, want 1", n)
	}
	if !c.isClosed() || c.goodbye != ReasonQuotaExceeded || len(sess.queue) != 100 {
		t.Errorf("closed %v with code %#x, %d messages kept", c.isClosed(), c.goodbye, len(sess.queue))
	}

	early := newClient(conn, s.config, &s.counters.sent)
	logs = countLogs(t, "acknowledgement without a message, connection closed")
	for range maxInflight + 10 { // no writer takes them
		early.sendPublish(nil)
	}
	if n := logs.count.Load(); n != 1 || !early.isClosed() {
		t.Errorf("%d warnings, want 1, closed %v", n, early.isClosed())
	}
}

// A client that neither reads nor closes must not hold up the next one or the end of the broker.
func TestBlockedClientV5(t *testing.T) {
	block := func(s *Server) {
		c, _ := loginV5(t, s, connectV5("same", true))
		c.ask("t", QoS0, SubscribeOptions{})
		payload := strings.Repeat("x", 1<<20)
		client := s.snapshot()[0]
		eventually(t, "the writer is stuck", func() bool {
			publishQoS(t, s, "t", payload, QoS0)
			return len(client.out) == cap(client.out)
		})
	}
	s := startServer(t, Config{WriteTimeout: time.Minute}, Services{})
	block(s)
	start := time.Now()
	loginV5(t, s, connectV5("same", true))
	if took := time.Since(start); took > 3*goodbyeTime {
		t.Errorf("the takeover took %v", took)
	}

	other := startServer(t, Config{WriteTimeout: time.Minute}, Services{})
	block(other)
	silent := dial(t, other) // without a login
	ctx, cancel := context.WithTimeout(t.Context(), 3*goodbyeTime)
	defer cancel()
	if err := other.Stop(ctx); err != nil {
		t.Error(err)
	}
	silent.expectClosed()
}

func TestStopV5(t *testing.T) {
	s := startServer(t, Config{WSAddr: "127.0.0.1:0"}, Services{})
	tcp, _ := loginV5(t, s, connectV5("tcp", true))
	ws := loginWebSocketV5(t, s, connectV5("ws", true))

	stopped := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
		defer cancel()
		stopped <- s.Stop(ctx)
	}()
	for _, c := range []*testClient{tcp, ws} {
		c.expectCode(DISCONNECT, ReasonServerShuttingDown)
		_ = c.Close()
	}
	select {
	case err := <-stopped:
		if err != nil {
			t.Error(err)
		}
	case <-time.After(testTimeout):
		t.Error("Stop does not return")
	}
}

// The client is still sending when the broker ends the connection. It must get the reason anyway.
func TestReasonArrivesWhileTheClientSends(t *testing.T) {
	s := startServer(t, Config{}, Services{})
	for range 20 {
		c, _ := loginV5(t, s, connectV5("c", true))
		bad := publishV5("", "", QoS0, 0, Properties{TopicAlias: 1})
		bad.ProtocolVersion = protocolLevel5
		c.sendRaw(append(encode(t, bad), make([]byte, 100_000)...)...)
		c.expectCode(DISCONNECT, ReasonProtocolError)
		_ = c.Close()
	}
}

func TestSessionExpiryOfDisconnect(t *testing.T) {
	store := newSessionStore()
	s := startServer(t, Config{}, Services{Sessions: store})
	leave := func(c *testClient, expiry uint32) {
		t.Helper()
		c.send(&Packet{PacketType: DISCONNECT, Properties: Properties{SessionExpiry: new(expiry)}})
		c.expectClosed()
		eventually(t, "client removed", func() bool { return s.ClientCount() == 0 })
	}
	login := func(present byte) *testClient {
		t.Helper()
		c, ack := loginV5(t, s, connectV5("c", false, expiresAfter(60)))
		if ack.ConnectFlags != present {
			t.Errorf("session present = %d, want %d", ack.ConnectFlags, present)
		}
		return c
	}
	leave(login(0), 500)
	if got := store.state("c").Expiry; got == nil || *got != 500 {
		t.Errorf("stored expiry = %v", got)
	}
	leave(login(1), neverExpires)
	if got := store.state("c").Expiry; got != nil {
		t.Errorf("stored expiry = %d, want none", *got)
	}
	leave(login(1), 0) // ends the session
	if s.sessionOf("c") != nil || store.messages("c") != -1 {
		t.Error("the session is still there")
	}
	login(0)
}

// One device can change its version. The session goes on, without what 3.1.1 cannot carry.
func TestOneSessionInBothVersions(t *testing.T) {
	store := newSessionStore()
	services := Services{Sessions: store}
	s := startServer(t, Config{}, services)
	c, _ := loginV5(t, s, connectV5("c", false, expiresAfter(600)))
	c.ask("t", QoS2, SubscribeOptions{}, 5)
	publish := func(payload string) {
		m := Message{Topic: "t", Payload: []byte(payload), QoS: QoS2, Properties: []byte("\x03\x00\x01j"), Timestamp: time.Now().UTC()}
		m.expireAfter(new(uint32(600)))
		if err := s.publish(nil, m); err != nil {
			t.Fatal(err)
		}
	}
	publish("one")
	publish("two")
	one := c.expectMessage("t", "one")
	c.expectMessage("t", "two")
	c.send(NewPubRecPacket(one.MessageID))
	c.expect(PUBREL)
	c.vanish(s)

	old := resume(t, s, "c", true)
	first, second := old.expect(PUBREL), old.expect(PUBLISH)
	if first.MessageID != one.MessageID || !second.Dup || string(second.Payload) != "two" {
		t.Errorf("sent again: %+v and %+v", first, second)
	}
	old.send(NewPubCompPacket(first.MessageID))
	old.expectNothing()
	old.leave(s)
	if s.expireSessions(inFuture()); s.sessionOf("c") == nil {
		t.Fatal("a 3.1.1 session has no expiry of its own")
	}
	publish("three")
	s = restart(t, s, Config{}, services, store)

	c, ack := loginV5(t, s, connectV5("c", false, expiresAfter(600)))
	if ack.ConnectFlags != 1 {
		t.Error("no session present")
	}
	for _, payload := range []string{"two", "three"} {
		m := c.expectMessage("t", payload)
		if string(m.Properties.Raw) != "\x03\x00\x01j" || len(m.Properties.SubscriptionIDs) != 1 || m.Properties.MessageExpiry == nil {
			t.Errorf("%s: properties = %+v", payload, m.Properties)
		}
	}
}

func TestDelayedWillOfAConnectPacket(t *testing.T) {
	s := startServer(t, Config{}, Services{})
	watcher, _ := loginV5(t, s, connectV5("watcher", true))
	watcher.ask("will/#", QoS0, SubscribeOptions{})
	will := withWill("will/c", false, Properties{WillDelay: 3600, MessageExpiry: new(uint32(60)), Raw: []byte("\x26\x00\x01b\x00\x012\x26\x00\x01a\x00\x011")})
	login := func() *testClient {
		c, _ := loginV5(t, s, connectV5("c", false, expiresAfter(neverExpires), will))
		return c
	}
	login().vanish(s)
	login().vanish(s) // MQTT-3.1.3-9
	watcher.expectNothing()
	sendDueWills(t, s, time.Now().Add(61*time.Minute))
	m := watcher.expectMessage("will/c", "gone")
	if string(m.Properties.Raw) != "\x26\x00\x01b\x00\x012\x26\x00\x01a\x00\x011" || *m.Properties.MessageExpiry != 60 { // MQTT-3.1.3-10
		t.Errorf("properties = %+v", m.Properties)
	}
	watcher.expectNothing()
}

// close can come from any goroutine while the reader sets its own deadline.
func TestCloseWakesTheReader(t *testing.T) {
	s := startServer(t, Config{}, Services{})
	for i := range 50 {
		c, _ := loginV5(t, s, connectV5("c", true))
		client := s.snapshot()[0]
		if i > 0 { // the first reader waits, the others are busy
			go func() { _, _ = c.Write([]byte{0xC0, 0, 0xC0, 0, 0xC0, 0}) }() // the connection may be closed
		}
		start := time.Now()
		s.DisconnectClient("c")
		select {
		case <-client.gone:
		case <-time.After(testTimeout):
			t.Fatal("the client ID stays in use")
		}
		if took := time.Since(start); took > goodbyeTime/2 {
			t.Fatalf("the reader woke up after %v", took)
		}
		_ = c.Close()
	}
}
