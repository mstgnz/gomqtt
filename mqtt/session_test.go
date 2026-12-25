package mqtt

import (
	"fmt"
	"strconv"
	"sync"
	"testing"
)

// resume connects without a clean session and checks the session present flag.
func resume(t testing.TB, s *Server, id string, wantPresent bool) *testClient {
	t.Helper()
	c := dial(t, s)
	c.send(NewConnectPacket(id, "", nil, false))
	ack := c.expect(CONNACK)
	if ack.ReturnCode != ConnAccepted || (ack.ConnectFlags&1 == 1) != wantPresent {
		t.Fatalf("CONNACK code %d, session present %d, want present %v", ack.ReturnCode, ack.ConnectFlags&1, wantPresent)
	}
	return c
}

// leave ends the connection politely and waits until the broker has noticed it.
func (c *testClient) leave(s *Server) {
	c.t.Helper()
	before := s.ClientCount()
	c.send(NewDisconnectPacket())
	c.expectClosed()
	eventually(c.t, "client removed", func() bool { return s.ClientCount() < before })
}

func publishQoS(t testing.TB, s *Server, name, payload string, qos byte) {
	t.Helper()
	if err := s.PublishMessage("api", name, []byte(payload), qos, false); err != nil {
		t.Fatal(err)
	}
}

func TestSessionPresent(t *testing.T) {
	s := startServer(t, Config{}, Services{})
	resume(t, s, "c", false).leave(s) // new
	resume(t, s, "c", true).leave(s)  // kept
	clean := dial(t, s)
	clean.send(NewConnectPacket("c", "", nil, true)) // deletes it, MQTT-3.1.2-6
	if ack := clean.expect(CONNACK); ack.ReturnCode != ConnAccepted || ack.ConnectFlags != 0 {
		t.Errorf("CONNACK of a clean session = %+v", ack)
	}
	clean.leave(s)
	resume(t, s, "c", false)
}

func TestOfflineMessages(t *testing.T) {
	s := startServer(t, Config{MaxQueue: 5}, Services{})
	c := resume(t, s, "c", false)
	c.subscribe(QoS2, "t/#")
	c.leave(s)
	if n := s.SubscriptionCount(); n != 1 {
		t.Fatalf("%d subscriptions while the client is away, want 1", n)
	}
	publishQoS(t, s, "t/0", "lost", QoS0)
	const count = maxInflight + 50 // more than the window and the limit of a slow client
	for i := range count {
		publishQoS(t, s, "t/x", strconv.Itoa(i), QoS1)
	}

	c = resume(t, s, "c", true)
	publishQoS(t, s, "t/x", strconv.Itoa(count), QoS1) // the backlog does not make the client slow
	for i := range count + 1 {
		m := c.expectMessage("t/x", strconv.Itoa(i))
		if m.Dup {
			t.Fatalf("message %d has DUP although it was never sent", i)
		}
		c.send(NewPubAckPacket(m.MessageID))
	}
	c.expectNothing()
	c.leave(s)
	resume(t, s, "c", true).expectNothing()
}

func TestUnacknowledgedMessagesAreSentAgain(t *testing.T) {
	s := startServer(t, Config{}, Services{})
	c := resume(t, s, "c", false)
	c.subscribe(QoS2, "#")
	publishQoS(t, s, "one", "1", QoS1)
	publishQoS(t, s, "two", "2", QoS2)
	publishQoS(t, s, "three", "3", QoS2)
	one, two, three := c.expectMessage("one", "1"), c.expectMessage("two", "2"), c.expectMessage("three", "3")
	c.send(NewPubRecPacket(three.MessageID))
	c.expect(PUBREL)
	_ = c.Close()
	eventually(t, "client removed", func() bool { return s.ClientCount() == 0 })

	c = resume(t, s, "c", true) // MQTT-4.4.0-1: same IDs, in the same order
	for _, want := range []*Packet{one, two} {
		got := c.expectMessage(want.TopicName, string(want.Payload))
		if !got.Dup || got.MessageID != want.MessageID || got.Qos != want.Qos {
			t.Errorf("%s: DUP %v, ID %d, QoS %d, want DUP, ID %d, QoS %d", want.TopicName, got.Dup, got.MessageID, got.Qos, want.MessageID, want.Qos)
		}
	}
	if id := c.expect(PUBREL).MessageID; id != three.MessageID {
		t.Errorf("PUBREL for %d, want %d", id, three.MessageID)
	}
	c.send(NewPubAckPacket(one.MessageID))
	c.send(NewPubRecPacket(two.MessageID))
	c.expect(PUBREL)
	c.send(NewPubCompPacket(two.MessageID))
	c.send(NewPubCompPacket(three.MessageID))
	c.expectNothing()
	c.leave(s)
	resume(t, s, "c", true).expectNothing()
}

func TestIncomingQoS2SurvivesAReconnect(t *testing.T) {
	s := startServer(t, Config{}, Services{})
	sub := connect(t, s, "sub")
	sub.subscribe(QoS0, "#")
	c := resume(t, s, "c", false)
	c.send(NewPublishPacket("t", []byte("x"), QoS2, 7, false, false))
	c.expect(PUBREC)
	sub.expectMessage("t", "x")
	_ = c.Close()

	c = resume(t, s, "c", true)
	c.send(NewPublishPacket("t", []byte("x"), QoS2, 7, true, false)) // the client did not see PUBREC
	c.expect(PUBREC)
	c.send(NewPubRelPacket(7))
	c.expect(PUBCOMP)
	c.send(NewPubRelPacket(7)) // the client did not see PUBCOMP
	c.expect(PUBCOMP)
	sub.expectNothing()
	c.send(NewPublishPacket("t", []byte("y"), QoS2, 7, false, false)) // the ID is free again
	c.expect(PUBREC)
	sub.expectMessage("t", "y")
}

// A message that failed before it reached anybody is not a repeat when the client sends it again.
func TestFailedQoS2MessageCanBeSentAgain(t *testing.T) {
	auth := newFakeAuth()
	auth.set("ann", "t", true)
	auth.panicOn = "t"
	s := startServer(t, Config{AllowAnonymous: true}, Services{Authenticator: auth, Authorizer: auth})
	login := func(id string) *testClient {
		c := dial(t, s)
		c.login(NewConnectPacket(id, "ann", []byte("secret"), false), ConnAccepted)
		return c
	}
	c := login("c")
	c.send(NewPublishPacket("t", []byte("x"), QoS2, 7, false, false))
	c.expectClosed()
	eventually(t, "client removed", func() bool { return s.ClientCount() == 0 })
	auth.mu.Lock()
	auth.panicOn = ""
	auth.mu.Unlock()

	sub := login("sub")
	sub.subscribe(QoS0, "t")
	c = login("c")
	c.send(NewPublishPacket("t", []byte("x"), QoS2, 7, true, false))
	c.expect(PUBREC)
	sub.expectMessage("t", "x")
}

// MQTT 3.1.1 has no limit for unfinished messages, and libraries such as Paho send all they have.
func TestManyUnfinishedIncomingMessages(t *testing.T) {
	const count = 3 * maxInflight
	s := startServer(t, Config{}, Services{})
	sub := connect(t, s, "sub")
	sub.subscribe(QoS0, "t")
	c := resume(t, s, "c", false)
	for i := range count {
		c.send(NewPublishPacket("t", []byte(strconv.Itoa(i)), QoS2, uint16(i+1), false, false))
		c.expect(PUBREC)
		sub.expectMessage("t", strconv.Itoa(i))
	}
	if n := s.sessionMemory.used(""); n != count*messageOverhead {
		t.Errorf("%d bytes for %d packet IDs", n, count)
	}
	for i := range count {
		c.send(NewPublishPacket("t", []byte(strconv.Itoa(i)), QoS2, uint16(i+1), true, false))
		c.expect(PUBREC)
		c.send(NewPubRelPacket(uint16(i + 1)))
		c.expect(PUBCOMP)
	}
	sub.expectNothing()
	if n := s.sessionMemory.used(""); n != 0 {
		t.Errorf("%d bytes after everything is finished", n)
	}
}

// Packet IDs count in the memory of the user. The first maxInflight of a client are always free.
func TestUnfinishedIncomingMessagesHaveALimit(t *testing.T) {
	const share = maxInflight + 50
	for name, test := range map[string]struct {
		share int64
		want  int
	}{"memory for more": {share, share + 1}, "no memory": {10, maxInflight}} {
		t.Run(name, func(t *testing.T) {
			s := startServer(t, Config{Sessions: Sessions{MaxMemory: userShare * test.share * messageOverhead}}, Services{})
			c := connect(t, s, "c")
			for i := range test.want {
				c.send(NewPublishPacket("t", nil, QoS2, uint16(i+1), false, false))
				c.expect(PUBREC)
			}
			c.send(NewPublishPacket("t", nil, QoS2, 1, true, false)) // a repeat needs no memory
			c.expect(PUBREC)
			c.send(NewPublishPacket("t", nil, QoS2, uint16(test.want+1), false, false))
			c.expectClosed()
		})
	}
}

func TestSlowClientKeepsItsMessages(t *testing.T) {
	s := startServer(t, Config{MaxQueue: 5}, Services{})
	c := resume(t, s, "c", false)
	c.subscribe(QoS1, "t")
	const count = maxInflight + 20
	for i := range count { // nobody acknowledges
		publishQoS(t, s, "t", strconv.Itoa(i), QoS1)
	}
	eventually(t, "slow client closed", func() bool { return s.ClientCount() == 0 })
	c = resume(t, s, "c", true)
	for i := range count {
		c.send(NewPubAckPacket(c.expectMessage("t", strconv.Itoa(i)).MessageID))
	}
	c.expectNothing()
}

// Connections with one ID follow each other while messages arrive. No message may get lost.
func TestTakeoverLosesNoMessage(t *testing.T) {
	s := startServer(t, Config{MaxQueue: 1000}, Services{})
	c := resume(t, s, "c", false)
	c.subscribe(QoS1, "t/#")
	const publishers, each = 4, 100
	var wg sync.WaitGroup
	for p := range publishers {
		wg.Go(func() {
			for i := range each {
				if err := s.PublishMessage("api", "t/"+strconv.Itoa(p), []byte(strconv.Itoa(i)), QoS1, false); err != nil {
					t.Error(err)
				}
			}
		})
	}
	seen := map[string]bool{}
	for len(seen) < publishers*each {
		for range 25 {
			if len(seen) == publishers*each {
				break
			}
			m := c.expect(PUBLISH)
			seen[fmt.Sprint(m.TopicName, " ", string(m.Payload))] = true
			c.send(NewPubAckPacket(m.MessageID))
		}
		c = resume(t, s, "c", true)
	}
	wg.Wait()
	if n := s.ClientCount(); n != 1 {
		t.Errorf("%d clients, want 1", n)
	}
}

func TestSharedGroupPrefersConnectedMembers(t *testing.T) {
	s := startServer(t, Config{}, Services{})
	away := resume(t, s, "away", false)
	away.subscribe(QoS1, "$share/g/t")
	away.leave(s)
	publishQoS(t, s, "t", "nobody is there", QoS1)
	here := connect(t, s, "here")
	here.subscribe(QoS1, "$share/g/t")
	for range 50 {
		publishQoS(t, s, "t", "x", QoS1)
	}
	for range 50 {
		here.send(NewPubAckPacket(here.expectMessage("t", "x").MessageID))
	}
	away = resume(t, s, "away", true)
	away.expectMessage("t", "nobody is there")
	away.expectNothing()
}
