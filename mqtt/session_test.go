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
	_ = c.Close()

	c = resume(t, s, "c", true)
	c.send(NewPublishPacket("t", []byte("x"), QoS2, 7, true, false)) // the client did not see PUBREC
	c.expect(PUBREC)
	c.send(NewPubRelPacket(7))
	c.expect(PUBCOMP)
	c.send(NewPubRelPacket(7)) // the client did not see PUBCOMP
	c.expect(PUBCOMP)
	sub.expectMessage("t", "x")
	sub.expectNothing()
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
