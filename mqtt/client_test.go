package mqtt

import (
	"errors"
	"net"
	"sync/atomic"
	"testing"
	"time"
)

func everything(string) bool { return true }

// pipeClient is a client with a clean session whose peer reads nothing until the test does.
func pipeClient(t *testing.T, config Config) (*Client, net.Conn) {
	t.Helper()
	config.setDefaults()
	ours, theirs := net.Pipe()
	c := newClient(ours, config, new([3]atomic.Uint64))
	c.session = newTestServer(t, config, Services{}).newSession("c", "", false)
	c.session.attach(c, everything)
	done := make(chan struct{})
	go func() {
		defer close(done)
		c.write()
	}()
	t.Cleanup(func() {
		c.close(0, "test ended")
		_ = theirs.Close()
		<-done
	})
	return c, theirs
}

func closed(c *Client) bool {
	select {
	case <-c.done:
		return true
	default:
		return false
	}
}

func TestSlowClient(t *testing.T) {
	t.Run("QoS 0 is dropped and nobody waits", func(t *testing.T) {
		c, _ := pipeClient(t, Config{MaxQueue: 10})
		start := time.Now()
		for range 10_000 {
			c.session.deliver(Message{Topic: "t"})
		}
		if closed(c) || time.Since(start) > time.Second {
			t.Errorf("closed %v after %v", closed(c), time.Since(start))
		}
		if n := len(c.out); n > 10 {
			t.Errorf("%d packets wait, limit 10", n)
		}
	})
	t.Run("QoS 1 closes the connection when the queue is full", func(t *testing.T) {
		c, _ := pipeClient(t, Config{MaxQueue: 10})
		for range maxInflight + 10 {
			c.session.deliver(Message{Topic: "t", QoS: QoS1})
		}
		if closed(c) {
			t.Fatal("closed although the queue had space")
		}
		c.session.deliver(Message{Topic: "t", QoS: QoS1})
		if !closed(c) {
			t.Error("still open with a full queue")
		}
	})
	t.Run("a write that hangs closes the connection", func(t *testing.T) {
		c, _ := pipeClient(t, Config{WriteTimeout: 50 * time.Millisecond})
		c.session.deliver(Message{Topic: "t"})
		eventually(t, "connection closed", func() bool { return closed(c) })
	})
}

// The reader waits while it sends retained messages. That must not make the client look slow.
func TestRetainedMessagesDoNotMakeAClientSlow(t *testing.T) {
	t.Run("QoS 1", func(t *testing.T) {
		c, peer := pipeClient(t, Config{MaxQueue: 10})
		const retained = maxInflight + 50
		for i := range retained {
			c.session.deliverRetained(c, Message{Topic: "t", Payload: []byte{byte(i)}, QoS: QoS1, Retain: true})
		}
		for i := range 10 {
			c.session.deliver(Message{Topic: "t", Payload: []byte{byte(retained + i)}, QoS: QoS1})
		}
		if closed(c) {
			t.Fatal("closed although only 10 live messages wait")
		}
		for i := range retained + 10 { // an old retained message must not come after a new one
			_ = peer.SetReadDeadline(time.Now().Add(testTimeout))
			p, err := ReadPacket(peer)
			if err != nil {
				t.Fatal(err)
			}
			if p.Payload[0] != byte(i) {
				t.Fatalf("message %d arrived at place %d", p.Payload[0], i)
			}
			c.session.acknowledged(p.MessageID, QoS1)
		}
		for range maxInflight + 10 {
			c.session.deliver(Message{Topic: "t", QoS: QoS1})
		}
		if closed(c) {
			t.Fatal("delivered messages still count as waiting")
		}
		c.session.deliver(Message{Topic: "t", QoS: QoS1})
		if !closed(c) {
			t.Error("live messages have no limit any more")
		}
	})
	t.Run("QoS 0", func(t *testing.T) {
		c, _ := pipeClient(t, Config{MaxQueue: 10})
		reader := make(chan struct{})
		go func() {
			defer close(reader)
			for range 1000 {
				c.session.deliverRetained(c, Message{Topic: "t", Retain: true})
			}
		}()
		eventually(t, "the reader waits for the writer", func() bool { return len(c.out) == cap(c.out) })
		c.session.deliver(Message{Topic: "t", QoS: QoS1})
		if closed(c) {
			t.Error("closed although no message with QoS 1 waits")
		}
		c.close(0, "test ended")
		<-reader
	})
}

func TestQueuedMessagesFollowAcknowledgements(t *testing.T) {
	c, peer := pipeClient(t, Config{MaxQueue: 50})
	const count = maxInflight + 50
	for i := range count {
		c.session.deliver(Message{Topic: "t", Payload: []byte{byte(i)}, QoS: QoS1})
	}
	used := map[uint16]bool{}
	for i := range count {
		_ = peer.SetReadDeadline(time.Now().Add(testTimeout))
		p, err := ReadPacket(peer)
		if err != nil {
			t.Fatal(err)
		}
		if p.Payload[0] != byte(i) {
			t.Fatalf("message %d arrived at place %d", p.Payload[0], i)
		}
		if used[p.MessageID] {
			t.Fatalf("ID %d was used twice", p.MessageID)
		}
		used[p.MessageID] = true
		c.session.acknowledged(p.MessageID, QoS2) // wrong kind, must not count
		c.session.acknowledged(p.MessageID, QoS1)
		c.session.acknowledged(p.MessageID, QoS1)
	}
	if len(c.session.inflight) != 0 || len(c.session.queue) != 0 || c.session.memory.used("") != 0 {
		t.Errorf("%d inflight, %d queued, %d bytes at the end", len(c.session.inflight), len(c.session.queue), c.session.memory.used(""))
	}
}

func TestMessageIDSkipsZeroAndUsedOnes(t *testing.T) {
	c, _ := pipeClient(t, Config{})
	c.session.nextID = 65534
	c.session.inflight[1] = &entry{}
	for range 2 {
		c.session.deliver(Message{Topic: "t", QoS: QoS1})
	}
	for _, id := range []uint16{65535, 2} {
		if _, ok := c.session.inflight[id]; !ok {
			t.Errorf("ID %d is not in use: %v", id, c.session.inflight)
		}
	}
}

func TestReadPacketLimitChecksBeforeAllocation(t *testing.T) {
	ours, theirs := net.Pipe()
	defer func() { _ = errors.Join(ours.Close(), theirs.Close()) }()
	go func() { _, _ = theirs.Write([]byte{0x30, 0xFF, 0xFF, 0xFF, 0x7F}) }()
	if _, err := ReadPacketLimit(ours, 1000, protocolLevel); !errors.Is(err, ErrPacketTooLarge) {
		t.Errorf("error = %v, want ErrPacketTooLarge", err)
	}
}
