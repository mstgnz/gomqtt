package mqtt

import (
	"strconv"
	"testing"
)

func TestSharedGroupGetsEachMessageOnce(t *testing.T) {
	const messages = 200
	s := startServer(t, Config{MaxQueue: messages}, Services{})
	received := make(chan string, 2*messages)
	for _, id := range []string{"a", "b"} {
		c := connect(t, s, id)
		c.subscribe(QoS0, "$share/group/t/#")
		go func() {
			for {
				p, err := ReadPacket(c)
				if err != nil {
					return
				}
				received <- id + " " + string(p.Payload)
			}
		}()
	}
	outside := connect(t, s, "outside")
	outside.subscribe(QoS0, "t/#")
	for i := range messages {
		if err := s.PublishMessage("api", "t/x", []byte(strconv.Itoa(i)), QoS0, false); err != nil {
			t.Fatal(err)
		}
	}
	for i := range messages {
		outside.expectMessage("t/x", strconv.Itoa(i))
	}
	eventually(t, "all shared messages", func() bool { return len(received) == messages })
	share := map[byte]int{}
	for range messages {
		share[(<-received)[0]]++
	}
	if share['a'] == 0 || share['b'] == 0 {
		t.Errorf("one member got everything: %v", share)
	}
}

func TestSharedSubscriptionGetsNoRetainedMessage(t *testing.T) {
	s := startServer(t, Config{}, Services{})
	s.ApplyRetained(Message{Topic: "t", Payload: []byte("x")})
	c := connect(t, s, "c")
	c.subscribe(QoS0, "$share/group/t")
	c.expectNothing()
}
