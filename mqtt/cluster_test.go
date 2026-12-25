package mqtt

import (
	"fmt"
	"slices"
	"sync"
	"testing"
)

type fakeCluster struct {
	mu    sync.Mutex
	calls []string
}

func (f *fakeCluster) record(format string, args ...any) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, fmt.Sprintf(format, args...))
}

func (f *fakeCluster) BroadcastSubscription(clientID, topic string, qos byte) {
	f.record("subscribe %s %s %d", clientID, topic, qos)
}

func (f *fakeCluster) BroadcastUnsubscription(clientID, topic string) {
	f.record("unsubscribe %s %s", clientID, topic)
}

func (f *fakeCluster) BroadcastRetainedMessage(topic string, payload []byte, qos byte) {
	f.record("retained %s %s %d", topic, payload, qos)
}

func TestClusterHearsLocalChanges(t *testing.T) {
	cluster := &fakeCluster{}
	s := newTestServer(t, Config{}, Services{})
	s.SetCluster(cluster)
	if err := s.Start(); err != nil {
		t.Fatal(err)
	}
	s.ApplyRetained(Message{Topic: "remote", Payload: []byte("x")}) // must not go back to the cluster

	c := connect(t, s, "c")
	c.subscribe(QoS1, "a", "b")
	c.send(NewUnsubscribePacket([]string{"a", "never"}, 2))
	c.expect(UNSUBACK)
	c.send(NewPublishPacket("r", []byte("x"), QoS0, 0, false, true))
	c.send(NewPublishPacket("live", []byte("x"), QoS0, 0, false, false))
	c.send(NewDisconnectPacket())
	c.expectClosed()

	want := []string{"subscribe c a 1", "subscribe c b 1", "unsubscribe c a", "retained r x 0", "unsubscribe c b"}
	eventually(t, "all calls", func() bool {
		cluster.mu.Lock()
		defer cluster.mu.Unlock()
		return slices.Equal(cluster.calls, want)
	})
}
