package mqtt

import (
	"sync"
	"testing"
	"time"
)

type recordingObserver struct {
	mu    sync.Mutex // protects sizes
	sizes []int
}

func (o *recordingObserver) ObserveMessage(size int, took time.Duration) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if took >= 0 {
		o.sizes = append(o.sizes, size)
	}
}

func TestStats(t *testing.T) {
	users := newFakeAuth()
	for _, name := range []string{"a", "b"} {
		users.set("ann", name, true)
	}
	observer := &recordingObserver{}
	s := startServer(t, Config{}, Services{Authenticator: users, Authorizer: users, Observer: observer})

	dial(t, s).login(NewConnectPacket("x", "ann", []byte("wrong"), true), ConnRefusedBadUsernameOrPassword)
	c := dial(t, s)
	c.login(NewConnectPacket("c", "ann", []byte("secret"), true), ConnAccepted)
	c.subscribe(QoS1, "a", "b")
	c.send(NewPublishPacket("a", []byte("123"), QoS0, 0, false, true))
	c.expectMessage("a", "123")
	c.send(NewPublishPacket("b", []byte("12345"), QoS1, 1, false, false))
	c.expectMessage("b", "12345")
	c.expect(PUBACK)
	c.send(NewPublishPacket("denied", []byte("1"), QoS0, 0, false, false))
	c.send(NewUnsubscribePacket([]string{"b"}, 2))
	c.expect(UNSUBACK)

	want := Stats{
		Clients: 1, Subscriptions: 1, Retained: 1,
		Connections: 1, LoginsOK: 1, LoginsRefused: 1,
		Received: [3]uint64{2, 1, 0}, Sent: [3]uint64{1, 1, 0},
		Subscribes: 1, Unsubscribes: 1,
	}
	if got := s.Stats(); got != want {
		t.Errorf("stats = %+v\nwant    %+v", got, want)
	}
	observer.mu.Lock()
	defer observer.mu.Unlock()
	if len(observer.sizes) != 2 || observer.sizes[0] != 3 || observer.sizes[1] != 5 {
		t.Errorf("observed sizes = %v", observer.sizes)
	}
}

func TestDisconnectClient(t *testing.T) {
	s := startServer(t, Config{}, Services{})
	watcher := connect(t, s, "watcher")
	watcher.subscribe(QoS0, "gone")
	c := dial(t, s)
	c.login(NewWillConnectPacket("c", "gone", []byte("bye"), QoS0, false), ConnAccepted)
	if s.DisconnectClient("nobody") {
		t.Error("a client that does not exist was disconnected")
	}
	if !s.DisconnectClient("c") {
		t.Fatal("the client is not known")
	}
	c.expectClosed()
	watcher.expectMessage("gone", "bye")
	connect(t, s, "c") // the client ID is free again
}
