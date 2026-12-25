package mqtt

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mstgnz/gomqtt/v2/plugin"
)

// fakeAuth knows the users "ann" and "mallory" and a set of topics per user.
type fakeAuth struct {
	mu      sync.Mutex
	allowed map[string]bool // "user topic"
	panicOn string
	panics  int
	broken  error
}

func newFakeAuth() *fakeAuth { return &fakeAuth{allowed: map[string]bool{}} }

func (f *fakeAuth) set(user, topic string, ok bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.allowed[user+" "+topic] = ok
}

func (f *fakeAuth) Authenticate(_ context.Context, username, password string) (string, error) {
	if f.broken != nil {
		return "", f.broken
	}
	if (username != "ann" && username != "mallory") || password != "secret" {
		return "", ErrBadCredentials
	}
	return username, nil
}

func (f *fakeAuth) check(user, topic string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.panicOn != "" && topic == f.panicOn {
		f.panics++
		panic("test panic")
	}
	if !f.allowed[user+" "+topic] {
		return errors.New("denied")
	}
	return nil
}

func (f *fakeAuth) AuthorizePublish(user, _, topic string) error    { return f.check(user, topic) }
func (f *fakeAuth) AuthorizeSubscribe(user, _, filter string) error { return f.check(user, filter) }

type fakeStore struct {
	mu       sync.Mutex
	messages []Message
	retained map[string]string
	clients  map[string]ClientState
	broken   error // of DeleteRetained
	hang     chan struct{}
	hanging  atomic.Int32 // calls of SaveRetained that wait for hang
}

func (f *fakeStore) StoreMessages(_ context.Context, messages []Message) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.messages = append(f.messages, messages...)
	return nil
}

func (f *fakeStore) SaveRetained(_ context.Context, m Message) error {
	if f.hang != nil {
		f.hanging.Add(1)
		<-f.hang
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.retained == nil {
		f.retained = map[string]string{}
	}
	f.retained[m.Topic] = string(m.Payload)
	return nil
}

func (f *fakeStore) DeleteRetained(_ context.Context, topic string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.broken == nil {
		delete(f.retained, topic)
	}
	return f.broken
}

func (f *fakeStore) SaveClient(_ context.Context, state ClientState) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.clients == nil {
		f.clients = map[string]ClientState{}
	}
	f.clients[state.ClientID] = state
	return nil
}

func TestLogin(t *testing.T) {
	auth := newFakeAuth()
	services := Services{Authenticator: auth, Authorizer: auth}
	s := startServer(t, Config{}, services)

	emptyUser := NewConnectPacket("c", "u", []byte("secret"), true)
	raw := encode(t, emptyUser)
	raw = append(raw[:len(raw)-11], 0, 0, 0, 6, 's', 'e', 'c', 'r', 'e', 't') // username of length 0
	raw[1]--

	for name, test := range map[string]struct {
		raw  []byte
		code byte
	}{
		"anonymous":      {encode(t, NewConnectPacket("c", "", nil, true)), ConnRefusedNotAuthorized},
		"empty username": {raw, ConnRefusedBadUsernameOrPassword},
		"wrong password": {encode(t, NewConnectPacket("c", "ann", []byte("x"), true)), ConnRefusedBadUsernameOrPassword},
		"no password":    {encode(t, NewConnectPacket("c", "ann", nil, true)), ConnRefusedBadUsernameOrPassword},
		"correct":        {encode(t, NewConnectPacket("c", "ann", []byte("secret"), true)), ConnAccepted},
	} {
		t.Run(name, func(t *testing.T) {
			c := dial(t, s)
			c.sendRaw(test.raw...)
			if code := c.expect(CONNACK).ReturnCode; code != test.code {
				t.Errorf("code = %d, want %d", code, test.code)
			}
		})
	}

	auth.broken = errors.New("database is away")
	dial(t, s).login(NewConnectPacket("c", "ann", []byte("secret"), true), ConnRefusedServerUnavailable)
}

func TestTopicPermissions(t *testing.T) {
	auth := newFakeAuth()
	auth.set("ann", "ok", true)
	auth.set("ann", "will", true)
	s := startServer(t, Config{}, Services{Authenticator: auth, Authorizer: auth})
	login := func(id, will string, code byte) *testClient {
		p := NewWillConnectPacket(id, will, []byte("w"), 0, true)
		p.Username, p.Password = "ann", []byte("secret")
		c := dial(t, s)
		c.login(p, code)
		return c
	}
	login("w1", "secret/topic", ConnRefusedNotAuthorized)

	c := login("c", "will", ConnAccepted)
	if codes := c.subscribe(QoS0, "ok", "denied"); string(codes) != "\x00\x80" {
		t.Errorf("SUBACK codes = %x", codes)
	}
	c.send(NewPublishPacket("denied", []byte("x"), QoS1, 1, false, true))
	c.expect(PUBACK)
	if s.RetainedMessageCount() != 0 {
		t.Error("a denied message was kept")
	}

	// The rights go away while the client is connected.
	auth.set("ann", "ok", false)
	auth.set("ann", "will", false)
	s.RecheckUser("bob")
	if s.SubscriptionCount() != 1 {
		t.Error("a change of bob ended a subscription of ann")
	}
	s.RecheckUser("ann")
	if s.SubscriptionCount() != 0 {
		t.Error("subscription without a permission")
	}
	s.RemoveUser("ann")
	c.expectClosed()
	eventually(t, "client removed", func() bool { return s.ClientCount() == 0 })
	if s.RetainedMessageCount() != 0 {
		t.Error("the will was published without a permission")
	}
}

func TestPublishMessage(t *testing.T) {
	store := &fakeStore{}
	s := startServer(t, Config{Retention: time.Hour, BatchSize: 1}, Services{Messages: store, Clients: store})
	c := connect(t, s, "c")
	c.subscribe(QoS0, "t")
	if err := s.PublishMessage("api", "t", []byte("x"), QoS1, true); err != nil {
		t.Fatal(err)
	}
	c.expectMessage("t", "x")
	for _, bad := range []string{"", "a/#", "a+"} {
		if s.PublishMessage("api", bad, nil, 0, false) == nil {
			t.Errorf("topic %q was accepted", bad)
		}
	}
	if s.PublishMessage("api", "t", nil, 3, false) == nil {
		t.Error("QoS 3 was accepted")
	}

	eventually(t, "message in the history", func() bool {
		store.mu.Lock()
		defer store.mu.Unlock()
		return len(store.messages) == 1
	})
	store.mu.Lock()
	m := store.messages[0]
	if m.ClientID != "api" || !m.Retain || m.ExpiresAt.Sub(m.Timestamp) != time.Hour {
		t.Errorf("stored message = %+v", m)
	}
	if store.retained["t"] != "x" || !store.clients["c"].Connected {
		t.Errorf("retained %v, clients %v", store.retained, store.clients)
	}
	store.mu.Unlock()
	if err := s.PublishMessage("api", "t", nil, 0, true); err != nil {
		t.Fatal(err)
	}
	if len(store.retained) != 0 {
		t.Error("the store still has the deleted retained message")
	}
}

func TestPluginEvents(t *testing.T) {
	var mu sync.Mutex
	var events []string
	reject := map[string]bool{}
	p := &plugin.Plugin{Name: "recorder"}
	for _, event := range []string{plugin.EventClientConnect, plugin.EventClientDisconnect, plugin.EventMessagePublish, plugin.EventSubscribe, plugin.EventUnsubscribe} {
		p.OnEvent(event, func(ctx *plugin.Context) error {
			mu.Lock()
			defer mu.Unlock()
			events = append(events, ctx.Event+" "+ctx.ClientID+" "+ctx.Topic)
			if ctx.IP() != "127.0.0.1" || ctx.ConnectionID() == "" {
				t.Errorf("%s: IP %q, connection %q", ctx.Event, ctx.IP(), ctx.ConnectionID())
			}
			if reject[ctx.ClientID] || strings.HasPrefix(ctx.Topic, "no") {
				return errors.New("rejected")
			}
			return nil
		})
	}
	reject["evil"] = true
	registry := plugin.NewPluginRegistry()
	if err := registry.Register(p); err != nil {
		t.Fatal(err)
	}
	s := startServer(t, Config{}, Services{Events: registry})

	dial(t, s).login(NewConnectPacket("evil", "", nil, true), ConnRefusedNotAuthorized)
	c := connect(t, s, "c")
	if codes := c.subscribe(QoS0, "a", "no"); string(codes) != "\x00\x80" {
		t.Errorf("SUBACK codes = %x", codes)
	}
	c.send(NewPublishPacket("no", nil, 0, 0, false, false))
	c.send(NewPublishPacket("a", nil, 0, 0, false, false))
	c.expectMessage("a", "")
	c.send(NewUnsubscribePacket([]string{"a"}, 2))
	c.expect(UNSUBACK)
	c.send(NewDisconnectPacket())
	c.expectClosed()

	want := []string{
		"client.connect evil ", "client.disconnect evil ", "client.connect c ",
		"client.subscribe c a", "client.subscribe c no", "message.publish c no", "message.publish c a",
		"client.unsubscribe c a", "client.disconnect c ",
	}
	eventually(t, "all events", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(events) >= len(want)
	})
	mu.Lock()
	defer mu.Unlock()
	if !slices.Equal(events, want) {
		t.Errorf("events:\n%q\nwant:\n%q", events, want)
	}
}

// blockingStore does not answer until released.
type blockingStore struct {
	fakeStore
	release chan struct{}
}

func (b *blockingStore) StoreMessages(ctx context.Context, m []Message) error {
	<-b.release
	return b.fakeStore.StoreMessages(ctx, m)
}

func TestHistoryDoesNotBlockTheBroker(t *testing.T) {
	store := &blockingStore{release: make(chan struct{})}
	h := startHistory(store, 10)
	for range historyQueue + 100 {
		h.add(Message{Topic: "t"}) // must return although the store hangs
	}
	if h.dropped.Load() == 0 {
		t.Error("the queue has no limit")
	}
	close(store.release)
	h.stop()
	h.stop()
	h.add(Message{}) // after stop, must not panic
	if n := len(store.messages); n < historyQueue {
		t.Errorf("%d messages stored, want at least %d", n, historyQueue)
	}
}
