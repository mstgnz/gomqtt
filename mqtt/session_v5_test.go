package mqtt

import (
	"bufio"
	"context"
	"crypto/rand"
	"errors"
	"hash/maphash"
	"net"
	"strconv"
	"sync"
	"testing"
	"time"
)

// join logs a client in with exact settings and without a CONNECT packet. After that its packets run
// through the real reader and writer.
func join(t *testing.T, s *Server, id string, clean bool, change func(c *Client)) *testClient {
	t.Helper()
	ours, theirs := net.Pipe()
	conn := &countedConn{Conn: ours, server: s}
	if err := s.count(conn, false); err != nil { // Stop closes it
		t.Fatal(err)
	}
	c := newClient(conn, s.config, &s.counters.sent)
	c.id, c.connectionID = id, rand.Text()
	change(c)
	if c.will != nil {
		c.will.from, c.will.Message.ClientID = c.publisher, id
	}
	ctx, cancel := context.WithTimeout(t.Context(), testTimeout)
	defer cancel()
	if _, err := s.register(ctx, c, clean); err != nil {
		t.Fatal(err)
	}
	if !s.begin() {
		t.Fatal("the server is stopping")
	}
	go func() {
		defer s.wg.Done()
		written := make(chan struct{})
		go func() {
			defer close(written)
			c.write()
		}()
		err := s.readPackets(c, bufio.NewReader(conn))
		c.close(0, "reader ended")
		<-written
		s.logout(c, errors.Is(err, errDisconnect))
	}()
	t.Cleanup(func() { _ = theirs.Close() })
	return &testClient{t: t, Conn: theirs}
}

// vanish ends the connection without a DISCONNECT and waits until the broker has noticed it.
func (c *testClient) vanish(s *Server) {
	c.t.Helper()
	before := s.ClientCount()
	_ = c.Close()
	eventually(c.t, "client removed", func() bool { return s.ClientCount() < before })
}

func subscribeWith(t *testing.T, s *Server, id string, subs ...Subscription) {
	t.Helper()
	if err := s.subscribe(s.sessionOf(id), subs); err != nil {
		t.Fatal(err)
	}
}

func unchanged(*Client) {}

func delayedWill(topic string, delay time.Duration) *Will {
	return &Will{Message: Message{Topic: topic, Payload: []byte("gone"), QoS: QoS1}, Delay: delay}
}

// inFuture is after every delay and expiry that the tests use, so the real timer never interferes.
func inFuture() time.Time { return time.Now().Add(3 * time.Hour) }

func TestNoLocalAndRetainAsPublished(t *testing.T) {
	s := startServer(t, Config{MaxQueue: 2}, Services{})
	c := join(t, s, "c", true, unchanged)
	subscribeWith(t, s, "c", Subscription{Filter: "own", QoS: QoS1, NoLocal: true}, Subscription{Filter: "flag", QoS: QoS1, RetainAsPublished: true},
		Subscription{Filter: "plain", QoS: QoS1})

	c.send(NewPublishPacket("own", []byte("mine"), QoS0, 0, false, false))
	c.expectNothing()
	if err := s.PublishMessage("c", "own", []byte("from the API"), QoS1, false); err != nil {
		t.Fatal(err)
	}
	c.send(NewPubAckPacket(c.expectMessage("own", "from the API").MessageID))

	for _, topic := range []string{"flag", "plain"} {
		if err := s.PublishMessage("api", topic, []byte("x"), QoS1, true); err != nil {
			t.Fatal(err)
		}
		m := c.expectMessage(topic, "x")
		if m.Retain != (topic == "flag") {
			t.Errorf("%s: retain = %v", topic, m.Retain)
		}
		c.send(NewPubAckPacket(m.MessageID))
	}

	// A message with a kept retain flag is no answer to a subscribe: a slow client is still slow.
	for range maxInflight + 3 {
		if err := s.PublishMessage("api", "flag", []byte("x"), QoS1, true); err != nil {
			t.Fatal(err)
		}
	}
	eventually(t, "slow client closed", func() bool { return s.ClientCount() == 0 })
}

func TestSendWindow(t *testing.T) {
	s := startServer(t, Config{}, Services{})
	window := func(n int) func(c *Client) { return func(c *Client) { c.window = n } }
	c := join(t, s, "c", false, window(4))
	c.subscribe(QoS2, "#")
	for i := range 6 {
		publishQoS(t, s, "t", strconv.Itoa(i), []byte{QoS1, QoS2}[i%2])
	}
	var ids []uint16
	for i := range 4 {
		ids = append(ids, c.expectMessage("t", strconv.Itoa(i)).MessageID)
	}
	c.expectNothing()
	c.send(NewPubRecPacket(ids[3]))
	c.expect(PUBREL)
	c.vanish(s)

	// 0, 1 and 2 are not acknowledged, 3 waits for PUBCOMP, 4 and 5 were never sent.
	c = join(t, s, "c", false, window(1))
	again := func(payload string, wantDup bool) *Packet {
		t.Helper()
		m := c.expectMessage("t", payload)
		if m.Dup != wantDup {
			t.Errorf("message %s: DUP = %v", payload, m.Dup)
		}
		return m
	}
	if m := again("0", true); m.MessageID != ids[0] {
		t.Errorf("message 0 has the ID %d, want %d", m.MessageID, ids[0])
	}
	if id := c.expect(PUBREL).MessageID; id != ids[3] { // the window is for PUBLISH only
		t.Errorf("PUBREL for %d, want %d", id, ids[3])
	}
	c.expectNothing()
	c.send(NewPubCompPacket(ids[3]))
	c.expectNothing() // 0 still fills the window
	c.send(NewPubRecPacket(ids[1]))
	c.expect(PUBREL) // the client has 1 from before, so it is not sent again
	c.send(NewPubCompPacket(ids[1]))
	c.expectNothing()
	c.send(NewPubAckPacket(ids[0]))
	again("2", true)
	c.expectNothing()
	c.send(NewPubAckPacket(ids[2]))
	c.send(NewPubAckPacket(again("4", false).MessageID))
	last := again("5", false)
	c.send(NewPubRecPacket(last.MessageID))
	c.expect(PUBREL)
	c.send(NewPubCompPacket(last.MessageID))
	c.expectNothing()
	sess := s.sessionOf("c")
	sess.mu.Lock()
	defer sess.mu.Unlock()
	if len(sess.inflight)+len(sess.again)+len(sess.queue) != 0 || s.sessionMemory.used("") != 0 {
		t.Errorf("left: %d inflight, %d again, %d queued, %d bytes", len(sess.inflight), len(sess.again), len(sess.queue), s.sessionMemory.used(""))
	}
}

func TestMessageExpiry(t *testing.T) {
	store := newSessionStore()
	s := startServer(t, Config{}, Services{Sessions: store})
	publish := func(payload string, validFor time.Duration) {
		t.Helper()
		m := Message{Topic: "t", Payload: []byte(payload), QoS: QoS1, Timestamp: time.Now().UTC()}
		if validFor > 0 {
			m.ValidUntil = m.Timestamp.Add(validFor)
		}
		if err := s.publish(nil, m); err != nil {
			t.Fatal(err)
		}
	}
	expire := func(from func(sess *session) []*entry) { // as if the time had passed
		sess := s.sessionOf("c")
		sess.mu.Lock()
		defer sess.mu.Unlock()
		for _, e := range from(sess) {
			if !e.Message.ValidUntil.IsZero() {
				e.Message.ValidUntil = time.Now().Add(-time.Second)
			}
		}
	}

	c := resume(t, s, "c", false)
	c.subscribe(QoS1, "t")
	publish("sent", time.Hour)
	c.expectMessage("t", "sent")
	c.leave(s)
	expire(func(sess *session) []*entry { return ordered(sess.inflight) })
	publish("late", time.Hour)
	expire(func(sess *session) []*entry { return sess.queue })
	publish("lasts", 0)
	publish("in time", 2*time.Hour)

	c = resume(t, s, "c", true)
	for _, payload := range []string{"sent", "lasts", "in time"} { // a message that was sent stays
		c.send(NewPubAckPacket(c.expectMessage("t", payload).MessageID))
	}
	c.expectNothing()
	c.leave(s)

	// The memory and the store do not wait until the client is back.
	publish("short", time.Hour)
	publish("longer", 2*time.Hour)
	publish("lasts", 0)
	sess := s.sessionOf("c")
	for _, step := range []struct {
		after time.Duration
		want  int
	}{{59 * time.Minute, 3}, {61 * time.Minute, 2}, {3 * time.Hour, 1}, {1000 * time.Hour, 1}} {
		sess.dropExpired(time.Now().Add(step.after))
		sess.mu.Lock()
		if n := len(sess.queue); n != step.want {
			t.Errorf("%d messages after %v, want %d", n, step.after, step.want)
		}
		sess.mu.Unlock()
	}
	if n := s.sessionMemory.used(""); n != messageOverhead+6 {
		t.Errorf("%d bytes for one message", n)
	}
	eventually(t, "store cleaned", func() bool { return store.messages("c") == 1 })
}

// The properties of a message and the identifiers of its receiver survive a restart, and no
// receiver changes what the others get.
func TestPropertiesReachTheSession(t *testing.T) {
	store := newSessionStore()
	services := Services{Sessions: store}
	s := startServer(t, Config{}, services)
	for id, sub := range map[string]Subscription{"a": {ID: 5}, "b": {ID: 300}, "c": {}} {
		c := resume(t, s, id, false)
		sub.Filter, sub.QoS = "t", QoS1
		subscribeWith(t, s, id, sub)
		c.leave(s)
	}
	properties := make([]byte, 0, 100) // with free space, where an append would hit the others
	properties = append(properties, propContentType, 0, 1, 'x')
	until := time.Now().UTC().Add(time.Hour)
	if err := s.publish(nil, Message{Topic: "t", QoS: QoS1, Properties: properties, ValidUntil: until}); err != nil {
		t.Fatal(err)
	}
	s = restart(t, s, Config{}, services, store)
	for id, want := range map[string]string{"a": "\x03\x00\x01x\x0b\x05", "b": "\x03\x00\x01x\x0b\xac\x02", "c": "\x03\x00\x01x"} {
		sess := s.sessionOf(id)
		sess.mu.Lock()
		if len(sess.queue) != 1 || string(sess.queue[0].Message.Properties) != want || !sess.queue[0].Message.ValidUntil.Equal(until) {
			t.Errorf("%s: queue = %+v, want the properties %q", id, sess.queue, want)
		}
		sess.mu.Unlock()
	}
	if n, want := s.sessionMemory.used(""), int64(3*(messageOverhead+1+4)+2+3); n != want {
		t.Errorf("%d bytes, want %d", n, want)
	}
}

func TestExpiryOfTheClient(t *testing.T) {
	for name, test := range map[string]struct {
		setting time.Duration
		client  *uint32
		alive   time.Duration
		over    time.Duration // 0 is never
	}{
		"the client wants less":    {time.Hour, new(uint32(60)), 59 * time.Second, 61 * time.Second},
		"the setting allows less":  {time.Minute, new(uint32(3600)), 59 * time.Second, 61 * time.Second},
		"only the client":          {0, new(uint32(60)), 59 * time.Second, 61 * time.Second},
		"only the setting":         {time.Minute, nil, 59 * time.Second, 61 * time.Second},
		"nobody":                   {0, nil, 100_000 * time.Hour, 0},
		"the largest client value": {0, new(uint32(1<<32 - 1)), (1<<32 - 60) * time.Second, 1 << 32 * time.Second},
	} {
		t.Run(name, func(t *testing.T) {
			store := newSessionStore()
			services, config := Services{Sessions: store}, Config{Sessions: Sessions{Expiry: test.setting}}
			s := startServer(t, config, services)
			join(t, s, "c", false, func(c *Client) { c.expiry = test.client }).leave(s)
			s = restart(t, s, config, services, store)
			s.expireSessions(time.Now().Add(test.alive))
			if s.sessionOf("c") == nil {
				t.Fatalf("ended after %v", test.alive)
			}
			if test.over == 0 {
				return
			}
			s.expireSessions(time.Now().Add(test.over))
			if s.sessionOf("c") != nil || store.messages("c") != -1 {
				t.Errorf("still there after %v", test.over)
			}
		})
	}
	t.Run("a client that comes back changes it", func(t *testing.T) {
		store := newSessionStore()
		s := startServer(t, Config{}, Services{Sessions: store})
		join(t, s, "c", false, func(c *Client) { c.expiry = new(uint32(60)) }).leave(s)
		resume(t, s, "c", true).leave(s) // 3.1.1: no limit of its own
		if s.expireSessions(inFuture()); s.sessionOf("c") == nil || store.state("c").Expiry != nil {
			t.Fatal("the old expiry is still valid")
		}
		join(t, s, "c", false, func(c *Client) { c.expiry = new(uint32(0)) }).leave(s)
		if s.sessionOf("c") != nil || store.messages("c") != -1 {
			t.Error("the session outlived a connection with the expiry 0")
		}
	})
}

// sendDueWills also waits until the wills are out.
func sendDueWills(t *testing.T, s *Server, now time.Time) {
	t.Helper()
	s.sendDueWills(now)
	eventually(t, "wills sent", func() bool { return len(s.sending) == 0 })
}

func waitingWill(s *Server, id string) *Will {
	sess := s.sessionOf(id)
	sess.mu.Lock()
	defer sess.mu.Unlock()
	return sess.will
}

// watch connects a client that gets the wills.
func watch(t *testing.T, s *Server) *testClient {
	t.Helper()
	watcher := connect(t, s, "watcher")
	watcher.subscribe(QoS0, "will/#")
	return watcher
}

func TestDelayedWill(t *testing.T) {
	store := newSessionStore()
	s := startServer(t, Config{Sessions: Sessions{Expiry: 2 * time.Hour}}, Services{Sessions: store})
	watcher := watch(t, s)
	login := func(delay time.Duration, clean bool, expiry *uint32) *testClient {
		return join(t, s, "c", clean, func(c *Client) { c.will, c.expiry = delayedWill("will/c", delay), expiry })
	}

	login(time.Hour, false, nil).vanish(s)
	watcher.expectNothing()
	if will := store.state("c").Will; will == nil || string(will.Message.Payload) != "gone" || time.Until(will.DueAt) < 59*time.Minute {
		t.Errorf("stored will = %+v", will)
	}
	if n := s.sessionMemory.used(""); n != messageOverhead+10 {
		t.Errorf("%d bytes for the will", n)
	}
	sendDueWills(t, s, time.Now().Add(59*time.Minute))
	watcher.expectNothing()
	sendDueWills(t, s, time.Now().Add(61*time.Minute))
	watcher.expectMessage("will/c", "gone")
	sendDueWills(t, s, inFuture())
	watcher.expectNothing()
	if s.expireSessions(time.Now()); store.state("c").Will != nil || s.sessionMemory.used("") != 0 {
		t.Errorf("the will that was sent is still there: store %+v, %d bytes", store.state("c").Will, s.sessionMemory.used(""))
	}

	login(time.Hour, false, nil).vanish(s)
	c := resume(t, s, "c", true) // cancels it
	if n := s.sessionMemory.used(""); n != 0 {
		t.Errorf("%d bytes for a cancelled will", n)
	}
	c.leave(s)
	if sendDueWills(t, s, time.Now().Add(61*time.Minute)); store.state("c").Will != nil {
		t.Error("the cancelled will is still in the store")
	}
	watcher.expectNothing()

	login(time.Hour, false, nil).leave(s) // a goodbye
	sendDueWills(t, s, time.Now().Add(61*time.Minute))
	watcher.expectNothing()

	login(24*time.Hour, false, new(uint32(60))).vanish(s) // the session ends before the delay
	sendDueWills(t, s, time.Now().Add(59*time.Second))
	watcher.expectNothing()
	store.fail(errors.New("database is away")) // the will does not wait for the store
	sendDueWills(t, s, time.Now().Add(61*time.Second))
	watcher.expectMessage("will/c", "gone")
	store.fail(nil)
	s.expireSessions(time.Now().Add(61 * time.Second))
	watcher.expectNothing()

	login(time.Hour, false, nil).vanish(s)
	connect(t, s, "c").leave(s) // a clean start ends the session
	watcher.expectMessage("will/c", "gone")

	login(time.Hour, true, new(uint32(0))).vanish(s) // the session ends with the connection
	watcher.expectMessage("will/c", "gone")
	login(0, false, nil).vanish(s)
	watcher.expectMessage("will/c", "gone")
	if n := s.sessionMemory.used(""); n != 0 {
		t.Errorf("%d bytes at the end", n)
	}
}

func TestDelayedWillSurvivesARestart(t *testing.T) {
	store := newSessionStore()
	services, config := Services{Sessions: store}, Config{MaxQueue: 1000}
	s := startServer(t, config, services)
	away := join(t, s, "away", false, func(c *Client) {
		c.will = delayedWill("will/away", time.Hour)
		c.will.MessageExpiry = new(uint32(60))
	})
	away.vanish(s)
	join(t, s, "connected", false, func(c *Client) { c.will = delayedWill("will/connected", time.Hour) })
	join(t, s, "clean", true, func(c *Client) { c.will, c.expiry = delayedWill("will/clean", time.Hour), new(uint32(0)) })
	sub := join(t, s, "sub", false, unchanged)
	sub.subscribe(QoS1, "will/#")

	s = restart(t, s, config, services, store)
	if from := waitingWill(s, "away").from; from.id != "away" || from.connectionID == "" {
		t.Errorf("publisher after the restart = %+v, plugins would take it for the API", from)
	}
	sendDueWills(t, s, time.Now().Add(61*time.Minute))
	sess := s.sessionOf("sub")
	got := map[string]Message{}
	sess.mu.Lock()
	for _, e := range sess.queue {
		got[e.Message.Topic] = e.Message
	}
	sess.mu.Unlock()
	if _, ok := got["will/connected"]; !ok || len(got) != 2 {
		t.Fatalf("wills after the restart: %+v", got)
	}
	m := got["will/away"]
	if d := m.ValidUntil.Sub(m.Timestamp); d != time.Minute || time.Since(m.Timestamp) > testTimeout {
		t.Errorf("valid for %v from %v, want a minute from now", d, m.Timestamp)
	}
	s = restart(t, s, config, services, store) // the store learns only now that the wills are out
	sendDueWills(t, s, inFuture())
	sess = s.sessionOf("sub")
	sess.mu.Lock()
	defer sess.mu.Unlock()
	if len(sess.queue) != 2 {
		t.Errorf("%d wills after the second restart, want the same 2", len(sess.queue))
	}
}

func TestDelayedWillNeedsAPermission(t *testing.T) {
	auth := newFakeAuth()
	auth.set("ann", "will/c", true)
	auth.set("mallory", "will/#", true)
	store := newSessionStore()
	services := Services{Authenticator: auth, Authorizer: auth, Sessions: store}
	s := startServer(t, Config{}, services)
	watcher := dial(t, s)
	watcher.login(NewConnectPacket("watcher", "mallory", []byte("secret"), true), ConnAccepted)
	watcher.subscribe(QoS0, "will/#")
	vanish := func() {
		join(t, s, "c", false, func(c *Client) { c.user, c.will = "ann", delayedWill("will/c", time.Hour) }).vanish(s)
	}

	vanish()
	sendDueWills(t, s, inFuture())
	watcher.expectMessage("will/c", "gone")
	vanish()
	auth.set("ann", "will/c", false)
	sendDueWills(t, s, inFuture())
	watcher.expectNothing()

	auth.set("ann", "will/c", true)
	vanish()
	s.RemoveUser("ann")
	watcher.expectNothing()
	if n := s.sessionMemory.used("ann"); n != 0 || store.messages("c") != -1 {
		t.Errorf("%d bytes of a deleted user, session in the store: %v", n, store.messages("c") != -1)
	}

	// A panic in a will must neither end the broker nor repeat the will.
	auth.mu.Lock()
	auth.panicOn = "will/c"
	auth.mu.Unlock()
	join(t, s, "c", false, func(c *Client) { c.user, c.will = "ann", delayedWill("will/c", time.Millisecond) }).vanish(s)
	eventually(t, "panic", func() bool {
		auth.mu.Lock()
		defer auth.mu.Unlock()
		return auth.panics == 1
	})
	auth.mu.Lock()
	auth.panicOn = ""
	auth.mu.Unlock()
	watcher.expectNothing()
}

// The timer runs next to clients that come back. A will goes out once or not at all.
func TestDueWillAndResumeAtTheSameTime(t *testing.T) {
	s := startServer(t, Config{MaxQueue: 1000}, Services{Sessions: newSessionStore()})
	sub := resume(t, s, "sub", false)
	sub.subscribe(QoS1, "will/#")
	sub.leave(s)
	waiting := func() int {
		sess := s.sessionOf("sub")
		sess.mu.Lock()
		defer sess.mu.Unlock()
		return len(sess.queue)
	}
	for i := range 50 {
		join(t, s, "c", false, func(c *Client) { c.will = delayedWill("will/c", time.Hour) }).vanish(s)
		before := waiting()
		var wg sync.WaitGroup
		for range 4 {
			wg.Go(func() { s.sendDueWills(inFuture()) })
		}
		comesBack := i%2 == 0
		if comesBack {
			resume(t, s, "c", true).leave(s)
		}
		wg.Wait()
		eventually(t, "wills sent", func() bool { return len(s.sending) == 0 })
		if n := waiting() - before; n > 1 || (n == 0 && !comesBack) {
			t.Fatalf("round %d: the will went out %d times", i, n)
		}
		if waitingWill(s, "c") != nil {
			t.Fatal("a will still waits")
		}
	}
}

// The store was away when the client vanished. Stop makes up for it.
func TestEndOfConnectionIsStoredLater(t *testing.T) {
	store := newSessionStore()
	services := Services{Sessions: store}
	s := startServer(t, Config{}, services)
	c := join(t, s, "c", false, func(c *Client) { c.will = delayedWill("will/c", time.Hour) })
	store.fail(errors.New("database is away"))
	c.vanish(s)
	if s.expireSessions(time.Now()) {
		t.Error("no pause after a store error")
	}
	store.fail(nil)
	if state := store.state("c"); state.Will != nil || !state.DisconnectedAt.IsZero() {
		t.Fatalf("the store did not fail, so this test shows nothing: %+v", state)
	}
	s = restart(t, s, Config{}, services, store)
	if state := store.state("c"); waitingWill(s, "c") == nil || state.DisconnectedAt.IsZero() {
		t.Errorf("after the restart: %+v", state)
	}
}

// The client is back before the timer has seen that the will was due.
func TestResumeAfterTheWillWasDue(t *testing.T) {
	s := startServer(t, Config{}, Services{Sessions: newSessionStore()})
	watcher := watch(t, s)
	join(t, s, "c", false, func(c *Client) { c.will = delayedWill("will/c", time.Hour) }).vanish(s)
	sess := s.sessionOf("c")
	sess.mu.Lock()
	sess.will.DueAt = time.Now()
	sess.mu.Unlock()
	resume(t, s, "c", true)
	watcher.expectMessage("will/c", "gone")
	watcher.expectNothing()
}

// A database that does not answer holds up what it stores, but no will of another client.
func TestHangingStoreDoesNotDelayWills(t *testing.T) {
	messages := &fakeStore{hang: make(chan struct{})}
	s := startServer(t, Config{RetainAvailable: true}, Services{Sessions: newSessionStore(), Messages: messages})
	t.Cleanup(func() { close(messages.hang) }) // before the server stops
	watcher := watch(t, s)
	leave := func(id string, delay time.Duration, retain bool) {
		join(t, s, id, false, func(c *Client) {
			c.will = delayedWill("will/"+id, delay)
			c.will.Message.Retain = retain
		}).vanish(s)
	}
	stripe := func(id string) uint64 { return maphash.String(s.saving.seed, id) % uint64(len(s.saving.locks)) }
	other := "other"
	for stripe(other) == stripe("over") {
		other += "x"
	}

	leave("over", 24*time.Hour, false)
	leave("retained", time.Millisecond, true) // its goroutine hangs in the store
	eventually(t, "will in the store call", func() bool { return messages.hanging.Load() == 1 })
	unlock := s.saving.lock("over") // as if a store call of this client did not return
	defer unlock()
	sess := s.sessionOf("over")
	sess.mu.Lock()
	sess.expiry, sess.disconnectedAt = new(uint32(1)), time.Now().Add(-time.Hour) // runExpiry waits for the lock now
	sess.mu.Unlock()
	watcher.expectMessage("will/over", "gone") // at the end of the session, although nobody can end it
	leave(other, time.Millisecond, false)
	watcher.expectMessage("will/"+other, "gone")
}

// A lack of memory can drop a will while the store still writes it. It must not come back later.
func TestWillDroppedWhileItIsStored(t *testing.T) {
	store := newSessionStore()
	s := startServer(t, Config{}, Services{Sessions: store})
	c := join(t, s, "c", false, func(c *Client) { c.will = delayedWill("will/c", time.Hour) })
	sess := s.sessionOf("c")
	store.mu.Lock()
	store.during = func() { sess.takeDueWill(inFuture()) }
	store.mu.Unlock()
	c.vanish(s)
	if store.state("c").Will == nil {
		t.Fatal("the store did not get the will, so this test shows nothing")
	}
	if s.expireSessions(time.Now()); store.state("c").Will != nil {
		t.Error("the dropped will stays in the store and goes out after a restart")
	}
	if sess.isStale() {
		t.Error("the session is written again every second")
	}
}

// Without memory the messages go first and the will last.
func TestWillNeedsMemory(t *testing.T) {
	const share = 2 * (messageOverhead + 10)
	store := newSessionStore()
	s := startServer(t, Config{Sessions: Sessions{MaxMemory: userShare * share}}, Services{Sessions: store})
	leave := func(id string) {
		join(t, s, id, false, func(c *Client) { c.will = delayedWill("will/c", time.Hour) }).vanish(s)
	}
	leave("a")
	subscribeWith(t, s, "a", Subscription{Filter: "t", QoS: QoS1})
	publishQoS(t, s, "t", "123456789", QoS1)
	leave("b") // full now: b has nothing but its will to give up
	if waitingWill(s, "a") == nil || waitingWill(s, "b") != nil || store.state("b").Will != nil {
		t.Error("a must keep its will, and b must lose the one that does not fit")
	}
	publishQoS(t, s, "t", "1234567890123456789", QoS1) // a has a message to give up before its will
	if waitingWill(s, "a") == nil || s.sessionMemory.used("") != messageOverhead+10 {
		t.Errorf("a lost its will, or the message stayed: %d bytes", s.sessionMemory.used(""))
	}
}

func TestRetainedMessagesExpire(t *testing.T) {
	store := &fakeStore{}
	s := startServer(t, Config{}, Services{Messages: store})
	retain := func(topic, payload string, validFor time.Duration) {
		t.Helper()
		m := Message{Topic: topic, Payload: []byte(payload), Retain: true, Timestamp: time.Now().UTC()}
		if validFor != 0 {
			m.ValidUntil = m.Timestamp.Add(validFor)
		}
		if err := s.publish(nil, m); err != nil {
			t.Fatal(err)
		}
	}
	stored := func(topic string) string {
		store.mu.Lock()
		defer store.mu.Unlock()
		return store.retained[topic]
	}
	s.ApplyRetained(Message{Topic: "r/over", Payload: []byte("x"), ValidUntil: time.Now().Add(-time.Second)})
	if n := len(s.retained.match("r/over", time.Now())) + len(s.retained.match("#", time.Now())); n != 0 {
		t.Errorf("an expired message matches %d times", n)
	}
	retain("r/short", "1", time.Hour)
	retain("r/long", "2", 2*time.Hour)
	retain("r/replaced", "3", time.Hour)
	retain("r/lasts", "4", 0)

	c := connect(t, s, "c")
	names := s.retained.expired(time.Now().Add(90 * time.Minute)) // a newer message arrives after the search
	retain("r/replaced", "new", 0)
	for _, name := range names {
		if err := s.dropRetained(name, time.Now().Add(90*time.Minute), true); err != nil {
			t.Error(err)
		}
	}
	if stored("r/short") != "" || stored("r/replaced") != "new" || stored("r/long") != "2" || stored("r/lasts") != "4" {
		t.Errorf("store = %v", store.retained)
	}
	c.subscribe(QoS0, "r/replaced", "r/short")
	c.expectMessage("r/replaced", "new")
	c.expectNothing()

	store.mu.Lock()
	store.broken = errors.New("database is away")
	store.mu.Unlock()
	s.dropExpiredRetained(time.Now().Add(121 * time.Minute))
	if n := s.RetainedMessageCount(); n != 2 { // replaced and lasts
		t.Errorf("%d retained messages, want 2", n)
	}
	s.dropExpiredRetained(time.Now().Add(1000 * time.Hour))
	if n := s.RetainedMessageCount(); n != 2 {
		t.Errorf("%d retained messages without an expiry, want 2", n)
	}
}

// The timer of the broker does all of it without a call from outside.
func TestTimer(t *testing.T) {
	s := startServer(t, Config{}, Services{Sessions: newSessionStore()}) // also without the expiry setting
	watcher := watch(t, s)
	c := join(t, s, "c", false, func(c *Client) { c.will, c.expiry = delayedWill("will/c", time.Hour), new(uint32(1)) })
	c.vanish(s)
	watcher.expectMessage("will/c", "gone")
	eventually(t, "session ended", func() bool { return s.sessionOf("c") == nil })
	s.ApplyRetained(Message{Topic: "r", Payload: []byte("x"), ValidUntil: time.Now()})
	eventually(t, "retained message dropped", func() bool { return s.RetainedMessageCount() == 0 })
}
