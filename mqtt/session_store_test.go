package mqtt

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"
)

// sessionStore keeps sessions like the database does: messages and subscriptions need their
// session, and go away with it.
type sessionStore struct {
	mu       sync.Mutex
	sessions map[string]*storedSession
	broken   error
	refuse   string // messages with this topic are refused, with everything in the same call
	writes   int    // saved messages
	during   func() // runs in UpdateSession, after the caller has read the state
}

type storedSession struct {
	state    SessionState
	subs     map[string]Subscription
	messages map[int64]SessionMessage
}

func newSessionStore() *sessionStore { return &sessionStore{sessions: map[string]*storedSession{}} }

func (f *sessionStore) fail(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.broken = err
}

func (f *sessionStore) CreateSession(_ context.Context, state SessionState) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.broken == nil {
		f.sessions[state.ClientID] = &storedSession{state, map[string]Subscription{}, map[int64]SessionMessage{}}
	}
	return f.broken
}

func (f *sessionStore) UpdateSession(_ context.Context, state SessionState) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.during != nil {
		f.during()
	}
	if stored := f.sessions[state.ClientID]; stored != nil && f.broken == nil {
		stored.state.DisconnectedAt, stored.state.Expiry, stored.state.Will = state.DisconnectedAt, state.Expiry, nil
		if state.Will != nil { // only what the database has columns for
			stored.state.Will = &Will{Message: state.Will.Message, MessageExpiry: state.Will.MessageExpiry, DueAt: state.Will.DueAt}
		}
	}
	return f.broken
}

func (f *sessionStore) state(id string) SessionState {
	f.mu.Lock()
	defer f.mu.Unlock()
	if stored := f.sessions[id]; stored != nil {
		return stored.state
	}
	return SessionState{}
}

func (f *sessionStore) DeleteSession(_ context.Context, id string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.broken == nil {
		delete(f.sessions, id)
	}
	return f.broken
}

func (f *sessionStore) ChangeSubscriptions(_ context.Context, id string, save []Subscription, remove []string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	stored := f.sessions[id]
	if f.broken != nil {
		return f.broken
	}
	if stored == nil {
		return errors.New("no such session")
	}
	for _, filter := range remove {
		delete(stored.subs, filter)
	}
	for _, sub := range save {
		stored.subs[sub.Filter] = sub
	}
	return nil
}

func (f *sessionStore) ChangeMessages(_ context.Context, save []SessionMessage, remove []MessageKey) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.broken != nil {
		return f.broken
	}
	if f.refuse != "" && slices.ContainsFunc(save, func(m SessionMessage) bool { return m.Message.Topic == f.refuse }) {
		return ErrRefused
	}
	for _, key := range remove {
		if stored := f.sessions[key.ClientID]; stored != nil {
			delete(stored.messages, key.Seq)
		}
	}
	for _, m := range save {
		if stored := f.sessions[m.ClientID]; stored != nil {
			stored.messages[m.Seq] = m
			f.writes++
		}
	}
	return nil
}

func (f *sessionStore) list() []StoredSession {
	f.mu.Lock()
	defer f.mu.Unlock()
	var list []StoredSession
	for _, stored := range f.sessions {
		item := StoredSession{SessionState: stored.state}
		for _, sub := range stored.subs {
			item.Subscriptions = append(item.Subscriptions, sub)
		}
		for _, m := range stored.messages {
			item.Messages = append(item.Messages, m)
		}
		slices.SortFunc(item.Messages, func(a, b SessionMessage) int { return cmp.Compare(a.Seq, b.Seq) })
		list = append(list, item)
	}
	return list
}

func (f *sessionStore) messages(id string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	if stored := f.sessions[id]; stored != nil {
		return len(stored.messages)
	}
	return -1
}

// restart stops the server and starts another one with what the store has.
func restart(t *testing.T, old *Server, config Config, services Services, store *sessionStore) *Server {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), testTimeout)
	defer cancel()
	if err := old.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	s := newTestServer(t, config, services)
	if err := s.RestoreSessions(store.list()); err != nil {
		t.Fatal(err)
	}
	if err := s.Start(); err != nil {
		t.Fatal(err)
	}
	return s
}

func TestSessionsSurviveARestart(t *testing.T) {
	store := newSessionStore()
	services := Services{Sessions: store}
	s := startServer(t, Config{}, services)
	c := resume(t, s, "c", false)
	c.subscribe(QoS2, "t/#", "gone")
	c.send(NewUnsubscribePacket([]string{"gone"}, 2))
	c.expect(UNSUBACK)
	publishQoS(t, s, "t/1", "sent", QoS1)
	publishQoS(t, s, "t/2", "received", QoS2)
	sent, received := c.expectMessage("t/1", "sent"), c.expectMessage("t/2", "received")
	c.send(NewPubRecPacket(received.MessageID))
	c.expect(PUBREL)
	watcher := connect(t, s, "watcher")
	watcher.subscribe(QoS0, "other")
	c.send(NewPublishPacket("other", []byte("incoming"), QoS2, 9, false, false))
	c.expect(PUBREC)
	watcher.expectMessage("other", "incoming")
	c.leave(s)
	publishQoS(t, s, "t/3", "queued", QoS1)

	s = restart(t, s, Config{}, services, store)
	watcher = connect(t, s, "watcher")
	watcher.subscribe(QoS0, "other")
	c = resume(t, s, "c", true)
	if m := c.expectMessage("t/1", "sent"); !m.Dup || m.MessageID != sent.MessageID {
		t.Errorf("sent message after the restart: %+v", m)
	}
	if p := c.expect(PUBREL); p.MessageID != received.MessageID {
		t.Errorf("PUBREL for %d, want %d", p.MessageID, received.MessageID)
	}
	queued := c.expectMessage("t/3", "queued")
	if queued.Dup || queued.MessageID == sent.MessageID || queued.MessageID == received.MessageID {
		t.Errorf("queued message after the restart: %+v", queued)
	}
	c.send(NewPublishPacket("other", []byte("incoming"), QoS2, 9, true, false))
	c.expect(PUBREC)
	c.send(NewPubRelPacket(9))
	c.expect(PUBCOMP)
	watcher.expectNothing() // it had the message before the restart
	c.send(NewPubAckPacket(sent.MessageID))
	c.send(NewPubCompPacket(received.MessageID))
	c.send(NewPubAckPacket(queued.MessageID))
	c.expectNothing()

	s = restart(t, s, Config{}, services, store)
	if n := store.messages("c"); n != 0 || s.SubscriptionCount() != 1 {
		t.Errorf("%d messages and %d subscriptions after everything was acknowledged", n, s.SubscriptionCount())
	}
	resume(t, s, "c", true).expectNothing()
}

func TestAcknowledgedMessagesAreNeverStored(t *testing.T) {
	store := newSessionStore()
	j := newJournal(store) // no run: the test flushes
	_ = store.CreateSession(t.Context(), SessionState{ClientID: "c"})
	s := newTestServer(t, Config{}, Services{})
	s.journal = j
	sess := s.newSession("c", "", true)
	message := func(id string) Message { return Message{Topic: id, QoS: QoS1} }

	sess.enqueue(message("a"), true)
	sess.trim(1)
	sess.recheck(func(string) bool { return false }) // gone before the first flush
	if err := j.flush(); err != nil || store.writes != 0 {
		t.Errorf("%d writes, error %v", store.writes, err)
	}

	sess.enqueue(message("b"), true)
	store.fail(errors.New("database is away"))
	if j.flush() == nil {
		t.Error("no error from the store")
	}
	sess.enqueue(message("c"), true)
	store.fail(nil)
	if err := j.flush(); err != nil || store.messages("c") != 2 {
		t.Errorf("%d messages after the second try, error %v", store.messages("c"), err)
	}
	sess.recheck(func(string) bool { return false })
	if err := j.flush(); err != nil || store.messages("c") != 0 {
		t.Errorf("%d messages after the removal, error %v", store.messages("c"), err)
	}

	// Many changes go in several batches, and nothing is written after the end of the session.
	for i := range journalBatch + 1 {
		j.save(SessionMessage{ClientID: "c", Seq: int64(1000 + i)}, true)
	}
	if err := j.flush(); err != nil || store.messages("c") != journalBatch+1 {
		t.Errorf("%d messages, error %v", store.messages("c"), err)
	}
	sess.enqueue(message("d"), true)
	if err := j.endSession("c", false, func() { sess.end() }); err != nil {
		t.Error(err)
	}
	sess.enqueue(message("e"), true)
	_ = store.CreateSession(t.Context(), SessionState{ClientID: "c"}) // a later session with the same ID
	if err := j.flush(); err != nil || store.messages("c") != 0 || s.sessionMemory.used("") != 0 {
		t.Errorf("the new session has %d messages, %d bytes, error %v", store.messages("c"), s.sessionMemory.used(""), err)
	}
}

func TestSessionLimits(t *testing.T) {
	s := startServer(t, Config{Sessions: Sessions{MaxSessions: 2, MaxMessages: 3, MaxMemory: 4 * 4 * (messageOverhead + 2)}}, Services{})
	for _, id := range []string{"a", "b"} {
		c := resume(t, s, id, false)
		c.subscribe(QoS1, id)
		c.leave(s)
	}
	dial(t, s).login(NewConnectPacket("third", "", nil, false), ConnRefusedServerUnavailable)
	connect(t, s, "clean") // a clean session does not count

	for i := range 5 {
		publishQoS(t, s, "a", strconv.Itoa(i), QoS1) // three stay
	}
	for i := range 3 {
		publishQoS(t, s, "b", strconv.Itoa(i), QoS1) // memory for one more
	}
	a := resume(t, s, "a", true)
	for i := 2; i < 5; i++ {
		a.send(NewPubAckPacket(a.expectMessage("a", strconv.Itoa(i)).MessageID))
	}
	a.expectNothing()
	b := resume(t, s, "b", true)
	b.expectMessage("b", "2")
	b.expectNothing()

	clean := dial(t, s)
	clean.login(NewConnectPacket("a", "", nil, true), ConnAccepted) // frees a place
	resume(t, s, "third", false)
}

// One user fills its share of the memory in every way there is. The others do not notice it.
func TestMemoryLimitPerUser(t *testing.T) {
	const payload = 1000
	const size = messageOverhead + 2 + payload // with a topic of two bytes
	auth := newFakeAuth()
	for _, topic := range []string{"m1", "m2", "m3"} {
		auth.set("mallory", topic, true)
	}
	auth.set("ann", "a1", true)
	services := Services{Authenticator: auth, Authorizer: auth}
	s := startServer(t, Config{Sessions: Sessions{MaxMemory: 4 * 10 * size}}, services)
	login := func(id, user string, wantPresent bool) *testClient {
		c := dial(t, s)
		c.send(NewConnectPacket(id, user, []byte("secret"), false))
		if ack := c.expect(CONNACK); ack.ReturnCode != ConnAccepted || (ack.ConnectFlags == 1) != wantPresent {
			t.Fatalf("CONNACK for %s = %+v", id, ack)
		}
		return c
	}
	big := string(make([]byte, payload))
	used := s.sessionMemory.used

	ann := login("ann", "ann", false)
	ann.subscribe(QoS1, "a1")
	ann.leave(s)

	incoming := login("incoming", "mallory", false)
	for i := range 60 { // QoS 2 without PUBREL: their packet IDs need more than the share
		incoming.send(NewPublishPacket("m1", []byte(big), QoS2, uint16(i+1), false, false))
		incoming.expect(PUBREC)
	}
	incoming.leave(s)
	if n := used("mallory"); n > 10*size {
		t.Errorf("%d bytes of incoming messages, the share is %d", n, 10*size)
	}

	sent := login("sent", "mallory", false)
	sent.subscribe(QoS1, "m2")
	for range 40 { // PUBLISH without PUBACK
		publishQoS(t, s, "m2", big, QoS1)
		sent.expect(PUBLISH)
	}
	sent.leave(s)
	queued := login("queued", "mallory", false)
	queued.subscribe(QoS1, "m3")
	queued.leave(s)
	for range 40 {
		publishQoS(t, s, "m3", big, QoS1)
	}
	if n := used("mallory"); n > 10*size {
		t.Errorf("%d bytes in all, the share is %d", n, 10*size)
	}

	busy := login("busy", "mallory", false) // a connected client may go over the share, others do not pay for it
	busy.subscribe(QoS1, "m2")
	for range 90 {
		publishQoS(t, s, "m2", big, QoS1)
		busy.expect(PUBLISH)
	}
	for i := range 9 {
		publishQoS(t, s, "a1", strconv.Itoa(i), QoS1)
	}
	ann = login("ann", "ann", true)
	for i := range 9 {
		ann.expectMessage("a1", strconv.Itoa(i))
	}
}

// A message that the store always refuses must not hold up the others.
func TestRefusedMessageDoesNotStopTheJournal(t *testing.T) {
	store := newSessionStore()
	store.refuse = "bad"
	j := newJournal(store)
	for i := range 200 {
		id := strconv.Itoa(i % 10)
		if i < 10 {
			_ = store.CreateSession(t.Context(), SessionState{ClientID: id})
		}
		m := SessionMessage{ClientID: id, Seq: int64(i), State: MessageQueued, Message: Message{Topic: "good"}}
		if i == 42 || i == 137 {
			m.Message.Topic = "bad"
		}
		j.save(m, true)
	}
	if err := j.flush(); err != nil {
		t.Errorf("flush: %v", err)
	}
	if store.writes != 198 || len(j.pending) != 0 {
		t.Errorf("%d messages stored, want 198; %d sessions still wait", store.writes, len(j.pending))
	}
}

// After a kill the store can still have a packet ID that the client has finished and uses again.
// Only DUP tells the repeat of an old message from a new one (MQTT-3.3.1-1).
func TestIncomingPacketIDsAfterACrash(t *testing.T) {
	stored := StoredSession{SessionState: SessionState{ClientID: "c", DisconnectedAt: time.Now()}}
	for id := range uint16(2) {
		stored.Messages = append(stored.Messages, SessionMessage{
			ClientID: "c", Seq: int64(id + 1), State: MessageIncoming, PacketID: id + 1, Message: Message{QoS: QoS2},
		})
	}
	s := newTestServer(t, Config{}, Services{Sessions: newSessionStore()})
	if err := s.RestoreSessions([]StoredSession{stored}); err != nil {
		t.Fatal(err)
	}
	if err := s.Start(); err != nil {
		t.Fatal(err)
	}
	sub := connect(t, s, "sub")
	sub.subscribe(QoS0, "t")
	c := resume(t, s, "c", true)
	send := func(id uint16, payload string, dup bool) {
		c.send(NewPublishPacket("t", []byte(payload), QoS2, id, dup, false))
		c.expect(PUBREC)
	}
	send(1, "old", true)
	sub.expectNothing()
	send(2, "new", false)
	sub.expectMessage("t", "new")
	send(2, "new", true)
	sub.expectNothing()
	for id := range uint16(2) {
		c.send(NewPubRelPacket(id + 1))
		c.expect(PUBCOMP)
	}
	if n := s.sessionMemory.used(""); n != 0 {
		t.Errorf("%d bytes after everything is finished", n)
	}
}

func TestSubscriptionLimit(t *testing.T) {
	s := startServer(t, Config{MaxPacketSize: 1 << 20}, Services{})
	c := connect(t, s, "c")
	filters := make([]string, maxSubscriptions+1)
	for i := range filters {
		filters[i] = strconv.Itoa(i)
	}
	codes := c.subscribe(QoS1, filters...)
	if codes[maxSubscriptions-1] != QoS1 || codes[maxSubscriptions] != subscribeFailure {
		t.Errorf("last codes = %x", codes[maxSubscriptions-1:])
	}
	if codes := c.subscribe(QoS2, "0", "0", "new"); codes[0] != QoS2 || codes[1] != QoS2 || codes[2] != subscribeFailure {
		t.Errorf("an existing filter and a new one = %x", codes)
	}
	if n := s.SubscriptionCount(); n != maxSubscriptions {
		t.Errorf("%d subscriptions", n)
	}
}

func TestSessionsExpire(t *testing.T) {
	store := newSessionStore()
	services := Services{Sessions: store}
	config := Config{Sessions: Sessions{Expiry: time.Hour}}
	s := startServer(t, config, services)
	away := resume(t, s, "away", false)
	away.subscribe(QoS1, "t")
	away.leave(s)
	resume(t, s, "here", false).subscribe(QoS1, "t")

	s.expireSessions(time.Now().Add(59 * time.Minute))
	if n := s.SubscriptionCount(); n != 2 {
		t.Fatalf("%d subscriptions before the time is over", n)
	}
	store.fail(errors.New("database is away"))
	s.expireSessions(time.Now().Add(61 * time.Minute))
	if n := s.SubscriptionCount(); n != 2 {
		t.Errorf("%d subscriptions, a session that is still in the store must stay", n)
	}
	store.fail(nil)
	s.expireSessions(time.Now().Add(61 * time.Minute))
	if n := s.SubscriptionCount(); n != 1 || store.messages("away") != -1 {
		t.Errorf("%d subscriptions, store has the session: %v", n, store.messages("away") != -1)
	}

	// A client that comes back too late gets a new session, also before the next search.
	resume(t, s, "late", false).leave(s)
	sess := s.sessionOf("late")
	sess.mu.Lock()
	sess.disconnectedAt = time.Now().Add(-2 * time.Hour)
	sess.mu.Unlock()
	resume(t, s, "late", false)
}

func TestSessionBelongsToItsUser(t *testing.T) {
	auth := newFakeAuth()
	auth.set("ann", "ok", true)
	auth.set("ann", "later", true)
	auth.set("ann", "a", true)
	store := newSessionStore()
	services := Services{Authenticator: auth, Authorizer: auth, Sessions: store}
	s := startServer(t, Config{AllowAnonymous: true}, services)
	login := func(code byte) *testClient {
		c := dial(t, s)
		c.login(NewConnectPacket("c", "ann", []byte("secret"), false), code)
		return c
	}

	c := login(ConnAccepted)
	c.subscribe(QoS1, "ok", "later")
	for _, clean := range []bool{true, false} { // nobody else closes the connection or gets the session
		dial(t, s).login(NewConnectPacket("c", "", nil, clean), ConnRefusedIdentifierRejected)
	}
	c.expectNothing()
	c.leave(s)
	dial(t, s).login(NewConnectPacket("c", "", nil, true), ConnRefusedIdentifierRejected)

	// A permission that goes away takes the waiting messages with it.
	publishQoS(t, s, "ok", "1", QoS1)
	publishQoS(t, s, "later", "secret", QoS1)
	auth.set("ann", "later", false)
	s.RecheckUser("ann")
	if n := s.SubscriptionCount(); n != 1 {
		t.Errorf("%d subscriptions of the client that is away, want 1", n)
	}
	c = login(ConnAccepted)
	c.expectMessage("ok", "1") // not acknowledged
	c.expectNothing()
	c.leave(s)

	// The same after a restart, when the permission went away in between.
	auth.set("ann", "ok", false)
	s = restart(t, s, Config{AllowAnonymous: true}, services, store)
	if n := s.SubscriptionCount(); n != 0 {
		t.Errorf("%d subscriptions without a permission after the restart", n)
	}
	c = login(ConnAccepted)
	c.expectNothing()
	c.leave(s)

	// The session of a deleted user ends, connected or not.
	s.RemoveUser("ann")
	if s.sessionOf("c") != nil || store.messages("c") != -1 {
		t.Error("the session of a deleted user is still there")
	}
	c = login(ConnAccepted)
	s.RemoveUser("ann")
	c.expectClosed()
	eventually(t, "session removed", func() bool { return s.sessionOf("c") == nil && store.messages("c") == -1 })
}

func TestStoreErrorsDuringASession(t *testing.T) {
	store := newSessionStore()
	s := startServer(t, Config{}, Services{Sessions: store})
	away := errors.New("database is away")
	login := func(clean bool, code byte) *testClient {
		c := dial(t, s)
		c.login(NewConnectPacket("c", "", nil, clean), code)
		return c
	}

	store.fail(away)
	login(false, ConnRefusedServerUnavailable) // not created
	if s.sessionOf("c") != nil {
		t.Error("a session that was not stored is in memory")
	}
	store.fail(nil)
	c := login(false, ConnAccepted)
	c.subscribe(QoS1, "a")

	store.fail(away)
	if codes := c.subscribe(QoS1, "b"); codes[0] != subscribeFailure {
		t.Errorf("SUBACK = %x although the store failed", codes)
	}
	c.send(NewUnsubscribePacket([]string{"a"}, 3))
	c.expectClosed()
	eventually(t, "client removed", func() bool { return s.ClientCount() == 0 })
	login(false, ConnRefusedServerUnavailable) // not opened
	login(true, ConnRefusedServerUnavailable)  // not deleted
	if n := s.SubscriptionCount(); n != 1 {
		t.Errorf("%d subscriptions, the session must stay", n)
	}
	store.fail(nil)
	login(true, ConnAccepted)
	if store.messages("c") != -1 {
		t.Error("a clean session left the old one in the store")
	}
}

// Many connections fight for one ID. In the end one of them has it, and the session is intact.
func TestParallelLoginsWithOneID(t *testing.T) {
	store := newSessionStore()
	s := startServer(t, Config{}, Services{Sessions: store})
	resume(t, s, "c", false).subscribe(QoS1, "t")
	var wg sync.WaitGroup
	for range 20 {
		c := dial(t, s)
		wg.Go(func() {
			_, _ = c.Write(encode(t, NewConnectPacket("c", "", nil, false)))
			_ = c.SetReadDeadline(time.Now().Add(testTimeout))
			_, _ = ReadPacket(c)
		})
	}
	wg.Wait()
	eventually(t, "one client", func() bool { return s.ClientCount() == 1 })
	c := resume(t, s, "c", true)
	publishQoS(t, s, "t", "x", QoS1)
	c.expectMessage("t", "x")
	if n := s.SubscriptionCount(); n != 1 {
		t.Errorf("%d subscriptions, want 1", n)
	}
}

// After a kill the store can have more sent messages than the window, and one ID twice.
func TestLoadAfterACrash(t *testing.T) {
	stored := StoredSession{SessionState: SessionState{ClientID: "c", DisconnectedAt: time.Now()}}
	add := func(state SessionMessageState, id uint16, payload string) {
		stored.Messages = append(stored.Messages, SessionMessage{
			ClientID: "c", Seq: int64(len(stored.Messages) + 1), State: state, PacketID: id,
			Message: Message{Topic: "t", Payload: []byte(payload), QoS: QoS1},
		})
	}
	add(MessageSent, 1, "old")
	for i := range maxInflight + 10 {
		add(MessageSent, uint16(i+1), strconv.Itoa(i))
	}
	add(MessageQueued, 0, "last")
	s := newTestServer(t, Config{}, Services{Sessions: newSessionStore()})
	if err := s.RestoreSessions([]StoredSession{stored}); err != nil {
		t.Fatal(err)
	}
	if err := s.Start(); err != nil {
		t.Fatal(err)
	}
	c := resume(t, s, "c", true)
	for i := range maxInflight + 10 {
		c.send(NewPubAckPacket(c.expectMessage("t", strconv.Itoa(i)).MessageID))
	}
	c.expectMessage("t", "last")
	if newTestServer(t, Config{}, Services{}).RestoreSessions(nil) == nil {
		t.Error("sessions were restored without a store")
	}
}
