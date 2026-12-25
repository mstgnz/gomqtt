package mqtt

import (
	"cmp"
	"crypto/rand"
	"errors"
	"log/slog"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

// messageOverhead is a rough size of a kept message without topic and payload.
const messageOverhead = 256

// SessionMessageState says how far a message of a session is.
type SessionMessageState string

// States of a session message.
const (
	MessageQueued   SessionMessageState = "queued"   // not sent yet, has no packet ID
	MessageSent     SessionMessageState = "sent"     // the client has not acknowledged it
	MessageReleased SessionMessageState = "released" // QoS 2 after PUBREC, waits for PUBCOMP
	MessageIncoming SessionMessageState = "incoming" // QoS 2 from the client, already delivered, waits for PUBREL
)

// SessionMessage is a message that a session keeps. Seq is its place in the session.
type SessionMessage struct {
	ClientID string
	Seq      int64
	State    SessionMessageState
	PacketID uint16
	Message  Message // without topic and payload when it is released or incoming
}

type entry struct {
	SessionMessage
	live     bool // arrived from another client during this connection
	written  bool // the journal has seen it before
	restored bool // from the store, which can be a second behind after a crash
}

func (e *entry) size() int64 { return e.Message.size() }

// clearContent leaves what a finished message still needs. Its expiry has no meaning any more.
func (m *Message) clearContent() {
	m.Topic, m.Payload, m.Properties, m.ValidUntil = "", nil, nil, time.Time{}
}

// session is what the broker keeps for a client ID: subscriptions (in subscriptions), messages
// and packet IDs. With a clean session it ends with the connection, otherwise it outlives it.
type session struct {
	id          string
	user        string
	persistent  bool
	journal     *journal // nil when nothing is stored
	memory      *memoryUse
	maxMessages int
	maxExpiry   time.Duration // the setting, 0 is no limit
	online      atomic.Bool

	mu             sync.Mutex // protects the fields below
	client         *Client    // nil while the client is away
	disconnectedAt time.Time
	expiry         *uint32 // what the client wants, in seconds; nil leaves only the setting
	will           *Will   // waits while the client is away
	stale          bool    // the store does not have the current state yet
	discard        bool    // the user was deleted: do not keep the session
	ended          bool
	inflight       map[uint16]*entry // sent or released
	again          []*entry          // of inflight: not sent on this connection yet, the oldest first
	incoming       map[uint16]*entry
	queue          []*entry  // waits for a free place in inflight, in the order of arrival
	nextEnd        time.Time // no message in queue expires before it, zero when none expires
	live           int       // live entries in queue; a slow client is recognised by them
	nextID         uint16
	nextSeq        int64
	warned         bool // about dropped messages, once per connection
}

func (s *Server) newSession(id, user string, persistent bool) *session {
	sess := &session{
		id: id, user: user, persistent: persistent,
		memory: s.sessionMemory, maxMessages: s.config.Sessions.MaxMessages, maxExpiry: s.config.Sessions.Expiry,
		inflight: make(map[uint16]*entry),
		incoming: make(map[uint16]*entry),
	}
	if persistent {
		sess.journal = s.journal
	}
	return sess
}

// deliver sends or keeps a message of another client. It does not wait.
func (s *session) deliver(m Message) {
	if m.QoS > QoS0 {
		s.enqueue(m, true)
		return
	}
	s.mu.Lock()
	c := s.client
	s.mu.Unlock()
	if c != nil {
		c.offer(m)
	}
}

// deliverRetained sends a retained message after a subscribe. The reader of the client calls it,
// so it may wait, and the number of retained messages does not count as a slow client.
func (s *session) deliverRetained(c *Client, m Message) {
	if m.QoS > QoS0 {
		s.enqueue(m, false)
		return
	}
	if packet, ok := c.encode(m, 0, false); ok {
		c.reply(packet)
	}
}

// enqueue sends or keeps a message with QoS 1 or 2. live is false for an answer to a subscribe.
func (s *session) enqueue(m Message, live bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ended || (s.client == nil && !s.persistent) {
		return
	}
	e := s.newEntry(MessageQueued, 0, m)
	if len(s.queue)+len(s.again) == 0 && s.hasRoom() {
		s.send(e)
		return
	}
	limit := 0 // messages, 0 means that only the memory is limited
	if s.client == nil {
		limit = s.maxMessages
	} else if e.live = live; e.live {
		if s.live >= s.client.maxQueue {
			if !s.client.isClosed() { // an MQTT 5 client stays until it has read why, or goodbyeTime is over
				slog.Warn("client is too slow, connection closed", "client", s.id)
				s.client.close(ReasonQuotaExceeded, "queue full")
			}
			limit = s.maxMessages // a persistent session keeps the messages until the client is back
		}
		s.live++
	}
	s.queue = append(s.queue, e)
	s.nextEnd = earlier(s.nextEnd, m.ValidUntil)
	s.save(e)
	s.trim(limit)
}

// hasRoom reports whether the client is there and accepts one more unacknowledged message.
func (s *session) hasRoom() bool {
	return s.client != nil && len(s.inflight)-len(s.again) < s.client.window
}

func (s *session) newEntry(state SessionMessageState, id uint16, m Message) *entry {
	s.nextSeq++
	e := &entry{SessionMessage: SessionMessage{ClientID: s.id, Seq: s.nextSeq, State: state, PacketID: id, Message: m}}
	s.memory.add(s.user, e.size())
	return e
}

func (s *session) save(e *entry) {
	s.journal.save(e.SessionMessage, !e.written)
	e.written = true
}

// forget ends the work with a message that is in no list any more.
func (s *session) forget(e *entry) {
	s.memory.add(s.user, -e.size())
	if e.written {
		s.journal.remove(MessageKey{s.id, e.Seq})
	}
}

// trim drops the oldest waiting messages until the session fits into its limits. While the client
// is away, a lack of memory also costs messages that it has not acknowledged, packet IDs of QoS 2
// messages that it has not finished, and in the end its will.
func (s *session) trim(limit int) {
	for len(s.queue) > 0 && (s.memory.full(s.user) || (limit > 0 && len(s.inflight)+len(s.queue) > limit)) {
		s.warnFull()
		s.forget(s.pop())
	}
	if s.client != nil || !s.memory.full(s.user) {
		return
	}
	unfinished := slices.Concat(ordered(s.inflight), ordered(s.incoming))
	slices.SortStableFunc(unfinished, func(a, b *entry) int { return cmp.Compare(b.size(), a.size()) })
	for _, e := range unfinished { // those without a payload are the smallest and go last
		if !s.memory.full(s.user) {
			return
		}
		s.warnFull()
		if e.State == MessageIncoming {
			delete(s.incoming, e.PacketID)
		} else {
			delete(s.inflight, e.PacketID)
		}
		s.forget(e)
	}
	if s.will != nil && s.memory.full(s.user) {
		slog.Warn("will message dropped, no memory", "client", s.id, "user", s.user)
		s.settleWill()
	}
}

// setWill also counts the will in the memory of the user.
func (s *session) setWill(will *Will) {
	if s.will != nil {
		s.memory.add(s.user, -s.will.Message.size())
	}
	if s.will = will; will != nil {
		s.memory.add(s.user, will.Message.size())
	}
}

// settleWill returns the waiting will and forgets it, so that only one caller can send it.
func (s *session) settleWill() *Will {
	will := s.will
	if will != nil {
		s.setWill(nil)
		s.stale = s.journal != nil
	}
	return will
}

func (s *session) warnFull() {
	if !s.warned {
		s.warned = true
		slog.Warn("session is full, messages are dropped", "client", s.id, "user", s.user)
	}
}

func (s *session) pop() *entry {
	e := s.queue[0]
	s.queue[0] = nil // free the payload
	s.queue = s.queue[1:]
	if e.live {
		e.live = false
		s.live--
	}
	return e
}

// send needs a client. It gives the message a free ID and hands it to the writer.
func (s *session) send(e *entry) {
	for {
		s.nextID++
		if _, used := s.inflight[s.nextID]; s.nextID != 0 && !used {
			break
		}
	}
	packet, ok := s.client.encode(e.Message, s.nextID, false)
	if !ok {
		s.forget(e)
		return
	}
	e.State, e.PacketID = MessageSent, s.nextID
	s.inflight[s.nextID] = e
	s.save(e)
	s.client.sendPublish(packet)
}

// sendAgain repeats a message or its PUBREL on a new connection.
func (s *session) sendAgain(e *entry) {
	var packet []byte
	ok := true
	if e.State == MessageReleased {
		packet, _ = NewPubRelPacket(e.PacketID).Encode() // the same bytes in both versions, cannot fail
	} else {
		packet, ok = s.client.encode(e.Message, e.PacketID, true)
	}
	if !ok {
		delete(s.inflight, e.PacketID)
		s.forget(e)
		return
	}
	s.client.sendPublish(packet)
}

// fill sends waiting messages while the client has free places. One that expired while it waited is
// dropped, but one that was sent before is not.
func (s *session) fill() {
	now := time.Now()
	for s.hasRoom() {
		switch {
		case len(s.again) > 0:
			e := s.again[0]
			s.again[0] = nil
			s.again = s.again[1:]
			s.sendAgain(e)
		case len(s.queue) > 0:
			if e := s.pop(); e.Message.expired(now) {
				s.forget(e)
			} else {
				s.send(e)
			}
		default:
			return
		}
	}
}

// answered takes a message out of again: the client knows it from an earlier connection.
func (s *session) answered(e *entry) {
	s.again = slices.DeleteFunc(s.again, func(other *entry) bool { return other == e })
}

// acknowledged handles PUBACK (qos 1) and PUBCOMP (qos 2).
func (s *session) acknowledged(id uint16, qos byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e := s.inflight[id]
	if e == nil || e.Message.QoS != qos {
		return
	}
	delete(s.inflight, id)
	s.answered(e)
	s.forget(e)
	s.fill()
}

// refused handles a PUBREC with an error code: the client does not want the message, and there is no
// PUBREL.
func (s *session) refused(id uint16) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if e := s.inflight[id]; e != nil && e.Message.QoS == QoS2 {
		delete(s.inflight, id)
		s.answered(e)
		s.forget(e)
		s.fill()
	}
}

// received handles PUBREC: the client has the message, so only its ID is still needed. It returns
// false for an ID that is not in use.
func (s *session) received(id uint16) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	e := s.inflight[id]
	if e == nil || e.Message.QoS != QoS2 {
		return false
	}
	if e.State == MessageReleased {
		return true
	}
	s.answered(e)
	s.memory.add(s.user, -e.size())
	e.State = MessageReleased
	e.Message.clearContent()
	s.memory.add(s.user, e.size())
	s.save(e)
	return true
}

// isRepeat reports whether a QoS 2 message of the client was delivered before. An ID from the
// store can be out of date after a crash, so there only DUP makes a repeat (MQTT-3.3.1-1).
// A client has maxInflight IDs for free, more need memory.
func (s *session) isRepeat(id uint16, dup bool) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if e := s.incoming[id]; e != nil {
		return dup || !e.restored, nil
	}
	if len(s.incoming) >= maxInflight && s.memory.full(s.user) {
		return false, &reasonError{ReasonQuotaExceeded, errors.New("no memory for more QoS 2 messages without PUBREL")}
	}
	return false, nil
}

// delivered keeps the packet ID of a QoS 2 message until PUBREL. It comes after the delivery, so
// that a crash in between repeats the message and does not lose it.
func (s *session) delivered(id uint16, m Message) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ended {
		return
	}
	if old := s.incoming[id]; old != nil {
		s.forget(old)
	}
	m.clearContent()
	e := s.newEntry(MessageIncoming, id, m)
	s.incoming[id] = e
	s.save(e)
}

// release handles PUBREL: the client may use the packet ID again. It returns false for an ID that
// was not in use.
func (s *session) release(id uint16) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.incoming[id]
	if ok {
		delete(s.incoming, id)
		s.forget(e)
	}
	return ok
}

// setExpiry takes over the session expiry of a DISCONNECT packet.
func (s *session) setExpiry(seconds *uint32) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.expiry = seconds
}

// ordered returns messages in the order of their arrival, the oldest first.
func ordered(entries map[uint16]*entry) []*entry {
	return slices.SortedFunc(maps.Values(entries), func(a, b *entry) int { return cmp.Compare(a.Seq, b.Seq) })
}

// attach gives the session to a new connection, which cancels a waiting will (MQTT-3.1.3-9), and
// sends again what the client has not acknowledged (MQTT-4.4.0-1, MQTT-4.6.0-1), as far as its
// window allows. The writer of c must not run yet.
func (s *session) attach(c *Client, mayRead func(topic string) bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.dropForbidden(mayRead)
	s.client, s.expiry = c, c.expiry
	s.setWill(nil)
	s.stale = false // the caller has stored the resume
	s.live, s.warned = 0, false
	for _, e := range s.queue {
		e.live = false // the backlog does not make the client slow
	}
	unfinished := ordered(s.inflight)
	if len(unfinished) > cap(c.publishes) { // possible after a crash only
		c.publishes = make(chan []byte, len(unfinished))
	}
	free := c.window
	for _, e := range unfinished {
		if e.State == MessageSent && free <= 0 {
			s.again = append(s.again, e)
			continue
		}
		free-- // a PUBREL goes out in any case
		s.sendAgain(e)
	}
	s.fill()
	s.online.Store(true)
}

// detach keeps the session without a connection, and will until it is due. It returns false when
// the session has to end; the will is then up to the caller.
func (s *session) detach(now time.Time, will *Will) bool {
	s.online.Store(false)
	s.mu.Lock()
	defer s.mu.Unlock()
	s.client, s.disconnectedAt, s.again = nil, now, nil
	if !s.persistent || s.discard || (s.expiry != nil && *s.expiry == 0) {
		return false
	}
	s.setWill(will)
	s.trim(s.maxMessages)
	return true
}

// stateToStore is what the store keeps of the session apart from its content. The caller stores it
// and reports a failure with markStale. A change in the meantime makes the store stale again.
func (s *session) stateToStore() SessionState {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.stale = false
	return SessionState{ClientID: s.id, Username: s.user, DisconnectedAt: s.disconnectedAt, Expiry: s.expiry, Will: s.will}
}

// abandon makes the session end with its connection, which it returns.
func (s *session) abandon() *Client {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.discard = true
	return s.client
}

func (s *session) expired(now time.Time) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.isOver(now)
}

// isOver needs s.mu. The setting limits what the client asked for.
func (s *session) isOver(now time.Time) bool {
	if s.client != nil {
		return false
	}
	away := now.Sub(s.disconnectedAt)
	return (s.maxExpiry > 0 && away >= s.maxExpiry) || (s.expiry != nil && away >= time.Duration(*s.expiry)*time.Second)
}

// willDue reports whether the will has to go out: at its time or at the end of the session,
// whichever comes first. It needs s.mu.
func (s *session) willDue(now time.Time) bool {
	return s.will != nil && s.client == nil && (!now.Before(s.will.DueAt) || s.isOver(now))
}

// takeDueWill returns the will when it has to go out, and only to one caller.
func (s *session) takeDueWill(now time.Time) *Will {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.willDue(now) {
		return nil
	}
	return s.settleWill()
}

func (s *session) hasDueWill(now time.Time) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.willDue(now)
}

func (s *session) isStale() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.stale
}

func (s *session) markStale() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.stale = true
}

// dropExpired frees the memory of waiting messages whose time is over. It searches only when there
// can be one.
func (s *session) dropExpired(now time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.nextEnd.IsZero() || now.Before(s.nextEnd) {
		return
	}
	s.nextEnd = time.Time{}
	s.keepQueued(func(e *entry) bool {
		if e.Message.expired(now) {
			return false
		}
		s.nextEnd = earlier(s.nextEnd, e.Message.ValidUntil)
		return true
	})
}

// end frees the messages and returns the will that still waits, for the caller to send. Nothing
// reaches the session or the journal afterwards.
func (s *session) end() *Will {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ended {
		return nil
	}
	s.ended, s.client, s.again = true, nil, nil
	var size int64
	for _, e := range s.queue {
		size += e.size()
	}
	for _, entries := range []map[uint16]*entry{s.inflight, s.incoming} {
		for _, e := range entries {
			size += e.size()
		}
	}
	s.memory.add(s.user, -size)
	s.queue, s.live = nil, 0
	clear(s.inflight)
	clear(s.incoming)
	return s.settleWill()
}

// recheck drops the messages that the user may no longer read.
func (s *session) recheck(mayRead func(topic string) bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.dropForbidden(mayRead)
	s.fill()
}

// keepQueued forgets the waiting messages that keep refuses.
func (s *session) keepQueued(keep func(e *entry) bool) {
	kept := make([]*entry, 0, len(s.queue))
	for _, e := range s.queue {
		if keep(e) {
			kept = append(kept, e)
			continue
		}
		if e.live {
			s.live--
		}
		s.forget(e)
	}
	s.queue = kept
}

// dropForbidden needs s.mu. A connected client already has the messages in inflight.
func (s *session) dropForbidden(mayRead func(topic string) bool) {
	s.keepQueued(func(e *entry) bool { return mayRead(e.Message.Topic) })
	if s.client != nil {
		return
	}
	for id, e := range s.inflight {
		if e.State == MessageSent && !mayRead(e.Message.Topic) {
			delete(s.inflight, id)
			s.forget(e)
		}
	}
}

// load takes over what the store has. Its messages are ordered by Seq. After a crash an ID can be
// there twice, then the later message is the valid one.
func (s *session) load(stored StoredSession) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.disconnectedAt, s.expiry = stored.DisconnectedAt, stored.Expiry
	if stored.Will != nil {
		will := *stored.Will
		// Plugins take a message without a connection for one from the API.
		will.from = publisher{id: s.id, user: s.user, connectionID: rand.Text()}
		s.setWill(&will)
	}
	for _, m := range stored.Messages {
		e := &entry{SessionMessage: m, written: true, restored: true}
		s.memory.add(s.user, e.size())
		s.nextSeq = max(s.nextSeq, m.Seq)
		entries := s.inflight
		switch m.State {
		case MessageQueued:
			s.queue = append(s.queue, e)
			s.nextEnd = earlier(s.nextEnd, m.Message.ValidUntil)
			continue
		case MessageIncoming:
			entries = s.incoming
		default:
			s.nextID = m.PacketID
		}
		if old := entries[m.PacketID]; old != nil {
			s.forget(old)
		}
		entries[m.PacketID] = e
	}
	s.trim(s.maxMessages)
}
