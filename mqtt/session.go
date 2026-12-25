package mqtt

import (
	"cmp"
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

func (e *entry) size() int64 {
	return int64(len(e.Message.Topic)+len(e.Message.Payload)) + messageOverhead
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
	online      atomic.Bool

	mu             sync.Mutex // protects the fields below
	client         *Client    // nil while the client is away
	disconnectedAt time.Time
	discard        bool // the user was deleted: do not keep the session
	ended          bool
	inflight       map[uint16]*entry // sent or released
	incoming       map[uint16]*entry
	queue          []*entry // waits for a free place in inflight, in the order of arrival
	live           int      // live entries in queue; a slow client is recognised by them
	nextID         uint16
	nextSeq        int64
	warned         bool // about dropped messages, once per connection
}

func (s *Server) newSession(id, user string, persistent bool) *session {
	sess := &session{
		id: id, user: user, persistent: persistent,
		memory: s.sessionMemory, maxMessages: s.config.Sessions.MaxMessages,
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
		s.enqueue(m)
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
		s.enqueue(m)
		return
	}
	if packet, err := encodePublish(m, 0, false); err != nil {
		slog.Error("mqtt encode", "topic", m.Topic, "error", err)
	} else {
		c.reply(packet)
	}
}

// enqueue sees from m.Retain whether the message answers a subscribe: publish clears the flag.
func (s *session) enqueue(m Message) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ended || (s.client == nil && !s.persistent) {
		return
	}
	e := s.newEntry(MessageQueued, 0, m)
	if s.client != nil && len(s.queue) == 0 && len(s.inflight) < maxInflight {
		s.send(e)
		return
	}
	limit := 0 // messages, 0 means that only the memory is limited
	if s.client == nil {
		limit = s.maxMessages
	} else if e.live = !m.Retain; e.live {
		if s.live >= s.client.maxQueue {
			slog.Warn("client is too slow, connection closed", "client", s.id)
			s.client.close("queue full")
			limit = s.maxMessages // a persistent session keeps the messages until the client is back
		}
		s.live++
	}
	s.queue = append(s.queue, e)
	s.save(e)
	s.trim(limit)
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
// is away, a lack of memory also costs messages that it has not acknowledged, and packet IDs of
// QoS 2 messages that it has not finished.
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
	packet, err := encodePublish(e.Message, s.nextID, false)
	if err != nil {
		slog.Error("mqtt encode", "topic", e.Message.Topic, "error", err)
		s.forget(e)
		return
	}
	e.State, e.PacketID = MessageSent, s.nextID
	s.inflight[s.nextID] = e
	s.save(e)
	s.client.sendPublish(packet)
}

// fill sends waiting messages while the client has free places.
func (s *session) fill() {
	for s.client != nil && len(s.queue) > 0 && len(s.inflight) < maxInflight {
		s.send(s.pop())
	}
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
	s.forget(e)
	s.fill()
}

// received handles PUBREC: the client has the message, so only its ID is still needed.
func (s *session) received(id uint16) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e := s.inflight[id]
	if e == nil || e.Message.QoS != QoS2 || e.State == MessageReleased {
		return
	}
	s.memory.add(s.user, -e.size())
	e.State, e.Message.Topic, e.Message.Payload = MessageReleased, "", nil
	s.memory.add(s.user, e.size())
	s.save(e)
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
		return false, errors.New("no memory for more QoS 2 messages without PUBREL")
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
	m.Topic, m.Payload = "", nil
	e := s.newEntry(MessageIncoming, id, m)
	s.incoming[id] = e
	s.save(e)
}

// release handles PUBREL: the client may use the packet ID again.
func (s *session) release(id uint16) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if e, ok := s.incoming[id]; ok {
		delete(s.incoming, id)
		s.forget(e)
	}
}

// ordered returns messages in the order of their arrival, the oldest first.
func ordered(entries map[uint16]*entry) []*entry {
	return slices.SortedFunc(maps.Values(entries), func(a, b *entry) int { return cmp.Compare(a.Seq, b.Seq) })
}

// attach gives the session to a new connection and sends again what the client has not
// acknowledged (MQTT-4.4.0-1, MQTT-4.6.0-1). The writer of c must not run yet.
func (s *session) attach(c *Client, mayRead func(topic string) bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.dropForbidden(mayRead)
	s.client = c
	s.live, s.warned = 0, false
	for _, e := range s.queue {
		e.live = false // the backlog does not make the client slow
	}
	again := ordered(s.inflight)
	if len(again) > cap(c.publishes) { // possible after a crash only
		c.publishes = make(chan []byte, len(again))
	}
	for _, e := range again {
		var packet []byte
		var err error
		if e.State == MessageReleased {
			packet, err = NewPubRelPacket(e.PacketID).Encode()
		} else {
			packet, err = encodePublish(e.Message, e.PacketID, true)
		}
		if err != nil {
			slog.Error("mqtt encode", "topic", e.Message.Topic, "error", err)
			delete(s.inflight, e.PacketID)
			s.forget(e)
			continue
		}
		c.sendPublish(packet)
	}
	s.fill()
	s.online.Store(true)
}

// detach keeps the session without a connection. It returns false when the session has to end.
func (s *session) detach(now time.Time) bool {
	s.online.Store(false)
	s.mu.Lock()
	defer s.mu.Unlock()
	s.client, s.disconnectedAt = nil, now
	if !s.persistent || s.discard {
		return false
	}
	s.trim(s.maxMessages)
	return true
}

// abandon makes the session end with its connection, which it returns.
func (s *session) abandon() *Client {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.discard = true
	return s.client
}

func (s *session) expired(now time.Time, expiry time.Duration) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.client == nil && expiry > 0 && now.Sub(s.disconnectedAt) >= expiry
}

// end frees the messages. Nothing reaches the session or the journal afterwards.
func (s *session) end() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ended {
		return
	}
	s.ended, s.client = true, nil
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
}

// recheck drops the messages that the user may no longer read.
func (s *session) recheck(mayRead func(topic string) bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.dropForbidden(mayRead)
	s.fill()
}

// dropForbidden needs s.mu. A connected client already has the messages in inflight.
func (s *session) dropForbidden(mayRead func(topic string) bool) {
	kept := make([]*entry, 0, len(s.queue))
	for _, e := range s.queue {
		if mayRead(e.Message.Topic) {
			kept = append(kept, e)
			continue
		}
		if e.live {
			s.live--
		}
		s.forget(e)
	}
	s.queue = kept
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

// load takes the messages from the store, ordered by Seq. After a crash an ID can be there twice,
// then the later message is the valid one.
func (s *session) load(messages []SessionMessage) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, m := range messages {
		e := &entry{SessionMessage: m, written: true, restored: true}
		s.memory.add(s.user, e.size())
		s.nextSeq = max(s.nextSeq, m.Seq)
		entries := s.inflight
		switch m.State {
		case MessageQueued:
			s.queue = append(s.queue, e)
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
