package mqtt

import (
	"context"
	"fmt"
	"hash/maphash"
	"log/slog"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/mstgnz/gomqtt/v2/plugin"
	"github.com/mstgnz/gomqtt/v2/topic"
)

const subscribeFailure = 0x80 // SUBACK return code

// PublishMessage publishes a message that does not come from an MQTT client. The caller has
// checked that the publisher may do it.
func (s *Server) PublishMessage(publisherID, name string, payload []byte, qos byte, retain bool) error {
	if err := topic.ValidateName(name); err != nil {
		return err
	}
	if qos > QoS2 {
		return fmt.Errorf("%w: QoS %d", ErrInvalidPacket, qos)
	}
	return s.publish(nil, Message{Topic: name, Payload: payload, QoS: qos, Retain: retain, ClientID: publisherID, Timestamp: time.Now().UTC()})
}

// publisher is who a message or an event comes from. It outlives the connection for a delayed will.
type publisher struct {
	id           string // client ID
	user         string // empty for an anonymous client
	connectionID string
	ip           string // empty for a will from before a restart
}

// publish is the only way of a message into the broker, for every QoS, wills and the API. from is
// nil for the API.
func (s *Server) publish(from *publisher, m Message) error {
	start := time.Now()
	if err := s.trigger(plugin.EventMessagePublish, from, &m); err != nil {
		return err
	}
	if m.Retain && s.config.RetainAvailable {
		s.setRetained(m)
		if s.cluster != nil {
			s.cluster.BroadcastRetainedMessage(m.Topic, m.Payload, m.QoS)
		}
	}
	if s.history != nil {
		if s.config.Retention > 0 {
			m.ExpiresAt = m.Timestamp.Add(s.config.Retention)
		}
		s.history.add(m)
	}
	for _, target := range s.subs.match(m.Topic, from) {
		copied := m
		copied.QoS = min(m.QoS, target.qos)
		copied.Retain = m.Retain && target.retainAsPublished // MQTT-3.3.1-12, MQTT-3.3.1-13
		copied.Properties = withSubscriptionIDs(m.Properties, target.ids)
		target.session.deliver(copied)
	}
	if s.services.Observer != nil {
		s.services.Observer.ObserveMessage(len(m.Payload), time.Since(start))
	}
	return nil
}

// withSubscriptionIDs returns the properties with the identifiers of the receiver (MQTT-3.3.4-3).
func withSubscriptionIDs(properties []byte, ids []uint32) []byte {
	if len(ids) == 0 {
		return properties
	}
	own := slices.Clone(properties) // the others share the original
	for _, id := range ids {
		own = append(own, propSubscriptionID)
		own = append(own, encodeRemainingLength(int(id))...)
	}
	return own
}

// ApplyRetained takes over a retained message from another node or from the store. An empty
// payload removes it. Without a timestamp the message counts as new.
func (s *Server) ApplyRetained(m Message) {
	m.Retain = true
	if m.Timestamp.IsZero() {
		m.Timestamp = time.Now().UTC()
	}
	s.retained.set(m)
}

func (s *Server) setRetained(m Message) {
	unlock := s.retained.order.lock(m.Topic) // memory and store see the same last message
	defer unlock()
	s.retained.set(m)
	if s.services.Messages == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), storeTimeout)
	defer cancel()
	var err error
	if len(m.Payload) == 0 {
		err = s.services.Messages.DeleteRetained(ctx, m.Topic)
	} else {
		err = s.services.Messages.SaveRetained(ctx, m)
	}
	if err != nil {
		slog.Error("retained message is only in memory", "topic", m.Topic, "error", err)
	}
}

// dropExpiredRetained deletes the retained messages whose time is over, unless a newer one took the
// place in the meantime. After a store error it only cleans the memory and returns false: what is
// left in the store is loaded and dropped again after a restart.
func (s *Server) dropExpiredRetained(now time.Time) bool {
	stored, ok := s.services.Messages != nil, true
	for _, name := range s.retained.expired(now) {
		if s.stopping() {
			break
		}
		if err := s.dropRetained(name, now, stored); err != nil {
			slog.Error("expired retained messages are still in the store", "topic", name, "error", err)
			stored, ok = false, false
		}
	}
	return ok
}

func (s *Server) dropRetained(name string, now time.Time, stored bool) error {
	unlock := s.retained.order.lock(name)
	defer unlock()
	if !s.retained.removeExpired(name, now) || !stored {
		return nil
	}
	return s.store(func(ctx context.Context) error { return s.services.Messages.DeleteRetained(ctx, name) })
}

// mayAdd decides about one filter of a SUBSCRIBE packet.
func (s *Server) mayAdd(c *Client, filter string, qos byte) error {
	if err := topic.ValidateFilter(filter); err != nil {
		return &reasonError{ReasonTopicFilterInvalid, err}
	}
	if err := s.authorizeSubscribe(c.session, filter); err != nil {
		return &reasonError{ReasonNotAuthorized, err}
	}
	if err := s.trigger(plugin.EventSubscribe, &c.publisher, &Message{Topic: filter, QoS: qos}); err != nil {
		return &reasonError{ReasonNotAuthorized, err}
	}
	return nil
}

// subscribe adds all filters or, when the store fails, none.
func (s *Server) subscribe(sess *session, subs []Subscription) error {
	if len(subs) == 0 {
		return nil
	}
	unlock := s.saving.lock(sess.id) // memory and store change in the same order
	defer unlock()
	if sess.journal != nil {
		if err := s.store(func(ctx context.Context) error {
			return s.services.Sessions.ChangeSubscriptions(ctx, sess.id, subs, nil)
		}); err != nil {
			return err
		}
	}
	for _, sub := range subs {
		s.subs.add(sess, sub)
		if s.cluster != nil {
			s.cluster.BroadcastSubscription(sess.id, sub.Filter, sub.QoS)
		}
	}
	return nil
}

// unsubscribe removes the filters that the session has, and returns them. With force they also go
// when the store fails, without it they all stay.
func (s *Server) unsubscribe(sess *session, filters []string, force bool) (found map[string]bool, err error) {
	unlock := s.saving.lock(sess.id)
	defer unlock()
	found = make(map[string]bool)
	for _, filter := range filters {
		if s.subs.has(sess, filter) {
			found[filter] = true
		}
	}
	if len(found) == 0 {
		return found, nil
	}
	if sess.journal != nil {
		err = s.store(func(ctx context.Context) error {
			return s.services.Sessions.ChangeSubscriptions(ctx, sess.id, nil, slices.Collect(maps.Keys(found)))
		})
		if err != nil && !force {
			return found, err
		}
	}
	for filter := range found {
		s.removeSubscription(sess, filter)
	}
	return found, err
}

func (s *Server) removeSubscription(sess *session, filter string) {
	if s.subs.remove(sess, filter) && s.cluster != nil {
		s.cluster.BroadcastUnsubscription(sess.id, filter)
	}
}

func (s *Server) sendRetained(c *Client, sub Subscription) {
	if _, _, shared := topic.SplitShared(sub.Filter); shared {
		return
	}
	t := target{}
	t.include(sub)
	for _, m := range s.retained.match(sub.Filter, time.Now()) {
		if sub.NoLocal && m.ClientID == c.id { // MQTT-3.8.3-3
			continue
		}
		m.QoS = min(m.QoS, t.qos)
		m.Properties = withSubscriptionIDs(m.Properties, t.ids)
		c.session.deliverRetained(c, m)
	}
}

type retainedMessages struct {
	order    stripes
	mu       sync.RWMutex // protects the fields below
	messages map[string]Message
	nextEnd  time.Time // no message expires before it, zero when none expires
}

// earlier returns the first of two times. A zero time means never.
func earlier(a, b time.Time) time.Time {
	if a.IsZero() || (!b.IsZero() && b.Before(a)) {
		return b
	}
	return a
}

func newRetainedMessages() *retainedMessages {
	return &retainedMessages{order: stripes{seed: maphash.MakeSeed()}, messages: make(map[string]Message)}
}

func (r *retainedMessages) set(m Message) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(m.Payload) == 0 { // MQTT-3.3.1-6
		delete(r.messages, m.Topic)
		return
	}
	r.messages[m.Topic] = m
	r.nextEnd = earlier(r.nextEnd, m.ValidUntil)
}

// expired returns the topics of the messages whose time is over. It searches only when there can
// be one.
func (r *retainedMessages) expired(now time.Time) []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.nextEnd.IsZero() || now.Before(r.nextEnd) {
		return nil
	}
	r.nextEnd = time.Time{}
	var names []string
	for name, m := range r.messages {
		if m.expired(now) {
			names = append(names, name)
		} else {
			r.nextEnd = earlier(r.nextEnd, m.ValidUntil)
		}
	}
	return names
}

func (r *retainedMessages) removeExpired(name string, now time.Time) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	m, ok := r.messages[name]
	if !ok || !m.expired(now) {
		return false
	}
	delete(r.messages, name)
	return true
}

func (r *retainedMessages) match(filter string, now time.Time) []Message {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if !hasWildcard(filter) {
		if m, ok := r.messages[filter]; ok && !m.expired(now) {
			return []Message{m}
		}
		return nil
	}
	var found []Message
	for name, m := range r.messages {
		if topic.Match(filter, name) && !m.expired(now) {
			found = append(found, m)
		}
	}
	return found
}

func (r *retainedMessages) count() int {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return len(r.messages)
}

// stripes is a fixed set of locks for many keys. Work for one key runs in order.
type stripes struct {
	seed  maphash.Seed
	locks [64]sync.Mutex
}

func (s *stripes) lock(key string) (unlock func()) {
	l := &s.locks[maphash.String(s.seed, key)%uint64(len(s.locks))]
	l.Lock()
	return l.Unlock
}
