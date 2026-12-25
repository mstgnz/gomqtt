package mqtt

import (
	"context"
	"fmt"
	"hash/maphash"
	"log/slog"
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

// publish is the only way of a message into the broker, for every QoS, wills and the API.
func (s *Server) publish(from *Client, m Message) error {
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
	m.Retain = false // MQTT-3.3.1-9
	for _, target := range s.subs.match(m.Topic) {
		copied := m
		copied.QoS = min(m.QoS, target.qos)
		target.session.deliver(copied)
	}
	if s.services.Observer != nil {
		s.services.Observer.ObserveMessage(len(m.Payload), time.Since(start))
	}
	return nil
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

// mayAdd decides about one filter of a SUBSCRIBE packet.
func (s *Server) mayAdd(c *Client, filter string, qos byte) error {
	if err := topic.ValidateFilter(filter); err != nil {
		return err
	}
	if err := s.authorizeSubscribe(c.session, filter); err != nil {
		return err
	}
	return s.trigger(plugin.EventSubscribe, c, &Message{Topic: filter, QoS: qos})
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
		s.subs.add(sess, sub.Filter, sub.QoS)
		if s.cluster != nil {
			s.cluster.BroadcastSubscription(sess.id, sub.Filter, sub.QoS)
		}
	}
	return nil
}

// unsubscribe removes the filters that the session has. With force they also go when the store
// fails.
func (s *Server) unsubscribe(sess *session, filters []string, force bool) error {
	unlock := s.saving.lock(sess.id)
	defer unlock()
	var existing []string
	for _, filter := range filters {
		if s.subs.has(sess, filter) {
			existing = append(existing, filter)
		}
	}
	if len(existing) == 0 {
		return nil
	}
	var err error
	if sess.journal != nil {
		err = s.store(func(ctx context.Context) error {
			return s.services.Sessions.ChangeSubscriptions(ctx, sess.id, nil, existing)
		})
		if err != nil && !force {
			return err
		}
	}
	for _, filter := range existing {
		s.removeSubscription(sess, filter)
	}
	return err
}

func (s *Server) removeSubscription(sess *session, filter string) {
	if s.subs.remove(sess, filter) && s.cluster != nil {
		s.cluster.BroadcastUnsubscription(sess.id, filter)
	}
}

func (s *Server) sendRetained(c *Client, filter string, qos byte) {
	if _, _, shared := topic.SplitShared(filter); shared {
		return
	}
	for _, m := range s.retained.match(filter) {
		m.QoS = min(m.QoS, qos)
		c.session.deliverRetained(c, m)
	}
}

type retainedMessages struct {
	order    stripes
	mu       sync.RWMutex // protects messages
	messages map[string]Message
}

func newRetainedMessages() *retainedMessages {
	return &retainedMessages{order: stripes{seed: maphash.MakeSeed()}, messages: make(map[string]Message)}
}

func (r *retainedMessages) set(m Message) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(m.Payload) == 0 { // MQTT-3.3.1-10
		delete(r.messages, m.Topic)
		return
	}
	r.messages[m.Topic] = m
}

func (r *retainedMessages) match(filter string) []Message {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if !hasWildcard(filter) {
		if m, ok := r.messages[filter]; ok {
			return []Message{m}
		}
		return nil
	}
	var found []Message
	for name, m := range r.messages {
		if topic.Match(filter, name) {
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
