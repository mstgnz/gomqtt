package mqtt

import (
	"context"
	"fmt"
	"hash/maphash"
	"log/slog"
	"sync"
	"time"

	"github.com/mstgnz/gomqtt/plugin"
	"github.com/mstgnz/gomqtt/topic"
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
		target.client.deliver(copied)
	}
	return nil
}

// ApplyRetained takes over a retained message from another node or from the store. An empty
// payload removes it.
func (s *Server) ApplyRetained(name string, payload []byte, qos byte) {
	s.retained.set(Message{Topic: name, Payload: payload, QoS: qos, Retain: true})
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

func (s *Server) subscribe(c *Client, filter string, qos byte) error {
	if err := topic.ValidateFilter(filter); err != nil {
		return err
	}
	if err := s.authorizeSubscribe(c, filter); err != nil {
		return err
	}
	if err := s.trigger(plugin.EventSubscribe, c, &Message{Topic: filter, QoS: qos}); err != nil {
		return err
	}
	s.subs.add(c, filter, qos)
	// RecheckUser may have run between the check and add.
	if err := s.authorizeSubscribe(c, filter); err != nil {
		s.subs.remove(c, filter)
		return err
	}
	if s.cluster != nil {
		s.cluster.BroadcastSubscription(c.id, filter, qos)
	}
	return nil
}

func (s *Server) unsubscribe(c *Client, filter string) {
	if s.subs.remove(c, filter) && s.cluster != nil {
		s.cluster.BroadcastUnsubscription(c.id, filter)
	}
}

func (s *Server) sendRetained(c *Client, filter string, qos byte) {
	if _, _, shared := topic.SplitShared(filter); shared {
		return
	}
	for _, m := range s.retained.match(filter) {
		m.QoS = min(m.QoS, qos)
		c.deliverRetained(m)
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
