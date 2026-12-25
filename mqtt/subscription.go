package mqtt

import (
	"math/rand/v2"
	"strings"
	"sync"

	"github.com/mstgnz/gomqtt/v2/topic"
)

// subscriptions finds the receivers of a message.
type subscriptions struct {
	mu        sync.RWMutex             // protects the maps, held for lookups only
	exact     map[string]*subscription // filters without a wildcard, by topic
	patterns  map[string]*subscription // wildcard and shared filters, by filter
	bySession map[*session]map[string]*subscription
}

type subscription struct {
	filter   string // without the $share prefix
	shared   bool
	sessions map[*session]Subscription // never empty
}

// target is a session that gets a message, with what its matching subscriptions ask for.
type target struct {
	session           *session
	qos               byte
	retainAsPublished bool
	ids               []uint32 // subscription identifiers
}

func (t *target) include(options Subscription) {
	t.qos = max(t.qos, options.QoS)
	t.retainAsPublished = t.retainAsPublished || options.RetainAsPublished
	if options.ID != 0 {
		t.ids = append(t.ids, options.ID)
	}
}

func hasWildcard(filter string) bool { return strings.ContainsAny(filter, "+#") }

func newSubscriptions() *subscriptions {
	return &subscriptions{
		exact:     make(map[string]*subscription),
		patterns:  make(map[string]*subscription),
		bySession: make(map[*session]map[string]*subscription),
	}
}

func (s *subscriptions) index(filter string) map[string]*subscription {
	if _, _, shared := topic.SplitShared(filter); shared || hasWildcard(filter) {
		return s.patterns
	}
	return s.exact
}

// add also replaces the options of an existing subscription (MQTT-3.8.4-3).
func (s *subscriptions) add(sess *session, options Subscription) {
	s.mu.Lock()
	defer s.mu.Unlock()
	filter := options.Filter
	index := s.index(filter)
	sub := index[filter]
	if sub == nil {
		_, plain, shared := topic.SplitShared(filter)
		if !shared {
			plain = filter
		}
		sub = &subscription{filter: plain, shared: shared, sessions: make(map[*session]Subscription)}
		index[filter] = sub
	}
	sub.sessions[sess] = options
	if s.bySession[sess] == nil {
		s.bySession[sess] = make(map[string]*subscription)
	}
	s.bySession[sess][filter] = sub
}

func (s *subscriptions) remove(sess *session, filter string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	sub, ok := s.bySession[sess][filter]
	if !ok {
		return false
	}
	delete(sub.sessions, sess)
	if len(sub.sessions) == 0 {
		delete(s.index(filter), filter)
	}
	delete(s.bySession[sess], filter)
	if len(s.bySession[sess]) == 0 {
		delete(s.bySession, sess)
	}
	return true
}

func (s *subscriptions) has(sess *session, filter string) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	_, ok := s.bySession[sess][filter]
	return ok
}

// match returns each session once, with the highest QoS and all identifiers of its matching filters.
// A shared group adds one random member. from is the publisher, nil for a message from the API.
func (s *subscriptions) match(name string, from *publisher) []target {
	s.mu.RLock()
	defer s.mu.RUnlock()
	merged := make(map[*session]target)
	var targets []target
	collect := func(sub *subscription) {
		if sub.shared {
			targets = append(targets, sub.pick())
			return
		}
		for sess, options := range sub.sessions {
			if options.NoLocal && from != nil && from.id == sess.id { // MQTT-3.8.3-3
				continue
			}
			t := merged[sess]
			t.session = sess
			t.include(options)
			merged[sess] = t
		}
	}
	if sub := s.exact[name]; sub != nil {
		collect(sub)
	}
	for _, sub := range s.patterns {
		if topic.Match(sub.filter, name) {
			collect(sub)
		}
	}
	for _, t := range merged {
		targets = append(targets, t)
	}
	return targets
}

// pick prefers a connected member. Without one the message waits in the session of another.
func (s *subscription) pick() target {
	members := make([]*session, 0, len(s.sessions))
	for sess := range s.sessions {
		if sess.online.Load() {
			members = append(members, sess)
		}
	}
	if len(members) == 0 {
		for sess := range s.sessions {
			members = append(members, sess)
		}
	}
	t := target{session: members[rand.IntN(len(members))]} //nolint:gosec // spreads the load, protects nothing
	t.include(s.sessions[t.session])
	return t
}

func (s *subscriptions) filtersOf(sess *session) []string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	filters := make([]string, 0, len(s.bySession[sess]))
	for filter := range s.bySession[sess] {
		filters = append(filters, filter)
	}
	return filters
}

func (s *subscriptions) countOf(sess *session) int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.bySession[sess])
}

func (s *subscriptions) count() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	n := 0
	for _, filters := range s.bySession {
		n += len(filters)
	}
	return n
}
