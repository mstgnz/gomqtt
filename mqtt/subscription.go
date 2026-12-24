package mqtt

import (
	"math/rand/v2"
	"strings"
	"sync"

	"github.com/mstgnz/gomqtt/topic"
)

// subscriptions finds the receivers of a message.
type subscriptions struct {
	mu       sync.RWMutex             // protects the maps, held for lookups only
	exact    map[string]*subscription // filters without a wildcard, by topic
	patterns map[string]*subscription // wildcard and shared filters, by filter
	byClient map[*Client]map[string]*subscription
}

type subscription struct {
	filter  string // without the $share prefix
	shared  bool
	clients map[*Client]byte // granted QoS, never empty
}

type target struct {
	client *Client
	qos    byte
}

func hasWildcard(filter string) bool { return strings.ContainsAny(filter, "+#") }

func newSubscriptions() *subscriptions {
	return &subscriptions{
		exact:    make(map[string]*subscription),
		patterns: make(map[string]*subscription),
		byClient: make(map[*Client]map[string]*subscription),
	}
}

func (s *subscriptions) index(filter string) map[string]*subscription {
	if _, _, shared := topic.SplitShared(filter); shared || hasWildcard(filter) {
		return s.patterns
	}
	return s.exact
}

// add also replaces the QoS of an existing subscription (MQTT-3.8.4-3).
func (s *subscriptions) add(c *Client, filter string, qos byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	index := s.index(filter)
	sub := index[filter]
	if sub == nil {
		_, plain, shared := topic.SplitShared(filter)
		if !shared {
			plain = filter
		}
		sub = &subscription{filter: plain, shared: shared, clients: make(map[*Client]byte)}
		index[filter] = sub
	}
	sub.clients[c] = qos
	if s.byClient[c] == nil {
		s.byClient[c] = make(map[string]*subscription)
	}
	s.byClient[c][filter] = sub
}

func (s *subscriptions) remove(c *Client, filter string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	sub, ok := s.byClient[c][filter]
	if !ok {
		return false
	}
	delete(sub.clients, c)
	if len(sub.clients) == 0 {
		delete(s.index(filter), filter)
	}
	delete(s.byClient[c], filter)
	if len(s.byClient[c]) == 0 {
		delete(s.byClient, c)
	}
	return true
}

// match returns each client once, with the highest QoS of its matching filters. A shared group
// adds one random member.
func (s *subscriptions) match(name string) []target {
	s.mu.RLock()
	defer s.mu.RUnlock()
	highest := make(map[*Client]byte)
	var targets []target
	collect := func(sub *subscription) {
		if sub.shared {
			targets = append(targets, sub.pick())
			return
		}
		for c, qos := range sub.clients {
			highest[c] = max(highest[c], qos)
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
	for c, qos := range highest {
		targets = append(targets, target{c, qos})
	}
	return targets
}

func (s *subscription) pick() target {
	skip := rand.IntN(len(s.clients))
	for c, qos := range s.clients {
		if skip == 0 {
			return target{c, qos}
		}
		skip--
	}
	panic("mqtt: subscription without a client")
}

func (s *subscriptions) filtersOf(c *Client) []string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	filters := make([]string, 0, len(s.byClient[c]))
	for filter := range s.byClient[c] {
		filters = append(filters, filter)
	}
	return filters
}

func (s *subscriptions) countOf(c *Client) int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.byClient[c])
}

func (s *subscriptions) count() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	n := 0
	for _, filters := range s.byClient {
		n += len(filters)
	}
	return n
}
