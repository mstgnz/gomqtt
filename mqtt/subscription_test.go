package mqtt

import "testing"

func TestSubscriptions(t *testing.T) {
	s := newSubscriptions()
	a, b := &session{id: "a"}, &session{id: "b"}
	s.add(a, "x/y", QoS0)
	s.add(a, "x/+", QoS2)
	s.add(a, "#", QoS1)
	s.add(b, "x/y", QoS1)
	s.add(b, "$share/g/x/y", QoS0)

	got := map[target]int{}
	for _, target := range s.match("x/y") {
		got[target]++
	}
	// a once with its highest QoS, b once as itself and once for the group
	if len(got) != 3 || got[target{a, QoS2}] != 1 || got[target{b, QoS1}] != 1 || got[target{b, QoS0}] != 1 {
		t.Errorf("match = %v", got)
	}
	if s.countOf(a) != 3 || s.count() != 5 {
		t.Errorf("countOf(a) = %d, count = %d", s.countOf(a), s.count())
	}

	for _, sess := range []*session{a, b} {
		for _, filter := range s.filtersOf(sess) {
			if !s.has(sess, filter) || !s.remove(sess, filter) || s.remove(sess, filter) || s.has(sess, filter) {
				t.Errorf("remove %q must work exactly once", filter)
			}
		}
	}
	if len(s.exact)+len(s.patterns)+len(s.bySession) != 0 {
		t.Errorf("entries stay after the last remove: %v %v %v", s.exact, s.patterns, s.bySession)
	}
}
