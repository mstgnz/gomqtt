package mqtt

import (
	"slices"
	"testing"
)

func TestSubscriptions(t *testing.T) {
	s := newSubscriptions()
	a, b := &session{id: "a"}, &session{id: "b"}
	s.add(a, Subscription{Filter: "x/y", QoS: QoS0})
	s.add(a, Subscription{Filter: "x/+", QoS: QoS2})
	s.add(a, Subscription{Filter: "#", QoS: QoS1})
	s.add(b, Subscription{Filter: "x/y", QoS: QoS1})
	s.add(b, Subscription{Filter: "$share/g/x/y", QoS: QoS0})

	type receiver struct {
		session *session
		qos     byte
	}
	got := map[receiver]int{}
	for _, target := range s.match("x/y", nil) {
		got[receiver{target.session, target.qos}]++
	}
	// a once with its highest QoS, b once as itself and once for the group
	if len(got) != 3 || got[receiver{a, QoS2}] != 1 || got[receiver{b, QoS1}] != 1 || got[receiver{b, QoS0}] != 1 {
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

func TestSubscriptionOptions(t *testing.T) {
	s := newSubscriptions()
	a := &session{id: "a"}
	s.add(a, Subscription{Filter: "x/y", QoS: QoS2, NoLocal: true, ID: 1})
	s.add(a, Subscription{Filter: "x/+", QoS: QoS1, RetainAsPublished: true, ID: 268_435_455})
	s.add(a, Subscription{Filter: "x/#", QoS: QoS0})
	s.add(a, Subscription{Filter: "alone", NoLocal: true})
	s.add(a, Subscription{Filter: "$share/g/x/y", QoS: QoS1, ID: 7})

	for name, test := range map[string]struct {
		from *publisher
		qos  byte
		ids  []uint32
	}{
		"another client":              {&publisher{id: "b"}, QoS2, []uint32{1, 268_435_455}},
		"the client itself":           {&publisher{id: "a"}, QoS1, []uint32{268_435_455}},
		"an API user with that name":  {nil, QoS2, []uint32{1, 268_435_455}},
		"a user with the client's ID": {&publisher{id: "b", user: "a"}, QoS2, []uint32{1, 268_435_455}},
	} {
		t.Run(name, func(t *testing.T) {
			targets := s.match("x/y", test.from)
			i := slices.IndexFunc(targets, func(t target) bool { return !slices.Equal(t.ids, []uint32{7}) }) // not the group
			if len(targets) != 2 || i < 0 {
				t.Fatalf("targets = %+v", targets)
			}
			got := targets[i]
			slices.Sort(got.ids)
			if got.qos != test.qos || !got.retainAsPublished || !slices.Equal(got.ids, test.ids) {
				t.Errorf("target = %+v, want QoS %d and IDs %v", got, test.qos, test.ids)
			}
		})
	}
	if targets := s.match("alone", &publisher{id: "a"}); len(targets) != 0 {
		t.Errorf("a message came back to its publisher: %+v", targets)
	}
	s.add(a, Subscription{Filter: "alone"}) // MQTT-3.8.4-3: replaces the options too
	if targets := s.match("alone", &publisher{id: "a"}); len(targets) != 1 {
		t.Errorf("the new options are not used: %+v", targets)
	}
}
