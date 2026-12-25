package mqtt

import (
	"strconv"
	"testing"
)

func BenchmarkMatch(b *testing.B) {
	for name, filter := range map[string]func(i int) string{
		"exact":    func(i int) string { return "devices/" + strconv.Itoa(i) + "/state" },
		"wildcard": func(i int) string { return "devices/" + strconv.Itoa(i) + "/+" },
	} {
		b.Run(name, func(b *testing.B) {
			s := newSubscriptions()
			for i := range 1000 {
				s.add(&session{}, Subscription{Filter: filter(i)})
			}
			for b.Loop() {
				if len(s.match("devices/500/state", nil)) != 1 {
					b.Fatal("no match")
				}
			}
		})
	}
}
