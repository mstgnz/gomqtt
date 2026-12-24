package rate

import (
	"strconv"
	"testing"
	"time"
)

func TestKeyed(t *testing.T) {
	k := NewKeyed(0.001, 2)
	for _, key := range []string{"a", "b"} {
		for i, want := range []bool{true, true, false} {
			if k.Allow(key) != want {
				t.Errorf("key %s, call %d: allowed = %t", key, i, !want)
			}
		}
	}
	off := NewKeyed(0, 0)
	for range 100 {
		if !off.Allow("a") {
			t.Fatal("a limit of 0 must allow everything")
		}
	}
}

func TestKeyedMemoryIsBounded(t *testing.T) {
	k := NewKeyed(1, 1)
	now := time.Now()
	k.Allow("old")
	k.Allow("new")
	k.limiters["old"].used = now.Add(-2 * keyedMemory)
	k.forget(now)
	if len(k.limiters) != 1 || k.limiters["new"] == nil {
		t.Errorf("%d keys after forget, want only the new one", len(k.limiters))
	}
	for i := range 2 * keyedEntries {
		k.Allow(strconv.Itoa(i))
	}
	if len(k.limiters) > keyedEntries {
		t.Errorf("%d keys, limit %d", len(k.limiters), keyedEntries)
	}
}
