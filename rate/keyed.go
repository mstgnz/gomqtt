package rate

import (
	"sync"
	"time"
)

const (
	keyedEntries = 10_000 // keys in memory
	keyedMemory  = time.Minute
)

// Keyed has one limiter per key, for example per IP address. It forgets old keys, so an
// attacker with many addresses cannot fill the memory.
type Keyed struct {
	perSecond float64
	burst     float64

	mu       sync.Mutex // protects limiters
	limiters map[string]*keyedLimiter
}

type keyedLimiter struct {
	*Limiter
	used time.Time
}

// NewKeyed creates the limiter. A perSecond of 0 or less allows everything.
func NewKeyed(perSecond, burst float64) *Keyed {
	return &Keyed{perSecond: perSecond, burst: max(1, burst), limiters: make(map[string]*keyedLimiter)}
}

// Allow reports whether the key may act now.
func (k *Keyed) Allow(key string) bool {
	if k.perSecond <= 0 {
		return true
	}
	now := time.Now()
	k.mu.Lock()
	defer k.mu.Unlock()
	entry := k.limiters[key]
	if entry == nil {
		if len(k.limiters) >= keyedEntries {
			k.forget(now)
		}
		entry = &keyedLimiter{Limiter: New(k.perSecond, k.burst)}
		k.limiters[key] = entry
	}
	entry.used = now
	return entry.Allow()
}

// forget needs k.mu. A key is safe to drop when its bucket is full again. When no key is, all
// go: memory is more important than a perfect limit.
func (k *Keyed) forget(now time.Time) {
	full := max(keyedMemory, time.Duration(k.burst/k.perSecond*float64(time.Second)))
	for key, entry := range k.limiters {
		if now.Sub(entry.used) > full {
			delete(k.limiters, key)
		}
	}
	if len(k.limiters) >= keyedEntries {
		clear(k.limiters)
	}
}
