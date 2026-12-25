package mqtt

import "sync"

// userShare is the part of the memory that the sessions of one user may fill: a quarter.
const userShare = 4

// memoryUse counts the bytes of the messages in all sessions. A connected client can exceed the
// share of its user with messages that it does not acknowledge. That excess does not count in the
// total, so it never costs another user messages.
type memoryUse struct {
	max, share int64

	mu    sync.Mutex // protects the fields below; nothing else is locked while it is held
	users map[string]int64
	total int64 // of every user at most the share
}

func newMemoryUse(limit int64) *memoryUse {
	return &memoryUse{max: limit, share: max(limit/userShare, 1), users: make(map[string]int64)}
}

func (m *memoryUse) add(user string, bytes int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	before := m.users[user]
	after := before + bytes
	m.total += min(after, m.share) - min(before, m.share)
	if after == 0 {
		delete(m.users, user)
		return
	}
	m.users[user] = after
}

func (m *memoryUse) used(user string) int64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.users[user]
}

// full reports whether the user has to give up messages.
func (m *memoryUse) full(user string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.users[user] > m.share || m.total > m.max
}
