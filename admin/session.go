package admin

import (
	"crypto/rand"
	"net/http"
	"sync"
	"time"
)

const (
	cookieName      = "gomqtt_admin"
	idleTimeout     = 30 * time.Minute
	absoluteTimeout = 12 * time.Hour
)

type session struct {
	username string
	epoch    string // token epoch of the user at login, it changes with the password
	created  time.Time
	used     time.Time
}

func (s session) expired(now time.Time) bool {
	return now.Sub(s.used) > idleTimeout || now.Sub(s.created) > absoluteTimeout
}

// sessions lives in memory, so a restart logs everybody out.
type sessions struct {
	now func() time.Time

	mu   sync.Mutex // protects byID
	byID map[string]session
}

func newSessions() *sessions {
	return &sessions{now: time.Now, byID: make(map[string]session)}
}

func (s *sessions) create(username, epoch string) string {
	now, id := s.now(), rand.Text()
	s.mu.Lock()
	defer s.mu.Unlock()
	for old, entry := range s.byID {
		if entry.expired(now) {
			delete(s.byID, old)
		}
	}
	s.byID[id] = session{username: username, epoch: epoch, created: now, used: now}
	return id
}

// use returns the session and restarts its idle time.
func (s *sessions) use(id string) (session, bool) {
	now := s.now()
	s.mu.Lock()
	defer s.mu.Unlock()
	entry, ok := s.byID[id]
	if !ok {
		return session{}, false
	}
	if entry.expired(now) {
		delete(s.byID, id)
		return session{}, false
	}
	entry.used = now
	s.byID[id] = entry
	return entry, true
}

func (s *sessions) end(id string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.byID, id)
}

func sessionID(r *http.Request) string {
	cookie, err := r.Cookie(cookieName)
	if err != nil {
		return ""
	}
	return cookie.Value
}

// setCookie stores the ID in the browser. An empty ID removes the cookie.
func setCookie(w http.ResponseWriter, id string) {
	maxAge := int(absoluteTimeout.Seconds())
	if id == "" {
		maxAge = -1
	}
	http.SetCookie(w, &http.Cookie{
		Name: cookieName, Value: id, Path: "/", MaxAge: maxAge,
		HttpOnly: true, Secure: true, SameSite: http.SameSiteLaxMode,
	})
}
