package mqtt

import (
	"context"
	"errors"
	"log/slog"
	"time"
)

const (
	maxSubscriptions = 1000        // per client
	expiryInterval   = time.Minute // between two searches for expired sessions
)

// Sessions limits what the broker keeps for clients that are away.
type Sessions struct {
	Expiry      time.Duration // after the disconnect, 0 keeps a session forever
	MaxSessions int           // persistent sessions
	MaxMessages int           // per session
	MaxMemory   int64         // bytes of the messages of all sessions, one user gets a quarter
}

func (s *Sessions) setDefaults() {
	setDefault(&s.MaxSessions, 10_000)
	setDefault(&s.MaxMessages, 1000)
	setDefault(&s.MaxMemory, 256<<20)
}

// refusal is a login that ends with a CONNACK code.
type refusal struct {
	code   byte
	reason string
}

func (r refusal) Error() string { return r.reason }

// register makes c the connection of its client ID and gives it a session. An older connection is
// closed first (MQTT-3.1.4-2), and register waits until it is gone: a session never has two owners.
func (s *Server) register(ctx context.Context, c *Client, clean bool) (present bool, err error) {
	if err := s.claim(ctx, c); err != nil {
		return false, err
	}
	present, err = s.openSession(c, clean)
	if err != nil {
		s.release(c)
		return false, err
	}
	s.saveClient(c, true)
	return present, nil
}

func (s *Server) claim(ctx context.Context, c *Client) error {
	for {
		old, err := s.tryClaim(c)
		if old == nil || err != nil {
			return err
		}
		old.close("another connection took over the client ID")
		select {
		case <-old.gone:
		case <-ctx.Done():
			return refusal{ConnRefusedServerUnavailable, "the older connection does not end"}
		}
	}
}

// tryClaim returns the connection that still has the client ID. Another user can neither close it
// nor get its session.
func (s *Server) tryClaim(c *Client) (old *Client, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closing {
		return nil, refusal{ConnRefusedServerUnavailable, "the server is stopping"}
	}
	old = s.clients[c.id]
	sess := s.sessions[c.id]
	if (old != nil && old.user != c.user) || (sess != nil && sess.user != c.user) {
		return nil, refusal{ConnRefusedIdentifierRejected, "the client ID belongs to a session of another user"}
	}
	if old == nil {
		s.clients[c.id] = c
	}
	return old, nil
}

// release frees the client ID for the next connection.
func (s *Server) release(c *Client) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.clients, c.id)
	close(c.gone)
}

// openSession finds or creates the session of a client that owns its ID.
func (s *Server) openSession(c *Client, clean bool) (present bool, err error) {
	unlock := s.saving.lock(c.id)
	defer unlock()
	unavailable := func(what string, err error) error {
		slog.Error(what, "client", c.id, "error", err)
		return refusal{ConnRefusedServerUnavailable, what}
	}
	sess := s.sessionOf(c.id)
	if sess != nil && (clean || sess.expired(time.Now(), s.config.Sessions.Expiry)) {
		if err := s.endSession(sess, false); err != nil {
			return false, unavailable("session not deleted", err)
		}
		sess = nil
	}
	if sess != nil {
		if sess.journal != nil {
			if err := s.store(func(ctx context.Context) error {
				return s.services.Sessions.SaveDisconnect(ctx, c.id, time.Time{})
			}); err != nil {
				return false, unavailable("session not opened", err)
			}
		}
		c.session = sess
		sess.attach(c, s.mayRead(sess))
		return true, nil
	}

	sess = s.newSession(c.id, c.user, !clean)
	if !s.addSession(sess) { // before the store, so that RemoveUser finds it
		return false, refusal{ConnRefusedServerUnavailable, "too many persistent sessions"}
	}
	if sess.journal != nil {
		if err := s.store(func(ctx context.Context) error {
			return s.services.Sessions.CreateSession(ctx, SessionState{ClientID: c.id, Username: c.user, CreatedAt: time.Now().UTC()})
		}); err != nil {
			s.dropSession(sess)
			return false, unavailable("session not created", err)
		}
	}
	c.session = sess
	sess.attach(c, s.mayRead(sess))
	return false, nil
}

// closeSession takes the connection away from its session, which stays or ends.
func (s *Server) closeSession(c *Client) {
	unlock := s.saving.lock(c.id)
	defer unlock()
	now := time.Now().UTC()
	var err error
	if !c.session.detach(now) {
		err = s.endSession(c.session, true)
	} else if c.session.journal != nil {
		err = s.store(func(ctx context.Context) error { return s.services.Sessions.SaveDisconnect(ctx, c.id, now) })
	}
	if err != nil {
		slog.Error("end of the connection not stored", "client", c.id, "error", err)
	}
}

func (s *Server) store(call func(ctx context.Context) error) error {
	ctx, cancel := context.WithTimeout(context.Background(), storeTimeout)
	defer cancel()
	return call(ctx)
}

func (s *Server) sessionOf(clientID string) *session {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.sessions[clientID]
}

func (s *Server) addSession(sess *session) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if sess.persistent {
		if s.persistent >= s.config.Sessions.MaxSessions {
			return false
		}
		s.persistent++
	}
	s.sessions[sess.id] = sess
	return true
}

// dropSession removes the session from memory.
func (s *Server) dropSession(sess *session) {
	s.mu.Lock()
	if s.sessions[sess.id] == sess {
		delete(s.sessions, sess.id)
		if sess.persistent {
			s.persistent--
		}
	}
	s.mu.Unlock()
	sess.end()
	for _, filter := range s.subs.filtersOf(sess) {
		s.removeSubscription(sess, filter)
	}
}

// endSession needs the lock of the client ID in saving. Without force the session stays when the
// store fails.
func (s *Server) endSession(sess *session, force bool) error {
	if sess.journal == nil {
		s.dropSession(sess)
		return nil
	}
	return sess.journal.endSession(sess.id, force, func() { s.dropSession(sess) })
}

func (s *Server) allSessions() []*session {
	s.mu.Lock()
	defer s.mu.Unlock()
	list := make([]*session, 0, len(s.sessions))
	for _, sess := range s.sessions {
		list = append(list, sess)
	}
	return list
}

func (s *Server) expireSessions(now time.Time) {
	for _, sess := range s.allSessions() {
		if s.stopping() {
			return
		}
		if !sess.expired(now, s.config.Sessions.Expiry) {
			continue
		}
		if err := s.expireSession(sess, now); err != nil {
			slog.Error("expired session not deleted, trying again later", "client", sess.id, "error", err)
			return
		}
	}
}

// expireSession checks again under the lock: the client may have been back in the meantime.
func (s *Server) expireSession(sess *session, now time.Time) error {
	unlock := s.saving.lock(sess.id)
	defer unlock()
	if s.sessionOf(sess.id) != sess || !sess.expired(now, s.config.Sessions.Expiry) {
		return nil
	}
	return s.endSession(sess, false)
}

func (s *Server) runExpiry() {
	ticker := time.NewTicker(expiryInterval)
	defer ticker.Stop()
	for {
		s.expireSessions(time.Now())
		select {
		case <-ticker.C:
		case <-s.stopped:
			return
		}
	}
}

// RestoreSessions takes over the sessions from the store. Call it before Start.
func (s *Server) RestoreSessions(stored []StoredSession) error {
	if s.services.Sessions == nil {
		return errors.New("mqtt: sessions without a session store")
	}
	for _, st := range stored {
		sess := s.newSession(st.ClientID, st.Username, true)
		sess.disconnectedAt = st.DisconnectedAt
		s.mu.Lock()
		s.sessions[sess.id] = sess // also over the limit: these sessions were accepted before
		s.persistent++
		s.mu.Unlock()
		for _, sub := range st.Subscriptions {
			s.subs.add(sess, sub.Filter, sub.QoS)
		}
		sess.load(st.Messages)
	}
	s.RecheckUser("") // rights may have changed while the broker was off
	return nil
}

func (s *Server) mayRead(sess *session) func(topic string) bool {
	return func(topic string) bool { return s.authorizeSubscribe(sess, topic) == nil }
}

// RecheckUser ends the subscriptions that the user is no longer allowed to have and drops the
// messages that wait for them. An empty name checks everybody.
func (s *Server) RecheckUser(user string) {
	for _, sess := range s.allSessions() {
		if user != "" && sess.user != user {
			continue
		}
		var forbidden []string
		for _, filter := range s.subs.filtersOf(sess) {
			if s.authorizeSubscribe(sess, filter) != nil {
				slog.Info("subscription ended, permission was removed", "client", sess.id, "filter", filter)
				forbidden = append(forbidden, filter)
			}
		}
		if err := s.unsubscribe(sess, forbidden, true); err != nil {
			slog.Error("ended subscription is still in the store", "client", sess.id, "error", err)
		}
		sess.recheck(s.mayRead(sess))
	}
}

// RemoveUser closes the connections of a deleted user and ends its sessions.
func (s *Server) RemoveUser(user string) {
	for _, sess := range s.allSessions() {
		if sess.user != user {
			continue
		}
		if err := s.discardSession(sess); err != nil {
			slog.Error("session of a deleted user is still in the store", "client", sess.id, "error", err)
		}
	}
}

// discardSession needs the lock of the client ID, because closeSession decides under it whether
// the session stays.
func (s *Server) discardSession(sess *session) error {
	unlock := s.saving.lock(sess.id)
	defer unlock()
	if s.sessionOf(sess.id) != sess {
		return nil
	}
	if c := sess.abandon(); c != nil {
		c.close("the user was deleted") // its reader ends the session
		return nil
	}
	return s.endSession(sess, true)
}
