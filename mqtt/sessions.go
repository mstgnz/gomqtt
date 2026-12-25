package mqtt

import (
	"context"
	"errors"
	"log/slog"
	"runtime/debug"
	"time"
)

const (
	maxSubscriptions = 1000        // per client
	expiryInterval   = time.Second // between two searches for what is due or over
	expiryRetry      = time.Minute // pause after the store failed
	maxSending       = 64          // delayed wills that are sent at the same time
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
// closed first (MQTT-3.1.4-3), and register waits until it is gone: a session never has two owners.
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
		old.close(ReasonSessionTakenOver, "another connection took over the client ID")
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

// openSession finds or creates the session of a client that owns its ID. A session that ends here
// sends its waiting will, and so does one whose will was due before the client came back.
func (s *Server) openSession(c *Client, clean bool) (present bool, err error) {
	var will *Will
	defer func() { s.sendWill(will) }() // after unlock, before the client can publish
	unlock := s.saving.lock(c.id)
	defer unlock()
	unavailable := func(what string, err error) error {
		slog.Error(what, "client", c.id, "error", err)
		return refusal{ConnRefusedServerUnavailable, what}
	}
	sess := s.sessionOf(c.id)
	if sess != nil && (clean || sess.expired(time.Now())) {
		if will, err = s.endSession(sess, false); err != nil {
			return false, unavailable("session not deleted", err)
		}
		sess = nil
	}
	if sess != nil {
		if sess.journal != nil {
			if err := s.store(func(ctx context.Context) error {
				return s.services.Sessions.UpdateSession(ctx, SessionState{ClientID: c.id, Username: c.user, Expiry: c.expiry})
			}); err != nil {
				sess.markStale() // after a timeout the store may have the change
				return false, unavailable("session not opened", err)
			}
		}
		will = sess.takeDueWill(time.Now())
		c.session = sess
		sess.attach(c, s.mayRead(sess))
		return true, nil
	}

	sess = s.newSession(c.id, c.user, c.expiry == nil || *c.expiry > 0)
	if !s.addSession(sess) { // before the store, so that RemoveUser finds it
		return false, refusal{ConnRefusedServerUnavailable, "too many persistent sessions"}
	}
	if sess.journal != nil {
		if err := s.store(func(ctx context.Context) error {
			return s.services.Sessions.CreateSession(ctx, SessionState{ClientID: c.id, Username: c.user, CreatedAt: time.Now().UTC(), Expiry: c.expiry})
		}); err != nil {
			s.dropSession(sess)
			return false, unavailable("session not created", err)
		}
	}
	c.session = sess
	sess.attach(c, s.mayRead(sess))
	return false, nil
}

// closeSession takes the connection away from its session, which stays or ends. It returns the will
// when it has to go out now. A will with a delay stays with the session.
func (s *Server) closeSession(c *Client, will *Will) *Will {
	unlock := s.saving.lock(c.id)
	defer unlock()
	at := time.Now().UTC()
	var later *Will
	if will != nil && will.Delay > 0 {
		delayed := *will
		delayed.DueAt = at.Add(will.Delay)
		later = &delayed
	}
	var err error
	if !c.session.detach(at, later) {
		_, err = s.endSession(c.session, true)
	} else {
		if c.session.journal != nil {
			err = s.updateSession(c.session)
		}
		if later != nil {
			will = nil
		}
	}
	if err != nil {
		slog.Error("end of the connection not stored yet", "client", c.id, "error", err)
	}
	return will
}

// updateSession stores the current state of a session. It needs the lock of the client ID in saving.
// After an error expireSessions and Stop try it again.
func (s *Server) updateSession(sess *session) error {
	state := sess.stateToStore()
	err := s.store(func(ctx context.Context) error { return s.services.Sessions.UpdateSession(ctx, state) })
	if err != nil {
		sess.markStale()
	}
	return err
}

// storeStale writes what an earlier store error or a pause has left. Stop calls it when no
// connection and no timer runs any more, so that a will that was sent does not go out again.
func (s *Server) storeStale() {
	for _, sess := range s.allSessions() {
		if !sess.isStale() {
			continue
		}
		if err := s.storeStaleSession(sess); err != nil {
			slog.Error("sessions are out of date in the store", "client", sess.id, "error", err)
			return
		}
	}
}

func (s *Server) storeStaleSession(sess *session) error {
	unlock := s.saving.lock(sess.id)
	defer unlock()
	if s.sessionOf(sess.id) != sess || !sess.isStale() {
		return nil
	}
	return s.updateSession(sess)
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

// dropSession removes the session from memory and returns its waiting will.
func (s *Server) dropSession(sess *session) *Will {
	s.mu.Lock()
	if s.sessions[sess.id] == sess {
		delete(s.sessions, sess.id)
		if sess.persistent {
			s.persistent--
		}
	}
	s.mu.Unlock()
	will := sess.end()
	for _, filter := range s.subs.filtersOf(sess) {
		s.removeSubscription(sess, filter)
	}
	return will
}

// endSession needs the lock of the client ID in saving. Without force the session stays when the
// store fails. The caller sends the returned will, but not while it holds the lock.
func (s *Server) endSession(sess *session, force bool) (will *Will, err error) {
	if sess.journal == nil {
		return s.dropSession(sess), nil
	}
	err = sess.journal.endSession(sess.id, force, func() { will = s.dropSession(sess) })
	return will, err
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

// sendDueWills does not wait for the store: each will has its own goroutine, because a retained one
// is stored, and no lock is taken that is held during a store call. expireSessions removes the
// wills from the store. After a kill in between, a will can go out a second time.
func (s *Server) sendDueWills(now time.Time) {
	for _, sess := range s.allSessions() {
		if !sess.hasDueWill(now) {
			continue
		}
		select {
		case s.sending <- struct{}{}:
		case <-s.stopped:
			return
		}
		s.wg.Go(func() { // the caller is counted in wg, so Stop still waits
			defer func() { <-s.sending }()
			s.sendWill(sess.takeDueWill(now))
		})
	}
}

// sendWill is publishWill for callers that a panic of a plugin must not stop.
func (s *Server) sendWill(will *Will) {
	defer logPanic("will message lost")
	s.publishWill(will)
}

// logPanic ends a panic. Use it with defer only.
func logPanic(what string) {
	if r := recover(); r != nil {
		slog.Error(what, "panic", r, "stack", string(debug.Stack()))
	}
}

// expireSessions ends the sessions whose time is over and brings the store up to date. It returns
// false when the store failed. The rest then waits for the next call.
func (s *Server) expireSessions(now time.Time) bool {
	for _, sess := range s.allSessions() {
		if s.stopping() {
			return true
		}
		var err error
		if sess.expired(now) {
			err = s.expireSession(sess, now)
		} else if sess.isStale() {
			err = s.storeStaleSession(sess)
		}
		if err != nil {
			slog.Error("expired or changed session not stored, trying again later", "client", sess.id, "error", err)
			return false
		}
	}
	return true
}

// expireSession checks again under the lock: the client may have been back in the meantime.
func (s *Server) expireSession(sess *session, now time.Time) (err error) {
	var will *Will
	defer func() { s.sendWill(will) }() // after unlock
	unlock := s.saving.lock(sess.id)
	defer unlock()
	if s.sessionOf(sess.id) == sess && sess.expired(now) {
		will, err = s.endSession(sess, false)
	}
	return err
}

// runWills has its own goroutine, so that a store that hangs in runExpiry does not hold up a will.
func (s *Server) runWills() { s.everySecond(s.sendDueWills) }

// runExpiry ends in time what does not last: messages, retained messages and sessions.
func (s *Server) runExpiry() {
	var retryAt time.Time
	s.everySecond(func(now time.Time) {
		for _, sess := range s.allSessions() {
			sess.dropExpired(now)
		}
		if now.Before(retryAt) {
			return
		}
		if !s.dropExpiredRetained(now) || !s.expireSessions(now) {
			retryAt = now.Add(expiryRetry)
		}
	})
}

func (s *Server) everySecond(step func(now time.Time)) {
	ticker := time.NewTicker(expiryInterval)
	defer ticker.Stop()
	for {
		func() {
			defer logPanic("mqtt timer panic")
			step(time.Now())
		}()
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
		s.mu.Lock()
		s.sessions[sess.id] = sess // also over the limit: these sessions were accepted before
		s.persistent++
		s.mu.Unlock()
		for _, sub := range st.Subscriptions {
			s.subs.add(sess, sub)
		}
		sess.load(st)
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
		if _, err := s.unsubscribe(sess, forbidden, true); err != nil {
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
// the session stays. The deleted user has no right to publish any more, so a waiting will is lost.
func (s *Server) discardSession(sess *session) error {
	unlock := s.saving.lock(sess.id)
	defer unlock()
	if s.sessionOf(sess.id) != sess {
		return nil
	}
	if c := sess.abandon(); c != nil {
		c.close(ReasonNotAuthorized, "the user was deleted") // its reader ends the session
		return nil
	}
	_, err := s.endSession(sess, true)
	return err
}
