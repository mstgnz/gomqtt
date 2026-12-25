package storage

import (
	"bytes"
	"context"
	"errors"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/mstgnz/gomqtt/v2/auth"
)

func sessionByID(t *testing.T, s *Store, id string) *Session {
	t.Helper()
	sessions, err := s.ListSessions(t.Context())
	must(t, err)
	if i := slices.IndexFunc(sessions, func(session Session) bool { return session.ClientID == id }); i >= 0 {
		return &sessions[i]
	}
	return nil
}

func sessionMessage(id string, seq int64, state string, packetID uint16, payload string) SessionMessage {
	return SessionMessage{
		Key: SessionMessageKey{id, seq}, State: state, PacketID: packetID,
		Message: Message{Topic: "t", Payload: []byte(payload), QoS: 1, ClientID: "publisher", Timestamp: now()},
	}
}

func TestSessions(t *testing.T) {
	onEachBackend(t, func(t *testing.T, s *Store) {
		ctx, at := t.Context(), now()
		must(t, s.CreateUser(ctx, auth.User{Username: "ann", TokenEpoch: "e", CreatedAt: at}))
		must(t, s.CreateSession(ctx, Session{ClientID: "c", Username: "ann", CreatedAt: at}))
		must(t, s.CreateSession(ctx, Session{ClientID: "C", CreatedAt: at, DisconnectedAt: at})) // another client
		if s.CreateSession(ctx, Session{ClientID: "x", Username: "nobody", CreatedAt: at}) == nil {
			t.Error("a session of a user that does not exist")
		}

		long := strings.Repeat("x", 60_000)
		many := []Subscription{{Filter: "a/#", QoS: 1, NoLocal: true, ID: 1}, {Filter: "A/#"}, {Filter: long, QoS: 2, NoLocal: true, ID: 268_435_455}}
		for i := range insertChunk {
			many = append(many, Subscription{Filter: "n/" + strings.Repeat("i", i)})
		}
		must(t, s.ChangeSubscriptions(ctx, "c", many, nil))
		must(t, s.ChangeSubscriptions(ctx, "c", []Subscription{{Filter: "a/#", QoS: 2, RetainAsPublished: true}}, []string{"A/#", "missing"}))
		if s.ChangeSubscriptions(ctx, "none", []Subscription{{Filter: "a"}}, nil) == nil {
			t.Error("a subscription without a session")
		}
		for _, bad := range []Subscription{{Filter: "bad", QoS: 3}, {Filter: "bad", ID: 268_435_456}} {
			if s.ChangeSubscriptions(ctx, "c", []Subscription{bad}, []string{long}) == nil {
				t.Errorf("%+v accepted", bad)
			}
		}

		incoming := sessionMessage("c", 3, "incoming", 65535, "in")
		incoming.Message.QoS, incoming.Message.Retained = 2, true
		incoming.Message.Properties, incoming.Message.ValidUntil = []byte{3, 0, 0xff}, at.Add(time.Minute)
		one := sessionMessage("c", 1, "queued", 0, "one")
		one.Message.Properties, one.Message.ValidUntil = []byte{1, 1}, at.Add(time.Minute) // the release removes them
		must(t, s.ChangeSessionMessages(ctx, []SessionMessage{
			sessionMessage("c", 2, "queued", 0, "two"), one, incoming,
			sessionMessage("gone", 1, "queued", 0, "no session"),
		}, nil))
		released := sessionMessage("c", 1, "released", 7, "")
		released.Message.Topic, released.Message.Payload = "", nil
		must(t, s.ChangeSessionMessages(ctx, []SessionMessage{released}, []SessionMessageKey{{"c", 2}, {"c", 99}, {"gone", 1}}))
		if s.ChangeSessionMessages(ctx, []SessionMessage{sessionMessage("c", 4, "sent", 0, "no packet ID")}, []SessionMessageKey{{"c", 3}}) == nil {
			t.Error("a sent message without a packet ID")
		}
		must(t, s.ChangeSessionMessages(ctx, nil, nil))

		c := sessionByID(t, s, "c")
		if c == nil || c.Username != "ann" || !c.CreatedAt.Equal(at) || !c.DisconnectedAt.IsZero() || len(c.Subscriptions) != len(many)-1 {
			t.Fatalf("session = %+v", c)
		}
		for _, want := range []Subscription{{Filter: "a/#", QoS: 2, RetainAsPublished: true}, many[2]} {
			if !slices.Contains(c.Subscriptions, want) {
				t.Errorf("subscription %.10q is missing", want.Filter)
			}
		}
		if len(c.Messages) != 2 {
			t.Fatalf("%d messages, want 2", len(c.Messages))
		}
		first, second := c.Messages[0], c.Messages[1]
		if first.Key.Seq != 1 || first.State != "released" || first.PacketID != 7 || first.Message.Topic != "" ||
			len(first.Message.Payload)+len(first.Message.Properties) != 0 || !first.Message.ValidUntil.IsZero() {
			t.Errorf("released message = %+v", first)
		}
		if m := second.Message; second.PacketID != 65535 || m.QoS != 2 || !m.Retained || m.ClientID != "publisher" ||
			string(m.Payload) != "in" || !m.Timestamp.Equal(incoming.Message.Timestamp) ||
			string(m.Properties) != "\x03\x00\xff" || !m.ValidUntil.Equal(incoming.Message.ValidUntil) {
			t.Errorf("incoming message = %+v", second)
		}

		later := at.Add(time.Hour)
		must(t, s.DisconnectAllSessions(ctx, later))
		if got := sessionByID(t, s, "c"); !got.DisconnectedAt.Equal(later) {
			t.Errorf("disconnected at %v, want %v", got.DisconnectedAt, later)
		}
		if got := sessionByID(t, s, "C"); !got.DisconnectedAt.Equal(at) {
			t.Error("the time of a client that was already away changed")
		}
		must(t, s.UpdateSession(ctx, Session{ClientID: "c"}))
		if got := sessionByID(t, s, "c"); !got.DisconnectedAt.IsZero() {
			t.Error("a connected client has a disconnect time")
		}

		must(t, s.CreateSession(ctx, Session{ClientID: "c", Username: "ann", CreatedAt: at})) // again: starts empty
		if got := sessionByID(t, s, "c"); len(got.Subscriptions)+len(got.Messages) != 0 {
			t.Errorf("a new session has the content of the old one: %+v", got)
		}
		must(t, s.ChangeSubscriptions(ctx, "c", many, nil))
		must(t, s.ChangeSessionMessages(ctx, []SessionMessage{sessionMessage("c", 1, "queued", 0, "one")}, nil))
		must(t, s.DeleteUser(ctx, "ann"))
		if sessionByID(t, s, "c") != nil || sessionByID(t, s, "C") == nil {
			t.Error("the session must go with its user, and only that one")
		}
		must(t, s.DeleteSession(ctx, "C"))
		must(t, s.DeleteSession(ctx, "C"))
		for _, table := range tables[:sessionTables] {
			if n, err := s.count(ctx, table, where{}); err != nil || n != 0 {
				t.Errorf("%s has %d rows, error %v", table, n, err)
			}
		}
	})
}

func TestLargeSessionMessages(t *testing.T) {
	onEachBackend(t, func(t *testing.T, s *Store) {
		ctx := t.Context()
		must(t, s.CreateSession(ctx, Session{ClientID: "c", CreatedAt: now()}))
		big := string(bytes.Repeat([]byte{0xff}, insertBytes/2+1)) // two do not fit into one statement
		messages := []SessionMessage{
			sessionMessage("c", 1, "queued", 0, big), sessionMessage("c", 2, "queued", 0, big), sessionMessage("c", 3, "queued", 0, big+big),
		}
		for i := range 2*insertChunk + 1 {
			messages = append(messages, sessionMessage("c", int64(10+i), "queued", 0, "x"))
		}
		must(t, s.ChangeSessionMessages(ctx, messages, nil))
		got := sessionByID(t, s, "c").Messages
		if len(got) != len(messages) || len(got[2].Message.Payload) != 2*len(big) {
			t.Fatalf("%d messages, want %d", len(got), len(messages))
		}
		keys := make([]SessionMessageKey, len(messages))
		for i, m := range messages {
			keys[i] = m.Key
		}
		must(t, s.ChangeSessionMessages(ctx, nil, keys))
		if n := len(sessionByID(t, s, "c").Messages); n != 0 {
			t.Errorf("%d messages after the removal", n)
		}
	})
}

// Many new clients connect at once, for example after an upgrade.
func TestParallelCreateSession(t *testing.T) {
	onEachBackend(t, func(t *testing.T, s *Store) {
		var wg sync.WaitGroup
		failed := make([]error, 40)
		for i := range failed {
			wg.Go(func() {
				failed[i] = s.CreateSession(t.Context(), Session{ClientID: "c" + strings.Repeat("x", i), CreatedAt: now()})
			})
		}
		wg.Wait()
		must(t, errors.Join(failed...))
	})
}

// The broker drops what is refused, so an error that can go away must not look like that.
func TestRefusedSessionMessage(t *testing.T) {
	onEachBackend(t, func(t *testing.T, s *Store) {
		must(t, s.CreateSession(t.Context(), Session{ClientID: "c", CreatedAt: now()}))
		good := []SessionMessage{sessionMessage("c", 1, "queued", 0, "x")}
		for name, change := range map[string]func(m *SessionMessage){
			"state":     func(m *SessionMessage) { m.State = "unknown" },
			"packet ID": func(m *SessionMessage) { m.PacketID = 1 },
			"topic":     func(m *SessionMessage) { m.Message.Topic = "\xff" },
		} {
			bad := sessionMessage("c", 2, "queued", 0, "x")
			change(&bad)
			if err := s.ChangeSessionMessages(t.Context(), append(good, bad), nil); !errors.Is(err, ErrRefused) {
				t.Errorf("%s: %v, want ErrRefused", name, err)
			}
		}
		if n := len(sessionByID(t, s, "c").Messages); n != 0 {
			t.Errorf("%d messages of a refused call are stored", n)
		}
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		if err := s.ChangeSessionMessages(ctx, good, nil); err == nil || errors.Is(err, ErrRefused) {
			t.Errorf("interrupted call: %v", err)
		}
	})
}

// The broker writes messages while the API deletes the user of the session.
func TestMessagesWhileTheUserIsDeleted(t *testing.T) {
	onEachBackend(t, func(t *testing.T, s *Store) {
		ctx := t.Context()
		for range 10 {
			must(t, s.CreateUser(ctx, auth.User{Username: "ann", TokenEpoch: "e", CreatedAt: now()}))
			must(t, s.CreateSession(ctx, Session{ClientID: "c", Username: "ann", CreatedAt: now()}))
			var wg sync.WaitGroup
			var written, deleted error
			wg.Go(func() {
				for seq := range int64(5) {
					written = errors.Join(written, s.ChangeSessionMessages(ctx, []SessionMessage{sessionMessage("c", seq, "queued", 0, "x")}, nil))
				}
			})
			wg.Go(func() { deleted = s.DeleteUser(ctx, "ann") })
			wg.Wait()
			if written != nil || deleted != nil {
				t.Fatalf("write %v, delete %v", written, deleted)
			}
		}
		if n, err := s.count(ctx, "gomqtt_session_messages", where{}); err != nil || n != 0 {
			t.Errorf("%d messages without a user, error %v", n, err)
		}
	})
}

func TestSessionExpiryAndWill(t *testing.T) {
	onEachBackend(t, func(t *testing.T, s *Store) {
		ctx, at := t.Context(), now()
		must(t, s.CreateSession(ctx, Session{ClientID: "c", CreatedAt: at, Expiry: new(uint32(0))}))
		must(t, s.CreateSession(ctx, Session{ClientID: "d", CreatedAt: at}))
		if c, d := sessionByID(t, s, "c"), sessionByID(t, s, "d"); c.Expiry == nil || *c.Expiry != 0 || c.Will != nil || d.Expiry != nil {
			t.Errorf("new sessions: %+v, %+v", c, d)
		}

		will := Will{
			Message: Message{Topic: strings.Repeat("w", 60_000), Payload: []byte{0, 0xff}, QoS: 2, Retained: true, Properties: []byte{3, 0, 0xff}},
			DueAt:   at.Add(time.Hour), MessageExpiry: new(uint32(1<<32 - 1)),
		}
		away := Session{ClientID: "c", DisconnectedAt: at, Expiry: new(uint32(1<<32 - 1)), Will: &will}
		must(t, s.UpdateSession(ctx, away))
		got := sessionByID(t, s, "c")
		if !got.DisconnectedAt.Equal(at) || !got.CreatedAt.Equal(at) || *got.Expiry != 1<<32-1 || got.Will == nil {
			t.Fatalf("session = %+v", got)
		}
		if w, m := got.Will, got.Will.Message; m.Topic != will.Message.Topic || string(m.Payload) != "\x00\xff" || m.QoS != 2 || !m.Retained ||
			string(m.Properties) != "\x03\x00\xff" || m.ClientID != "c" || !w.DueAt.Equal(will.DueAt) || *w.MessageExpiry != 1<<32-1 {
			t.Errorf("will = %+v", w)
		}

		// A bad will changes nothing, also not the rest of the session.
		if s.UpdateSession(ctx, Session{ClientID: "c", Will: &Will{Message: Message{Topic: "t", QoS: 3}, DueAt: at}}) == nil {
			t.Error("a will with QoS 3 accepted")
		}
		if got := sessionByID(t, s, "c"); got.DisconnectedAt.IsZero() || got.Will == nil || got.Will.Message.QoS != 2 {
			t.Errorf("after a refused change: %+v", got)
		}

		away.Will = &Will{Message: Message{Topic: "t"}, DueAt: at}
		must(t, s.UpdateSession(ctx, away)) // replaces it
		if w := sessionByID(t, s, "c").Will; w.Message.Topic != "t" || w.MessageExpiry != nil || w.Message.Retained || len(w.Message.Properties) != 0 {
			t.Errorf("new will = %+v", w)
		}
		must(t, s.UpdateSession(ctx, Session{ClientID: "c"}))
		if got := sessionByID(t, s, "c"); got.Will != nil || got.Expiry != nil || !got.DisconnectedAt.IsZero() {
			t.Errorf("connected again: %+v", got)
		}

		must(t, s.UpdateSession(ctx, away))
		must(t, s.CreateSession(ctx, Session{ClientID: "c", CreatedAt: at}))
		if got := sessionByID(t, s, "c"); got.Will != nil {
			t.Error("a new session has the will of the old one")
		}
		away.ClientID = "gone" // its user was deleted in the meantime
		must(t, s.UpdateSession(ctx, away))
		if n, err := s.count(ctx, "gomqtt_session_wills", where{}); err != nil || n != 0 {
			t.Errorf("%d wills, error %v", n, err)
		}
	})
}

// Clients come and go at the same time, with and without a will.
func TestParallelUpdateSession(t *testing.T) {
	onEachBackend(t, func(t *testing.T, s *Store) {
		var wg sync.WaitGroup
		failed := make([]error, 30)
		for i := range failed {
			session := Session{ClientID: "c" + strings.Repeat("x", i), CreatedAt: now()}
			must(t, s.CreateSession(t.Context(), session))
			wg.Go(func() {
				for range 5 {
					away := session
					away.DisconnectedAt, away.Will = now(), &Will{Message: Message{Topic: "t"}, DueAt: now()}
					failed[i] = errors.Join(failed[i], s.UpdateSession(t.Context(), away), s.UpdateSession(t.Context(), session))
				}
			})
		}
		wg.Wait()
		must(t, errors.Join(failed...))
	})
}

// undo runs the undo file of a migration, as an operator would.
func undo(t *testing.T, s *Store, version string) {
	t.Helper()
	raw, err := os.ReadFile("migrations/" + s.dialect.name + "/" + version + ".undo.txt")
	must(t, err)
	_, statements, found := strings.Cut(string(raw), "\n\n")
	if !found {
		t.Fatal("no empty line after the introduction")
	}
	conn, err := s.db.Conn(t.Context()) // for BEGIN and COMMIT
	must(t, err)
	defer func() { _ = conn.Close() }()
	for statement := range strings.SplitSeq(statements, ";\n") {
		if statement = strings.TrimSpace(statement); statement != "" {
			_, err := conn.ExecContext(t.Context(), statement)
			must(t, err)
		}
	}
}

const (
	sessionsMigration = "20261225_01_sessions"
	mqtt5Migration    = "20261225_02_mqtt5"
)

// Every database of an earlier version gets the new schema and keeps its data.
func TestUpgrade(t *testing.T) {
	onEachBackend(t, func(t *testing.T, s *Store) {
		ctx, at := t.Context(), now()
		must(t, s.CreateUser(ctx, auth.User{Username: "ann", TokenEpoch: "e", CreatedAt: at}))
		must(t, s.CreateSession(ctx, Session{ClientID: "c", Username: "ann", CreatedAt: at, DisconnectedAt: at}))
		must(t, s.ChangeSubscriptions(ctx, "c", []Subscription{{Filter: "t", QoS: 1}}, nil))
		must(t, s.ChangeSessionMessages(ctx, []SessionMessage{sessionMessage("c", 1, "queued", 0, "x")}, nil))
		must(t, s.SaveRetained(ctx, Message{Topic: "r", Payload: []byte("x"), Timestamp: at}))
		check := func() {
			t.Helper()
			c := sessionByID(t, s, "c")
			if c == nil || c.Expiry != nil || c.Will != nil || !slices.Equal(c.Subscriptions, []Subscription{{Filter: "t", QoS: 1}}) || len(c.Messages) != 1 {
				t.Fatalf("session = %+v", c)
			}
			if m := c.Messages[0].Message; string(m.Payload) != "x" || len(m.Properties) != 0 || !m.ValidUntil.IsZero() {
				t.Errorf("message = %+v", m)
			}
			retained, err := s.ListRetained(ctx)
			if err != nil || len(retained) != 1 || len(retained[0].Properties) != 0 || !retained[0].ValidUntil.IsZero() {
				t.Errorf("retained = %+v, error %v", retained, err)
			}
		}

		undo(t, s, mqtt5Migration)
		must(t, s.migrate(ctx))
		check()

		if s.dialect.name == "mysql" { // it keeps the first statements of an interrupted migration
			migrations, err := loadMigrations("mysql")
			must(t, err)
			i := slices.IndexFunc(migrations, func(m migration) bool { return m.version == mqtt5Migration })
			statements := migrations[i].statements
			for done := range statements {
				undo(t, s, mqtt5Migration)
				for _, statement := range statements[:done+1] {
					_, err := s.db.ExecContext(ctx, statement)
					must(t, err)
				}
				must(t, s.migrate(ctx))
				check()
			}
		}

		undo(t, s, mqtt5Migration)
		undo(t, s, sessionsMigration)
		must(t, s.migrate(ctx))
		must(t, s.CreateSession(ctx, Session{ClientID: "c", Username: "ann", CreatedAt: at}))
	})
}
