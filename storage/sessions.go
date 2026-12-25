package storage

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
)

// insertBytes keeps one statement below the packet limit of MySQL, except for a single message
// that is larger.
const insertBytes = 4 << 20

// ErrRefused means that the database does not accept the data itself, so a retry cannot help.
var ErrRefused = errors.New("the database refuses the data")

// Session is a persistent MQTT session.
type Session struct {
	ClientID       string
	Username       string // empty for an anonymous client
	CreatedAt      time.Time
	DisconnectedAt time.Time // zero while the client is connected
	Subscriptions  []Subscription
	Messages       []SessionMessage // ordered by Seq
}

// Subscription is a topic filter of a session.
type Subscription struct {
	Filter string
	QoS    byte
}

// SessionMessageKey names one message of one session.
type SessionMessageKey struct {
	ClientID string
	Seq      int64
}

// SessionMessage is a message that a session keeps. PacketID is 0 for a message that was never sent.
type SessionMessage struct {
	Key      SessionMessageKey
	State    string
	PacketID uint16
	Message  Message // its ClientID is the publisher
}

// CreateSession stores an empty session. An older one with the same client ID goes away with all
// it has.
func (s *Store) CreateSession(ctx context.Context, session Session) error {
	insert := func(q querier) error {
		_, err := s.exec(ctx, q, "INSERT INTO gomqtt_sessions (client_id, username, created_at, disconnected_at) VALUES (?, ?, ?, ?)",
			session.ClientID, textOrNull(session.Username), session.CreatedAt.UTC(), timeOrNull(session.DisconnectedAt))
		return err
	}
	// Deleting a missing row first would lock a gap in MySQL, and parallel new clients would deadlock.
	err := insert(s.db)
	if s.dialect.violation(err) == uniqueConstraint {
		err = s.inTx(ctx, func(tx *sql.Tx) error {
			if _, err := s.exec(ctx, tx, "DELETE FROM gomqtt_sessions WHERE client_id = ?", session.ClientID); err != nil {
				return err
			}
			return insert(tx)
		})
	}
	if err != nil {
		return fmt.Errorf("create session: %w", err)
	}
	return nil
}

// SaveDisconnect stores when the client went away. A zero time means that it is connected.
func (s *Store) SaveDisconnect(ctx context.Context, clientID string, at time.Time) error {
	if _, err := s.exec(ctx, s.db, "UPDATE gomqtt_sessions SET disconnected_at = ? WHERE client_id = ?", timeOrNull(at), clientID); err != nil {
		return fmt.Errorf("save disconnect: %w", err)
	}
	return nil
}

// DisconnectAllSessions sets the time for the sessions that a crash left as connected.
func (s *Store) DisconnectAllSessions(ctx context.Context, at time.Time) error {
	if _, err := s.exec(ctx, s.db, "UPDATE gomqtt_sessions SET disconnected_at = ? WHERE disconnected_at IS NULL", at.UTC()); err != nil {
		return fmt.Errorf("disconnect all sessions: %w", err)
	}
	return nil
}

// DeleteSession removes a session. Foreign keys remove what belongs to it. A missing one is not an
// error.
func (s *Store) DeleteSession(ctx context.Context, clientID string) error {
	if _, err := s.exec(ctx, s.db, "DELETE FROM gomqtt_sessions WHERE client_id = ?", clientID); err != nil {
		return fmt.Errorf("delete session: %w", err)
	}
	return nil
}

// placeholders returns n groups like (?, ?) for a statement with many rows.
func placeholders(n int, group string) string {
	return strings.TrimSuffix(strings.Repeat(group+", ", n), ", ")
}

// ChangeSubscriptions saves and removes filters of one session, all or none.
func (s *Store) ChangeSubscriptions(ctx context.Context, clientID string, save []Subscription, remove []string) error {
	err := s.inTx(ctx, func(tx *sql.Tx) error {
		for chunk := range slices.Chunk(remove, insertChunk) {
			args := []any{clientID}
			for _, filter := range chunk {
				args = append(args, topicHash(filter))
			}
			if _, err := s.exec(ctx, tx, "DELETE FROM gomqtt_session_subscriptions WHERE client_id = ? AND filter_hash IN ("+
				placeholders(len(chunk), "?")+")", args...); err != nil {
				return err
			}
		}
		for chunk := range slices.Chunk(save, insertChunk) {
			args := make([]any, 0, len(chunk)*4)
			for _, sub := range chunk {
				args = append(args, clientID, topicHash(sub.Filter), sub.Filter, int(sub.QoS))
			}
			if _, err := s.exec(ctx, tx, "INSERT INTO gomqtt_session_subscriptions (client_id, filter_hash, filter, qos) VALUES "+
				placeholders(len(chunk), "(?, ?, ?, ?)")+s.dialect.upsert([]string{"client_id", "filter_hash"}, []string{"qos"}), args...); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("change subscriptions: %w", err)
	}
	return nil
}

// ChangeSessionMessages saves and removes messages, all or none. It leaves out messages of
// sessions that do not exist any more, for example because their user was deleted. ErrRefused means
// that the database will never take one of the messages.
func (s *Store) ChangeSessionMessages(ctx context.Context, save []SessionMessage, remove []SessionMessageKey) error {
	err := s.inTx(ctx, func(tx *sql.Tx) error {
		for chunk := range slices.Chunk(remove, insertChunk) {
			args := make([]any, 0, len(chunk)*2)
			for _, key := range chunk {
				args = append(args, key.ClientID, key.Seq)
			}
			if _, err := s.exec(ctx, tx, "DELETE FROM gomqtt_session_messages WHERE (client_id, seq) IN ("+
				placeholders(len(chunk), "(?, ?)")+")", args...); err != nil {
				return err
			}
		}
		existing, err := s.lockSessions(ctx, tx, save)
		if err != nil {
			return err
		}
		var chunk []SessionMessage
		size := 0
		for _, m := range save {
			if !existing[m.Key.ClientID] {
				continue
			}
			length := len(m.Message.Topic) + len(m.Message.Payload)
			if len(chunk) == insertChunk || (len(chunk) > 0 && size+length > insertBytes) {
				if err := s.saveSessionMessages(ctx, tx, chunk); err != nil {
					return err
				}
				chunk, size = chunk[:0], 0
			}
			chunk = append(chunk, m)
			size += length
		}
		return s.saveSessionMessages(ctx, tx, chunk)
	})
	if err != nil && s.dialect.refused(err) {
		return fmt.Errorf("change session messages: %w: %w", ErrRefused, err)
	}
	if err != nil {
		return fmt.Errorf("change session messages: %w", err)
	}
	return nil
}

// lockSessions returns which sessions of the messages exist, and keeps them from being deleted
// until the end of the transaction.
func (s *Store) lockSessions(ctx context.Context, tx *sql.Tx, messages []SessionMessage) (map[string]bool, error) {
	ids := make([]string, len(messages))
	for i, m := range messages {
		ids[i] = m.Key.ClientID
	}
	slices.Sort(ids)
	existing := make(map[string]bool)
	for chunk := range slices.Chunk(slices.Compact(ids), insertChunk) {
		args := make([]any, len(chunk))
		for i, id := range chunk {
			args[i] = id
		}
		rows, err := s.query(ctx, tx, "SELECT client_id FROM gomqtt_sessions WHERE client_id IN ("+placeholders(len(chunk), "?")+
			") ORDER BY client_id FOR SHARE", args...)
		if err != nil {
			return nil, err
		}
		found, err := collect(rows, func(id *string) []any { return []any{id} })
		if err != nil {
			return nil, err
		}
		for _, id := range found {
			existing[id] = true
		}
	}
	return existing, nil
}

func (s *Store) saveSessionMessages(ctx context.Context, tx *sql.Tx, messages []SessionMessage) error {
	if len(messages) == 0 {
		return nil
	}
	args := make([]any, 0, len(messages)*10)
	for _, m := range messages {
		var packetID any
		if m.PacketID != 0 {
			packetID = int(m.PacketID)
		}
		args = append(args, m.Key.ClientID, m.Key.Seq, m.State, packetID, m.Message.Topic, notNil(m.Message.Payload),
			int(m.Message.QoS), m.Message.Retained, m.Message.ClientID, m.Message.Timestamp.UTC())
	}
	_, err := s.exec(ctx, tx, `INSERT INTO gomqtt_session_messages
		(client_id, seq, state, packet_id, topic, payload, qos, retained, publisher, published_at) VALUES `+
		placeholders(len(messages), "(?, ?, ?, ?, ?, ?, ?, ?, ?, ?)")+
		s.dialect.upsert([]string{"client_id", "seq"}, []string{"state", "packet_id", "topic", "payload"}), args...)
	return err
}

// ListSessions returns every session with its subscriptions and messages, in three queries.
func (s *Store) ListSessions(ctx context.Context) ([]Session, error) {
	rows, err := s.query(ctx, s.db, "SELECT client_id, username, created_at, disconnected_at FROM gomqtt_sessions")
	if err != nil {
		return nil, fmt.Errorf("list sessions: %w", err)
	}
	sessions, err := collect(rows, func(session *Session) []any {
		return []any{&session.ClientID, nullText{&session.Username}, &session.CreatedAt, nullTime{&session.DisconnectedAt}}
	})
	if err != nil {
		return nil, fmt.Errorf("list sessions: %w", err)
	}
	byID := make(map[string]*Session, len(sessions))
	for i := range sessions {
		byID[sessions[i].ClientID] = &sessions[i]
	}

	type subscriptionRow struct {
		clientID string
		Subscription
	}
	rows, err = s.query(ctx, s.db, "SELECT client_id, filter, qos FROM gomqtt_session_subscriptions")
	if err != nil {
		return nil, fmt.Errorf("list session subscriptions: %w", err)
	}
	subscriptions, err := collect(rows, func(r *subscriptionRow) []any { return []any{&r.clientID, &r.Filter, &r.QoS} })
	if err != nil {
		return nil, fmt.Errorf("list session subscriptions: %w", err)
	}
	for _, r := range subscriptions {
		if session := byID[r.clientID]; session != nil {
			session.Subscriptions = append(session.Subscriptions, r.Subscription)
		}
	}

	rows, err = s.query(ctx, s.db, `SELECT client_id, seq, state, COALESCE(packet_id, 0), topic, payload, qos, retained, publisher, published_at
		FROM gomqtt_session_messages ORDER BY client_id, seq`)
	if err != nil {
		return nil, fmt.Errorf("list session messages: %w", err)
	}
	messages, err := collect(rows, func(m *SessionMessage) []any {
		return []any{&m.Key.ClientID, &m.Key.Seq, &m.State, &m.PacketID, &m.Message.Topic, &m.Message.Payload,
			&m.Message.QoS, &m.Message.Retained, &m.Message.ClientID, &m.Message.Timestamp}
	})
	if err != nil {
		return nil, fmt.Errorf("list session messages: %w", err)
	}
	for _, m := range messages {
		if session := byID[m.Key.ClientID]; session != nil {
			session.Messages = append(session.Messages, m)
		}
	}
	return sessions, nil
}
