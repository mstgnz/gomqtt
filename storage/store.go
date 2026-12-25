package storage

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"

	"github.com/mstgnz/gomqtt/v2/topic"
)

const (
	dialTimeout     = 5 * time.Second
	maxOpenConns    = 20
	maxIdleConns    = 5
	connMaxLifetime = 30 * time.Minute
	insertChunk     = 100
	cleanupChunk    = 5000
)

type constraint int

const (
	noConstraint constraint = iota
	uniqueConstraint
	foreignKey
)

// dialect holds what differs between the two databases.
type dialect struct {
	name            string
	migrationsTable string
	regexp          string // operator
	rebind          func(query string) string
	upsert          func(keys, columns []string) string
	violation       func(error) constraint
	refused         func(error) bool // the data is not acceptable, a retry cannot help
	alreadyDone     func(error) bool // an interrupted migration has run this statement before
	lock, unlock    func(context.Context, *sql.Conn) error
}

// Store keeps messages, clients, users and the audit log in PostgreSQL or MySQL. It implements
// auth.Store. Queries are written with ? and rebound for PostgreSQL.
type Store struct {
	db      *sql.DB
	dialect dialect
}

func open(ctx context.Context, db *sql.DB, d dialect) (*Store, error) {
	db.SetMaxOpenConns(maxOpenConns)
	db.SetMaxIdleConns(maxIdleConns)
	db.SetConnMaxLifetime(connMaxLifetime)
	s := &Store{db: db, dialect: d}
	if err := s.Ping(ctx); err != nil {
		return nil, errors.Join(err, db.Close())
	}
	if err := s.migrate(ctx); err != nil {
		return nil, errors.Join(err, db.Close())
	}
	return s, nil
}

// Ping reports whether the database answers.
func (s *Store) Ping(ctx context.Context) error {
	if err := s.db.PingContext(ctx); err != nil {
		return fmt.Errorf("storage: database does not answer: %w", err)
	}
	return nil
}

// Close closes all connections.
func (s *Store) Close() error { return s.db.Close() }

// querier is a *sql.DB or a *sql.Tx.
type querier interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

func (s *Store) exec(ctx context.Context, q querier, query string, args ...any) (int64, error) {
	result, err := q.ExecContext(ctx, s.dialect.rebind(query), args...)
	if err != nil {
		return 0, err
	}
	return result.RowsAffected()
}

func (s *Store) query(ctx context.Context, q querier, query string, args ...any) (*sql.Rows, error) {
	return q.QueryContext(ctx, s.dialect.rebind(query), args...)
}

// inTx runs fn in one transaction and rolls back on an error or a panic.
func (s *Store) inTx(ctx context.Context, fn func(*sql.Tx) error) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }() // no effect after a commit
	if err := fn(tx); err != nil {
		return err
	}
	return tx.Commit()
}

// collect reads all rows and closes them.
func collect[T any](rows *sql.Rows, fields func(*T) []any) ([]T, error) {
	defer func() { _ = rows.Close() }()
	items := []T{}
	for rows.Next() {
		var item T
		if err := rows.Scan(fields(&item)...); err != nil {
			return nil, err
		}
		items = append(items, item)
	}
	return items, rows.Err()
}

// nullTime stores a zero time as NULL and reads NULL as a zero time.
type nullTime struct{ t *time.Time }

func (n nullTime) Scan(value any) error {
	var v sql.NullTime
	if err := v.Scan(value); err != nil {
		return err
	}
	*n.t = v.Time
	return nil
}

func timeOrNull(t time.Time) any {
	if t.IsZero() {
		return nil
	}
	return t.UTC()
}

// StoreMessages adds messages to the history, all or none.
func (s *Store) StoreMessages(ctx context.Context, messages []Message) error {
	err := s.inTx(ctx, func(tx *sql.Tx) error {
		for start := 0; start < len(messages); start += insertChunk {
			chunk := messages[start:min(start+insertChunk, len(messages))]
			args := make([]any, 0, len(chunk)*7)
			for _, m := range chunk {
				args = append(args, m.Topic, notNil(m.Payload), int(m.QoS), m.Retained, m.ClientID, m.Timestamp.UTC(), timeOrNull(m.ExpiresAt))
			}
			query := "INSERT INTO gomqtt_messages (topic, payload, qos, retained, client_id, published_at, expires_at) VALUES " +
				strings.TrimSuffix(strings.Repeat("(?, ?, ?, ?, ?, ?, ?), ", len(chunk)), ", ")
			if _, err := s.exec(ctx, tx, query, args...); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("store messages: %w", err)
	}
	return nil
}

// notNil returns empty bytes for nil, which the drivers would store as NULL.
func notNil(b []byte) []byte {
	if b == nil {
		return []byte{}
	}
	return b
}

// GetMessages returns one page of the history.
func (s *Store) GetMessages(ctx context.Context, q MessageQuery) (MessagesPage, error) {
	var w where
	if q.Topic != "" {
		if err := topic.ValidateFilter(q.Topic); err != nil {
			return MessagesPage{}, err
		}
		filter := topic.Unshared(q.Topic)
		if strings.ContainsAny(filter, "+#") {
			w.add("topic "+s.dialect.regexp+" ?", filterRegexp(filter))
			if filter[0] == '+' || filter[0] == '#' {
				w.add("topic NOT LIKE ?", "$%") // MQTT-4.7.2-1
			}
		} else {
			w.add("topic = ?", filter)
		}
	}
	w.addText("client_id = ?", q.ClientID)
	w.addTime("published_at >= ?", q.FromTimestamp)
	w.addTime("published_at <= ?", q.ToTimestamp)

	limit, offset := pageBounds(q.Limit, q.Offset)
	total, err := s.count(ctx, "gomqtt_messages", w)
	if err != nil {
		return MessagesPage{}, fmt.Errorf("count messages: %w", err)
	}
	rows, err := s.query(ctx, s.db, "SELECT id, topic, payload, qos, retained, client_id, published_at, expires_at FROM gomqtt_messages"+
		w.String()+" ORDER BY id DESC LIMIT ? OFFSET ?", append(w.args, limit, offset)...)
	if err != nil {
		return MessagesPage{}, fmt.Errorf("get messages: %w", err)
	}
	messages, err := collect(rows, func(m *Message) []any {
		return []any{&m.ID, &m.Topic, &m.Payload, &m.QoS, &m.Retained, &m.ClientID, &m.Timestamp, nullTime{&m.ExpiresAt}}
	})
	if err != nil {
		return MessagesPage{}, fmt.Errorf("get messages: %w", err)
	}
	page := MessagesPage{Messages: messages, TotalCount: total}
	page.HasMore, page.NextOffset = nextPage(offset, len(messages), total)
	return page, nil
}

// filterRegexp translates an MQTT filter into a regular expression that both databases accept.
func filterRegexp(filter string) string {
	if filter == "#" {
		return "^"
	}
	head, tail := filter, "$"
	if h, ok := strings.CutSuffix(filter, "/#"); ok {
		head, tail = h, "(/|$)"
	}
	levels := strings.Split(head, "/")
	for i, level := range levels {
		if level == "+" {
			levels[i] = "[^/]*"
		} else {
			levels[i] = regexp.QuoteMeta(level)
		}
	}
	return "^" + strings.Join(levels, "/") + tail
}

// DeleteExpiredMessages removes messages whose time is over and returns how many.
func (s *Store) DeleteExpiredMessages(ctx context.Context, now time.Time) (int64, error) {
	var total int64
	for {
		// Small steps keep the locks short. MySQL needs the extra subquery level for LIMIT.
		n, err := s.exec(ctx, s.db, `DELETE FROM gomqtt_messages WHERE id IN (SELECT id FROM
			(SELECT id FROM gomqtt_messages WHERE expires_at < ? LIMIT ?) AS expired)`, now.UTC(), cleanupChunk)
		total += n
		if err != nil {
			return total, fmt.Errorf("delete expired messages: %w", err)
		}
		if n < cleanupChunk {
			return total, nil
		}
	}
}

func topicHash(name string) []byte {
	sum := sha256.Sum256([]byte(name))
	return sum[:]
}

// SaveRetained stores the retained message of its topic and replaces the earlier one.
func (s *Store) SaveRetained(ctx context.Context, m Message) error {
	columns := []string{"payload", "qos", "client_id", "published_at", "properties", "valid_until"}
	_, err := s.exec(ctx, s.db, `INSERT INTO gomqtt_retained
		(topic_hash, topic, payload, qos, client_id, published_at, properties, valid_until) VALUES (?, ?, ?, ?, ?, ?, ?, ?)`+
		s.dialect.upsert([]string{"topic_hash"}, columns),
		topicHash(m.Topic), m.Topic, notNil(m.Payload), int(m.QoS), m.ClientID, m.Timestamp.UTC(), notNil(m.Properties), timeOrNull(m.ValidUntil))
	if err != nil {
		return fmt.Errorf("save retained message: %w", err)
	}
	return nil
}

// DeleteRetained removes the retained message of a topic. A missing one is not an error.
func (s *Store) DeleteRetained(ctx context.Context, name string) error {
	if _, err := s.exec(ctx, s.db, "DELETE FROM gomqtt_retained WHERE topic_hash = ?", topicHash(name)); err != nil {
		return fmt.Errorf("delete retained message: %w", err)
	}
	return nil
}

// ListRetained returns every retained message.
func (s *Store) ListRetained(ctx context.Context) ([]Message, error) {
	rows, err := s.query(ctx, s.db, "SELECT topic, payload, qos, client_id, published_at, properties, valid_until FROM gomqtt_retained")
	if err != nil {
		return nil, fmt.Errorf("list retained messages: %w", err)
	}
	messages, err := collect(rows, func(m *Message) []any {
		m.Retained = true
		return []any{&m.Topic, &m.Payload, &m.QoS, &m.ClientID, &m.Timestamp, &m.Properties, nullTime{&m.ValidUntil}}
	})
	if err != nil {
		return nil, fmt.Errorf("list retained messages: %w", err)
	}
	return messages, nil
}

// SaveClient stores the state of a client.
func (s *Store) SaveClient(ctx context.Context, c ClientInfo) error {
	columns := []string{"username", "connected", "connected_at", "last_seen"}
	_, err := s.exec(ctx, s.db, "INSERT INTO gomqtt_clients (client_id, username, connected, connected_at, last_seen) VALUES (?, ?, ?, ?, ?)"+
		s.dialect.upsert([]string{"client_id"}, columns),
		c.ClientID, c.Username, c.Connected, c.ConnectTime.UTC(), c.LastSeen.UTC())
	if err != nil {
		return fmt.Errorf("save client: %w", err)
	}
	return nil
}

// DisconnectAllClients clears the connected flags that a crash left behind.
func (s *Store) DisconnectAllClients(ctx context.Context) error {
	if _, err := s.exec(ctx, s.db, "UPDATE gomqtt_clients SET connected = ? WHERE connected = ?", false, true); err != nil {
		return fmt.Errorf("disconnect all clients: %w", err)
	}
	return nil
}

// GetClientInfo returns ErrNotFound for a client that never connected.
func (s *Store) GetClientInfo(ctx context.Context, clientID string) (ClientInfo, error) {
	if !topic.ValidText(clientID) {
		return ClientInfo{}, ErrNotFound
	}
	rows, err := s.query(ctx, s.db, "SELECT client_id, username, connected, connected_at, last_seen FROM gomqtt_clients WHERE client_id = ?", clientID)
	if err != nil {
		return ClientInfo{}, fmt.Errorf("get client: %w", err)
	}
	clients, err := collect(rows, func(c *ClientInfo) []any {
		return []any{&c.ClientID, &c.Username, &c.Connected, &c.ConnectTime, &c.LastSeen}
	})
	switch {
	case err != nil:
		return ClientInfo{}, fmt.Errorf("get client: %w", err)
	case len(clients) == 0:
		return ClientInfo{}, ErrNotFound
	}
	return clients[0], nil
}

// LogAction adds an audit entry.
func (s *Store) LogAction(ctx context.Context, entry AuditLog) error {
	details := string(entry.Details)
	if details == "" {
		details = "{}"
	}
	_, err := s.exec(ctx, s.db, `INSERT INTO gomqtt_audit_logs
		(action_type, username, client_id, entity_type, entity_id, details, ip_address, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
		entry.ActionType, entry.Username, entry.ClientID, entry.EntityType, entry.EntityID, details, entry.IPAddress, entry.Timestamp.UTC())
	if err != nil {
		return fmt.Errorf("log action: %w", err)
	}
	return nil
}

// GetAuditLogs returns one page of the audit log.
func (s *Store) GetAuditLogs(ctx context.Context, q AuditLogQuery) (AuditLogPage, error) {
	var w where
	w.addText("action_type = ?", q.ActionType)
	w.addText("username = ?", q.Username)
	w.addText("entity_type = ?", q.EntityType)
	w.addText("entity_id = ?", q.EntityID)
	w.addTime("created_at >= ?", q.FromTimestamp)
	w.addTime("created_at <= ?", q.ToTimestamp)

	limit, offset := pageBounds(q.Limit, q.Offset)
	total, err := s.count(ctx, "gomqtt_audit_logs", w)
	if err != nil {
		return AuditLogPage{}, fmt.Errorf("count audit logs: %w", err)
	}
	rows, err := s.query(ctx, s.db, `SELECT id, action_type, username, client_id, entity_type, entity_id, details, ip_address, created_at
		FROM gomqtt_audit_logs`+w.String()+" ORDER BY id DESC LIMIT ? OFFSET ?", append(w.args, limit, offset)...)
	if err != nil {
		return AuditLogPage{}, fmt.Errorf("get audit logs: %w", err)
	}
	logs, err := collect(rows, func(l *AuditLog) []any {
		return []any{&l.ID, &l.ActionType, &l.Username, &l.ClientID, &l.EntityType, &l.EntityID, (*[]byte)(&l.Details), &l.IPAddress, &l.Timestamp}
	})
	if err != nil {
		return AuditLogPage{}, fmt.Errorf("get audit logs: %w", err)
	}
	page := AuditLogPage{Logs: logs, TotalCount: total}
	page.HasMore, page.NextOffset = nextPage(offset, len(logs), total)
	return page, nil
}

// where collects conditions. Conditions are constants of this package, values are arguments.
type where struct {
	conditions []string
	args       []any
}

func (w *where) add(condition string, value any) {
	w.conditions = append(w.conditions, condition)
	w.args = append(w.args, value)
}

// addText searches for a text. PostgreSQL refuses invalid text with an error, but no row can have
// it, so the search finds nothing.
func (w *where) addText(condition, value string) {
	switch {
	case value == "":
	case topic.ValidText(value):
		w.add(condition, value)
	default:
		w.conditions = append(w.conditions, "1 = 0")
	}
}

func (w *where) addTime(condition string, value time.Time) {
	if !value.IsZero() {
		w.add(condition, value.UTC())
	}
}

func (w *where) String() string {
	if len(w.conditions) == 0 {
		return ""
	}
	return " WHERE " + strings.Join(w.conditions, " AND ")
}

func (s *Store) count(ctx context.Context, table string, w where) (int, error) {
	var total int
	err := s.db.QueryRowContext(ctx, s.dialect.rebind("SELECT COUNT(*) FROM "+table+w.String()), w.args...).Scan(&total)
	return total, err
}

func pageBounds(limit, offset int) (int, int) {
	if limit <= 0 {
		limit = DefaultPageSize
	}
	return min(limit, MaxPageSize), max(offset, 0)
}

func nextPage(offset, got, total int) (more bool, next int) {
	if next = offset + got; got > 0 && next < total {
		return true, next
	}
	return false, 0
}
