package storage

import (
	"encoding/json"
	"errors"
	"time"
)

// Limits of one page.
const (
	DefaultPageSize = 50
	MaxPageSize     = 100
)

// ErrNotFound means that the requested row does not exist.
var ErrNotFound = errors.New("not found")

// Message is a published message. ExpiresAt is zero for a message that is kept forever. The history
// does not store the last two fields.
type Message struct {
	ID        int64     `json:"id"`
	Topic     string    `json:"topic"`
	Payload   []byte    `json:"payload"`
	QoS       byte      `json:"qos"`
	Retained  bool      `json:"retained"`
	ClientID  string    `json:"client_id"`
	Timestamp time.Time `json:"timestamp"`
	ExpiresAt time.Time `json:"expires_at,omitzero"`

	Properties []byte    `json:"-"` // forwarded MQTT 5 properties in their encoded form
	ValidUntil time.Time `json:"-"` // message expiry of MQTT 5, zero means never
}

// MessageQuery filters the message history. Topic is an MQTT filter. Zero values do not filter.
type MessageQuery struct {
	Topic         string
	ClientID      string
	FromTimestamp time.Time
	ToTimestamp   time.Time
	Limit         int
	Offset        int
}

// MessagesPage is one page of the history, newest message first.
type MessagesPage struct {
	Messages   []Message `json:"messages"`
	TotalCount int       `json:"total_count"`
	HasMore    bool      `json:"has_more"`
	NextOffset int       `json:"next_offset,omitempty"`
}

// ClientInfo is the last known state of a client.
type ClientInfo struct {
	ClientID    string    `json:"client_id"`
	Username    string    `json:"username"`
	Connected   bool      `json:"connected"`
	ConnectTime time.Time `json:"connect_time"`
	LastSeen    time.Time `json:"last_seen"`
}

// AuditLog is one entry of the audit log.
type AuditLog struct {
	ID         int64           `json:"id"`
	ActionType string          `json:"action_type"`
	Username   string          `json:"username"`
	ClientID   string          `json:"client_id"`
	EntityType string          `json:"entity_type"`
	EntityID   string          `json:"entity_id"`
	Details    json.RawMessage `json:"details"`
	IPAddress  string          `json:"ip_address"`
	Timestamp  time.Time       `json:"timestamp"`
}

// AuditLogQuery filters the audit log. Zero values do not filter.
type AuditLogQuery struct {
	ActionType    string
	Username      string
	EntityType    string
	EntityID      string
	FromTimestamp time.Time
	ToTimestamp   time.Time
	Limit         int
	Offset        int
}

// AuditLogPage is one page of the audit log, newest entry first.
type AuditLogPage struct {
	Logs       []AuditLog `json:"logs"`
	TotalCount int        `json:"total_count"`
	HasMore    bool       `json:"has_more"`
	NextOffset int        `json:"next_offset,omitempty"`
}
