package mqtt

import (
	"context"
	"errors"
	"time"

	"github.com/mstgnz/gomqtt/v2/plugin"
)

// ErrBadCredentials is what an Authenticator returns for a wrong login. The client gets CONNACK
// 0x04. Any other error means that the check did not work, and the client gets 0x03.
var ErrBadCredentials = errors.New("bad username or password")

// ErrRefused is what a SessionContentStore returns for a message that it can never store.
var ErrRefused = errors.New("the store refuses the message")

// Message is an application message.
type Message struct {
	Topic     string
	Payload   []byte // shared by all receivers, never changed
	QoS       byte
	Retain    bool
	ClientID  string // publisher
	Timestamp time.Time
	ExpiresAt time.Time // zero means that the history keeps it forever
}

// ClientState is the state of a client that the store keeps.
type ClientState struct {
	ClientID    string
	Username    string
	Connected   bool
	ConnectedAt time.Time
	LastSeen    time.Time
}

// Authenticator checks the login of a client and returns the name of its user.
type Authenticator interface {
	Authenticate(ctx context.Context, username, password string) (user string, err error)
}

// Authorizer decides about topics. The user is empty for an anonymous client.
type Authorizer interface {
	AuthorizePublish(user, clientID, topic string) error
	AuthorizeSubscribe(user, clientID, filter string) error
}

// MessageStore keeps the message history and the retained messages.
type MessageStore interface {
	StoreMessages(ctx context.Context, messages []Message) error
	SaveRetained(ctx context.Context, message Message) error
	DeleteRetained(ctx context.Context, topic string) error
}

// ClientStore keeps the last state of each client.
type ClientStore interface {
	SaveClient(ctx context.Context, state ClientState) error
}

// Subscription is one topic filter of a session.
type Subscription struct {
	Filter string
	QoS    byte
}

// SessionState is a persistent session without its content.
type SessionState struct {
	ClientID       string
	Username       string // empty for an anonymous client
	CreatedAt      time.Time
	DisconnectedAt time.Time // zero while the client is connected
}

// StoredSession is a persistent session with its messages ordered by Seq.
type StoredSession struct {
	SessionState
	Subscriptions []Subscription
	Messages      []SessionMessage
}

// SessionStore keeps the persistent sessions, so that they survive a restart.
type SessionStore interface {
	// CreateSession also deletes what an earlier session of the client ID left behind.
	CreateSession(ctx context.Context, state SessionState) error
	SaveDisconnect(ctx context.Context, clientID string, at time.Time) error
	DeleteSession(ctx context.Context, clientID string) error
	SessionContentStore
}

// SessionContentStore changes what a session holds. Both calls do all or nothing.
type SessionContentStore interface {
	ChangeSubscriptions(ctx context.Context, clientID string, save []Subscription, remove []string) error
	// ChangeMessages leaves out messages of sessions that do not exist any more. ErrRefused means
	// that a message can never be stored, any other error that a later try may work.
	ChangeMessages(ctx context.Context, save []SessionMessage, remove []MessageKey) error
}

// EventSink receives broker events. An error refuses a connect, publish or subscribe.
type EventSink interface {
	TriggerEvent(event *plugin.Context) []error
}

// MessageObserver hears of every message that the broker accepted. It must not block.
type MessageObserver interface {
	ObserveMessage(size int, took time.Duration)
}

// Cluster tells other nodes about local changes.
type Cluster interface {
	BroadcastSubscription(clientID, topic string, qos byte)
	BroadcastUnsubscription(clientID, topic string)
	BroadcastRetainedMessage(topic string, payload []byte, qos byte)
}

// Services are the parts around the broker. A nil field switches that part off.
type Services struct {
	Authenticator Authenticator
	Authorizer    Authorizer
	Messages      MessageStore
	Clients       ClientStore
	Sessions      SessionStore // nil keeps persistent sessions in memory only
	Events        EventSink
	Observer      MessageObserver
}
