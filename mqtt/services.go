package mqtt

import (
	"context"
	"errors"
	"time"

	"github.com/mstgnz/gomqtt/plugin"
)

// ErrBadCredentials is what an Authenticator returns for a wrong login. The client gets CONNACK
// 0x04. Any other error means that the check did not work, and the client gets 0x03.
var ErrBadCredentials = errors.New("bad username or password")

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

// EventSink receives broker events. An error refuses a connect, publish or subscribe.
type EventSink interface {
	TriggerEvent(event *plugin.Context) []error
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
	Events        EventSink
}
