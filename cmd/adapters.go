package main

import (
	"context"
	"errors"

	"github.com/mstgnz/gomqtt/auth"
	"github.com/mstgnz/gomqtt/mqtt"
	"github.com/mstgnz/gomqtt/storage"
)

// authenticator lets the broker use the auth service.
type authenticator struct{ users *auth.Auth }

func (a authenticator) Authenticate(ctx context.Context, username, password string) (string, error) {
	user, err := a.users.Authenticate(ctx, username, password)
	if errors.Is(err, auth.ErrInvalidCredentials) {
		return "", mqtt.ErrBadCredentials
	}
	return user.Username, err
}

// mqttStore lets the broker use the database.
type mqttStore struct{ store *storage.Store }

func toStorage(m mqtt.Message) storage.Message {
	return storage.Message{
		Topic: m.Topic, Payload: m.Payload, QoS: m.QoS, Retained: m.Retain,
		ClientID: m.ClientID, Timestamp: m.Timestamp, ExpiresAt: m.ExpiresAt,
	}
}

func (s mqttStore) StoreMessages(ctx context.Context, messages []mqtt.Message) error {
	rows := make([]storage.Message, len(messages))
	for i, m := range messages {
		rows[i] = toStorage(m)
	}
	return s.store.StoreMessages(ctx, rows)
}

func (s mqttStore) SaveRetained(ctx context.Context, m mqtt.Message) error {
	return s.store.SaveRetained(ctx, toStorage(m))
}

func (s mqttStore) DeleteRetained(ctx context.Context, topic string) error {
	return s.store.DeleteRetained(ctx, topic)
}

func (s mqttStore) SaveClient(ctx context.Context, c mqtt.ClientState) error {
	return s.store.SaveClient(ctx, storage.ClientInfo{
		ClientID: c.ClientID, Username: c.Username, Connected: c.Connected, ConnectTime: c.ConnectedAt, LastSeen: c.LastSeen,
	})
}
