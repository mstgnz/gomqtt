package main

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/mstgnz/gomqtt/v2/auth"
	"github.com/mstgnz/gomqtt/v2/mqtt"
	"github.com/mstgnz/gomqtt/v2/storage"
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

func fromStorage(m storage.Message) mqtt.Message {
	return mqtt.Message{
		Topic: m.Topic, Payload: m.Payload, QoS: m.QoS, Retain: m.Retained,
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

func (s mqttStore) CreateSession(ctx context.Context, state mqtt.SessionState) error {
	return s.store.CreateSession(ctx, storage.Session{
		ClientID: state.ClientID, Username: state.Username, CreatedAt: state.CreatedAt, DisconnectedAt: state.DisconnectedAt,
	})
}

func (s mqttStore) SaveDisconnect(ctx context.Context, clientID string, at time.Time) error {
	return s.store.SaveDisconnect(ctx, clientID, at)
}

func (s mqttStore) DeleteSession(ctx context.Context, clientID string) error {
	return s.store.DeleteSession(ctx, clientID)
}

func (s mqttStore) ChangeSubscriptions(ctx context.Context, clientID string, save []mqtt.Subscription, remove []string) error {
	rows := make([]storage.Subscription, len(save))
	for i, sub := range save {
		rows[i] = storage.Subscription(sub)
	}
	return s.store.ChangeSubscriptions(ctx, clientID, rows, remove)
}

func (s mqttStore) ChangeMessages(ctx context.Context, save []mqtt.SessionMessage, remove []mqtt.MessageKey) error {
	rows := make([]storage.SessionMessage, len(save))
	for i, m := range save {
		rows[i] = storage.SessionMessage{
			Key:   storage.SessionMessageKey{ClientID: m.ClientID, Seq: m.Seq},
			State: string(m.State), PacketID: m.PacketID, Message: toStorage(m.Message),
		}
	}
	keys := make([]storage.SessionMessageKey, len(remove))
	for i, key := range remove {
		keys[i] = storage.SessionMessageKey(key)
	}
	err := s.store.ChangeSessionMessages(ctx, rows, keys)
	if errors.Is(err, storage.ErrRefused) {
		return fmt.Errorf("%w: %w", mqtt.ErrRefused, err)
	}
	return err
}

// sessions reads the sessions that the last run of the broker left.
func (s mqttStore) sessions(ctx context.Context) ([]mqtt.StoredSession, error) {
	if err := s.store.DisconnectAllSessions(ctx, time.Now()); err != nil {
		return nil, err
	}
	rows, err := s.store.ListSessions(ctx)
	if err != nil {
		return nil, err
	}
	sessions := make([]mqtt.StoredSession, len(rows))
	for i, row := range rows {
		stored := mqtt.StoredSession{SessionState: mqtt.SessionState{
			ClientID: row.ClientID, Username: row.Username, CreatedAt: row.CreatedAt, DisconnectedAt: row.DisconnectedAt,
		}}
		for _, sub := range row.Subscriptions {
			stored.Subscriptions = append(stored.Subscriptions, mqtt.Subscription(sub))
		}
		for _, m := range row.Messages {
			stored.Messages = append(stored.Messages, mqtt.SessionMessage{
				ClientID: m.Key.ClientID, Seq: m.Key.Seq, State: mqtt.SessionMessageState(m.State), PacketID: m.PacketID,
				Message: fromStorage(m.Message),
			})
		}
		sessions[i] = stored
	}
	return sessions, nil
}

func (s mqttStore) SaveClient(ctx context.Context, c mqtt.ClientState) error {
	return s.store.SaveClient(ctx, storage.ClientInfo{
		ClientID: c.ClientID, Username: c.Username, Connected: c.Connected, ConnectTime: c.ConnectedAt, LastSeen: c.LastSeen,
	})
}
