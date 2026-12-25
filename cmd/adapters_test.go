package main

import (
	"reflect"
	"testing"
	"time"

	"github.com/mstgnz/gomqtt/v2/mqtt"
	"github.com/mstgnz/gomqtt/v2/storage"
)

// wantAllSet fails for a field that somebody adds to a type without a value here.
func wantAllSet(t *testing.T, value any, except ...string) {
	t.Helper()
	v := reflect.ValueOf(value)
	for i := range v.NumField() {
		field := v.Type().Field(i)
		skip := !field.IsExported()
		for _, name := range except {
			skip = skip || name == field.Name
		}
		if !skip && v.Field(i).IsZero() {
			t.Errorf("%T.%s has no value in this test", value, field.Name)
		}
	}
}

// What the broker hands to the database comes back complete.
func TestAdaptersLoseNothing(t *testing.T) {
	at := time.Now().UTC()
	message := mqtt.Message{
		Topic: "t", Payload: []byte("x"), QoS: 2, Retain: true, ClientID: "publisher", Timestamp: at,
		ExpiresAt: at.Add(time.Hour), Properties: []byte{1, 1}, ValidUntil: at.Add(time.Minute),
	}
	wantAllSet(t, message)
	wantAllSet(t, toStorage(message), "ID") // the database gives it
	if got := fromStorage(toStorage(message)); !reflect.DeepEqual(got, message) {
		t.Errorf("message = %+v, want %+v", got, message)
	}

	state := mqtt.SessionState{
		ClientID: "c", Username: "ann", CreatedAt: at, DisconnectedAt: at.Add(time.Second), Expiry: new(uint32(60)),
		Will: &mqtt.Will{Message: message, MessageExpiry: new(uint32(30)), DueAt: at.Add(time.Hour)},
	}
	wantAllSet(t, state)
	wantAllSet(t, *state.Will, "Delay") // DueAt has it already
	wantAllSet(t, sessionToStorage(state), "Subscriptions", "Messages")
	if got := sessionFromStorage(sessionToStorage(state)); !reflect.DeepEqual(got, state) {
		t.Errorf("session = %+v, want %+v", got, state)
	}
	state.Expiry, state.Will = nil, nil
	if got := sessionFromStorage(sessionToStorage(state)); !reflect.DeepEqual(got, state) {
		t.Errorf("session without expiry and will = %+v", got)
	}

	sub := mqtt.Subscription{Filter: "t", QoS: 1, NoLocal: true, RetainAsPublished: true, ID: 5}
	wantAllSet(t, sub)
	if got := mqtt.Subscription(storage.Subscription(sub)); got != sub {
		t.Errorf("subscription = %+v, want %+v", got, sub)
	}
}
