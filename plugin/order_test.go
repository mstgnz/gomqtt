package plugin

import (
	"errors"
	"slices"
	"strconv"
	"testing"
	"time"
)

func TestTriggerEventRunsPluginsInRegistrationOrder(t *testing.T) {
	registry := NewPluginRegistry()
	var got, want []string
	for i := range 20 {
		name := "p" + strconv.Itoa(i)
		want = append(want, name)
		p := NewPlugin(name, "", "", "")
		p.OnEvent(EventClientConnect, func(*Context) error {
			got = append(got, name)
			return nil
		})
		if err := registry.Register(p); err != nil {
			t.Fatal(err)
		}
	}
	if err := registry.Unregister("p7"); err != nil {
		t.Fatal(err)
	}
	want = slices.Delete(want, 7, 8)

	registry.TriggerEvent(&Context{Event: EventClientConnect})
	if !slices.Equal(got, want) {
		t.Fatalf("order = %v, want %v", got, want)
	}
}

// A webhook must not send a message that an earlier plugin refused.
func TestRefusalStopsTheLaterPlugins(t *testing.T) {
	for event, want := range map[string]int{
		EventClientConnect: 0, EventMessagePublish: 0, EventSubscribe: 0,
		EventClientDisconnect: 1, EventUnsubscribe: 1, // these cannot be refused, so everybody hears them
	} {
		registry := NewPluginRegistry()
		calls := 0
		first, second := NewPlugin("first", "", "", ""), NewPlugin("second", "", "", "")
		first.OnEvent(event, func(*Context) error { return errors.New("no") })
		second.OnEvent(event, func(*Context) error { calls++; return nil })
		if err := errors.Join(registry.Register(first), registry.Register(second)); err != nil {
			t.Fatal(err)
		}
		if errs := registry.TriggerEvent(&Context{Event: event}); len(errs) != 1 || calls != want {
			t.Errorf("%s: errors %v, second plugin called %d times, want %d", event, errs, calls, want)
		}
	}
}

func TestHandlerMayChangeTheRegistry(t *testing.T) {
	registry := NewPluginRegistry()
	p := NewPlugin("self-removing", "", "", "")
	p.OnEvent(EventClientConnect, func(*Context) error { return registry.Unregister("self-removing") })
	if err := registry.Register(p); err != nil {
		t.Fatal(err)
	}
	done := make(chan []error, 1)
	go func() { done <- registry.TriggerEvent(&Context{Event: EventClientConnect}) }()
	select {
	case errs := <-done:
		if len(errs) != 0 {
			t.Fatalf("errors = %v", errs)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("TriggerEvent deadlocked when a handler changed the registry")
	}
}
