package plugin

import (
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
