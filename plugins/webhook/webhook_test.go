package webhook

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mstgnz/gomqtt/v2/plugin"
)

func start(t *testing.T, config *WebhookConfig) *WebhookPlugin {
	t.Helper()
	p := NewWebhookPlugin()
	if err := p.Initialize(config); err != nil {
		t.Fatal(err)
	}
	p.retryInterval = time.Millisecond
	t.Cleanup(func() { _ = p.Shutdown() })
	return p
}

func publish(p *WebhookPlugin, topic string, payload []byte) error {
	return p.handlePublish(&plugin.Context{ClientID: "c1", Topic: topic, Payload: payload})
}

func endpoint(url, filter string) EndpointConfig {
	return EndpointConfig{URL: url, TopicFilter: filter, Enabled: true}
}

// The retry must send the whole body again, not an already read one.
func TestRetrySendsTheFullBody(t *testing.T) {
	bodies := make(chan []byte, 1)
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		if calls.Add(1) == 1 {
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		if r.Header.Get("X-Test") != "yes" {
			t.Error("configured header missing")
		}
		bodies <- raw
	}))
	defer srv.Close()

	target := endpoint(srv.URL, "a/#")
	target.Headers = map[string]string{"X-Test": "yes"}
	p := start(t, &WebhookConfig{Endpoints: []EndpointConfig{target}})
	if err := publish(p, "b", []byte("not matched")); err != nil {
		t.Fatal(err)
	}
	if err := publish(p, "a/b", []byte("hello")); err != nil {
		t.Fatal(err)
	}
	select {
	case raw := <-bodies:
		var got WebhookPayload
		if err := json.Unmarshal(raw, &got); err != nil {
			t.Fatalf("body %q: %v", raw, err)
		}
		if got.Topic != "a/b" || got.Payload != "hello" || got.ClientID != "c1" {
			t.Fatalf("payload = %+v", got)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("no webhook arrived")
	}
}

func TestBinaryPayloadIsBase64(t *testing.T) {
	got := newPayload(&plugin.Context{Payload: []byte{0xff, 0x00}})
	if got.Encoding != "base64" || got.Payload != "/wA=" {
		t.Fatalf("payload = %+v", got)
	}
}

func TestFullQueueDoesNotBlockThePublisher(t *testing.T) {
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { <-release }))
	defer srv.Close()
	defer close(release)
	p := start(t, &WebhookConfig{QueueSize: 1, MaxConcurrent: 1, Endpoints: []EndpointConfig{endpoint(srv.URL, "#")}})

	done := make(chan struct{})
	go func() {
		defer close(done)
		for range 50 {
			_ = publish(p, "a", nil)
		}
	}()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("publish blocked on a slow webhook")
	}
}

func TestRedirectIsNotFollowed(t *testing.T) {
	var arrived, leaked atomic.Bool
	other := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { leaked.Store(true) }))
	defer other.Close()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		arrived.Store(true)
		http.Redirect(w, r, other.URL, http.StatusTemporaryRedirect)
	}))
	defer srv.Close()

	p := start(t, &WebhookConfig{Endpoints: []EndpointConfig{endpoint(srv.URL, "#")}})
	_ = publish(p, "a", nil)
	if err := p.Shutdown(); err != nil { // drains the queue
		t.Fatal(err)
	}
	if !arrived.Load() || leaked.Load() {
		t.Fatalf("arrived = %v, leaked to the redirect target = %v", arrived.Load(), leaked.Load())
	}
	if err := publish(p, "a", nil); err != nil {
		t.Fatalf("publish after shutdown: %v", err)
	}
}

func TestInitializeRefusesBadConfig(t *testing.T) {
	bad := []func(*EndpointConfig){
		func(e *EndpointConfig) { e.URL = "ftp://hooks.test" },
		func(e *EndpointConfig) { e.URL = "/relative" },
		func(e *EndpointConfig) { e.Method = "GET" },
		func(e *EndpointConfig) { e.TopicFilter = "a/#/b" },
		func(e *EndpointConfig) { e.QoS = 3 },
	}
	for i, change := range bad {
		target := endpoint("https://hooks.test/x", "#")
		change(&target)
		if err := NewWebhookPlugin().Initialize(&WebhookConfig{Endpoints: []EndpointConfig{target}}); err == nil {
			t.Errorf("case %d accepted: %+v", i, target)
		}
	}
	if err := NewWebhookPlugin().Initialize("wrong"); err == nil {
		t.Error("wrong type accepted")
	}
}
