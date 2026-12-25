package metrics

import (
	"context"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/mstgnz/gomqtt/v2/mqtt"
)

type fixedStats mqtt.Stats

func (s fixedStats) Stats() mqtt.Stats { return mqtt.Stats(s) }

func TestBrokerMetrics(t *testing.T) {
	m := New()
	m.Watch(fixedStats{
		Clients: 1, Subscriptions: 2, Retained: 3, Connections: 4, LoginsOK: 5, LoginsRefused: 6,
		Received: [3]uint64{10, 20, 30}, Sent: [3]uint64{1, 2, 3}, Subscribes: 7, Unsubscribes: 8,
	})
	m.ObserveMessage(50, 2*time.Second)
	w := httptest.NewRecorder()
	m.handler("/metrics").ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	lines := strings.Split(w.Body.String(), "\n")
	for _, want := range []string{
		"gomqtt_connected_clients 1", "gomqtt_active_subscriptions 2", "gomqtt_retained_messages 3",
		"gomqtt_connections_total 4", "gomqtt_auth_success_total 5", "gomqtt_auth_failure_total 6",
		"gomqtt_subscribe_operations_total 7", "gomqtt_unsubscribe_operations_total 8",
		"gomqtt_messages_received_total 60", "gomqtt_messages_sent_total 6",
		`gomqtt_qos_messages_received_total{qos="2"} 30`, `gomqtt_qos_messages_sent_total{qos="0"} 1`,
		"gomqtt_message_size_bytes_sum 50", "gomqtt_message_processing_seconds_sum 2",
	} {
		if !slices.Contains(lines, want) {
			t.Errorf("missing: %s", want)
		}
	}
}

func TestHandler(t *testing.T) {
	m := New()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { defer close(done); m.CollectSystem(ctx, time.Millisecond) }()
	time.Sleep(10 * time.Millisecond)
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("the collector does not stop")
	}

	for configured, path := range map[string]string{"": "/metrics", "/": "/metrics", "prom": "/prom", "/custom": "/custom"} {
		h := m.handler("/" + strings.TrimPrefix(configured, "/"))
		get := func(path string) *httptest.ResponseRecorder {
			w := httptest.NewRecorder()
			h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, path, nil))
			return w
		}
		body := get(path).Body.String()
		if !strings.Contains(body, "gomqtt_system_memory_bytes") || strings.Contains(body, "gomqtt_system_memory_bytes 0\n") {
			t.Errorf("path %q: the memory gauge is missing", configured)
		}
		if !strings.Contains(get("/").Body.String(), path) || get("/health").Code != http.StatusOK || get("/none").Code != http.StatusNotFound {
			t.Errorf("path %q: the other pages are wrong", configured)
		}
	}
}
