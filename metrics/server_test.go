package metrics

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestHandler(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { defer close(done); CollectSystemMetrics(ctx, time.Millisecond) }()
	time.Sleep(10 * time.Millisecond)
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("the collector does not stop")
	}

	for configured, path := range map[string]string{"": "/metrics", "/": "/metrics", "prom": "/prom", "/custom": "/custom"} {
		h := handler("/" + strings.TrimPrefix(configured, "/"))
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
