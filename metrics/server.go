package metrics

import (
	"fmt"
	"html"
	"net/http"
	"strings"

	"github.com/go-chi/chi/v5"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/mstgnz/gomqtt/v2/httpserver"
)

// NewServer creates the Prometheus endpoint. It has no login, so its address must not be public.
func (m *Metrics) NewServer(addr, path string) *httpserver.Server {
	return httpserver.New("metrics", addr, m.handler("/"+strings.TrimPrefix(path, "/")))
}

func (m *Metrics) handler(path string) http.Handler {
	if path == "/" {
		path = "/metrics"
	}
	r := chi.NewRouter()
	r.Use(httpserver.Middlewares()...)
	r.Method(http.MethodGet, path, promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{}))
	r.Get("/health", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	})
	r.Get("/", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = fmt.Fprintf(w, `<!doctype html><title>GoMQTT metrics</title><a href="%s">Metrics</a>`, html.EscapeString(path))
	})
	return r
}
