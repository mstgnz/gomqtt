package httpserver

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
)

func router(handler http.HandlerFunc) http.Handler {
	r := chi.NewRouter()
	r.Use(Middlewares()...)
	r.HandleFunc("/", handler)
	return r
}

func TestPanicIsLoggedAndAnswered(t *testing.T) {
	var logs bytes.Buffer
	before := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
	defer slog.SetDefault(before)

	w := httptest.NewRecorder()
	router(func(http.ResponseWriter, *http.Request) { panic("boom") }).ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/", nil))
	if w.Code != http.StatusInternalServerError {
		t.Errorf("status = %d, want 500", w.Code)
	}
	if !strings.Contains(logs.String(), "http handler panic") || !strings.Contains(logs.String(), "boom") {
		t.Errorf("the panic is not in the log: %s", logs.String())
	}
}

func TestLimitsAndHeaders(t *testing.T) {
	var bodyError error
	handler := router(func(_ http.ResponseWriter, r *http.Request) { _, bodyError = io.Copy(io.Discard, r.Body) })
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/", strings.NewReader(strings.Repeat("x", maxBodyBytes+1))))
	if bodyError == nil {
		t.Error("a body over the limit was read")
	}
	for _, name := range []string{"Content-Security-Policy", "X-Frame-Options", "X-Content-Type-Options", "Referrer-Policy"} {
		if w.Header().Get(name) == "" {
			t.Errorf("header %s is missing", name)
		}
	}
	server := New("test", ":0", handler).http
	if server.ReadHeaderTimeout == 0 || server.ReadTimeout == 0 || server.WriteTimeout == 0 || server.IdleTimeout == 0 || server.MaxHeaderBytes == 0 {
		t.Error("a server limit is missing")
	}
}

func TestStartAndStop(t *testing.T) {
	s := New("test", "127.0.0.1:0", router(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusTeapot) }))
	if err := s.Stop(t.Context()); err != nil {
		t.Errorf("Stop before Start: %v", err)
	}
	if err := s.Start(); err != nil {
		t.Fatal(err)
	}
	addr := s.Addr().String()
	client := &http.Client{Timeout: 5 * time.Second}
	response, err := client.Get("http://" + addr)
	if err != nil {
		t.Fatal(err)
	}
	_ = response.Body.Close()
	if response.StatusCode != http.StatusTeapot {
		t.Errorf("status = %d", response.StatusCode)
	}
	if New("second", addr, nil).Start() == nil {
		t.Error("no error for a busy port")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if err := s.Stop(ctx); err != nil {
		t.Error(err)
	}
	if _, err := net.Dial("tcp", addr); err == nil {
		t.Error("the port is still open")
	}
}

// Without a limit, silent connections use up the file descriptors that the MQTT ports need.
func TestConnectionLimit(t *testing.T) {
	s := New("test", "127.0.0.1:0", router(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusTeapot) }))
	s.maxConnections = 1
	if err := s.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Stop(t.Context()) }()
	silent, err := net.Dial("tcp", s.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = silent.Close() }()
	time.Sleep(50 * time.Millisecond) // the server must accept the silent connection first

	client := &http.Client{Timeout: 300 * time.Millisecond}
	if response, err := client.Get("http://" + s.Addr().String()); err == nil {
		_ = response.Body.Close()
		t.Error("a second connection was served")
	}
	_ = silent.Close()
	client.Timeout = 5 * time.Second
	response, err := client.Get("http://" + s.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	_ = response.Body.Close()
}

func TestRemoteIPIgnoresHeaders(t *testing.T) {
	r := httptest.NewRequest(http.MethodGet, "/", nil)
	r.RemoteAddr = "192.0.2.1:1234"
	r.Header.Set("X-Forwarded-For", "10.0.0.1")
	if ip := RemoteIP(r); ip != "192.0.2.1" {
		t.Errorf("IP = %s", ip)
	}
}
