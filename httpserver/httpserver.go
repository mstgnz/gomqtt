// Package httpserver holds what the REST API, the admin panel and the metrics endpoint share:
// timeouts, limits, panic logs and shutdown.
package httpserver

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"runtime/debug"
	"time"

	"github.com/go-chi/chi/v5/middleware"
	"golang.org/x/net/netutil"
)

const (
	readTimeout       = 15 * time.Second
	readHeaderTimeout = 5 * time.Second
	writeTimeout      = 30 * time.Second
	idleTimeout       = 60 * time.Second
	maxHeaderBytes    = 16 << 10
	maxBodyBytes      = 1 << 20
	handlerTimeout    = 25 * time.Second // ends before writeTimeout, so the client gets an answer
	maxConnections    = 200              // more wait, so they cannot use up the file descriptors
)

// Server is an HTTP server with safe limits.
type Server struct {
	name   string
	http   *http.Server
	addr   net.Addr
	served chan struct{}

	maxConnections int
}

// New creates a server. The name is for the log.
func New(name, addr string, handler http.Handler) *Server {
	return &Server{
		name:   name,
		served: make(chan struct{}),
		http: &http.Server{
			Addr:              addr,
			Handler:           handler,
			ReadTimeout:       readTimeout,
			ReadHeaderTimeout: readHeaderTimeout,
			WriteTimeout:      writeTimeout,
			IdleTimeout:       idleTimeout,
			MaxHeaderBytes:    maxHeaderBytes,
		},
		maxConnections: maxConnections,
	}
}

// Start opens the port and returns. An error means that the port cannot be used.
func (s *Server) Start() error {
	listener, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", s.http.Addr)
	if err != nil {
		return fmt.Errorf("%s: listen: %w", s.name, err)
	}
	s.addr = listener.Addr()
	go func() {
		defer close(s.served)
		if err := s.http.Serve(netutil.LimitListener(listener, s.maxConnections)); !errors.Is(err, http.ErrServerClosed) {
			slog.Error("http server stopped", "server", s.name, "error", err)
		}
	}()
	slog.Info("http server started", "server", s.name, "addr", s.addr.String())
	return nil
}

// Addr returns the address in use. Call it after Start.
func (s *Server) Addr() net.Addr { return s.addr }

// Stop waits for running requests until ctx ends.
func (s *Server) Stop(ctx context.Context) error {
	if s.addr == nil {
		return nil
	}
	if err := s.http.Shutdown(ctx); err != nil {
		return fmt.Errorf("%s: stop: %w", s.name, errors.Join(err, s.http.Close()))
	}
	<-s.served
	return nil
}

// Middlewares returns the common chain. The order matters: LogPanics is inside Recoverer,
// because Recoverer does not pass a panic on.
func Middlewares() []func(http.Handler) http.Handler {
	return []func(http.Handler) http.Handler{
		middleware.RequestID,
		securityHeaders,
		logRequests,
		middleware.Recoverer,
		logPanics,
		middleware.RequestSize(maxBodyBytes),
		middleware.Timeout(handlerTimeout),
	}
}

func securityHeaders(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h := w.Header()
		h.Set("Content-Security-Policy", "default-src 'self'; object-src 'none'; base-uri 'none'; form-action 'self'; frame-ancestors 'none'")
		h.Set("X-Frame-Options", "DENY")
		h.Set("X-Content-Type-Options", "nosniff")
		h.Set("Referrer-Policy", "same-origin")
		h.Set("Cache-Control", "no-store")
		next.ServeHTTP(w, r)
	})
}

func logRequests(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		wrapped := middleware.NewWrapResponseWriter(w, r.ProtoMajor)
		defer func() {
			slog.Info("http request", "method", r.Method, "path", r.URL.Path, "status", wrapped.Status(),
				"duration", time.Since(start), "ip", RemoteIP(r), "request_id", middleware.GetReqID(r.Context()))
		}()
		next.ServeHTTP(wrapped, r)
	})
}

func logPanics(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if v := recover(); v != nil {
				if v != http.ErrAbortHandler { //nolint:errorlint // net/http compares it the same way
					slog.Error("http handler panic", "path", r.URL.Path, "panic", v,
						"request_id", middleware.GetReqID(r.Context()), "stack", string(debug.Stack()))
				}
				panic(v)
			}
		}()
		next.ServeHTTP(w, r)
	})
}

// RemoteIP returns the address in RemoteAddr. Headers such as X-Forwarded-For are not used,
// because every client can set them. Behind a trusted proxy, proxy.List.Handler has set
// RemoteAddr to the visitor.
func RemoteIP(r *http.Request) string {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}
	return host
}
