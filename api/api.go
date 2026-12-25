// Package api provides the REST API of the broker.
package api

import (
	"context"
	_ "embed" // the documentation page is part of the binary
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"

	"github.com/mstgnz/gomqtt/v2/auth"
	"github.com/mstgnz/gomqtt/v2/httpserver"
	"github.com/mstgnz/gomqtt/v2/mqtt"
	"github.com/mstgnz/gomqtt/v2/rate"
	"github.com/mstgnz/gomqtt/v2/storage"
)

const (
	loginsPerSecond = 0.1 // per IP address
	loginBurst      = 5
	auditTimeout    = 5 * time.Second
	healthTimeout   = 2 * time.Second
)

// The documentation page loads one script from a CDN. Its hash is in scalar.html.
const docsPolicy = "default-src 'self'; script-src https://cdn.jsdelivr.net; style-src 'self' 'unsafe-inline'; " +
	"img-src 'self' data:; font-src https: data:; object-src 'none'; base-uri 'none'; frame-ancestors 'none'"

//go:embed scalar.html
var docsPage []byte

//go:embed scalar.yaml
var docsSpec []byte

// Broker is what the API needs from the MQTT server.
type Broker interface {
	PublishMessage(publisherID, topic string, payload []byte, qos byte, retain bool) error
	ListClients() []mqtt.ConnectedClient
	DisconnectClient(clientID string) bool
}

// Store is what the API reads from the database.
type Store interface {
	GetMessages(ctx context.Context, query storage.MessageQuery) (storage.MessagesPage, error)
	GetClientInfo(ctx context.Context, clientID string) (storage.ClientInfo, error)
}

// AuditStore keeps the audit log.
type AuditStore interface {
	LogAction(ctx context.Context, entry storage.AuditLog) error
	GetAuditLogs(ctx context.Context, query storage.AuditLogQuery) (storage.AuditLogPage, error)
}

// Config holds the parts that the API works with.
type Config struct {
	Auth          *auth.Auth
	Broker        Broker
	Store         Store
	Audit         AuditStore
	Ping          func(ctx context.Context) error // health of the database
	TokenLifetime time.Duration
}

// access says who may use a route.
type access string

const (
	public    access = "public"
	anyUser   access = "user"          // the handler checks the topic
	selfOrAdm access = "self or admin" // {username} is the caller
	adminOnly access = "admin"
)

type route struct {
	method  string
	pattern string
	access  access
	handler http.HandlerFunc
}

type server struct {
	Config
	logins *rate.Keyed
}

// New returns the handler of the API.
func New(config Config) http.Handler {
	s := &server{Config: config, logins: rate.NewKeyed(loginsPerSecond, loginBurst)}
	r := chi.NewRouter()
	r.Use(httpserver.Middlewares()...)
	r.NotFound(func(w http.ResponseWriter, r *http.Request) { fail(w, r, http.StatusNotFound, "not found") })
	r.MethodNotAllowed(func(w http.ResponseWriter, r *http.Request) {
		fail(w, r, http.StatusMethodNotAllowed, "method not allowed")
	})
	for _, route := range s.routes() {
		r.Method(route.method, route.pattern, s.authorize(route.access, route.handler))
	}
	return r
}

// routes is the only place where a route and its access are set.
func (s *server) routes() []route {
	return []route{
		{"GET", "/", public, handleDocs},
		{"GET", "/scalar.yaml", public, handleSpec},
		{"GET", "/health", public, s.handleHealth},
		{"POST", "/api/login", public, s.handleLogin},

		{"POST", "/api/publish", anyUser, s.handlePublish},
		{"GET", "/api/clients", adminOnly, s.handleListClients},
		{"GET", "/api/clients/{clientID}", adminOnly, s.handleGetClient},
		{"DELETE", "/api/clients/{clientID}", adminOnly, s.handleDisconnectClient},
		{"GET", "/api/messages", adminOnly, s.handleMessages},
		{"GET", "/api/history", adminOnly, s.handleMessages},
		{"GET", "/api/history/topics/*", adminOnly, s.handleMessages},
		{"GET", "/api/history/clients/{clientID}", adminOnly, s.handleMessages},

		{"GET", "/api/users", adminOnly, s.handleListUsers},
		{"POST", "/api/users", adminOnly, s.handleCreateUser},
		{"GET", "/api/users/{username}", selfOrAdm, s.handleGetUser},
		{"DELETE", "/api/users/{username}", adminOnly, s.handleDeleteUser},

		{"GET", "/api/permissions", adminOnly, s.handleListPermissions},
		{"POST", "/api/permissions", adminOnly, s.handleSetPermission},
		{"GET", "/api/permissions/{username}", selfOrAdm, s.handleGetPermissions},
		{"DELETE", "/api/permissions/{username}/*", adminOnly, s.handleDeletePermission},

		{"GET", "/api/roles", adminOnly, s.handleListRoles},
		{"POST", "/api/roles", adminOnly, s.handleCreateRole},
		{"GET", "/api/roles/{role}", adminOnly, s.handleGetRole},
		{"PUT", "/api/roles/{role}", adminOnly, s.handleUpdateRole},
		{"DELETE", "/api/roles/{role}", adminOnly, s.handleDeleteRole},
		{"GET", "/api/roles/users/{username}", selfOrAdm, s.handleGetUserRoles},
		{"POST", "/api/roles/{role}/users/{username}", adminOnly, s.handleAssignRole},
		{"DELETE", "/api/roles/{role}/users/{username}", adminOnly, s.handleUnassignRole},

		{"GET", "/api/audit", adminOnly, s.handleAudit},
		{"GET", "/api/audit/users/{username}", adminOnly, s.handleAudit},
		{"GET", "/api/audit/actions/{actionType}", adminOnly, s.handleAudit},
		{"GET", "/api/audit/entities/{entityType}/{entityID}", adminOnly, s.handleAudit},
	}
}

type userKey struct{}

// caller returns the user that the token belongs to.
func caller(r *http.Request) auth.User {
	user, _ := r.Context().Value(userKey{}).(auth.User)
	return user
}

// authorize checks the token against the current user on every request, so a deleted user or a
// removed admin loses access at once.
func (s *server) authorize(need access, next http.HandlerFunc) http.HandlerFunc {
	if need == public {
		return next
	}
	return func(w http.ResponseWriter, r *http.Request) {
		scheme, token, _ := strings.Cut(r.Header.Get("Authorization"), " ")
		if !strings.EqualFold(scheme, "Bearer") {
			w.Header().Set("WWW-Authenticate", "Bearer")
			fail(w, r, http.StatusUnauthorized, "a bearer token is required")
			return
		}
		user, err := s.Auth.AuthenticateToken(token)
		if err != nil {
			w.Header().Set("WWW-Authenticate", "Bearer")
			fail(w, r, http.StatusUnauthorized, "invalid token")
			return
		}
		allowed := user.IsAdmin || need == anyUser
		if need == selfOrAdm && param(r, "username") == user.Username {
			allowed = true
		}
		if !allowed {
			slog.Warn("api access denied", "user", user.Username, "method", r.Method, "path", r.URL.Path, "ip", httpserver.RemoteIP(r))
			fail(w, r, http.StatusForbidden, "this needs admin rights")
			return
		}
		next(w, r.WithContext(context.WithValue(r.Context(), userKey{}, user)))
	}
}

// param returns a path parameter. chi matches the raw path when it has escapes such as %2F, and
// then the value is still escaped.
func param(r *http.Request, name string) string {
	value := chi.URLParam(r, name)
	if r.URL.RawPath != "" {
		if unescaped, err := url.PathUnescape(value); err == nil {
			return unescaped
		}
	}
	return value
}

func reply(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(body); err != nil {
		slog.Debug("api response not sent", "error", err)
	}
}

type errorBody struct {
	Error     string `json:"error"`
	RequestID string `json:"request_id"`
}

func fail(w http.ResponseWriter, r *http.Request, status int, message string) {
	reply(w, status, errorBody{message, middleware.GetReqID(r.Context())})
}

// failWith maps an error to a status. Only errors that are made for users reach the client.
func failWith(w http.ResponseWriter, r *http.Request, err error) {
	status := http.StatusInternalServerError
	switch {
	case errors.Is(err, auth.ErrInvalidInput):
		status = http.StatusBadRequest
	case errors.Is(err, auth.ErrInvalidCredentials):
		status = http.StatusUnauthorized
	case errors.Is(err, auth.ErrPermissionDenied):
		status = http.StatusForbidden
	case errors.Is(err, auth.ErrUserNotFound), errors.Is(err, auth.ErrRoleNotFound), errors.Is(err, auth.ErrPermissionNotFound), errors.Is(err, storage.ErrNotFound):
		status = http.StatusNotFound
	case errors.Is(err, auth.ErrUserExists), errors.Is(err, auth.ErrRoleExists), errors.Is(err, auth.ErrLastAdmin):
		status = http.StatusConflict
	default:
		slog.Error("api request failed", "method", r.Method, "path", r.URL.Path, "error", err, "request_id", middleware.GetReqID(r.Context()))
		fail(w, r, status, "internal error")
		return
	}
	fail(w, r, status, err.Error())
}

func decode(w http.ResponseWriter, r *http.Request, into any) bool {
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(into); err != nil {
		if tooLarge := (*http.MaxBytesError)(nil); errors.As(err, &tooLarge) {
			fail(w, r, http.StatusRequestEntityTooLarge, "request body is too large")
		} else {
			fail(w, r, http.StatusBadRequest, "invalid request body: "+err.Error())
		}
		return false
	}
	return true
}

// audit records an action. The action itself has happened, so an error here is only logged.
func (s *server) audit(r *http.Request, action, entityType, entityID string, details map[string]any) {
	s.auditAs(r, caller(r).Username, action, entityType, entityID, details)
}

func (s *server) auditAs(r *http.Request, username, action, entityType, entityID string, details map[string]any) {
	if s.Audit == nil {
		return
	}
	if details == nil {
		details = map[string]any{}
	}
	encoded, err := json.Marshal(details)
	if err == nil {
		// The client may be gone already. The entry must be written anyway.
		ctx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), auditTimeout)
		defer cancel()
		err = s.Audit.LogAction(ctx, storage.AuditLog{
			ActionType: action, Username: username, EntityType: entityType, EntityID: entityID,
			Details: encoded, IPAddress: httpserver.RemoteIP(r), Timestamp: time.Now().UTC(),
		})
	}
	if err != nil {
		slog.Error("audit entry is missing", "action", action, "user", username, "entity", entityID, "error", err)
	}
}

func handleDocs(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Security-Policy", docsPolicy)
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	_, _ = w.Write(docsPage)
}

func handleSpec(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/yaml")
	_, _ = w.Write(docsSpec)
}

func (s *server) handleHealth(w http.ResponseWriter, r *http.Request) {
	status, code := "ok", http.StatusOK
	if s.Ping != nil {
		ctx, cancel := context.WithTimeout(r.Context(), healthTimeout)
		defer cancel()
		if err := s.Ping(ctx); err != nil {
			slog.Error("health check: database", "error", err)
			status, code = "database is not available", http.StatusServiceUnavailable
		}
	}
	reply(w, code, map[string]string{"status": status})
}

func (s *server) handleLogin(w http.ResponseWriter, r *http.Request) {
	if !s.logins.Allow(httpserver.RemoteIP(r)) {
		w.Header().Set("Retry-After", strconv.Itoa(int(1/loginsPerSecond)))
		fail(w, r, http.StatusTooManyRequests, "too many login attempts")
		return
	}
	var input struct {
		Username string `json:"username"`
		Password string `json:"password"`
	}
	if !decode(w, r, &input) {
		return
	}
	user, err := s.Auth.Authenticate(r.Context(), input.Username, input.Password)
	if err != nil {
		if errors.Is(err, auth.ErrInvalidCredentials) {
			known, _ := s.Auth.User(input.Username) // an unknown name may be a token or a password
			slog.Warn("api login failed", "user", known.Username, "ip", httpserver.RemoteIP(r))
			err = auth.ErrInvalidCredentials
		}
		failWith(w, r, err)
		return
	}
	token, err := s.Auth.IssueToken(user.Username, s.TokenLifetime)
	if err != nil {
		failWith(w, r, err)
		return
	}
	s.auditAs(r, user.Username, "login", "user", user.Username, nil)
	reply(w, http.StatusOK, map[string]any{"token": token, "expires_in": int(s.TokenLifetime.Seconds())})
}
