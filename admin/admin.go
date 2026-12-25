package admin

import (
	"bytes"
	"context"
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"html/template"
	"io/fs"
	"log/slog"
	"net/http"
	"strconv"
	"time"
	"unicode"
	"unicode/utf8"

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
	previewLength   = 200
)

//go:embed template/view/*.html template/static/style.css
var files embed.FS

// Broker is what the panel shows about the running broker.
type Broker interface {
	ListClients() []mqtt.ConnectedClient
	SubscriptionCount() int
	RetainedMessageCount() int
}

// Accounts checks who may use the panel.
type Accounts interface {
	Authenticate(ctx context.Context, username, password string) (auth.User, error)
	User(username string) (auth.User, error)
}

// Store is the database behind the history and audit pages.
type Store interface {
	GetMessages(ctx context.Context, query storage.MessageQuery) (storage.MessagesPage, error)
	GetAuditLogs(ctx context.Context, query storage.AuditLogQuery) (storage.AuditLogPage, error)
	LogAction(ctx context.Context, entry storage.AuditLog) error
}

// Config holds the parts that the panel works with.
type Config struct {
	Broker   Broker
	Accounts Accounts
	Store    Store
	Settings any // shown on the settings page, must not contain secrets
}

type server struct {
	Config
	settings string
	pages    map[string]*template.Template
	sessions *sessions
	logins   *rate.Keyed
	started  time.Time
}

// New returns the handler of the panel.
func New(config Config) (http.Handler, error) {
	settings, err := json.MarshalIndent(config.Settings, "", "  ")
	if err != nil {
		return nil, fmt.Errorf("admin: settings: %w", err)
	}
	static, err := fs.Sub(files, "template/static")
	if err != nil {
		return nil, fmt.Errorf("admin: static files: %w", err)
	}
	s := &server{
		Config:   config,
		settings: string(settings),
		pages:    make(map[string]*template.Template),
		sessions: newSessions(),
		logins:   rate.NewKeyed(loginsPerSecond, loginBurst),
		started:  time.Now(),
	}
	functions := template.FuncMap{"when": formatTime, "preview": preview}
	for _, name := range []string{"login", "dashboard", "clients", "messages", "audit", "settings", "error"} {
		s.pages[name], err = template.New(name).Funcs(functions).ParseFS(files, "template/view/layout.html", "template/view/"+name+".html")
		if err != nil {
			return nil, fmt.Errorf("admin: template: %w", err)
		}
	}
	return s.routes(static), nil
}

func (s *server) routes(static fs.FS) http.Handler {
	r := chi.NewRouter()
	r.Use(httpserver.Middlewares()...)
	r.Use(http.NewCrossOriginProtection().Handler) // CSRF: refuses a form from another site
	r.Get("/health", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	})
	r.Handle("GET /static/*", http.StripPrefix("/static/", http.FileServerFS(static)))
	r.Get("/login", func(w http.ResponseWriter, r *http.Request) { s.render(w, r, http.StatusOK, "login", nil) })
	r.Post("/login", s.handleLogin)
	r.Post("/logout", s.handleLogout)

	r.Group(func(r chi.Router) {
		r.Use(s.requireAdmin)
		r.Get("/", s.handleDashboard)
		r.Get("/clients", s.handleClients)
		r.Get("/messages", s.handleMessages)
		r.Get("/audit", s.handleAudit)
		r.Get("/settings", func(w http.ResponseWriter, r *http.Request) {
			s.render(w, r, http.StatusOK, "settings", s.settings)
		})
	})
	return r
}

type userKey struct{}

// requireAdmin compares the session with the current user on every request, so a deleted user, a
// removed admin or a new password ends the session.
func (s *server) requireAdmin(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id := sessionID(r)
		if current, ok := s.sessions.use(id); ok {
			user, err := s.Accounts.User(current.username)
			if err == nil && user.IsAdmin && user.TokenEpoch == current.epoch {
				next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), userKey{}, user.Username)))
				return
			}
			s.sessions.end(id)
		}
		http.Redirect(w, r, "/login", http.StatusSeeOther)
	})
}

func (s *server) handleLogin(w http.ResponseWriter, r *http.Request) {
	ip := httpserver.RemoteIP(r)
	if !s.logins.Allow(ip) {
		w.Header().Set("Retry-After", strconv.Itoa(int(1/loginsPerSecond)))
		s.render(w, r, http.StatusTooManyRequests, "login", "Too many attempts. Try again in a moment.")
		return
	}
	username := r.PostFormValue("username")
	user, err := s.Accounts.Authenticate(r.Context(), username, r.PostFormValue("password"))
	if err != nil && !errors.Is(err, auth.ErrInvalidCredentials) {
		s.internalError(w, r, err)
		return
	}
	if err != nil || !user.IsAdmin {
		known, _ := s.Accounts.User(username) // an unknown name may be a token or a password
		slog.Warn("admin login failed", "user", known.Username, "ip", ip)
		s.render(w, r, http.StatusUnauthorized, "login", "Wrong username or password, or no admin rights.")
		return
	}
	s.sessions.end(sessionID(r))
	setCookie(w, s.sessions.create(user.Username, user.TokenEpoch))
	s.auditLogin(r, user.Username, ip)
	http.Redirect(w, r, "/", http.StatusSeeOther)
}

func (s *server) auditLogin(r *http.Request, username, ip string) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), auditTimeout)
	defer cancel()
	err := s.Store.LogAction(ctx, storage.AuditLog{
		ActionType: "login", Username: username, EntityType: "user", EntityID: username,
		Details: json.RawMessage(`{"panel":true}`), IPAddress: ip, Timestamp: time.Now().UTC(),
	})
	if err != nil {
		slog.Error("audit entry is missing", "action", "login", "user", username, "error", err)
	}
}

func (s *server) handleLogout(w http.ResponseWriter, r *http.Request) {
	s.sessions.end(sessionID(r))
	setCookie(w, "")
	http.Redirect(w, r, "/login", http.StatusSeeOther)
}

// page is the data of every template.
type page struct {
	Name string
	User string
	Data any
}

func (s *server) render(w http.ResponseWriter, r *http.Request, status int, name string, data any) {
	user, _ := r.Context().Value(userKey{}).(string)
	var body bytes.Buffer // a template error must not leave half a page
	if err := s.pages[name].ExecuteTemplate(&body, "layout", page{name, user, data}); err != nil {
		slog.Error("admin page failed", "page", name, "error", err, "request_id", middleware.GetReqID(r.Context()))
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.WriteHeader(status)
	_, _ = body.WriteTo(w)
}

func (s *server) internalError(w http.ResponseWriter, r *http.Request, err error) {
	id := middleware.GetReqID(r.Context())
	slog.Error("admin request failed", "path", r.URL.Path, "error", err, "request_id", id)
	s.render(w, r, http.StatusInternalServerError, "error", "Internal error. The log has the details under request ID "+id+".")
}

func formatTime(t time.Time) string {
	if t.IsZero() {
		return ""
	}
	return t.UTC().Format("2006-01-02 15:04:05")
}

// preview shows the start of a text payload and only the size of a binary one.
func preview(payload []byte) string {
	short := payload
	if len(short) > previewLength {
		short = short[:previewLength]
		for len(short) > 0 && !utf8.RuneStart(payload[len(short)]) { // do not cut inside a character
			short = short[:len(short)-1]
		}
	}
	text := string(short)
	if !utf8.ValidString(text) {
		return fmt.Sprintf("(binary, %d bytes)", len(payload))
	}
	for _, c := range text {
		if unicode.IsControl(c) && !unicode.IsSpace(c) {
			return fmt.Sprintf("(binary, %d bytes)", len(payload))
		}
	}
	if len(short) < len(payload) {
		text += "…"
	}
	return text
}
