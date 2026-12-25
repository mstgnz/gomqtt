package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"

	"github.com/mstgnz/gomqtt/v2/auth"
	"github.com/mstgnz/gomqtt/v2/mqtt"
	"github.com/mstgnz/gomqtt/v2/storage"
)

type fakeBroker struct {
	messages []mqtt.Message
	err      error
}

func (f *fakeBroker) PublishMessage(publisherID, topic string, payload []byte, qos byte, retain bool) error {
	if f.err != nil {
		return f.err
	}
	f.messages = append(f.messages, mqtt.Message{ClientID: publisherID, Topic: topic, Payload: payload, QoS: qos, Retain: retain})
	return nil
}

func (f *fakeBroker) ListClients() []mqtt.ConnectedClient {
	return []mqtt.ConnectedClient{{ID: "c1"}}
}

func (f *fakeBroker) DisconnectClient(id string) bool { return id == "dev/1" }

type fakeStore struct {
	messageQuery storage.MessageQuery
	auditQuery   storage.AuditLogQuery
	audit        []storage.AuditLog
	err          error
}

func (f *fakeStore) GetMessages(_ context.Context, q storage.MessageQuery) (storage.MessagesPage, error) {
	f.messageQuery = q
	return storage.MessagesPage{TotalCount: 7}, f.err
}

func (f *fakeStore) GetClientInfo(_ context.Context, id string) (storage.ClientInfo, error) {
	if id != "dev/1" {
		return storage.ClientInfo{}, storage.ErrNotFound
	}
	return storage.ClientInfo{ClientID: id}, nil
}

func (f *fakeStore) LogAction(_ context.Context, entry storage.AuditLog) error {
	f.audit = append(f.audit, entry)
	return f.err
}

func (f *fakeStore) GetAuditLogs(_ context.Context, q storage.AuditLogQuery) (storage.AuditLogPage, error) {
	f.auditQuery = q
	return storage.AuditLogPage{Logs: f.audit}, f.err
}

const testPassword = "correct horse"

type testAPI struct {
	t       *testing.T
	handler http.Handler
	auth    *auth.Auth
	broker  *fakeBroker
	store   *fakeStore
	tokens  map[string]string
}

// newAPI has an admin "root" and a user "ann" who may write to "ann/#". Its tests run in
// parallel, because bcrypt is slow under the race detector.
func newAPI(t *testing.T) *testAPI {
	t.Helper()
	t.Parallel()
	return buildAPI(t)
}

func buildAPI(t *testing.T) *testAPI {
	t.Helper()
	a, err := auth.New(strings.Repeat("s", 32), nil)
	if err != nil {
		t.Fatal(err)
	}
	a.SetRBAC(true, "")
	api := &testAPI{t: t, auth: a, broker: &fakeBroker{}, store: &fakeStore{}, tokens: map[string]string{}}
	for _, name := range []string{"root", "ann"} {
		if _, err := a.CreateUser(t.Context(), auth.NewUser{Username: name, Password: testPassword, IsAdmin: name == "root"}); err != nil {
			t.Fatal(err)
		}
		if api.tokens[name], err = a.IssueToken(name, time.Hour); err != nil {
			t.Fatal(err)
		}
	}
	if err := a.SetPermission(t.Context(), "ann", auth.Permission{TopicPattern: "ann/#", AccessLevel: auth.Write}); err != nil {
		t.Fatal(err)
	}
	api.handler = New(Config{Auth: a, Broker: api.broker, Store: api.store, Audit: api.store, TokenLifetime: time.Hour})
	return api
}

func (a *testAPI) do(user, method, path, body string) *httptest.ResponseRecorder {
	a.t.Helper()
	r := httptest.NewRequest(method, path, strings.NewReader(body))
	if user != "" {
		r.Header.Set("Authorization", "Bearer "+a.tokens[user])
	}
	w := httptest.NewRecorder()
	a.handler.ServeHTTP(w, r)
	return w
}

func (a *testAPI) want(status int, user, method, path, body string) *httptest.ResponseRecorder {
	a.t.Helper()
	w := a.do(user, method, path, body)
	if w.Code != status {
		a.t.Errorf("%s: %s %s = %d, want %d: %s", user, method, path, w.Code, status, w.Body)
	}
	return w
}

// expectedAccess is written by hand. A new route fails the test until someone decides here who
// may use it.
var expectedAccess = map[string]access{
	"GET /":                 public,
	"GET /scalar.yaml":      public,
	"GET /health":           public,
	"POST /api/login":       public,
	"POST /api/publish":     anyUser, // the handler checks the topic
	"GET /api/clients":      adminOnly,
	"GET /api/messages":     adminOnly,
	"GET /api/history":      adminOnly,
	"GET /api/users":        adminOnly,
	"POST /api/users":       adminOnly,
	"GET /api/permissions":  adminOnly,
	"POST /api/permissions": adminOnly,
	"GET /api/roles":        adminOnly,
	"POST /api/roles":       adminOnly,
	"GET /api/audit":        adminOnly,

	"GET /api/clients/{clientID}":                     adminOnly,
	"DELETE /api/clients/{clientID}":                  adminOnly,
	"GET /api/history/topics/*":                       adminOnly,
	"GET /api/history/clients/{clientID}":             adminOnly,
	"GET /api/users/{username}":                       selfOrAdm,
	"DELETE /api/users/{username}":                    adminOnly,
	"GET /api/permissions/{username}":                 selfOrAdm,
	"DELETE /api/permissions/{username}/*":            adminOnly,
	"GET /api/roles/{role}":                           adminOnly,
	"PUT /api/roles/{role}":                           adminOnly,
	"DELETE /api/roles/{role}":                        adminOnly,
	"GET /api/roles/users/{username}":                 selfOrAdm,
	"POST /api/roles/{role}/users/{username}":         adminOnly,
	"DELETE /api/roles/{role}/users/{username}":       adminOnly,
	"GET /api/audit/users/{username}":                 adminOnly,
	"GET /api/audit/actions/{actionType}":             adminOnly,
	"GET /api/audit/entities/{entityType}/{entityID}": adminOnly,
}

func TestEveryRouteChecksAccess(t *testing.T) {
	a := newAPI(t)
	seen := 0
	err := chi.Walk(a.handler.(chi.Routes), func(method, pattern string, _ http.Handler, _ ...func(http.Handler) http.Handler) error {
		seen++
		need, ok := expectedAccess[method+" "+pattern]
		if !ok {
			t.Errorf("%s %s has no entry in expectedAccess", method, pattern)
			return nil
		}
		if need == public {
			return nil
		}
		path := func(username string) string {
			return strings.NewReplacer("{username}", username, "{clientID}", "x", "{role}", "x", "{actionType}", "x",
				"{entityType}", "x", "{entityID}", "x", "*", "x").Replace(pattern)
		}
		a.want(http.StatusUnauthorized, "", method, path("ann"), "")
		if need != anyUser {
			a.want(http.StatusForbidden, "ann", method, path("root"), "{}")
		}
		if need == selfOrAdm {
			a.want(http.StatusOK, "ann", method, path("ann"), "")
			a.want(http.StatusOK, "root", method, path("ann"), "")
		}
		if need == adminOnly {
			a.want(http.StatusForbidden, "ann", method, path("ann"), "{}")
			if code := a.do("root", method, path("nobody"), "{}").Code; code == http.StatusUnauthorized || code == http.StatusForbidden {
				t.Errorf("admin gets %d for %s %s", code, method, pattern)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if seen != len(expectedAccess) {
		t.Errorf("walked %d routes, expectedAccess has %d", seen, len(expectedAccess))
	}
}

func TestTokenEndsWithTheUser(t *testing.T) {
	a := newAPI(t)
	if _, err := a.auth.CreateUser(t.Context(), auth.NewUser{Username: "boss", Password: testPassword, IsAdmin: true}); err != nil {
		t.Fatal(err)
	}
	a.tokens["boss"], _ = a.auth.IssueToken("boss", time.Hour)
	a.want(http.StatusOK, "boss", "GET", "/api/users", "")
	a.want(http.StatusNoContent, "root", "DELETE", "/api/users/boss", "")
	a.want(http.StatusUnauthorized, "boss", "POST", "/api/users", `{"username":"evil","password":"long enough","is_admin":true}`)

	r := httptest.NewRequest("GET", "/api/users", nil)
	r.Header.Set("Authorization", a.tokens["root"]) // without the scheme
	w := httptest.NewRecorder()
	a.handler.ServeHTTP(w, r)
	if w.Code != http.StatusUnauthorized {
		t.Errorf("token without Bearer: %d", w.Code)
	}
}

func TestLogin(t *testing.T) {
	a := newAPI(t)
	w := a.want(http.StatusOK, "", "POST", "/api/login", `{"username":"root","password":"`+testPassword+`"}`)
	var body struct {
		Token     string `json:"token"`
		ExpiresIn int    `json:"expires_in"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	a.tokens["new"] = body.Token
	a.want(http.StatusOK, "new", "GET", "/api/users", "")
	if body.ExpiresIn != 3600 || len(a.store.audit) != 1 || a.store.audit[0].Username != "root" || a.store.audit[0].IPAddress != "192.0.2.1" {
		t.Errorf("expires_in %d, audit %+v", body.ExpiresIn, a.store.audit)
	}

	wrong := a.want(http.StatusUnauthorized, "", "POST", "/api/login", `{"username":"root","password":"wrong"}`).Body.String()
	unknown := a.want(http.StatusUnauthorized, "", "POST", "/api/login", `{"username":"nobody","password":"wrong"}`).Body.String()
	if strings.Split(wrong, `"request_id"`)[0] != strings.Split(unknown, `"request_id"`)[0] {
		t.Error("the answer tells whether a user exists")
	}
	a.want(http.StatusUnauthorized, "", "POST", "/api/login", `{}`)
}

// With auth.oauth2.token_field "username" the name is an access token. The test is not parallel,
// because it replaces the default logger.
func TestFailedLoginDoesNotLogUnknownNames(t *testing.T) {
	var logs bytes.Buffer
	before := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
	defer slog.SetDefault(before)
	a := buildAPI(t)
	for _, name := range []string{"token-of-somebody", "ann"} {
		a.want(http.StatusUnauthorized, "", "POST", "/api/login", `{"username":"`+name+`","password":"wrong"}`)
	}
	if text := logs.String(); strings.Contains(text, "token-of-somebody") || !strings.Contains(text, "user=ann") {
		t.Errorf("log = %s", text)
	}
}

// The bodies are invalid, so no slow password check gives the limiter time to refill.
func TestLoginLimit(t *testing.T) {
	a := newAPI(t)
	for range loginBurst {
		a.want(http.StatusBadRequest, "", "POST", "/api/login", `{`)
	}
	a.want(http.StatusTooManyRequests, "", "POST", "/api/login", `{`)
}

func TestPublish(t *testing.T) {
	a := newAPI(t)
	for body, want := range map[string]string{
		`{"topic":"ann/x","payload":"text"}`:             "text",
		`{"topic":"ann/x","payload":{"a":1},"qos":1}`:    `{"a":1}`,
		`{"topic":"ann/x","payload":42,"retained":true}`: "42",
		`{"topic":"ann/x"}`:                              "",
	} {
		a.broker.messages = nil
		a.want(http.StatusOK, "ann", "POST", "/api/publish", body)
		if len(a.broker.messages) != 1 || string(a.broker.messages[0].Payload) != want || a.broker.messages[0].ClientID != "ann" {
			t.Errorf("%s sent %+v", body, a.broker.messages)
		}
	}
	if last := a.store.audit[len(a.store.audit)-1]; last.Username != "ann" || last.ActionType != "publish" || last.EntityID != "ann/x" {
		t.Errorf("audit entry = %+v", last)
	}
	a.broker.messages = nil
	a.want(http.StatusForbidden, "ann", "POST", "/api/publish", `{"topic":"other","payload":"x"}`)
	a.want(http.StatusBadRequest, "root", "POST", "/api/publish", `{"topic":"a/#","payload":"x"}`)
	a.want(http.StatusBadRequest, "root", "POST", "/api/publish", `{"payload":"x"}`)
	a.want(http.StatusBadRequest, "root", "POST", "/api/publish", `{"topic":"a","qos":3}`)
	a.want(http.StatusRequestEntityTooLarge, "root", "POST", "/api/publish", `{"topic":"a","payload":"`+strings.Repeat("x", 1<<20)+`"}`)
	if len(a.broker.messages) != 0 {
		t.Errorf("a refused message was sent: %d", len(a.broker.messages))
	}
	a.broker.err = errors.New("secret plugin detail")
	if w := a.want(http.StatusForbidden, "root", "POST", "/api/publish", `{"topic":"a"}`); strings.Contains(w.Body.String(), "secret") {
		t.Error("the plugin error is in the answer")
	}
}

func TestUsersAndPermissions(t *testing.T) {
	a := newAPI(t)
	w := a.want(http.StatusCreated, "root", "POST", "/api/users", `{"username":"bob","password":"long enough"}`)
	if strings.Contains(strings.ToLower(w.Body.String()), "hash") || strings.Contains(w.Body.String(), "$2") {
		t.Errorf("the hash is in the answer: %s", w.Body)
	}
	a.want(http.StatusConflict, "root", "POST", "/api/users", `{"username":"bob","password":"long enough"}`)
	a.want(http.StatusBadRequest, "root", "POST", "/api/users", `{"username":"new","password":"short"}`)
	a.want(http.StatusBadRequest, "root", "POST", "/api/users", `{"username":"new","password":"long enough","token_epoch":"x"}`)
	a.want(http.StatusConflict, "root", "DELETE", "/api/users/root", "")
	a.want(http.StatusNotFound, "root", "GET", "/api/users/nobody", "")

	a.want(http.StatusCreated, "root", "POST", "/api/permissions", `{"username":"bob","topic_pattern":"a/+/#","access_level":"read"}`)
	if err := a.auth.AuthorizeSubscribe("bob", "c", "a/b/c"); err != nil {
		t.Errorf("the permission does not reach the broker: %v", err)
	}
	a.want(http.StatusBadRequest, "root", "POST", "/api/permissions", `{"username":"bob","topic_pattern":"a","access_level":3}`)
	a.want(http.StatusBadRequest, "root", "POST", "/api/permissions", `{"username":"bob","topic_pattern":"a","access_level":"admin"}`)
	a.want(http.StatusNotFound, "root", "POST", "/api/permissions", `{"username":"nobody","topic_pattern":"a","access_level":"read"}`)
	if body := a.want(http.StatusOK, "root", "GET", "/api/permissions/bob", "").Body.String(); !strings.Contains(body, `"access_level":"read"`) {
		t.Errorf("permissions = %s", body)
	}
	if body := a.want(http.StatusOK, "root", "GET", "/api/permissions", "").Body.String(); !strings.Contains(body, "ann/#") || !strings.Contains(body, "a/+/#") {
		t.Errorf("all permissions = %s", body)
	}
	a.want(http.StatusNoContent, "root", "DELETE", "/api/permissions/bob/a%2F+%2F%23", "")
	if a.auth.AuthorizeSubscribe("bob", "c", "a/b/c") == nil {
		t.Error("the deleted permission still works")
	}
	a.want(http.StatusNotFound, "root", "DELETE", "/api/permissions/bob/a%2F+%2F%23", "")
	a.want(http.StatusNoContent, "root", "DELETE", "/api/users/bob", "")
}

func TestRoles(t *testing.T) {
	a := newAPI(t)
	a.want(http.StatusCreated, "root", "POST", "/api/roles", `{"name":"op","description":"d","permissions":[{"topic_pattern":"op/#","access_level":"readwrite"}]}`)
	a.want(http.StatusConflict, "root", "POST", "/api/roles", `{"name":"op"}`)
	a.want(http.StatusNoContent, "root", "POST", "/api/roles/op/users/ann", "")
	if err := a.auth.AuthorizePublish("ann", "c", "op/x"); err != nil {
		t.Error(err)
	}
	if body := a.want(http.StatusOK, "ann", "GET", "/api/roles/users/ann", "").Body.String(); !strings.Contains(body, `"op"`) {
		t.Errorf("roles of ann = %s", body)
	}
	a.want(http.StatusOK, "root", "PUT", "/api/roles/op", `{"description":"n","permissions":[]}`)
	if a.auth.AuthorizePublish("ann", "c", "op/x") == nil {
		t.Error("the removed role permission still works")
	}
	a.want(http.StatusNotFound, "root", "PUT", "/api/roles/none", `{}`)
	a.want(http.StatusOK, "root", "GET", "/api/roles", "")
	a.want(http.StatusOK, "root", "GET", "/api/roles/op", "")
	a.want(http.StatusNoContent, "root", "DELETE", "/api/roles/op/users/ann", "")
	a.want(http.StatusNoContent, "root", "DELETE", "/api/roles/op", "")
	a.want(http.StatusNotFound, "root", "GET", "/api/roles/op", "")

	var actions []string
	for _, entry := range a.store.audit {
		if entry.Username != "root" {
			t.Errorf("audit entry without its user: %+v", entry)
		}
		actions = append(actions, entry.ActionType)
	}
	if want := []string{"create_role", "assign_role", "update_role", "remove_role", "delete_role"}; !slices.Equal(actions, want) {
		t.Errorf("audit = %v, want %v", actions, want)
	}
}

func TestDisconnectClient(t *testing.T) {
	a := newAPI(t)
	a.want(http.StatusNotFound, "root", "DELETE", "/api/clients/x", "")
	if len(a.store.audit) != 0 {
		t.Errorf("audit = %+v", a.store.audit)
	}
	a.want(http.StatusNoContent, "root", "DELETE", "/api/clients/dev%2F1", "")
	if len(a.store.audit) != 1 || a.store.audit[0].ActionType != "disconnect_client" || a.store.audit[0].EntityID != "dev/1" {
		t.Errorf("audit = %+v", a.store.audit)
	}
}

func TestQueries(t *testing.T) {
	a := newAPI(t)
	a.want(http.StatusOK, "root", "GET", "/api/messages?topic=a/%23&client_id=c&limit=5&offset=10&from=2026-01-02T03:04:05Z", "")
	want := storage.MessageQuery{Topic: "a/#", ClientID: "c", Limit: 5, Offset: 10, FromTimestamp: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)}
	if a.store.messageQuery != want {
		t.Errorf("query = %+v", a.store.messageQuery)
	}
	a.want(http.StatusOK, "root", "GET", "/api/history/topics/a%2Fb", "")
	if a.store.messageQuery.Topic != "a/b" {
		t.Errorf("topic = %q", a.store.messageQuery.Topic)
	}
	a.want(http.StatusOK, "root", "GET", "/api/audit/entities/message/a%2Fb?username=ann", "")
	if q := a.store.auditQuery; q.EntityType != "message" || q.EntityID != "a/b" || q.Username != "ann" {
		t.Errorf("audit query = %+v", q)
	}
	a.want(http.StatusOK, "root", "GET", "/api/clients/dev%2F1", "")
	a.want(http.StatusNotFound, "root", "GET", "/api/clients/x", "")
	a.want(http.StatusOK, "root", "GET", "/api/clients", "")
	for _, bad := range []string{"messages?limit=x", "messages?offset=-1", "history?to=yesterday", "messages?topic=a%23", "audit?from=x"} {
		a.want(http.StatusBadRequest, "root", "GET", "/api/"+bad, "")
	}

	a.store.err = errors.New("password of the database")
	for _, path := range []string{"/api/messages", "/api/audit"} {
		if w := a.want(http.StatusInternalServerError, "root", "GET", path, ""); strings.Contains(w.Body.String(), "password") {
			t.Errorf("%s shows the internal error: %s", path, w.Body)
		}
	}
	a.want(http.StatusNotFound, "root", "GET", "/api/none", "")
	a.want(http.StatusMethodNotAllowed, "root", "PATCH", "/api/users", "")
}

func TestWithoutStorage(t *testing.T) {
	a := newAPI(t)
	a.handler = New(Config{Auth: a.auth, Broker: a.broker, TokenLifetime: time.Hour})
	a.want(http.StatusOK, "", "GET", "/health", "")
	a.want(http.StatusOK, "root", "POST", "/api/publish", `{"topic":"a"}`)
	for _, path := range []string{"/api/messages", "/api/audit", "/api/clients/x"} {
		a.want(http.StatusServiceUnavailable, "root", "GET", path, "")
	}
}

func TestPublicPages(t *testing.T) {
	a := newAPI(t)
	if w := a.want(http.StatusOK, "", "GET", "/", ""); !strings.Contains(w.Body.String(), "/scalar.yaml") {
		t.Error("documentation page is wrong")
	}
	a.want(http.StatusOK, "", "GET", "/scalar.yaml", "")
	a.handler = New(Config{Auth: a.auth, Ping: func(context.Context) error { return errors.New("db host unknown") }})
	if w := a.want(http.StatusServiceUnavailable, "", "GET", "/health", ""); strings.Contains(w.Body.String(), "host") {
		t.Errorf("health shows the internal error: %s", w.Body)
	}
}
