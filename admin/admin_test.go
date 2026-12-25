package admin

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"

	"github.com/mstgnz/gomqtt/v2/auth"
	"github.com/mstgnz/gomqtt/v2/mqtt"
	"github.com/mstgnz/gomqtt/v2/storage"
)

const attack = `<script>alert(1)</script>`

type fakeAccounts map[string]auth.User

func (f fakeAccounts) User(name string) (auth.User, error) {
	user, ok := f[name]
	if !ok {
		return auth.User{}, auth.ErrUserNotFound
	}
	return user, nil
}

func (f fakeAccounts) Authenticate(_ context.Context, name, password string) (auth.User, error) {
	if name == "broken" {
		return auth.User{}, errors.New("secret database detail")
	}
	user, err := f.User(name)
	if err != nil || password != "right" {
		return auth.User{}, auth.ErrInvalidCredentials
	}
	return user, nil
}

type fakeBroker struct{}

func (fakeBroker) SubscriptionCount() int    { return 3 }
func (fakeBroker) RetainedMessageCount() int { return 4 }
func (fakeBroker) ListClients() []mqtt.ConnectedClient {
	return []mqtt.ConnectedClient{{ID: "z" + attack, Username: "ann"}, {ID: "a1"}}
}

type fakeStore struct {
	messages storage.MessageQuery
	audit    storage.AuditLogQuery
	logged   []storage.AuditLog
	err      error
}

func (f *fakeStore) GetMessages(_ context.Context, q storage.MessageQuery) (storage.MessagesPage, error) {
	f.messages = q
	return storage.MessagesPage{TotalCount: 120, HasMore: true, Messages: []storage.Message{
		{Topic: "t/" + attack, ClientID: attack, Payload: []byte(attack), QoS: 1}, {Topic: "b", Payload: []byte{0xff, 0}},
	}}, f.err
}

func (f *fakeStore) GetAuditLogs(_ context.Context, q storage.AuditLogQuery) (storage.AuditLogPage, error) {
	f.audit = q
	return storage.AuditLogPage{TotalCount: 1, Logs: []storage.AuditLog{
		{Username: attack, EntityID: attack, Details: json.RawMessage(`{"x":"` + attack + `"}`)},
	}}, f.err
}

func (f *fakeStore) LogAction(_ context.Context, entry storage.AuditLog) error {
	f.logged = append(f.logged, entry)
	return f.err
}

type panel struct {
	t        *testing.T
	handler  http.Handler
	accounts fakeAccounts
	store    *fakeStore
	cookie   *http.Cookie
}

func newPanel(t *testing.T) *panel {
	t.Helper()
	p := &panel{t: t, store: &fakeStore{}, accounts: fakeAccounts{
		"root": {Username: "root", IsAdmin: true, TokenEpoch: "1"},
		"ann":  {Username: "ann"},
	}}
	var err error
	p.handler, err = New(Config{Broker: fakeBroker{}, Accounts: p.accounts, Store: p.store, Settings: map[string]string{"k": attack}})
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func (p *panel) do(method, path string, form url.Values, header ...string) *httptest.ResponseRecorder {
	r := httptest.NewRequest(method, path, strings.NewReader(form.Encode()))
	r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	for i := 0; i+1 < len(header); i += 2 {
		r.Header.Set(header[i], header[i+1])
	}
	if p.cookie != nil {
		r.AddCookie(p.cookie)
	}
	w := httptest.NewRecorder()
	p.handler.ServeHTTP(w, r)
	return w
}

func (p *panel) login() {
	p.t.Helper()
	w := p.do("POST", "/login", url.Values{"username": {"root"}, "password": {"right"}})
	cookies := w.Result().Cookies()
	if w.Code != http.StatusSeeOther || w.Header().Get("Location") != "/" || len(cookies) != 1 {
		p.t.Fatalf("login = %d, cookies %v", w.Code, cookies)
	}
	p.cookie = cookies[0]
}

func (p *panel) loggedIn() bool { return p.do("GET", "/settings", nil).Code == http.StatusOK }

func TestEveryPageNeedsALogin(t *testing.T) {
	p := newPanel(t)
	public := map[string]bool{"GET /health": true, "GET /login": true, "POST /login": true, "POST /logout": true, "GET /static/*": true}
	guarded := 0
	err := chi.Walk(p.handler.(chi.Routes), func(method, pattern string, _ http.Handler, _ ...func(http.Handler) http.Handler) error {
		if public[method+" "+pattern] {
			return nil
		}
		guarded++
		if w := p.do(method, pattern, nil); w.Code != http.StatusSeeOther || w.Header().Get("Location") != "/login" {
			t.Errorf("%s %s without a login = %d", method, pattern, w.Code)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if guarded < 5 {
		t.Errorf("walked only %d guarded pages", guarded)
	}
	for _, path := range []string{"/health", "/login", "/static/style.css"} {
		if w := p.do("GET", path, nil); w.Code != http.StatusOK {
			t.Errorf("GET %s = %d", path, w.Code)
		}
	}
}

func TestLoginRules(t *testing.T) {
	p := newPanel(t)
	try := func(name, password string) int {
		w := p.do("POST", "/login", url.Values{"username": {name}, "password": {password}})
		if len(w.Result().Cookies()) != 0 {
			t.Errorf("%s got a cookie", name)
		}
		if strings.Contains(w.Body.String(), "secret") {
			t.Errorf("the page shows the internal error: %s", w.Body)
		}
		return w.Code
	}
	for _, c := range []struct {
		name, password string
		want           int
	}{
		{"root", "wrong", http.StatusUnauthorized},
		{"nobody", "right", http.StatusUnauthorized},
		{"ann", "right", http.StatusUnauthorized}, // no admin
		{"", "", http.StatusUnauthorized},
		{"broken", "", http.StatusInternalServerError},
		{"root", "right", http.StatusTooManyRequests}, // the sixth attempt
	} {
		if got := try(c.name, c.password); got != c.want {
			t.Errorf("login %q = %d, want %d", c.name, got, c.want)
		}
	}
	if len(p.store.logged) != 0 {
		t.Errorf("audit = %+v", p.store.logged)
	}
}

// With auth.oauth2.token_field "username" the name is an access token, and people type passwords
// into the wrong field.
func TestFailedLoginDoesNotLogUnknownNames(t *testing.T) {
	var logs bytes.Buffer
	before := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
	defer slog.SetDefault(before)
	p := newPanel(t)
	for _, name := range []string{"token-of-somebody", "ann"} {
		p.do("POST", "/login", url.Values{"username": {name}, "password": {"wrong"}})
	}
	if text := logs.String(); strings.Contains(text, "token-of-somebody") || !strings.Contains(text, "user=ann") {
		t.Errorf("log = %s", text)
	}
}

func TestSession(t *testing.T) {
	p := newPanel(t)
	p.login()
	if c := p.cookie; !c.HttpOnly || !c.Secure || c.SameSite != http.SameSiteLaxMode || c.Path != "/" {
		t.Errorf("cookie = %+v", c)
	}
	if !p.loggedIn() {
		t.Fatal("the session does not work")
	}
	if len(p.store.logged) != 1 || p.store.logged[0].Username != "root" || p.store.logged[0].IPAddress != "192.0.2.1" {
		t.Errorf("audit = %+v", p.store.logged)
	}

	first := p.cookie
	p.login()
	second := p.cookie
	if first.Value == second.Value {
		t.Error("the session ID did not change with the login")
	}
	p.cookie = first
	if p.loggedIn() {
		t.Error("the old session still works")
	}

	p.cookie = second
	if w := p.do("POST", "/logout", nil); w.Result().Cookies()[0].MaxAge >= 0 {
		t.Error("logout keeps the cookie")
	}
	if p.loggedIn() {
		t.Error("the session still works after logout")
	}
}

func TestSessionEndsWithTheRights(t *testing.T) {
	for name, change := range map[string]func(fakeAccounts){
		"deleted":      func(a fakeAccounts) { delete(a, "root") },
		"not admin":    func(a fakeAccounts) { a["root"] = auth.User{Username: "root", TokenEpoch: "1"} },
		"new password": func(a fakeAccounts) { a["root"] = auth.User{Username: "root", IsAdmin: true, TokenEpoch: "2"} },
	} {
		p := newPanel(t)
		p.login()
		change(p.accounts)
		if p.loggedIn() {
			t.Errorf("%s: the session still works", name)
		}
	}
}

func TestSessionTimeouts(t *testing.T) {
	now := time.Now()
	s := newSessions()
	s.now = func() time.Time { return now }
	id := s.create("root", "")
	for range int(absoluteTimeout / idleTimeout) {
		now = now.Add(idleTimeout)
		if _, ok := s.use(id); !ok {
			t.Fatal("an active session ended early")
		}
	}
	now = now.Add(time.Second)
	if _, ok := s.use(id); ok {
		t.Error("the session has no absolute limit")
	}
	idle := s.create("root", "")
	now = now.Add(idleTimeout + time.Second)
	s.create("root", "")
	if _, ok := s.byID[idle]; ok || len(s.byID) != 1 {
		t.Errorf("%d sessions, the idle one must be gone", len(s.byID))
	}
}

func TestFormFromAnotherSiteIsRefused(t *testing.T) {
	p := newPanel(t)
	p.login()
	for _, header := range [][]string{{"Sec-Fetch-Site", "cross-site"}, {"Origin", "https://evil.example"}} {
		for _, path := range []string{"/logout", "/login"} {
			if w := p.do("POST", path, nil, header...); w.Code != http.StatusForbidden {
				t.Errorf("POST %s with %v = %d", path, header, w.Code)
			}
		}
	}
	if !p.loggedIn() {
		t.Error("another site ended the session")
	}
}

func TestPagesEscapeUserData(t *testing.T) {
	p := newPanel(t)
	p.login()
	for _, path := range []string{"/", "/clients", "/clients?q=" + url.QueryEscape("<script>alert"), "/messages", "/messages?client=" + url.QueryEscape(attack), "/audit", "/settings"} {
		w := p.do("GET", path, nil)
		body := w.Body.String()
		if w.Code != http.StatusOK || !strings.HasSuffix(strings.TrimSpace(body), "</html>") {
			t.Errorf("GET %s = %d", path, w.Code)
		}
		if strings.Contains(body, "<script") {
			t.Errorf("%s contains a script", path)
		}
		if !strings.Contains(body, "script") {
			t.Errorf("%s does not show the data", path)
		}
	}
}

func TestFilters(t *testing.T) {
	p := newPanel(t)
	p.login()
	body := p.do("GET", "/messages?topic=a/%23&client=c&offset=50", nil).Body.String()
	if want := (storage.MessageQuery{Topic: "a/#", ClientID: "c", Limit: 50, Offset: 50}); p.store.messages != want {
		t.Errorf("query = %+v", p.store.messages)
	}
	for _, link := range []string{"offset=0", "offset=100"} {
		if !strings.Contains(body, link+"&amp;topic=a%2F%23") {
			t.Errorf("the page has no link with %s and the filter", link)
		}
	}
	p.do("GET", "/audit?action=login&user=root&from=2026-01-02&to=2026-01-03", nil)
	want := storage.AuditLogQuery{
		ActionType: "login", Username: "root", Limit: 50, FromTimestamp: time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC),
		ToTimestamp: time.Date(2026, 1, 3, 23, 59, 59, 999999000, time.UTC),
	}
	if p.store.audit != want {
		t.Errorf("query = %+v", p.store.audit)
	}
	if body := p.do("GET", "/clients?q=ann", nil).Body.String(); !strings.Contains(body, "1 of 1 shown") {
		t.Error("the client search does not work")
	}
	for _, bad := range []string{"/messages?topic=a%23", "/messages?offset=-1", "/audit?from=x", "/audit?to=x", "/audit?offset=x"} {
		if w := p.do("GET", bad, nil); w.Code != http.StatusBadRequest {
			t.Errorf("GET %s = %d", bad, w.Code)
		}
	}
	p.store.err = errors.New("secret detail")
	for _, path := range []string{"/", "/messages", "/audit"} {
		if w := p.do("GET", path, nil); w.Code != http.StatusInternalServerError || strings.Contains(w.Body.String(), "secret") {
			t.Errorf("GET %s with a broken store = %d", path, w.Code)
		}
	}
}

func TestPreview(t *testing.T) {
	for _, c := range []struct{ payload, want string }{
		{"text\n", "text\n"},
		{"", ""},
		{"\x00\x01", "(binary, 2 bytes)"},
		{"\xff\xfe\xfd", "(binary, 3 bytes)"},
		{strings.Repeat("ş", previewLength), strings.Repeat("ş", previewLength/2) + "…"},
		{"x" + strings.Repeat("ş", previewLength), "x" + strings.Repeat("ş", previewLength/2-1) + "…"},
	} {
		if got := preview([]byte(c.payload)); got != c.want {
			t.Errorf("preview(%.20q) = %q", c.payload, got)
		}
	}
}

func TestPagesLoadNothingFromOtherHosts(t *testing.T) {
	views, err := files.ReadDir("template/view")
	if err != nil || len(views) < 8 {
		t.Fatalf("%d views, error %v", len(views), err)
	}
	for _, view := range views {
		file, err := files.Open("template/view/" + view.Name())
		if err != nil {
			t.Fatal(err)
		}
		content, err := io.ReadAll(file)
		if err != nil {
			t.Fatal(err)
		}
		for _, bad := range []string{"http:", "https:", "<script", "style="} {
			if strings.Contains(string(content), bad) {
				t.Errorf("%s contains %q, which the content security policy blocks", view.Name(), bad)
			}
		}
	}
}
