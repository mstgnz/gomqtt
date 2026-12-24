package auth

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
)

// identityProvider accepts tokens of the form "token-<user>".
func identityProvider(t *testing.T, tokenField string) *OAuth2Provider {
	t.Helper()
	mux := http.NewServeMux()
	mux.HandleFunc("GET /userinfo", func(w http.ResponseWriter, r *http.Request) {
		name, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer token-")
		switch {
		case !ok:
			w.WriteHeader(http.StatusUnauthorized)
		case name == "outage":
			w.WriteHeader(http.StatusBadGateway)
		case name == "redirect":
			http.Redirect(w, r, "/elsewhere", http.StatusFound)
		case name == "nofield":
			_, _ = w.Write([]byte(`{"sub":"1"}`))
		default:
			_ = json.NewEncoder(w).Encode(map[string]string{"login": name})
		}
	})
	mux.HandleFunc("/elsewhere", func(http.ResponseWriter, *http.Request) { t.Error("the token followed a redirect") })
	mux.HandleFunc("POST /token", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.RawQuery != "" {
			t.Errorf("secrets in the URL: %q", r.URL.RawQuery)
		}
		if r.PostFormValue("code") != "good&code" || r.PostFormValue("client_secret") != "client-secret" {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		_, _ = w.Write([]byte(`{"access_token":"token-ann"}`))
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	p, err := NewOAuth2Provider(OAuth2Config{
		ClientID: "id", ClientSecret: "client-secret", Scopes: []string{"openid", "email"},
		AuthURL: srv.URL + "/auth", TokenURL: srv.URL + "/token", RedirectURL: "https://app.test/cb?x=1",
		UserInfoURL: srv.URL + "/userinfo", TokenField: tokenField, UsernameField: "login",
	})
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func TestOAuth2Login(t *testing.T) {
	ctx := t.Context()
	a := newAuth(t, newFakeStore())
	a.SetOAuth2Provider(identityProvider(t, ""))
	addUser(t, a, "root", true)

	user, err := a.Authenticate(ctx, "ann", "token-ann")
	if err != nil || user.Username != "ann" || user.IsAdmin {
		t.Fatalf("first login: %+v, %v", user, err)
	}
	if _, err := a.Authenticate(ctx, "ann", "token-ann"); err != nil {
		t.Fatalf("second login: %v", err)
	}
	if _, err := a.Authenticate(ctx, "root", testPassword); err != nil {
		t.Fatalf("local login: %v", err)
	}
	for name, login := range map[string][2]string{
		"token of another user":       {"ann", "token-mallory"},
		"other user's token as admin": {"root", "token-mallory"},
		"provider name of an admin":   {"root", "token-root"},
		"no username":                 {"", "token-ann"},
		"empty password":              {"ann", ""},
		"unknown token":               {"ann", "nonsense"},
		"header injection":            {"ann", "token-ann\r\nX: y"},
		"redirect":                    {"ann", "token-redirect"},
	} {
		if _, err := a.Authenticate(ctx, login[0], login[1]); !errors.Is(err, ErrInvalidCredentials) {
			t.Errorf("%s: %v", name, err)
		}
	}
	for _, token := range []string{"token-outage", "token-nofield", "token-a b"} {
		if _, err := a.Authenticate(ctx, "ann", token); err == nil || errors.Is(err, ErrInvalidCredentials) {
			t.Errorf("%s: %v, want a provider error", token, err)
		}
	}
	if _, err := a.User("mallory"); err == nil {
		t.Error("a refused login created a user")
	}
}

func TestOAuth2TokenInUsernameField(t *testing.T) {
	a := newAuth(t, nil)
	a.SetOAuth2Provider(identityProvider(t, TokenFieldUsername))
	addUser(t, a, "root", true)
	if user, err := a.Authenticate(t.Context(), "token-ann", ""); err != nil || user.Username != "ann" {
		t.Fatalf("login: %+v, %v", user, err)
	}
	if _, err := a.Authenticate(t.Context(), "token-root", ""); !errors.Is(err, ErrInvalidCredentials) {
		t.Fatalf("provider user took over the local admin: %v", err)
	}
	if user, err := a.Authenticate(t.Context(), "root", testPassword); err != nil || user.Username != "root" {
		t.Errorf("local login: %+v, %v", user, err)
	}
	if _, err := a.Authenticate(t.Context(), "root", "wrong"); !errors.Is(err, ErrInvalidCredentials) {
		t.Errorf("local login with a wrong password: %v", err)
	}
}

func TestParallelFirstOAuth2Logins(t *testing.T) {
	a := newAuth(t, newFakeStore())
	a.SetOAuth2Provider(identityProvider(t, ""))
	var wg sync.WaitGroup
	for range 10 {
		wg.Go(func() {
			if _, err := a.Authenticate(t.Context(), "ann", "token-ann"); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
}

func TestOAuth2CodeFlow(t *testing.T) {
	p := identityProvider(t, "")
	u, err := url.Parse(p.AuthorizationURL("a&b=c"))
	if err != nil {
		t.Fatal(err)
	}
	if q := u.Query(); q.Get("state") != "a&b=c" || q.Get("redirect_uri") != p.RedirectURL || q.Get("scope") != "openid email" {
		t.Errorf("query = %v", q)
	}
	if token, err := p.ExchangeCode(t.Context(), "good&code"); err != nil || token != "token-ann" {
		t.Errorf("token = %q, %v", token, err)
	}
	if _, err := p.ExchangeCode(t.Context(), "bad"); err == nil {
		t.Error("bad code accepted")
	}
}

func TestOAuth2ConfigIsChecked(t *testing.T) {
	for _, c := range []OAuth2Config{{}, {UserInfoURL: "/x"}, {UserInfoURL: "https://idp.test", TokenField: "topic"}} {
		if _, err := NewOAuth2Provider(c); err == nil {
			t.Errorf("accepted %+v", c)
		}
	}
}
