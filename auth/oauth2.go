package auth

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// TokenField values: the MQTT CONNECT field that carries the access token.
const (
	TokenFieldPassword = "password"
	TokenFieldUsername = "username"
)

const (
	oauth2Timeout      = 5 * time.Second
	maxOAuth2BodyBytes = 1 << 20
)

// errProviderRefused means that the provider answered and did not accept the token.
var errProviderRefused = errors.New("oauth2 provider refused the token")

// OAuth2Config configures the provider.
type OAuth2Config struct {
	ClientID      string
	ClientSecret  string
	AuthURL       string
	TokenURL      string
	RedirectURL   string
	Scopes        []string
	UserInfoURL   string
	TokenField    string // default "password"
	UsernameField string // default "preferred_username"
}

// OAuth2Provider checks access tokens at the user info endpoint of an identity provider.
type OAuth2Provider struct {
	OAuth2Config
	client *http.Client
}

// NewOAuth2Provider validates the configuration.
func NewOAuth2Provider(config OAuth2Config) (*OAuth2Provider, error) {
	if config.TokenField == "" {
		config.TokenField = TokenFieldPassword
	}
	if config.UsernameField == "" {
		config.UsernameField = "preferred_username"
	}
	if config.TokenField != TokenFieldPassword && config.TokenField != TokenFieldUsername {
		return nil, fmt.Errorf("oauth2 token_field %q is not password or username", config.TokenField)
	}
	if u, err := url.Parse(config.UserInfoURL); err != nil || u.Host == "" || (u.Scheme != "https" && u.Scheme != "http") {
		return nil, errors.New("oauth2 user_info_url must be an absolute URL")
	}
	return &OAuth2Provider{
		OAuth2Config: config,
		client: &http.Client{
			Timeout: oauth2Timeout,
			// A redirect would send the token to a host the configuration does not name.
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
			Transport: &http.Transport{
				DialContext:           (&net.Dialer{Timeout: 3 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
				TLSHandshakeTimeout:   3 * time.Second,
				ResponseHeaderTimeout: oauth2Timeout,
				IdleConnTimeout:       60 * time.Second,
				MaxIdleConns:          10,
				MaxIdleConnsPerHost:   5,
			},
		},
	}, nil
}

// Username asks the provider who owns the access token.
func (p *OAuth2Provider) Username(ctx context.Context, token string) (string, error) {
	if token == "" || strings.ContainsAny(token, "\r\n") {
		return "", errProviderRefused
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, p.UserInfoURL, nil)
	if err != nil {
		return "", fmt.Errorf("oauth2 user info request: %w", err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	var info map[string]any
	if err := p.do(req, &info); err != nil {
		return "", err
	}
	username, _ := info[p.UsernameField].(string)
	if validateName(username) != nil {
		return "", fmt.Errorf("oauth2 user info has no usable %q field", p.UsernameField)
	}
	return username, nil
}

// AuthorizationURL returns where the user logs in. state must be random and checked on return.
func (p *OAuth2Provider) AuthorizationURL(state string) string {
	query := url.Values{
		"response_type": {"code"},
		"client_id":     {p.ClientID},
		"redirect_uri":  {p.RedirectURL},
		"scope":         {strings.Join(p.Scopes, " ")},
		"state":         {state},
	}
	separator := "?"
	if strings.Contains(p.AuthURL, "?") {
		separator = "&"
	}
	return p.AuthURL + separator + query.Encode()
}

// ExchangeCode trades an authorization code for an access token.
func (p *OAuth2Provider) ExchangeCode(ctx context.Context, code string) (string, error) {
	form := url.Values{
		"grant_type":    {"authorization_code"},
		"code":          {code},
		"redirect_uri":  {p.RedirectURL},
		"client_id":     {p.ClientID},
		"client_secret": {p.ClientSecret},
	}
	// The secret goes into the body: a URL ends up in access logs.
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, p.TokenURL, strings.NewReader(form.Encode()))
	if err != nil {
		return "", fmt.Errorf("oauth2 token request: %w", err)
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Accept", "application/json")
	var answer struct {
		AccessToken string `json:"access_token"`
	}
	if err := p.do(req, &answer); err != nil {
		return "", err
	}
	if answer.AccessToken == "" {
		return "", errors.New("oauth2 token response has no access_token")
	}
	return answer.AccessToken, nil
}

func (p *OAuth2Provider) do(req *http.Request, into any) error {
	resp, err := p.client.Do(req)
	if err != nil {
		return fmt.Errorf("oauth2 provider: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	switch {
	case resp.StatusCode >= 500:
		return fmt.Errorf("oauth2 provider answered %d", resp.StatusCode)
	case resp.StatusCode != http.StatusOK:
		return errProviderRefused
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, maxOAuth2BodyBytes)).Decode(into); err != nil {
		return fmt.Errorf("oauth2 provider answer: %w", err)
	}
	return nil
}

// authenticateOAuth2 logs in with an access token. claimed is the MQTT username, or empty when
// the token came in that field. The first login creates the user without a password.
func (a *Auth) authenticateOAuth2(ctx context.Context, claimed, token string) (User, error) {
	username, err := a.oauth2.Username(ctx, token)
	if errors.Is(err, errProviderRefused) {
		return User{}, ErrInvalidCredentials
	}
	if err != nil {
		return User{}, err
	}
	if claimed != "" && claimed != username {
		return User{}, ErrInvalidCredentials
	}
	user, err := a.freshUser(ctx, username)
	if errors.Is(err, ErrUserNotFound) {
		user, err = a.addUser(ctx, User{Username: username})
		if errors.Is(err, ErrUserExists) { // a parallel first login was faster
			user, err = a.freshUser(ctx, username)
		}
	}
	if err != nil {
		return User{}, err
	}
	// A local account keeps its password login. Otherwise anyone who can pick the name "admin"
	// at the provider would own the local admin.
	if user.PasswordHash != "" {
		return User{}, ErrInvalidCredentials
	}
	return a.recordLogin(ctx, user)
}
