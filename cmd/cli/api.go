package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"
)

const (
	defaultURL     = "http://localhost:8080"
	requestTimeout = 30 * time.Second
	maxErrorBody   = 64 << 10
)

// apiClient calls the REST API of the broker.
type apiClient struct {
	base  string
	token string
	http  *http.Client
}

// newAPIClient takes the address from the flag, then from GOMQTT_URL. The token comes from
// GOMQTT_TOKEN only, because other users of the host can see arguments.
func newAPIClient(address string, warnings io.Writer) (*apiClient, error) {
	if address == "" {
		address = os.Getenv("GOMQTT_URL")
	}
	if address == "" {
		address = defaultURL
	}
	u, err := url.Parse(address)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return nil, errors.New("the API address must look like https://broker.example.com:8080")
	}
	if u.Scheme == "http" && !isLocal(u.Hostname()) {
		_, _ = fmt.Fprintln(warnings, "warning: http sends passwords and tokens unencrypted, use https for another host")
	}
	return &apiClient{
		base: strings.TrimRight(u.String(), "/"), token: os.Getenv("GOMQTT_TOKEN"),
		http: &http.Client{
			Timeout: requestTimeout,
			// A redirect could take the password or the token to another host.
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
	}, nil
}

func isLocal(host string) bool {
	ip := net.ParseIP(host)
	return host == "localhost" || (ip != nil && ip.IsLoopback())
}

// call sends body as JSON and reads the answer into result. Both may be nil.
func (c *apiClient) call(ctx context.Context, method, path string, body, result any) error {
	var content io.Reader
	if body != nil {
		encoded, err := json.Marshal(body)
		if err != nil {
			return err
		}
		content = bytes.NewReader(encoded)
	}
	request, err := http.NewRequestWithContext(ctx, method, c.base+path, content)
	if err != nil {
		return err
	}
	request.Header.Set("Content-Type", "application/json")
	if c.token != "" {
		request.Header.Set("Authorization", "Bearer "+c.token)
	}
	response, err := c.http.Do(request)
	if err != nil {
		return err
	}
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode/100 != 2 {
		return answerError(response, c.token == "")
	}
	if result == nil {
		return nil
	}
	if err := json.NewDecoder(response.Body).Decode(result); err != nil {
		return fmt.Errorf("the answer is not from the GoMQTT API: %w", err)
	}
	return nil
}

func answerError(response *http.Response, noToken bool) error {
	var answer struct {
		Error string `json:"error"`
	}
	if json.NewDecoder(io.LimitReader(response.Body, maxErrorBody)).Decode(&answer) != nil || answer.Error == "" {
		return fmt.Errorf("the API answered %d", response.StatusCode)
	}
	if response.StatusCode == http.StatusUnauthorized && noToken {
		return fmt.Errorf("%s: run export GOMQTT_TOKEN=$(gomqtt-cli login NAME)", printable(answer.Error))
	}
	return errors.New(printable(answer.Error))
}
