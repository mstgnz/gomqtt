// Package webhook sends published messages to HTTP endpoints named in the configuration.
package webhook

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"runtime/debug"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/mstgnz/gomqtt/plugin"
	"github.com/mstgnz/gomqtt/topic"
)

const (
	defaultTimeout       = 10 * time.Second
	defaultRetryInterval = 5 * time.Second
	defaultRetryCount    = 3
	defaultMaxConcurrent = 4
	defaultQueueSize     = 1000
	drainTimeout         = 5 * time.Second
	maxResponseRead      = 64 << 10
)

// WebhookConfig is the plugins.webhook section of the configuration. Durations are in seconds.
type WebhookConfig struct {
	Enabled       bool             `json:"enabled"`
	Endpoints     []EndpointConfig `json:"endpoints"`
	Timeout       int              `json:"timeout"`
	RetryCount    int              `json:"retry_count"`
	RetryInterval int              `json:"retry_interval"`
	MaxConcurrent int              `json:"max_concurrent"`
	QueueSize     int              `json:"queue_size"`
}

// EndpointConfig is one webhook target. QoS is the lowest QoS that is sent.
type EndpointConfig struct {
	URL         string            `json:"url"`
	TopicFilter string            `json:"topic_filter"`
	Method      string            `json:"method"`
	QoS         byte              `json:"qos"`
	Headers     map[string]string `json:"headers"`
	Enabled     bool              `json:"enabled"`
}

// WebhookPayload is the JSON body. Encoding is "base64" when the payload is not valid UTF-8.
type WebhookPayload struct {
	ClientID  string `json:"client_id"`
	Topic     string `json:"topic"`
	Payload   string `json:"payload"`
	Encoding  string `json:"encoding,omitempty"`
	QoS       byte   `json:"qos"`
	Retained  bool   `json:"retained"`
	Timestamp int64  `json:"timestamp"`
}

type delivery struct {
	endpoint EndpointConfig
	body     []byte
}

// WebhookPlugin observes published messages. It never rejects one.
type WebhookPlugin struct {
	*plugin.BasePlugin
	client        *http.Client
	endpoints     []EndpointConfig
	retryCount    int
	retryInterval time.Duration

	mu     sync.RWMutex // protects queue against a send after close
	queue  chan delivery
	ctx    context.Context // ends when the drain time is over
	cancel context.CancelFunc
	wg     sync.WaitGroup
}

// NewWebhookPlugin creates the plugin. It sends nothing until Initialize gives it endpoints.
func NewWebhookPlugin() *WebhookPlugin {
	p := &WebhookPlugin{
		BasePlugin: plugin.NewBasePlugin("webhook", "Sends HTTP webhooks when messages are published", "2.0.0", "GoMQTT Team"),
	}
	p.RegisterEventHandler(plugin.EventMessagePublish, p.handlePublish)
	return p
}

// Initialize validates the configuration and starts the workers.
func (p *WebhookPlugin) Initialize(rawConfig any) error {
	config, ok := rawConfig.(*WebhookConfig)
	if !ok || config == nil {
		return fmt.Errorf("webhook: configuration must be *WebhookConfig, got %T", rawConfig)
	}
	var endpoints []EndpointConfig
	for i, endpoint := range config.Endpoints {
		if !endpoint.Enabled {
			continue
		}
		if endpoint.Method == "" {
			endpoint.Method = http.MethodPost
		}
		if err := validateEndpoint(endpoint); err != nil {
			return fmt.Errorf("webhook: endpoint %d: %w", i, err)
		}
		endpoints = append(endpoints, endpoint)
	}

	p.mu.Lock()
	defer p.mu.Unlock()
	if p.queue != nil {
		return errors.New("webhook: already initialized")
	}
	p.endpoints = endpoints
	p.retryCount = positive(config.RetryCount, defaultRetryCount)
	p.retryInterval = seconds(config.RetryInterval, defaultRetryInterval)
	p.client = newClient(seconds(config.Timeout, defaultTimeout))
	p.queue = make(chan delivery, positive(config.QueueSize, defaultQueueSize))
	p.ctx, p.cancel = context.WithCancel(context.Background())
	for range positive(config.MaxConcurrent, defaultMaxConcurrent) {
		p.wg.Add(1)
		go p.work(p.queue)
	}
	slog.Info("webhook plugin ready", "endpoints", len(endpoints))
	return nil
}

func validateEndpoint(e EndpointConfig) error {
	u, err := url.Parse(e.URL)
	if err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") {
		return errors.New("url must be an absolute http or https URL")
	}
	switch e.Method {
	case http.MethodPost, http.MethodPut, http.MethodPatch:
	default:
		return fmt.Errorf("method %q is not POST, PUT or PATCH", e.Method)
	}
	if e.QoS > 2 {
		return fmt.Errorf("qos %d is not 0, 1 or 2", e.QoS)
	}
	return topic.ValidateFilter(e.TopicFilter)
}

func newClient(timeout time.Duration) *http.Client {
	return &http.Client{
		Timeout: timeout,
		// A redirect could carry the message to a host the configuration does not name.
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		Transport: &http.Transport{
			DialContext:           (&net.Dialer{Timeout: 3 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
			TLSHandshakeTimeout:   3 * time.Second,
			ResponseHeaderTimeout: timeout,
			IdleConnTimeout:       60 * time.Second,
			MaxIdleConns:          10,
			MaxIdleConnsPerHost:   5,
		},
	}
}

func (p *WebhookPlugin) handlePublish(event *plugin.Context) error {
	p.mu.RLock()
	defer p.mu.RUnlock()
	if p.queue == nil {
		return nil
	}
	var body []byte
	for _, endpoint := range p.endpoints {
		if event.QoS < endpoint.QoS || !topic.Match(topic.Unshared(endpoint.TopicFilter), event.Topic) {
			continue
		}
		if body == nil {
			var err error
			if body, err = json.Marshal(newPayload(event)); err != nil {
				slog.Error("webhook payload not encoded", "error", err)
				return nil
			}
		}
		select {
		case p.queue <- delivery{endpoint, body}:
		default:
			slog.Warn("webhook queue full, message dropped", "topic", event.Topic, "host", hostOf(endpoint.URL))
		}
	}
	return nil
}

func newPayload(event *plugin.Context) WebhookPayload {
	payload := WebhookPayload{
		ClientID:  event.ClientID,
		Topic:     event.Topic,
		Payload:   string(event.Payload),
		QoS:       event.QoS,
		Retained:  event.Retained,
		Timestamp: event.Timestamp,
	}
	if !utf8.Valid(event.Payload) {
		payload.Payload = base64.StdEncoding.EncodeToString(event.Payload)
		payload.Encoding = "base64"
	}
	return payload
}

func (p *WebhookPlugin) work(queue <-chan delivery) {
	defer p.wg.Done()
	for d := range queue {
		p.deliver(d)
	}
}

func (p *WebhookPlugin) deliver(d delivery) {
	defer func() {
		if r := recover(); r != nil {
			slog.Error("webhook worker panic", "panic", r, "stack", string(debug.Stack()))
		}
	}()
	host := hostOf(d.endpoint.URL)
	for attempt := 0; ; attempt++ {
		status, err := p.send(d)
		if err == nil && status < http.StatusInternalServerError {
			if status >= http.StatusMultipleChoices {
				slog.Warn("webhook refused", "host", host, "status", status)
			}
			return
		}
		if p.ctx.Err() != nil || attempt == p.retryCount {
			slog.Error("webhook not delivered", "host", host, "status", status, "attempts", attempt+1, "error", redact(err))
			return
		}
		select {
		case <-time.After(p.retryInterval):
		case <-p.ctx.Done():
		}
	}
}

func (p *WebhookPlugin) send(d delivery) (int, error) {
	req, err := http.NewRequestWithContext(p.ctx, d.endpoint.Method, d.endpoint.URL, bytes.NewReader(d.body))
	if err != nil {
		return 0, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", "GoMQTT-Webhook/2.0")
	for name, value := range d.endpoint.Headers {
		req.Header.Set(name, value)
	}
	resp, err := p.client.Do(req)
	if err != nil {
		return 0, err
	}
	defer func() { _ = resp.Body.Close() }()
	// Draining a small body lets the connection be reused; its content does not matter.
	_, _ = io.CopyN(io.Discard, resp.Body, maxResponseRead)
	return resp.StatusCode, nil
}

// Shutdown stops accepting messages, waits a short time for the queue, then cancels the rest.
func (p *WebhookPlugin) Shutdown() error {
	p.mu.Lock()
	queue := p.queue
	p.queue = nil
	p.mu.Unlock()
	if queue == nil {
		return nil
	}
	close(queue)

	done := make(chan struct{})
	go func() { p.wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(drainTimeout):
		slog.Warn("webhook queue not drained in time, canceling the rest")
	}
	p.cancel()
	<-done
	p.client.CloseIdleConnections()
	return nil
}

// New creates a plugin instance for the plugin loader.
func New() any { return NewWebhookPlugin() }

// hostOf keeps the path and the query out of the log: they often carry a token.
func hostOf(rawURL string) string {
	u, err := url.Parse(rawURL)
	if err != nil {
		return ""
	}
	return u.Host
}

// redact drops the URL that net/http puts into its errors.
func redact(err error) error {
	var urlErr *url.Error
	if errors.As(err, &urlErr) {
		return urlErr.Err
	}
	return err
}

func positive(value, fallback int) int {
	if value <= 0 {
		return fallback
	}
	return value
}

func seconds(value int, fallback time.Duration) time.Duration {
	if value <= 0 {
		return fallback
	}
	return time.Duration(value) * time.Second
}
