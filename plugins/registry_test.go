package plugins

import (
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/mstgnz/gomqtt/v2/plugin"
	"github.com/mstgnz/gomqtt/v2/plugins/dos_protection"
	"github.com/mstgnz/gomqtt/v2/plugins/webhook"
)

func TestWebhookDoesNotSendRefusedMessages(t *testing.T) {
	var sent atomic.Int32
	receiver := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { sent.Add(1) }))
	defer receiver.Close()
	running, err := Start(Config{
		Webhook:       webhook.WebhookConfig{Enabled: true, Endpoints: []webhook.EndpointConfig{{URL: receiver.URL, TopicFilter: "#", Enabled: true}}},
		DoSProtection: dos_protection.DoSConfig{Enabled: true, PublishRate: 1},
	})
	if err != nil {
		t.Fatal(err)
	}
	refused := 0
	for range 3 {
		refused += len(running.Registry.TriggerEvent(&plugin.Context{Event: plugin.EventMessagePublish, ClientID: "c", Topic: "a"}))
	}
	if !running.Any() || refused != 2 {
		t.Errorf("running %t, refused %d, want 2", running.Any(), refused)
	}
	if err := running.Stop(); err != nil { // waits for the deliveries
		t.Error(err)
	}
	if n := sent.Load(); n != 1 {
		t.Errorf("%d webhooks, want 1", n)
	}
}

func TestStart(t *testing.T) {
	running, err := Start(Config{})
	if err != nil || running.Any() {
		t.Errorf("a plugin runs without a setting: %v", err)
	}
	_, err = Start(Config{
		DoSProtection: dos_protection.DefaultConfig(),
		Webhook:       webhook.WebhookConfig{Enabled: true, Endpoints: []webhook.EndpointConfig{{URL: "ftp://x", Enabled: true}}},
	})
	if err == nil {
		t.Error("an invalid webhook was accepted")
	}
}
