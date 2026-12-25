// Package plugins starts the plugins that are part of the broker.
package plugins

import (
	"errors"

	"github.com/mstgnz/gomqtt/v2/plugin"
	"github.com/mstgnz/gomqtt/v2/plugins/dos_protection"
	"github.com/mstgnz/gomqtt/v2/plugins/webhook"
)

// Config is the plugins section of the configuration.
type Config struct {
	Webhook       webhook.WebhookConfig    `json:"webhook"`
	DoSProtection dos_protection.DoSConfig `json:"dos_protection"`
}

// Running holds the started plugins.
type Running struct {
	Registry *plugin.PluginRegistry
	started  []plugin.PluginInterface
}

// Start starts the plugins that config enables, or none when one of them fails. The protection
// comes first, so the webhook does not send what the protection refuses.
func Start(config Config) (*Running, error) {
	running := &Running{Registry: plugin.NewPluginRegistry()}
	for _, p := range []struct {
		enabled  bool
		instance plugin.PluginInterface
		config   any
	}{
		{config.DoSProtection.Enabled, dos_protection.NewDoSProtectionPlugin(), &config.DoSProtection},
		{config.Webhook.Enabled, webhook.NewWebhookPlugin(), &config.Webhook},
	} {
		if !p.enabled {
			continue
		}
		if err := p.instance.Initialize(p.config); err != nil {
			return nil, errors.Join(err, running.Stop())
		}
		running.started = append(running.started, p.instance)
		if err := running.Registry.Register(p.instance.Plugin()); err != nil {
			return nil, errors.Join(err, running.Stop())
		}
	}
	return running, nil
}

// Any reports whether a plugin runs.
func (r *Running) Any() bool { return len(r.started) > 0 }

// Stop ends the plugins. Call it after the broker, which still sends events.
func (r *Running) Stop() error {
	var errs []error
	for _, p := range r.started {
		errs = append(errs, p.Shutdown())
	}
	r.started = nil
	return errors.Join(errs...)
}
