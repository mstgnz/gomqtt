package webhook

import "github.com/mstgnz/gomqtt/plugin"

// SetupWebhookPlugin starts the plugin with config and adds it to the registry.
func SetupWebhookPlugin(registry *plugin.PluginRegistry, config *WebhookConfig) (*WebhookPlugin, error) {
	p := NewWebhookPlugin()
	if err := p.Initialize(config); err != nil {
		return nil, err
	}
	if err := registry.Register(p.Plugin()); err != nil {
		_ = p.Shutdown()
		return nil, err
	}
	return p, nil
}
