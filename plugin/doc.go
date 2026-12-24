// Package plugin lets code react to events of the broker.
//
// A plugin registers handlers for the Event constants. A handler that returns an error for
// EventClientConnect, EventMessagePublish or EventSubscribe refuses that action. Handlers run in
// the goroutine of the client and must not block.
//
//	registry := plugin.NewPluginRegistry()
//	p := plugin.NewPlugin("audit", "Logs new clients", "1.0.0", "Example")
//	p.OnEvent(plugin.EventClientConnect, func(ctx *plugin.Context) error {
//		slog.Info("connected", "client", ctx.ClientID, "ip", ctx.IP())
//		return nil
//	})
//	err := registry.Register(p)
package plugin
