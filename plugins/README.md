# Plugins

Two plugins are part of the broker. Both are off by default.

| Plugin | What it does | Settings |
| --- | --- | --- |
| `webhook` | sends published messages to HTTP addresses | [configuration](../configuration.md#pluginswebhook) |
| `dos_protection` | limits and bans addresses and clients | [its own page](dos_protection/README.md) |

`dos_protection` runs first, so the webhook does not send a message that it refused.

## Write your own

A plugin is Go code that is compiled into the broker. The broker does not load `.so` files.

```go
package audit

import (
	"log/slog"

	"github.com/mstgnz/gomqtt/v2/plugin"
)

type Plugin struct{ *plugin.BasePlugin }

func New() *Plugin {
	p := &Plugin{plugin.NewBasePlugin("audit", "Logs new clients", "1.0.0", "Your Name")}
	p.RegisterEventHandler(plugin.EventClientConnect, p.connected)
	return p
}

func (p *Plugin) connected(ctx *plugin.Context) error {
	slog.Info("connected", "client", ctx.ClientID, "user", ctx.Username, "ip", ctx.IP())
	return nil
}
```

The types are in [package plugin](../plugin/README.md). Add yours to the list in `Start` in [registry.go](registry.go), and its settings to `Config` there. The
broker calls `Initialize` with the settings at start and `Shutdown` at the end.

| Event | When | An error |
| --- | --- | --- |
| `EventClientConnect` | after a successful login | refuses the client with return code 5, or `0x87` with MQTT 5 |
| `EventMessagePublish` | before a message is delivered, also for wills and the REST API | drops the message. An MQTT 3.1.1 client still gets its acknowledgement, an MQTT 5 client gets `0x87` |
| `EventSubscribe` | for each topic filter | answers `0x80` for that filter, or `0x87` with MQTT 5 |
| `EventUnsubscribe`, `EventClientDisconnect` | afterwards | is ignored |

- A refusal ends the event: later plugins do not see it. A refused connect also triggers
  `EventClientDisconnect` for all plugins.
- Handlers run in the goroutine of the client, many at the same time. Protect shared data, and do
  slow work in a goroutine of your own.
- `Context.ConnectionID()` tells two connections of one client apart. It is empty for a message from
  the REST API.
