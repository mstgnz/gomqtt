package plugin

import (
	"fmt"
	"slices"
	"sync"
)

// Keys the broker sets in Context.Properties
const (
	PropertyIP           = "ip"            // string, remote address without the port
	PropertyConnectionID = "connection_id" // string, unique per network connection
)

// Event types for the plugin system
const (
	EventClientConnect    = "client.connect"
	EventClientDisconnect = "client.disconnect"
	EventMessagePublish   = "message.publish"
	EventSubscribe        = "client.subscribe"
	EventUnsubscribe      = "client.unsubscribe"
)

// Context is passed to plugins when events are triggered
type Context struct {
	Event      string
	ClientID   string
	Username   string
	Topic      string
	Payload    []byte
	Timestamp  int64
	QoS        byte
	Retained   bool
	Properties map[string]any
}

// IP returns the remote address of the client, or "" when the event has none.
func (c *Context) IP() string { return c.property(PropertyIP) }

// ConnectionID identifies the network connection. Two connections of one client differ.
func (c *Context) ConnectionID() string { return c.property(PropertyConnectionID) }

func (c *Context) property(key string) string {
	value, _ := c.Properties[key].(string)
	return value
}

// Handler is a function that processes events
type Handler func(ctx *Context) error

// Plugin represents a broker plugin
type Plugin struct {
	Name        string
	Description string
	Version     string
	Author      string
	Handlers    map[string][]Handler
}

// PluginRegistry manages the plugins
type PluginRegistry struct {
	plugins map[string]*Plugin
	order   []string     // names in registration order
	mutex   sync.RWMutex // protects plugins and order
}

// NewPluginRegistry creates a new plugin registry
func NewPluginRegistry() *PluginRegistry {
	return &PluginRegistry{
		plugins: make(map[string]*Plugin),
	}
}

// Register registers a plugin
func (r *PluginRegistry) Register(p *Plugin) error {
	r.mutex.Lock()
	defer r.mutex.Unlock()

	if _, exists := r.plugins[p.Name]; exists {
		return fmt.Errorf("plugin %s already registered", p.Name)
	}

	r.plugins[p.Name] = p
	r.order = append(r.order, p.Name)
	return nil
}

// Unregister removes a plugin
func (r *PluginRegistry) Unregister(name string) error {
	r.mutex.Lock()
	defer r.mutex.Unlock()

	if _, exists := r.plugins[name]; !exists {
		return fmt.Errorf("plugin %s not registered", name)
	}

	delete(r.plugins, name)
	r.order = slices.DeleteFunc(r.order, func(n string) bool { return n == name })
	return nil
}

// TriggerEvent runs the handlers of every plugin in registration order. An error refuses a
// connect, publish or subscribe, and the handlers after it do not hear of that event.
func (r *PluginRegistry) TriggerEvent(ctx *Context) []error {
	var errs []error
	for _, p := range r.snapshot() {
		for _, handler := range p.Handlers[ctx.Event] {
			if err := handler(ctx); err != nil {
				errs = append(errs, fmt.Errorf("plugin %s error: %w", p.Name, err))
				if refusable(ctx.Event) {
					return errs
				}
			}
		}
	}
	return errs
}

func refusable(event string) bool {
	return event == EventClientConnect || event == EventMessagePublish || event == EventSubscribe
}

// snapshot lets handlers run without the registry lock, so a handler may change the registry.
func (r *PluginRegistry) snapshot() []*Plugin {
	r.mutex.RLock()
	defer r.mutex.RUnlock()
	plugins := make([]*Plugin, 0, len(r.order))
	for _, name := range r.order {
		plugins = append(plugins, r.plugins[name])
	}
	return plugins
}

// NewPlugin creates a new plugin
func NewPlugin(name, description, version, author string) *Plugin {
	return &Plugin{
		Name:        name,
		Description: description,
		Version:     version,
		Author:      author,
		Handlers:    make(map[string][]Handler),
	}
}

// OnEvent registers a handler for an event
func (p *Plugin) OnEvent(event string, handler Handler) {
	if p.Handlers == nil {
		p.Handlers = make(map[string][]Handler)
	}

	p.Handlers[event] = append(p.Handlers[event], handler)
}
