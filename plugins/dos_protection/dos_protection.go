// Package dos_protection limits connections, publishes and subscribes per address and client.
package dos_protection

import (
	"errors"
	"fmt"
	"log/slog"
	"net/netip"
	"sync"
	"time"

	"github.com/mstgnz/gomqtt/v2/plugin"
)

const (
	defaultWindow         = 60
	defaultBan            = 5 * 60
	defaultFloodInterval  = 10
	defaultMaxBan         = 24 * 60 * 60
	maxSeconds            = 365 * 24 * 60 * 60 // far more would overflow a time.Duration
	violationsBeforeBan   = 3
	maxProgressiveDoubles = 16
)

// DoSConfig is the plugins.dos_protection section of the configuration. Durations are in seconds.
// A limit of 0 switches that check off, a duration of 0 means the default.
type DoSConfig struct {
	Enabled     bool     `json:"enabled"`
	WindowSize  int      `json:"window_size"`
	IPWhitelist []string `json:"ip_whitelist"` // addresses or CIDR ranges without limits

	ConnectionRate          int `json:"connection_rate"`        // connections per address and window
	MaxConnectionsPerIP     int `json:"max_connections_per_ip"` // open at the same time
	ConnectionFloodCount    int `json:"connection_flood_count"` // connections per address and flood interval
	GlobalConnectionRate    int `json:"global_connection_rate"` // connections of all addresses per flood interval
	ConnectionFloodInterval int `json:"connection_flood_interval"`

	PublishRate   int `json:"publish_rate"`   // messages per client and window
	ByteRate      int `json:"byte_rate"`      // payload bytes per client and window
	SubscribeRate int `json:"subscribe_rate"` // topic filters per client and window

	TemporaryBanDuration  int  `json:"temporary_ban_duration"`
	ProgressiveBanEnabled bool `json:"progressive_ban_enabled"` // each ban is twice as long as the last one
	MaxBanDuration        int  `json:"max_ban_duration"`
}

// DefaultConfig limits connections only. How much a client publishes depends on the application.
func DefaultConfig() DoSConfig {
	return DoSConfig{
		WindowSize:     defaultWindow,
		ConnectionRate: 60, MaxConnectionsPerIP: 100, ConnectionFloodCount: 30, ConnectionFloodInterval: defaultFloodInterval,
		TemporaryBanDuration: defaultBan, ProgressiveBanEnabled: true, MaxBanDuration: defaultMaxBan,
	}
}

// normalize checks the values and sets the default durations.
func (c *DoSConfig) normalize() error {
	for name, limit := range map[string]int{
		"connection_rate": c.ConnectionRate, "max_connections_per_ip": c.MaxConnectionsPerIP,
		"connection_flood_count": c.ConnectionFloodCount, "global_connection_rate": c.GlobalConnectionRate,
		"publish_rate": c.PublishRate, "byte_rate": c.ByteRate, "subscribe_rate": c.SubscribeRate,
	} {
		if limit < 0 {
			return fmt.Errorf("dos_protection: %s must not be negative", name)
		}
	}
	for _, d := range []struct {
		name     string
		value    *int
		fallback int
	}{
		{"window_size", &c.WindowSize, defaultWindow},
		{"connection_flood_interval", &c.ConnectionFloodInterval, defaultFloodInterval},
		{"temporary_ban_duration", &c.TemporaryBanDuration, defaultBan},
		{"max_ban_duration", &c.MaxBanDuration, defaultMaxBan},
	} {
		if *d.value < 0 || *d.value > maxSeconds {
			return fmt.Errorf("dos_protection: %s must be 0 to %d seconds", d.name, maxSeconds)
		}
		if *d.value == 0 {
			*d.value = d.fallback
		}
	}
	return nil
}

func seconds(n int) time.Duration { return time.Duration(n) * time.Second }

// tracker holds the counters of one address or one client.
type tracker struct {
	windowStart time.Time
	attempts    int // connection attempts in the window
	publishes   int
	subscribes  int
	bytes       int
	connections int         // open connections
	recent      []time.Time // connection times inside the flood interval
	violations  int         // since the last window without one
	violated    bool        // in this window
	bans        int
	bannedUntil time.Time
	lastSeen    time.Time
}

// connection holds the keys of its two trackers.
type connection struct{ ip, client string }

// clientKey includes the user, because everybody can choose a client ID. A message from the API
// has no connection and its publisher as the client ID.
func clientKey(ctx *plugin.Context) string {
	if ctx.ConnectionID() == "" {
		return "api\x00" + ctx.ClientID
	}
	return "mqtt\x00" + ctx.Username + "\x00" + ctx.ClientID // no name contains U+0000
}

// DoSProtectionPlugin rejects events that go over a limit and bans repeat offenders for a while.
type DoSProtectionPlugin struct {
	*plugin.BasePlugin
	config    DoSConfig
	whitelist []netip.Prefix
	now       func() time.Time

	// mu protects every field below. One lock for all trackers: the checks are short, and
	// nested tracker locks were the cause of the earlier deadlock.
	mu           sync.Mutex
	ips          map[string]*tracker
	clients      map[string]*tracker   // by clientKey
	open         map[string]connection // by connection ID
	globalRecent []time.Time           // accepted connections inside the flood interval
	stop         chan struct{}
	stopped      chan struct{}
}

// NewDoSProtectionPlugin creates the plugin. It allows everything until Initialize is called.
func NewDoSProtectionPlugin() *DoSProtectionPlugin {
	p := &DoSProtectionPlugin{
		BasePlugin: plugin.NewBasePlugin("dos_protection", "Advanced DoS Protection", "2.0.0", "GoMQTT Team"),
		now:        time.Now,
		ips:        make(map[string]*tracker),
		clients:    make(map[string]*tracker),
		open:       make(map[string]connection),
	}
	p.RegisterEventHandler(plugin.EventClientConnect, p.handleClientConnect)
	p.RegisterEventHandler(plugin.EventClientDisconnect, p.handleClientDisconnect)
	p.RegisterEventHandler(plugin.EventMessagePublish, p.handleMessagePublish)
	p.RegisterEventHandler(plugin.EventSubscribe, p.handleSubscribe)
	return p
}

// Initialize validates the configuration and starts the cleanup loop.
func (p *DoSProtectionPlugin) Initialize(rawConfig any) error {
	raw, ok := rawConfig.(*DoSConfig)
	if !ok || raw == nil {
		return fmt.Errorf("dos_protection: configuration must be *DoSConfig, got %T", rawConfig)
	}
	config := *raw
	if err := config.normalize(); err != nil {
		return err
	}
	whitelist, err := parseWhitelist(config.IPWhitelist)
	if err != nil {
		return err
	}

	p.mu.Lock()
	defer p.mu.Unlock()
	if p.stop != nil {
		return errors.New("dos_protection: already initialized")
	}
	p.config, p.whitelist = config, whitelist
	p.stop, p.stopped = make(chan struct{}), make(chan struct{})
	go p.cleanupLoop(seconds(config.WindowSize), p.stop, p.stopped)
	return nil
}

func parseWhitelist(entries []string) ([]netip.Prefix, error) {
	prefixes := make([]netip.Prefix, 0, len(entries))
	for _, entry := range entries {
		if addr, err := netip.ParseAddr(entry); err == nil {
			prefixes = append(prefixes, netip.PrefixFrom(addr.Unmap(), addr.Unmap().BitLen()))
			continue
		}
		prefix, err := netip.ParsePrefix(entry)
		if err != nil {
			return nil, fmt.Errorf("dos_protection: whitelist entry %q is not an IP address or CIDR range", entry)
		}
		prefixes = append(prefixes, prefix.Masked())
	}
	return prefixes, nil
}

func (p *DoSProtectionPlugin) whitelisted(ip string) bool {
	addr, err := netip.ParseAddr(ip)
	if err != nil {
		return false
	}
	for _, prefix := range p.whitelist {
		if prefix.Contains(addr.Unmap()) {
			return true
		}
	}
	return false
}

func (p *DoSProtectionPlugin) handleClientConnect(ctx *plugin.Context) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	ip := ctx.IP()
	if p.stop == nil || ip == "" || p.whitelisted(ip) {
		return nil
	}
	now := p.now()
	key := clientKey(ctx)
	address, client := p.lookup(p.ips, ip, now), p.lookup(p.clients, key, now)
	if now.Before(address.bannedUntil) || now.Before(client.bannedUntil) {
		return errors.New("connection rejected: temporarily banned")
	}

	interval := seconds(p.config.ConnectionFloodInterval)
	p.globalRecent = since(p.globalRecent, now.Add(-interval))
	if over(len(p.globalRecent)+1, p.config.GlobalConnectionRate) {
		return errors.New("connection rejected: global connection rate exceeded")
	}
	address.recent = append(since(address.recent, now.Add(-interval)), now)
	if over(len(address.recent), p.config.ConnectionFloodCount) {
		p.ban(address, now, "ip", ip)
		return errors.New("connection rejected: connection flood")
	}
	address.attempts++
	if over(address.attempts, p.config.ConnectionRate) {
		p.violation(address, now, "ip", ip)
		return errors.New("connection rejected: connection rate exceeded")
	}
	if over(address.connections+1, p.config.MaxConnectionsPerIP) {
		return errors.New("connection rejected: too many connections from this address")
	}

	// Only accepted connections count: clients that keep trying would hold the limit forever.
	p.globalRecent = append(p.globalRecent, now)
	if id := ctx.ConnectionID(); id != "" {
		p.open[id] = connection{ip: ip, client: key}
		address.connections++
		client.connections++
	}
	return nil
}

// handleClientDisconnect only counts connections that this plugin accepted.
func (p *DoSProtectionPlugin) handleClientDisconnect(ctx *plugin.Context) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	conn, ok := p.open[ctx.ConnectionID()]
	if !ok {
		return nil
	}
	delete(p.open, ctx.ConnectionID())
	now := p.now()
	p.lookup(p.ips, conn.ip, now).connections--
	p.lookup(p.clients, conn.client, now).connections--
	return nil
}

func (p *DoSProtectionPlugin) handleMessagePublish(ctx *plugin.Context) error {
	return p.count(ctx, "publish", func(t *tracker) bool {
		t.publishes++
		t.bytes += len(ctx.Payload)
		return over(t.publishes, p.config.PublishRate) || over(t.bytes, p.config.ByteRate)
	})
}

func (p *DoSProtectionPlugin) handleSubscribe(ctx *plugin.Context) error {
	return p.count(ctx, "subscribe", func(t *tracker) bool {
		t.subscribes++
		return over(t.subscribes, p.config.SubscribeRate)
	})
}

// count runs exceeded with the lock held and turns a hit into a rejection.
func (p *DoSProtectionPlugin) count(ctx *plugin.Context, action string, exceeded func(*tracker) bool) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.stop == nil || ctx.ClientID == "" || p.whitelisted(ctx.IP()) {
		return nil
	}
	now := p.now()
	t := p.lookup(p.clients, clientKey(ctx), now)
	if now.Before(t.bannedUntil) {
		return fmt.Errorf("%s rejected: temporarily banned", action)
	}
	if exceeded(t) {
		if ctx.ConnectionID() == "" {
			p.violation(t, now, "api_user", ctx.ClientID)
		} else {
			p.violation(t, now, "client", ctx.ClientID, "user", ctx.Username)
		}
		return fmt.Errorf("%s rejected: rate exceeded", action)
	}
	return nil
}

// lookup returns the tracker of key and starts a new window when the old one is over. A window
// without a violation clears the violations, MaxBanDuration without a ban clears the ban count.
func (p *DoSProtectionPlugin) lookup(trackers map[string]*tracker, key string, now time.Time) *tracker {
	t, ok := trackers[key]
	if !ok {
		t = &tracker{windowStart: now}
		trackers[key] = t
	}
	if elapsed := now.Sub(t.windowStart); elapsed >= p.window() {
		if !t.violated || elapsed >= 2*p.window() {
			t.violations = 0
		}
		t.windowStart, t.violated = now, false
		t.attempts, t.publishes, t.subscribes, t.bytes = 0, 0, 0, 0
	}
	if now.After(p.banCountEnd(t)) {
		t.bans = 0
	}
	t.lastSeen = now
	return t
}

func (p *DoSProtectionPlugin) window() time.Duration {
	return seconds(p.config.WindowSize)
}

// banCountEnd is later than the ban, so that a repeat offender gets a longer one.
func (p *DoSProtectionPlugin) banCountEnd(t *tracker) time.Time {
	return t.bannedUntil.Add(seconds(p.config.MaxBanDuration))
}

// violation counts one. who are the log attributes that name the offender.
func (p *DoSProtectionPlugin) violation(t *tracker, now time.Time, who ...any) {
	t.violated = true
	t.violations++
	if t.violations >= violationsBeforeBan {
		p.ban(t, now, who...)
	}
}

func (p *DoSProtectionPlugin) ban(t *tracker, now time.Time, who ...any) {
	duration, longest := seconds(p.config.TemporaryBanDuration), seconds(p.config.MaxBanDuration)
	if p.config.ProgressiveBanEnabled {
		for range min(t.bans, maxProgressiveDoubles) {
			if duration >= longest {
				break
			}
			duration *= 2
		}
	}
	duration = min(duration, longest)
	t.bans++
	t.violations = 0
	t.bannedUntil = now.Add(duration)
	slog.Warn("temporary ban", append(who, "duration", duration, "count", t.bans)...)
}

func (p *DoSProtectionPlugin) cleanupLoop(every time.Duration, stop <-chan struct{}, stopped chan<- struct{}) {
	defer close(stopped)
	ticker := time.NewTicker(every)
	defer ticker.Stop()
	for {
		select {
		case <-stop:
			return
		case <-ticker.C:
			p.cleanup()
		}
	}
}

// cleanup forgets idle trackers, with a ban count only after its end.
func (p *DoSProtectionPlugin) cleanup() {
	p.mu.Lock()
	defer p.mu.Unlock()
	now := p.now()
	for _, trackers := range []map[string]*tracker{p.ips, p.clients} {
		for key, t := range trackers {
			keepUntil := t.lastSeen.Add(2 * p.window())
			if t.bans > 0 {
				keepUntil = p.banCountEnd(t)
			}
			if t.connections == 0 && now.After(keepUntil) {
				delete(trackers, key)
			}
		}
	}
}

// Shutdown ends the cleanup loop. The plugin allows everything afterwards.
func (p *DoSProtectionPlugin) Shutdown() error {
	p.mu.Lock()
	stop, stopped := p.stop, p.stopped
	p.stop = nil
	p.mu.Unlock()
	if stop != nil {
		close(stop)
		<-stopped
	}
	return nil
}

func over(count, limit int) bool { return limit > 0 && count > limit }

func since(times []time.Time, cutoff time.Time) []time.Time {
	kept := times[:0]
	for _, t := range times {
		if t.After(cutoff) {
			kept = append(kept, t)
		}
	}
	return kept
}
