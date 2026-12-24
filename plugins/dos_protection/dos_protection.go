// Package dos_protection limits connections, publishes and subscribes per address and client.
package dos_protection

import (
	"errors"
	"fmt"
	"log/slog"
	"net/netip"
	"sync"
	"time"

	"github.com/mstgnz/gomqtt/plugin"
)

const (
	defaultWindowSeconds  = 60
	defaultBan            = 5 * time.Minute
	defaultFloodInterval  = 10 * time.Second
	defaultMaxBan         = 24 * time.Hour
	violationsBeforeBan   = 3
	maxProgressiveDoubles = 16
)

// DoSConfig configures the plugin. A limit of 0 switches that check off.
type DoSConfig struct {
	ConnectionRate int      `json:"connection_rate"` // connection attempts per IP and window
	PublishRate    int      `json:"publish_rate"`    // publishes per client and window
	SubscribeRate  int      `json:"subscribe_rate"`  // subscribes per client and window
	ByteRate       int      `json:"byte_rate"`       // payload bytes per client and window
	WindowSize     int      `json:"window_size"`     // window length in seconds
	IPWhitelist    []string `json:"ip_whitelist"`    // addresses or CIDR ranges without limits

	MaxConnectionsPerIP     int           `json:"max_connections_per_ip"`
	TemporaryBanDuration    time.Duration `json:"temporary_ban_duration"`
	ConnectionFloodInterval time.Duration `json:"connection_flood_interval"`
	ConnectionFloodCount    int           `json:"connection_flood_count"`
	GlobalConnectionRate    int           `json:"global_connection_rate"` // all IPs, per flood interval
	ProgressiveBanEnabled   bool          `json:"progressive_ban_enabled"`
	MaxBanDuration          time.Duration `json:"max_ban_duration"`
	EnableLogging           bool          `json:"enable_logging"`
}

// tracker holds the counters of one address or one client.
type tracker struct {
	windowStart time.Time
	attempts    int // connection attempts in the window
	publishes   int
	subscribes  int
	bytes       int
	connections int         // open connections
	recent      []time.Time // connection times inside the flood interval
	violations  int
	bans        int
	bannedUntil time.Time
	lastSeen    time.Time
}

type connection struct{ ip, clientID string }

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
	clients      map[string]*tracker
	open         map[string]connection // by connection ID
	globalRecent []time.Time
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
	if config.WindowSize <= 0 {
		config.WindowSize = defaultWindowSeconds
	}
	if config.TemporaryBanDuration <= 0 {
		config.TemporaryBanDuration = defaultBan
	}
	if config.ConnectionFloodInterval <= 0 {
		config.ConnectionFloodInterval = defaultFloodInterval
	}
	if config.MaxBanDuration <= 0 {
		config.MaxBanDuration = defaultMaxBan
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
	go p.cleanupLoop(time.Duration(config.WindowSize)*time.Second, p.stop, p.stopped)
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
	address, client := p.lookup(p.ips, ip, now), p.lookup(p.clients, ctx.ClientID, now)
	if now.Before(address.bannedUntil) || now.Before(client.bannedUntil) {
		return errors.New("connection rejected: temporarily banned")
	}

	interval := p.config.ConnectionFloodInterval
	p.globalRecent = append(since(p.globalRecent, now.Add(-interval)), now)
	if over(len(p.globalRecent), p.config.GlobalConnectionRate) {
		return errors.New("connection rejected: global connection rate exceeded")
	}
	address.recent = append(since(address.recent, now.Add(-interval)), now)
	if over(len(address.recent), p.config.ConnectionFloodCount) {
		p.ban(address, "ip", ip, now)
		return errors.New("connection rejected: connection flood")
	}
	address.attempts++
	if over(address.attempts, p.config.ConnectionRate) {
		p.violation(address, "ip", ip, now)
		return errors.New("connection rejected: connection rate exceeded")
	}
	if over(address.connections+1, p.config.MaxConnectionsPerIP) {
		return errors.New("connection rejected: too many connections from this address")
	}

	if id := ctx.ConnectionID(); id != "" {
		p.open[id] = connection{ip: ip, clientID: ctx.ClientID}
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
	p.lookup(p.clients, conn.clientID, now).connections--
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
	t := p.lookup(p.clients, ctx.ClientID, now)
	if now.Before(t.bannedUntil) {
		return fmt.Errorf("%s rejected: temporarily banned", action)
	}
	if exceeded(t) {
		p.violation(t, "client", ctx.ClientID, now)
		return fmt.Errorf("%s rejected: rate exceeded", action)
	}
	return nil
}

// lookup returns the tracker of key and starts a new window when the old one is over.
func (p *DoSProtectionPlugin) lookup(trackers map[string]*tracker, key string, now time.Time) *tracker {
	t, ok := trackers[key]
	if !ok {
		t = &tracker{windowStart: now}
		trackers[key] = t
	}
	if now.Sub(t.windowStart) >= p.window() {
		t.windowStart = now
		t.attempts, t.publishes, t.subscribes, t.bytes = 0, 0, 0, 0
	}
	t.lastSeen = now
	return t
}

func (p *DoSProtectionPlugin) window() time.Duration {
	return time.Duration(p.config.WindowSize) * time.Second
}

func (p *DoSProtectionPlugin) violation(t *tracker, kind, key string, now time.Time) {
	t.violations++
	if t.violations >= violationsBeforeBan {
		p.ban(t, kind, key, now)
	}
}

func (p *DoSProtectionPlugin) ban(t *tracker, kind, key string, now time.Time) {
	duration := p.config.TemporaryBanDuration
	if p.config.ProgressiveBanEnabled {
		for range min(t.bans, maxProgressiveDoubles) {
			if duration >= p.config.MaxBanDuration {
				break
			}
			duration *= 2
		}
	}
	duration = min(duration, p.config.MaxBanDuration)
	t.bans++
	t.violations = 0
	t.bannedUntil = now.Add(duration)
	if p.config.EnableLogging {
		slog.Warn("temporary ban", "kind", kind, "key", key, "duration", duration, "count", t.bans)
	}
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

// cleanup forgets idle trackers. A ban count outlives its ban by MaxBanDuration, so that a
// repeat offender still gets the longer ban.
func (p *DoSProtectionPlugin) cleanup() {
	p.mu.Lock()
	defer p.mu.Unlock()
	now := p.now()
	for _, trackers := range []map[string]*tracker{p.ips, p.clients} {
		for key, t := range trackers {
			keepUntil := t.lastSeen.Add(2 * p.window())
			if t.bans > 0 {
				keepUntil = t.bannedUntil.Add(p.config.MaxBanDuration)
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

// New creates a plugin instance for the plugin loader.
func New() any { return NewDoSProtectionPlugin() }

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
