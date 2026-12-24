package dos_protection

import (
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/mstgnz/gomqtt/plugin"
)

type clock struct{ t time.Time }

func (c *clock) now() time.Time          { return c.t }
func (c *clock) advance(d time.Duration) { c.t = c.t.Add(d) }

func start(t *testing.T, config DoSConfig) (*DoSProtectionPlugin, *clock) {
	t.Helper()
	p := NewDoSProtectionPlugin()
	c := &clock{t: time.Unix(1_800_000_000, 0)}
	p.now = c.now
	if err := p.Initialize(&config); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Shutdown() })
	return p, c
}

func event(clientID, ip, connectionID string) *plugin.Context {
	return &plugin.Context{ClientID: clientID, Properties: map[string]any{
		plugin.PropertyIP: ip, plugin.PropertyConnectionID: connectionID,
	}}
}

// The old code took the same lock twice here and hung the first connection.
func TestConnectDoesNotDeadlock(t *testing.T) {
	p, _ := start(t, DoSConfig{ConnectionFloodCount: 5, ConnectionRate: 100})
	done := make(chan error, 1)
	go func() { done <- p.handleClientConnect(event("c", "8.8.8.8", "1")) }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("connect handler hung")
	}
}

// The old code unlocked twice when the third violation led to a ban, which ends the process.
func TestThirdViolationBansTheClient(t *testing.T) {
	p, c := start(t, DoSConfig{PublishRate: 2, TemporaryBanDuration: time.Minute, WindowSize: 10})
	pub := event("noisy", "8.8.8.8", "1")
	for i, wantErr := range []bool{false, false, true, true, true} {
		if err := p.handleMessagePublish(pub); (err != nil) != wantErr {
			t.Fatalf("publish %d: err = %v, want error %v", i+1, err, wantErr)
		}
	}
	c.advance(11 * time.Second) // a new window, but the ban is still running
	if p.handleMessagePublish(pub) == nil || p.handleSubscribe(pub) == nil || p.handleClientConnect(pub) == nil {
		t.Fatal("banned client was allowed")
	}
	if err := p.handleMessagePublish(event("quiet", "8.8.8.8", "2")); err != nil {
		t.Fatalf("another client was hit by the ban: %v", err)
	}
	c.advance(time.Minute)
	if err := p.handleMessagePublish(pub); err != nil {
		t.Fatalf("ban did not end: %v", err)
	}
}

func TestSubscribeAndByteRate(t *testing.T) {
	p, c := start(t, DoSConfig{SubscribeRate: 1, ByteRate: 10, WindowSize: 10})
	ctx := event("c", "8.8.8.8", "1")
	if p.handleSubscribe(ctx) != nil || p.handleSubscribe(ctx) == nil {
		t.Fatal("subscribe limit is not 1")
	}
	ctx.Payload = make([]byte, 6)
	if p.handleMessagePublish(ctx) != nil || p.handleMessagePublish(ctx) == nil {
		t.Fatal("byte limit is not 10")
	}
	c.advance(10 * time.Second)
	if err := p.handleSubscribe(ctx); err != nil {
		t.Fatalf("new window: %v", err)
	}
}

func TestConnectionLimits(t *testing.T) {
	t.Run("flood bans the address", func(t *testing.T) {
		p, _ := start(t, DoSConfig{ConnectionFloodCount: 2})
		for i := range 2 {
			if err := p.handleClientConnect(event("c", "8.8.8.8", fmt.Sprint(i))); err != nil {
				t.Fatal(err)
			}
		}
		if p.handleClientConnect(event("c", "8.8.8.8", "3")) == nil {
			t.Fatal("flood allowed")
		}
		if err := p.handleClientConnect(event("c", "8.8.4.4", "4")); err != nil {
			t.Fatalf("other address: %v", err)
		}
	})
	t.Run("open connections per address", func(t *testing.T) {
		p, _ := start(t, DoSConfig{MaxConnectionsPerIP: 1})
		first := event("c", "8.8.8.8", "1")
		if err := p.handleClientConnect(first); err != nil {
			t.Fatal(err)
		}
		refused := event("c", "8.8.8.8", "2")
		if p.handleClientConnect(refused) == nil {
			t.Fatal("second connection allowed")
		}
		// The end of a refused connection must not free the slot of an open one.
		_ = p.handleClientDisconnect(refused)
		if p.handleClientConnect(event("c", "8.8.8.8", "3")) == nil {
			t.Fatal("slot was freed by a refused connection")
		}
		_ = p.handleClientDisconnect(first)
		if err := p.handleClientConnect(event("c", "8.8.8.8", "4")); err != nil {
			t.Fatalf("slot not freed: %v", err)
		}
	})
	t.Run("rate and global rate", func(t *testing.T) {
		p, _ := start(t, DoSConfig{ConnectionRate: 1})
		_ = p.handleClientConnect(event("c", "8.8.8.8", "1"))
		if p.handleClientConnect(event("c", "8.8.8.8", "2")) == nil {
			t.Fatal("rate not enforced")
		}
		p, _ = start(t, DoSConfig{GlobalConnectionRate: 1})
		_ = p.handleClientConnect(event("a", "1.1.1.1", "1"))
		if p.handleClientConnect(event("b", "2.2.2.2", "2")) == nil {
			t.Fatal("global rate not enforced")
		}
	})
}

func TestWhitelist(t *testing.T) {
	p, _ := start(t, DoSConfig{ConnectionRate: 1, PublishRate: 1, IPWhitelist: []string{"127.0.0.1", "10.1.0.0/16"}})
	for _, ip := range []string{"127.0.0.1", "10.1.2.3", "::ffff:127.0.0.1"} {
		for i := range 5 {
			ctx := event("c", ip, fmt.Sprint(ip, i))
			if err := p.handleClientConnect(ctx); err != nil {
				t.Fatalf("%s: %v", ip, err)
			}
			if err := p.handleMessagePublish(ctx); err != nil {
				t.Fatalf("%s: %v", ip, err)
			}
		}
	}
	if err := NewDoSProtectionPlugin().Initialize(&DoSConfig{IPWhitelist: []string{"10.0.0"}}); err == nil {
		t.Fatal("invalid whitelist entry accepted")
	}
}

func TestProgressiveBanDoublesUpToTheMaximum(t *testing.T) {
	p, c := start(t, DoSConfig{ProgressiveBanEnabled: true, TemporaryBanDuration: time.Minute, MaxBanDuration: 5 * time.Minute})
	tr := &tracker{}
	for i, want := range []time.Duration{1, 2, 4, 5, 5} {
		p.ban(tr, "ip", "x", c.now())
		if got := tr.bannedUntil.Sub(c.now()); got != want*time.Minute {
			t.Errorf("ban %d lasts %v, want %v", i+1, got, want*time.Minute)
		}
	}
	tr.bans = 1 << 20
	p.ban(tr, "ip", "x", c.now())
	if got := tr.bannedUntil.Sub(c.now()); got != 5*time.Minute {
		t.Errorf("many bans: %v", got)
	}
}

func TestCleanupForgetsIdleTrackersOnly(t *testing.T) {
	p, c := start(t, DoSConfig{WindowSize: 10})
	_ = p.handleClientConnect(event("open", "1.1.1.1", "1"))
	_ = p.handleMessagePublish(event("idle", "2.2.2.2", "2"))
	c.advance(time.Minute)
	p.cleanup()
	if _, ok := p.clients["idle"]; ok {
		t.Error("idle client is still tracked")
	}
	if _, ok := p.clients["open"]; !ok {
		t.Error("connected client was forgotten")
	}
}

func TestConcurrentEvents(t *testing.T) {
	p, _ := start(t, DoSConfig{PublishRate: 5, ConnectionFloodCount: 5, SubscribeRate: 5})
	var wg sync.WaitGroup
	for i := range 20 {
		wg.Go(func() {
			ctx := event("same", "8.8.8.8", fmt.Sprint(i))
			for range 20 {
				_ = p.handleClientConnect(ctx)
				_ = p.handleMessagePublish(ctx)
				_ = p.handleSubscribe(ctx)
				p.cleanup()
				_ = p.handleClientDisconnect(ctx)
			}
		})
	}
	wg.Wait()
}

func TestDefaultsAndInvalidConfig(t *testing.T) {
	p, _ := start(t, DoSConfig{})
	if p.config.WindowSize != 60 || p.config.TemporaryBanDuration != 5*time.Minute ||
		p.config.ConnectionFloodInterval != 10*time.Second || p.config.MaxBanDuration != 24*time.Hour {
		t.Errorf("defaults = %+v", p.config)
	}
	if NewDoSProtectionPlugin().Initialize("invalid") == nil {
		t.Error("wrong configuration type accepted")
	}
}
