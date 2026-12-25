package dos_protection

import (
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/mstgnz/gomqtt/v2/plugin"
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
	p, c := start(t, DoSConfig{PublishRate: 2, TemporaryBanDuration: 60, WindowSize: 10})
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

// Everybody can choose a client ID, so a ban must not hit another user with the same one. The API
// publishes with the username as the client ID and has no connection.
func TestBanBelongsToOneUser(t *testing.T) {
	p, _ := start(t, DoSConfig{PublishRate: 1})
	evil := event("sensor", "8.8.8.8", "1")
	evil.Username = "evil"
	for range 5 {
		_ = p.handleMessagePublish(evil)
	}
	if p.handleClientConnect(evil) == nil {
		t.Fatal("the client is not banned")
	}
	ann := event("sensor", "8.8.4.4", "2")
	ann.Username = "ann"
	if err := p.handleClientConnect(ann); err != nil {
		t.Errorf("another user: %v", err)
	}

	anonymous := event("root", "8.8.8.8", "3")
	for range 5 {
		_ = p.handleMessagePublish(anonymous)
	}
	if err := p.handleMessagePublish(&plugin.Context{ClientID: "root"}); err != nil {
		t.Errorf("API user: %v", err)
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

// Refused attempts were counted too, so clients that kept trying locked everybody out.
func TestGlobalRateRecoversWhileClientsKeepTrying(t *testing.T) {
	p, c := start(t, DoSConfig{GlobalConnectionRate: 1, ConnectionFloodInterval: 10})
	if err := p.handleClientConnect(event("a", "1.1.1.1", "0")); err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 10; i++ {
		c.advance(time.Second)
		err := p.handleClientConnect(event("b", fmt.Sprintf("2.2.2.%d", i), fmt.Sprint(i)))
		if accepted, want := err == nil, i == 10; accepted != want {
			t.Fatalf("second %d: accepted = %v, want %v", i, accepted, want)
		}
	}
}

func TestViolationsEndAfterAQuietWindow(t *testing.T) {
	for name, test := range map[string]struct {
		messages []int // per window of 10 seconds, the limit is 1
		banned   bool
	}{
		"one in each window":        {[]int{2, 2, 2}, true},
		"with a window in between":  {[]int{2, 1, 2, 1, 2}, false},
		"with silence in between":   {[]int{2, 0, 2, 0, 2}, false},
		"three in the first window": {[]int{4}, true},
	} {
		t.Run(name, func(t *testing.T) {
			p, c := start(t, DoSConfig{PublishRate: 1, WindowSize: 10})
			ctx := event("c", "8.8.8.8", "1")
			if err := p.handleClientConnect(ctx); err != nil {
				t.Fatal(err)
			}
			for _, n := range test.messages {
				for range n {
					_ = p.handleMessagePublish(ctx)
				}
				c.advance(10 * time.Second)
			}
			if err := p.handleMessagePublish(ctx); (err != nil) != test.banned {
				t.Errorf("err = %v, want banned %v", err, test.banned)
			}
		})
	}
}

// The count stayed for as long as the client was connected, so old bans made the next one longer.
func TestBanCountEndsForAConnectedClient(t *testing.T) {
	p, c := start(t, DoSConfig{PublishRate: 1, ProgressiveBanEnabled: true, TemporaryBanDuration: 60, MaxBanDuration: 600})
	ctx := event("c", "8.8.8.8", "1")
	if err := p.handleClientConnect(ctx); err != nil {
		t.Fatal(err)
	}
	ban := func() time.Duration {
		for range 4 {
			_ = p.handleMessagePublish(ctx)
		}
		return p.clients[clientKey(ctx)].bannedUntil.Sub(c.now())
	}
	if got := ban(); got != time.Minute {
		t.Fatalf("first ban lasts %v", got)
	}
	c.advance(5 * time.Minute)
	if got := ban(); got != 2*time.Minute {
		t.Fatalf("second ban lasts %v", got)
	}
	c.advance(13 * time.Minute) // the ban and more than max_ban_duration
	if got := ban(); got != time.Minute {
		t.Errorf("ban after a long quiet time lasts %v", got)
	}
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
	p, c := start(t, DoSConfig{ProgressiveBanEnabled: true, TemporaryBanDuration: 60, MaxBanDuration: 300})
	tr := &tracker{}
	for i, want := range []time.Duration{1, 2, 4, 5, 5} {
		p.ban(tr, c.now(), "ip", "x")
		if got := tr.bannedUntil.Sub(c.now()); got != want*time.Minute {
			t.Errorf("ban %d lasts %v, want %v", i+1, got, want*time.Minute)
		}
	}
	tr.bans = 1 << 20
	p.ban(tr, c.now(), "ip", "x")
	if got := tr.bannedUntil.Sub(c.now()); got != 5*time.Minute {
		t.Errorf("many bans: %v", got)
	}
}

func TestCleanupForgetsIdleTrackersOnly(t *testing.T) {
	p, c := start(t, DoSConfig{WindowSize: 10})
	open, idle := event("open", "1.1.1.1", "1"), event("idle", "2.2.2.2", "2")
	_ = p.handleClientConnect(open)
	_ = p.handleMessagePublish(idle)
	if len(p.clients) != 2 {
		t.Fatalf("%d clients are tracked", len(p.clients))
	}
	c.advance(time.Minute)
	p.cleanup()
	if _, ok := p.clients[clientKey(idle)]; ok {
		t.Error("idle client is still tracked")
	}
	if _, ok := p.clients[clientKey(open)]; !ok {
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
	if p.window() != time.Minute || p.config.TemporaryBanDuration != 300 ||
		p.config.ConnectionFloodInterval != 10 || p.config.MaxBanDuration != 86400 {
		t.Errorf("defaults = %+v", p.config)
	}
	for name, config := range map[string]any{
		"type": "invalid", "nil": (*DoSConfig)(nil), "limit": &DoSConfig{PublishRate: -1},
		"negative time": &DoSConfig{WindowSize: -1}, "overflow": &DoSConfig{MaxBanDuration: maxSeconds + 1},
	} {
		if NewDoSProtectionPlugin().Initialize(config) == nil {
			t.Errorf("%s: no error", name)
		}
	}
}
