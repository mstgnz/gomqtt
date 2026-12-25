package e2e

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"strconv"
	"testing"
	"time"

	paho "github.com/eclipse/paho.mqtt.golang"
	"github.com/eclipse/paho.mqtt.golang/packets"
)

// TestBroker runs all features that need no restart against one broker.
func TestBroker(t *testing.T) {
	b := newBroker(t)
	b.createUser("ann")
	for name, test := range map[string]func(t *testing.T, b *broker){
		"QoS": testQoS, "retained": testRetained, "will": testWill, "persistent session": testPersistentSession,
		"reconnect": testReconnect, "takeover": testTakeover, "transports": testTransports, "access": testAccess,
	} {
		t.Run(name, func(t *testing.T) { test(t, b) })
	}
}

// Every message arrives once and in order, with the lower one of the two QoS levels.
func testQoS(t *testing.T, b *broker) {
	const count = 300
	publisher := b.connect(t, "qos-publisher", nil)
	for _, subscribed := range []byte{0, 1, 2} {
		subscriber := b.connect(t, "qos-subscriber-"+strconv.Itoa(int(subscribed)), nil)
		subscriber.subscribe("qos/+", subscribed)
		for _, published := range []byte{0, 1, 2} {
			topic := "qos/" + strconv.Itoa(int(published))
			var last paho.Token
			for _, payload := range payloads(count) { // all at once
				last = publisher.Publish(topic, published, false, payload)
			}
			publisher.wait(last)
			for _, payload := range payloads(count) {
				subscriber.expect(topic, payload, min(published, subscribed), false)
			}
		}
		subscriber.expectNothingBefore("qos/end")
		subscriber.Disconnect(100)
	}
}

func testRetained(t *testing.T, b *broker) {
	publisher := b.connect(t, "retained-publisher", nil)
	live := b.connect(t, "retained-live", nil)
	live.subscribe("retained/#", 1)
	publisher.publish("retained/a", 1, true, "old")
	publisher.publish("retained/a", 1, true, "new")
	live.expect("retained/a", "old", 1, false) // live messages do not carry the flag
	live.expect("retained/a", "new", 1, false)

	late := b.connect(t, "retained-late", nil)
	late.subscribe("retained/#", 1)
	late.expect("retained/a", "new", 1, true)
	publisher.publish("retained/a", 1, true, "") // deletes it
	late.expect("retained/a", "", 1, false)

	later := b.connect(t, "retained-later", nil)
	later.subscribe("retained/#", 1)
	later.expectNothingBefore("retained/end")
}

func testWill(t *testing.T, b *broker) {
	watcher := b.connect(t, "will-watcher", nil)
	watcher.subscribe("will/#", 1)
	withWill := func(id string) *client {
		return b.connect(t, id, func(o *paho.ClientOptions) { o.SetWill("will/"+id, "gone", 1, true) })
	}
	withWill("polite").Disconnect(100)
	withWill("lost").cut()
	watcher.expect("will/lost", "gone", 1, false)
	watcher.expectNothingBefore("will/end")

	late := b.connect(t, "will-late", nil)
	late.subscribe("will/#", 1)
	late.expect("will/lost", "gone", 1, true)
}

func testPersistentSession(t *testing.T, b *broker) {
	publisher := b.connect(t, "session-publisher", nil)
	keep := func(o *paho.ClientOptions) { o.SetCleanSession(false) }
	first := b.connect(t, "session", keep)
	if first.present {
		t.Error("a new client has a session")
	}
	first.subscribe("session/#", 2)
	first.Disconnect(100)
	for i, payload := range payloads(300) {
		publisher.publish("session/a", byte(i%3), false, payload)
	}

	second := b.connect(t, "session", keep) // a new process of the same device
	if !second.present {
		t.Error("the session is gone")
	}
	for i, payload := range payloads(300) {
		if i%3 > 0 { // QoS 0 is not kept
			second.expect("session/a", payload, byte(i%3), false)
		}
	}
	second.expectNothingBefore("session/end")
	second.Disconnect(100)

	if b.connect(t, "session", nil).present {
		t.Error("a clean session starts with the old one")
	}
}

// The network of a client fails while messages arrive. Paho connects again by itself.
func testReconnect(t *testing.T, b *broker) {
	publisher := b.connect(t, "reconnect-publisher", nil)
	c := b.connect(t, "reconnect", func(o *paho.ClientOptions) { o.SetCleanSession(false).SetAutoReconnect(true) })
	c.subscribe("reconnect/#", 2)
	const count = 300
	for i, payload := range payloads(count) {
		publisher.publish("reconnect/a", 2, false, payload)
		if i%100 == 50 {
			if i > 50 {
				c.waitOnline() // after the cut before
			}
			c.cut()
		}
	}
	c.waitOnline()
	for next := 0; next < count; {
		m := c.receive()
		got, err := strconv.Atoi(string(m.Payload()))
		switch {
		case err == nil && got == next:
			next++
		case err == nil && got < next && m.Duplicate():
			// Its PUBREC was lost, so the broker has to send it again. Paho 1.5 hands it over twice.
		default:
			t.Fatalf("received %q, duplicate %v, want %d", m.Payload(), m.Duplicate(), next)
		}
	}
	c.expectNothingBefore("reconnect/end")
}

func testTakeover(t *testing.T, b *broker) {
	lost := make(chan struct{}, 1)
	first := b.connect(t, "takeover", func(o *paho.ClientOptions) {
		o.SetConnectionLostHandler(func(paho.Client, error) { lost <- struct{}{} })
	})
	second := b.connect(t, "takeover", nil)
	select {
	case <-lost:
	case <-time.After(waitTime):
		t.Fatal("the older connection stays open")
	}
	if first.IsConnected() || !second.IsConnected() {
		t.Error("the wrong connection was closed")
	}
}

func testTransports(t *testing.T, b *broker) {
	for name, address := range map[string]string{
		"tcp": "tcp://" + b.address("mqtt"), "tls": "ssl://" + b.address("tls"),
		"ws": "ws://" + b.address("ws") + "/mqtt", "wss": "wss://" + b.address("wss") + "/mqtt",
	} {
		t.Run(name, func(t *testing.T) {
			use := func(o *paho.ClientOptions) {
				o.Servers = nil
				o.AddBroker(address)
			}
			c := b.connect(t, "transport-"+name, use)
			c.subscribe("transport/"+name, 2)
			large := string(make([]byte, 10_000))
			c.publish("transport/"+name, 2, false, large)
			c.expect("transport/"+name, large, 2, false)

			if name == "tls" || name == "wss" {
				stranger := b.newClient(t, "stranger-"+name, func(o *paho.ClientOptions) {
					use(o)
					o.SetTLSConfig(&tls.Config{RootCAs: x509.NewCertPool()})
				})
				token := stranger.Connect()
				var unknown x509.UnknownAuthorityError
				if !token.WaitTimeout(waitTime) || !errors.As(token.Error(), &unknown) {
					t.Errorf("a certificate that the client does not know: %v", token.Error())
				}
			}
		})
	}
}

func testAccess(t *testing.T, b *broker) {
	for name, login := range map[string]struct {
		user, password string
		want           byte
	}{
		"wrong password": {"root", "wrong", packets.ErrRefusedBadUsernameOrPassword},
		"unknown user":   {"nobody", b.password, packets.ErrRefusedBadUsernameOrPassword},
		"anonymous":      {"", "", packets.ErrRefusedNotAuthorised},
	} {
		c := b.newClient(t, "access", func(o *paho.ClientOptions) { o.SetUsername(login.user).SetPassword(login.password) })
		token := c.Connect()
		if !token.WaitTimeout(waitTime) || token.Error() == nil {
			t.Errorf("%s: no error", name)
		} else if got := token.(*paho.ConnectToken).ReturnCode(); got != login.want {
			t.Errorf("%s: return code %d, want %d", name, got, login.want)
		}
	}

	root := b.connect(t, "access-root", nil)
	root.subscribe("ann/#", 1)
	root.subscribe("bob/#", 1)
	ann := b.connect(t, "access-ann", func(o *paho.ClientOptions) { o.SetUsername("ann") })
	ann.subscribe("ann/#", 1)
	for _, filter := range []string{"#", "bob/#", "+/a"} {
		token := ann.Subscribe(filter, 1, nil)
		if !token.WaitTimeout(waitTime) || token.(*paho.SubscribeToken).Result()[filter] != 0x80 {
			t.Errorf("SUBACK for %s = %v", filter, token.(*paho.SubscribeToken).Result())
		}
	}
	ann.publish("bob/a", 1, false, "forbidden") // acknowledged, but nobody gets it
	ann.publish("ann/a", 1, false, "allowed")
	ann.expect("ann/a", "allowed", 1, false)
	root.expect("ann/a", "allowed", 1, false)
}

// The broker is replaced while a device stays on, and another device is away.
func TestRestart(t *testing.T) {
	b := newBroker(t)
	keep := func(o *paho.ClientOptions) { o.SetCleanSession(false) }
	stays := b.connect(t, "stays", func(o *paho.ClientOptions) { keep(o); o.SetAutoReconnect(true) })
	stays.subscribe("stays/#", 1)
	away := b.connect(t, "away", keep)
	away.subscribe("away/#", 2)
	away.Disconnect(100)
	publisher := b.connect(t, "publisher", nil)
	publisher.publish("away/a", 2, true, "before")

	b.stop()
	b.start()

	stays.waitOnline()
	publisher = b.connect(t, "publisher", nil)
	publisher.publish("stays/a", 1, false, "after")
	stays.expect("stays/a", "after", 1, false) // without a new SUBSCRIBE
	publisher.publish("away/b", 1, false, "after")
	away = b.connect(t, "away", keep)
	if !away.present {
		t.Error("the session did not survive the restart")
	}
	away.expect("away/a", "before", 2, false)
	away.expect("away/b", "after", 1, false)
	late := b.connect(t, "late", nil)
	late.subscribe("away/a", 1)
	late.expect("away/a", "before", 1, true)
}
