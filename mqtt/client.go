package mqtt

import (
	"log/slog"
	"net"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"time"

	"github.com/mstgnz/gomqtt/rate"
)

// Client is one connected client. The reader goroutine handles its packets, the writer
// goroutine is the only one that writes to the network.
type Client struct {
	id           string
	user         string // empty for an anonymous client
	connectionID string
	ip           string
	conn         net.Conn
	keepAlive    time.Duration
	will         *Message
	connectedAt  time.Time
	lastSeen     atomic.Int64 // Unix nanoseconds

	publishLimit   *rate.Limiter // nil means no limit
	subscribeLimit *rate.Limiter

	// Encoded packets for the writer. The reader may fill out and wait, so messages with QoS 1 and
	// 2 have their own channel with a place for every ID.
	out          chan []byte
	publishes    chan []byte
	done         chan struct{}
	closeOnce    sync.Once
	writeTimeout time.Duration
	maxQueue     int

	incoming map[uint16]Message // QoS 2 messages before PUBREL, used by the reader only

	mu       sync.Mutex      // protects the fields below
	inflight map[uint16]byte // QoS of the messages that the client has not acknowledged
	queue    []Message       // waits for a free place in inflight, in the order of arrival
	live     int             // messages in queue that are not retained ones; only these are limited
	nextID   uint16
}

func newClient(conn net.Conn, config Config) *Client {
	c := &Client{
		conn:         conn,
		connectedAt:  time.Now().UTC(),
		out:          make(chan []byte, config.MaxQueue),
		publishes:    make(chan []byte, maxInflight),
		done:         make(chan struct{}),
		writeTimeout: config.WriteTimeout,
		maxQueue:     config.MaxQueue,
		incoming:     make(map[uint16]Message),
		inflight:     make(map[uint16]byte),
	}
	c.publishLimit, c.subscribeLimit = config.Limits.perClient()
	c.lastSeen.Store(c.connectedAt.UnixNano())
	return c
}

// close ends the connection. It never blocks, so any goroutine may call it.
func (c *Client) close(reason string) {
	c.closeOnce.Do(func() {
		slog.Debug("mqtt connection closing", "client", c.id, "reason", reason)
		close(c.done)
		_ = c.conn.Close()
	})
}

// write sends the queued packets. A client that does not read for writeTimeout is closed.
func (c *Client) write() {
	defer func() {
		if r := recover(); r != nil {
			slog.Error("mqtt writer panic", "client", c.id, "panic", r, "stack", string(debug.Stack()))
		}
		c.close("writer ended")
	}()
	for {
		var packet []byte
		select {
		case <-c.done:
			return
		case packet = <-c.out:
		case packet = <-c.publishes:
		}
		if err := c.conn.SetWriteDeadline(time.Now().Add(c.writeTimeout)); err != nil {
			return
		}
		if _, err := c.conn.Write(packet); err != nil {
			slog.Debug("mqtt write", "client", c.id, "error", err)
			return
		}
	}
}

// reply waits for space in the queue. Only the reader of the same client may call it: the wait
// slows down that client and nobody else.
func (c *Client) reply(packet []byte) {
	select {
	case c.out <- packet:
	case <-c.done:
	}
}

func (c *Client) replyPacket(p *Packet) {
	encoded, err := p.Encode()
	if err != nil {
		slog.Error("mqtt encode", "client", c.id, "type", p.PacketType, "error", err)
		c.close("encode error")
		return
	}
	c.reply(encoded)
}

func encodePublish(m Message, id uint16) ([]byte, error) {
	return NewPublishPacket(m.Topic, m.Payload, m.QoS, id, false, m.Retain).Encode()
}

// deliver sends a message of another client without waiting. A full queue drops QoS 0 and
// closes a client that is too slow for QoS 1 and 2.
func (c *Client) deliver(m Message) {
	if m.QoS > QoS0 {
		c.enqueue(m)
		return
	}
	packet, err := encodePublish(m, 0)
	if err != nil {
		slog.Error("mqtt encode", "topic", m.Topic, "error", err)
		return
	}
	select {
	case c.out <- packet:
	default:
		slog.Debug("message dropped, client is slow", "client", c.id, "topic", m.Topic)
	}
}

// deliverRetained sends a retained message after a subscribe. The reader of c calls it, so it
// may wait, and the number of retained messages does not count as a slow client.
func (c *Client) deliverRetained(m Message) {
	if m.QoS > QoS0 {
		c.enqueue(m)
		return
	}
	packet, err := encodePublish(m, 0)
	if err != nil {
		slog.Error("mqtt encode", "topic", m.Topic, "error", err)
		return
	}
	c.reply(packet)
}

// enqueue sees from m.Retain whether the message answers a subscribe: publish clears the flag.
func (c *Client) enqueue(m Message) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.queue) == 0 && len(c.inflight) < maxInflight {
		c.send(m)
		return
	}
	if !m.Retain {
		if c.live >= c.maxQueue {
			slog.Warn("client is too slow, connection closed", "client", c.id)
			c.close("queue full")
			return
		}
		c.live++
	}
	c.queue = append(c.queue, m)
}

// send needs c.mu. It gives the message a free ID and hands it to the writer.
func (c *Client) send(m Message) {
	for {
		c.nextID++
		if _, used := c.inflight[c.nextID]; c.nextID != 0 && !used {
			break
		}
	}
	packet, err := encodePublish(m, c.nextID)
	if err != nil {
		slog.Error("mqtt encode", "topic", m.Topic, "error", err)
		return
	}
	c.inflight[c.nextID] = m.QoS
	select {
	case c.publishes <- packet:
	default: // only a client that acknowledges messages before it gets them comes here
		slog.Warn("acknowledgement without a message, connection closed", "client", c.id)
		c.close("early acknowledgement")
	}
}

// acknowledged handles PUBACK (qos 1) and PUBCOMP (qos 2).
func (c *Client) acknowledged(id uint16, qos byte) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if sent, ok := c.inflight[id]; !ok || sent != qos {
		return
	}
	delete(c.inflight, id)
	for len(c.queue) > 0 && len(c.inflight) < maxInflight {
		next := c.queue[0]
		c.queue[0] = Message{} // free the payload
		c.queue = c.queue[1:]
		if !next.Retain {
			c.live--
		}
		c.send(next)
	}
}

// wait blocks the reader until the limiter allows the next packet. The client then feels the
// limit as a slow connection and loses nothing.
func (c *Client) wait(limiter *rate.Limiter) bool {
	for limiter != nil && !limiter.Allow() {
		select {
		case <-c.done:
			return false
		case <-time.After(limitPoll):
		}
	}
	return true
}
