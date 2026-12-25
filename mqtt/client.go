package mqtt

import (
	"log/slog"
	"net"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"time"

	"github.com/mstgnz/gomqtt/v2/rate"
)

// Client is one connection. The reader goroutine handles its packets, the writer goroutine is the
// only one that writes to the network. What can outlive the connection is in session.
type Client struct {
	publisher
	conn        net.Conn
	keepAlive   time.Duration
	will        *Will
	expiry      *uint32 // of its session in seconds, nil when only the setting limits it
	window      int     // unacknowledged messages that the client accepts, at most maxInflight
	connectedAt time.Time
	lastSeen    atomic.Int64 // Unix nanoseconds
	session     *session     // set by the login, used by the reader only

	publishLimit   *rate.Limiter // nil means no limit
	subscribeLimit *rate.Limiter

	// Encoded packets for the writer. The reader may fill out and wait, so messages with QoS 1 and
	// 2 have their own channel with a place for every ID.
	out          chan []byte
	publishes    chan []byte
	done         chan struct{}
	gone         chan struct{} // closed when the client ID is free for the next connection
	closeOnce    sync.Once
	writeTimeout time.Duration
	maxQueue     int
	sent         *[3]atomic.Uint64 // PUBLISH packets by QoS, shared by all clients
}

func newClient(conn net.Conn, config Config, sent *[3]atomic.Uint64) *Client {
	c := &Client{
		conn:         conn,
		window:       maxInflight,
		connectedAt:  time.Now().UTC(),
		out:          make(chan []byte, config.MaxQueue),
		publishes:    make(chan []byte, maxInflight),
		done:         make(chan struct{}),
		gone:         make(chan struct{}),
		writeTimeout: config.WriteTimeout,
		maxQueue:     config.MaxQueue,
		sent:         sent,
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
		if packet[0]>>4 == PUBLISH {
			c.sent[packet[0]>>1&3].Add(1) // Encode refuses QoS 3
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

func encodePublish(m Message, id uint16, dup bool) ([]byte, error) {
	return NewPublishPacket(m.Topic, m.Payload, m.QoS, id, dup, m.Retain).Encode()
}

// offer sends a message with QoS 0, or drops it when the client is slow.
func (c *Client) offer(m Message) {
	packet, err := encodePublish(m, 0, false)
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

// sendPublish hands a message with QoS 1 or 2 to the writer. The session never has more of them on
// the way than publishes has places.
func (c *Client) sendPublish(packet []byte) {
	select {
	case c.publishes <- packet:
	default: // only a client that acknowledges messages before it gets them comes here
		slog.Warn("acknowledgement without a message, connection closed", "client", c.id)
		c.close("early acknowledgement")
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
