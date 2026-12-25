package mqtt

import (
	"io"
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
	version     byte // protocol level, 4 or 5
	maxPacket   int  // bytes of a whole packet that the client accepts, 0 is no limit
	keepAlive   time.Duration
	will        *Will
	expiry      *uint32 // of its session in seconds, nil when only the setting limits it
	window      int     // unacknowledged messages that the client accepts, at most maxInflight
	connectedAt time.Time
	lastSeen    atomic.Int64 // Unix nanoseconds
	session     *session     // set by the login, used by the reader only

	publishLimit   *rate.Limiter // nil means no limit
	subscribeLimit *rate.Limiter

	// What an MQTT 5 client has sent on this connection. Only the reader uses it.
	aliases   map[uint16]string   // topics by alias
	receiving map[uint16]struct{} // QoS 2 packet IDs that wait for PUBREL

	// Encoded packets for the writer. The reader may fill out and wait, so messages with QoS 1 and
	// 2 have their own channel with a place for every ID.
	out          chan []byte
	publishes    chan []byte
	done         chan struct{}
	gone         chan struct{} // closed when the client ID is free for the next connection
	closeOnce    sync.Once
	goodbye      byte // reason code of the DISCONNECT, 0 sends none; set before done is closed
	writeTimeout time.Duration
	maxQueue     int
	sent         *[3]atomic.Uint64 // PUBLISH packets by QoS, shared by all clients
}

func newClient(conn net.Conn, config Config, sent *[3]atomic.Uint64) *Client {
	c := &Client{
		conn:         conn,
		version:      protocolLevel,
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

// goodbyeTime is how long a closed connection of MQTT 5 stays open at most, so that the client can
// read why.
const goodbyeTime = time.Second

func (c *Client) isV5() bool { return c.version == protocolLevel5 }

// close ends the connection. It never blocks, so any goroutine may call it. An MQTT 5 client gets a
// DISCONNECT with the code from the writer, unless the code is 0.
func (c *Client) close(code byte, reason string) {
	c.closeOnce.Do(func() {
		slog.Debug("mqtt connection closing", "client", c.id, "code", code, "reason", reason)
		if c.isV5() {
			c.goodbye = code
		}
		close(c.done)
		if c.goodbye == 0 {
			_ = c.conn.Close()
			return
		}
		time.AfterFunc(goodbyeTime, func() { _ = c.conn.Close() }) // also when the writer is stuck
		_ = c.conn.SetReadDeadline(time.Unix(1, 0))                // wakes the reader
	})
}

func (c *Client) isClosed() bool {
	select {
	case <-c.done:
		return true
	default:
		return false
	}
}

// sayGoodbye tells an MQTT 5 client why the connection ends. It is the last packet.
func (c *Client) sayGoodbye() {
	if c.goodbye == 0 {
		return
	}
	packet, err := (&Packet{PacketType: DISCONNECT, ProtocolVersion: c.version, ReturnCode: c.goodbye}).Encode()
	if err != nil || !c.accepts(packet) {
		return
	}
	if err := c.conn.SetWriteDeadline(time.Now().Add(goodbyeTime)); err == nil {
		_, _ = c.conn.Write(packet)
	}
}

// drain ends the sending side after a DISCONNECT and reads what the client still sends, until it
// closes the connection or goodbyeTime is over. A connection that is closed with unread data is
// reset, and the client may lose the DISCONNECT.
func (c *Client) drain() {
	if c.goodbye == 0 {
		return
	}
	conn := c.conn
	if ws, ok := conn.(*webSocketConn); ok { // it keeps the read error that has ended the reader
		conn = ws.NetConn()
	}
	if half, ok := conn.(interface{ CloseWrite() error }); ok {
		_ = half.CloseWrite()
	}
	if conn.SetReadDeadline(time.Now().Add(goodbyeTime)) == nil {
		_, _ = io.Copy(io.Discard, conn)
	}
}

// write sends the queued packets. A client that does not read for writeTimeout is closed.
func (c *Client) write() {
	defer func() {
		if r := recover(); r != nil {
			slog.Error("mqtt writer panic", "client", c.id, "panic", r, "stack", string(debug.Stack()))
		}
		c.close(0, "writer ended")
	}()
	for {
		var packet []byte
		select {
		case <-c.done:
			c.sayGoodbye()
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
	p.ProtocolVersion = c.version
	encoded, err := p.Encode()
	if err != nil {
		slog.Error("mqtt encode", "client", c.id, "type", p.PacketType, "error", err)
		c.close(ReasonUnspecifiedError, "encode error")
		return
	}
	if !c.accepts(encoded) {
		c.close(ReasonPacketTooLarge, "answer over the packet size of the client")
		return
	}
	c.reply(encoded)
}

// accepts reports whether the packet is within the size limit of the client (MQTT-3.1.2-24).
func (c *Client) accepts(packet []byte) bool { return c.maxPacket == 0 || len(packet) <= c.maxPacket }

// encode builds the PUBLISH packet for this client. It returns false when the client cannot get the
// message. The message then counts as delivered (MQTT-3.1.2-25).
func (c *Client) encode(m Message, id uint16, dup bool) ([]byte, bool) {
	p := NewPublishPacket(m.Topic, m.Payload, m.QoS, id, dup, m.Retain)
	p.ProtocolVersion = c.version
	if c.isV5() {
		p.Properties = Properties{MessageExpiry: m.secondsLeft(time.Now()), Raw: m.Properties}
	}
	packet, err := p.Encode()
	if err != nil {
		slog.Error("mqtt encode", "topic", m.Topic, "error", err)
		return nil, false
	}
	if !c.accepts(packet) {
		slog.Debug("message dropped, too large for the client", "client", c.id, "topic", m.Topic, "bytes", len(packet))
		return nil, false
	}
	return packet, true
}

// offer sends a message with QoS 0, or drops it when the client is slow.
func (c *Client) offer(m Message) {
	packet, ok := c.encode(m, 0, false)
	if !ok {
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
		if !c.isClosed() {
			slog.Warn("acknowledgement without a message, connection closed", "client", c.id)
			c.close(ReasonProtocolError, "early acknowledgement")
		}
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
