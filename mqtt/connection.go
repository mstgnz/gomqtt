package mqtt

import (
	"bufio"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"time"

	"github.com/mstgnz/gomqtt/plugin"
	"github.com/mstgnz/gomqtt/topic"
)

const maxClientIDLength = 255 // the store has no space for more

// errDisconnect ends the read loop after a DISCONNECT packet.
var errDisconnect = errors.New("client sent DISCONNECT")

func (s *Server) handleConnection(conn net.Conn, ip string) {
	reader := bufio.NewReader(conn)
	c, err := s.login(conn, reader, ip)
	if c == nil {
		slog.Info("mqtt login refused", "ip", ip, "error", err)
		return
	}
	writerDone := make(chan struct{})
	graceful := false
	defer func() {
		c.close("reader ended") // also after a panic
		<-writerDone
		s.logout(c, graceful)
	}()
	go func() {
		defer close(writerDone)
		c.write()
	}()

	slog.Info("mqtt client connected", "client", c.id, "user", c.user, "ip", ip)
	err = s.readPackets(c, reader)
	graceful = errors.Is(err, errDisconnect)
	slog.Info("mqtt client gone", "client", c.id, "reason", err)
}

// login reads CONNECT and answers it. It returns nil when the client was refused.
func (s *Server) login(conn net.Conn, reader io.Reader, ip string) (*Client, error) {
	deadline := time.Now().Add(s.config.ConnectTimeout)
	if err := conn.SetDeadline(deadline); err != nil {
		return nil, err
	}
	packet, err := ReadPacketLimit(reader, s.config.MaxPacketSize)
	if err != nil {
		return nil, err
	}
	if packet.PacketType != CONNECT { // MQTT-3.1.0-1
		return nil, fmt.Errorf("first packet has type %d, not CONNECT", packet.PacketType)
	}

	c := newClient(conn, s.config)
	c.ip, c.connectionID = ip, rand.Text()
	ctx, cancel := context.WithDeadline(context.Background(), deadline)
	defer cancel()
	if code, err := s.checkConnect(ctx, c, packet); err != nil {
		if code != ConnAccepted {
			_ = s.sendConnAck(conn, code) // the connection closes in any case
		}
		return nil, err
	}
	if err := s.trigger(plugin.EventClientConnect, c, nil); err != nil {
		_ = s.trigger(plugin.EventClientDisconnect, c, nil) // other plugins may have counted it
		_ = s.sendConnAck(conn, ConnRefusedNotAuthorized)
		return nil, err
	}

	if !s.register(c) {
		_ = s.trigger(plugin.EventClientDisconnect, c, nil)
		_ = s.sendConnAck(conn, ConnRefusedServerUnavailable)
		return nil, errors.New("the server is stopping")
	}
	// The writer does not run yet, so CONNACK is the first packet the client gets.
	if err := errors.Join(s.sendConnAck(conn, ConnAccepted), conn.SetDeadline(time.Time{})); err != nil {
		c.close("CONNACK not sent")
		s.logout(c, true)
		return nil, err
	}
	return c, nil
}

// checkConnect fills in the client. A code of 0 with an error closes without an answer.
func (s *Server) checkConnect(ctx context.Context, c *Client, p *Packet) (byte, error) {
	if p.ProtocolVersion != protocolLevel {
		return ConnRefusedUnacceptableProtocol, fmt.Errorf("protocol level %d", p.ProtocolVersion)
	}
	c.id = p.ClientID
	switch {
	case c.id == "" && !p.CleanSession: // MQTT-3.1.3-8
		return ConnRefusedIdentifierRejected, errors.New("empty client ID without a clean session")
	case c.id == "":
		c.id = "auto-" + rand.Text()
	case len(c.id) > maxClientIDLength:
		return ConnRefusedIdentifierRejected, errors.New("client ID is too long")
	}
	c.keepAlive = time.Duration(p.KeepAlive) * time.Second

	switch {
	case !p.HasUsername():
		if !s.config.AllowAnonymous {
			return ConnRefusedNotAuthorized, errors.New("anonymous clients are not allowed")
		}
	case s.services.Authenticator != nil:
		user, err := s.services.Authenticator.Authenticate(ctx, p.Username, string(p.Password))
		if errors.Is(err, ErrBadCredentials) {
			return ConnRefusedBadUsernameOrPassword, err
		}
		if err != nil || user == "" {
			return ConnRefusedServerUnavailable, fmt.Errorf("login check: %w", err)
		}
		c.user = user
	}

	if p.HasWill() {
		if err := topic.ValidateName(p.WillTopic); err != nil {
			return ConnAccepted, fmt.Errorf("will: %w", err)
		}
		if err := s.authorizePublish(c, p.WillTopic); err != nil {
			return ConnRefusedNotAuthorized, fmt.Errorf("will topic %q: %w", p.WillTopic, err)
		}
		c.will = &Message{Topic: p.WillTopic, Payload: p.WillMessage, QoS: p.WillQoS, Retain: p.WillRetain, ClientID: c.id}
	}
	return ConnAccepted, nil
}

func (s *Server) sendConnAck(conn net.Conn, code byte) error {
	packet, err := NewConnAckPacket(false, code).Encode()
	if err != nil {
		return err
	}
	if err := conn.SetWriteDeadline(time.Now().Add(s.config.WriteTimeout)); err != nil {
		return err
	}
	_, err = conn.Write(packet)
	return err
}

// register makes c the current connection of its client ID and closes an older one
// (MQTT-3.1.4-2). It returns false when the server is stopping.
func (s *Server) register(c *Client) bool {
	unlock := s.saving.lock(c.id)
	defer unlock()
	s.mu.Lock()
	if s.closing {
		s.mu.Unlock()
		return false
	}
	old := s.clients[c.id]
	s.clients[c.id] = c
	s.mu.Unlock()
	if old != nil {
		old.close("another connection took over the client ID")
	}
	s.saveClient(c, true)
	return true
}

// logout removes everything that belongs to the connection and sends the will.
func (s *Server) logout(c *Client, graceful bool) {
	for _, filter := range s.subs.filtersOf(c) {
		s.unsubscribe(c, filter)
	}
	func() {
		unlock := s.saving.lock(c.id)
		defer unlock()
		s.mu.Lock()
		current := s.clients[c.id] == c
		if current {
			delete(s.clients, c.id)
		}
		s.mu.Unlock()
		if current { // otherwise the newer connection has saved its state already
			s.saveClient(c, false)
		}
	}()
	if c.will != nil && !graceful && !s.stopping() {
		will := *c.will
		will.Timestamp = time.Now().UTC()
		if err := s.authorizePublish(c, will.Topic); err != nil {
			slog.Warn("will message dropped", "client", c.id, "topic", will.Topic, "error", err)
		} else if err := s.publish(c, will); err != nil {
			slog.Warn("will message dropped", "client", c.id, "topic", will.Topic, "error", err)
		}
	}
	_ = s.trigger(plugin.EventClientDisconnect, c, nil) // nothing to refuse any more
}

func (s *Server) saveClient(c *Client, connected bool) {
	if s.services.Clients == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), storeTimeout)
	defer cancel()
	state := ClientState{ClientID: c.id, Username: c.user, Connected: connected, ConnectedAt: c.connectedAt, LastSeen: time.Now().UTC()}
	if err := s.services.Clients.SaveClient(ctx, state); err != nil {
		slog.Error("client state not saved", "client", c.id, "error", err)
	}
}

func (s *Server) readPackets(c *Client, reader io.Reader) error {
	for {
		var deadline time.Time
		if c.keepAlive > 0 {
			deadline = time.Now().Add(c.keepAlive + c.keepAlive/2) // MQTT-3.1.2-24
		}
		if err := c.conn.SetReadDeadline(deadline); err != nil {
			return err
		}
		packet, err := ReadPacketLimit(reader, s.config.MaxPacketSize)
		if err != nil {
			return err
		}
		c.lastSeen.Store(time.Now().UnixNano())
		if err := s.handlePacket(c, packet); err != nil {
			return err
		}
	}
}

func (s *Server) handlePacket(c *Client, p *Packet) error {
	switch p.PacketType {
	case PUBLISH:
		return s.handlePublish(c, p)
	case PUBREL:
		if m, ok := c.incoming[p.MessageID]; ok {
			delete(c.incoming, p.MessageID)
			s.acceptPublish(c, m)
		}
		c.replyPacket(NewPubCompPacket(p.MessageID))
	case PUBACK:
		c.acknowledged(p.MessageID, QoS1)
	case PUBREC:
		c.replyPacket(NewPubRelPacket(p.MessageID))
	case PUBCOMP:
		c.acknowledged(p.MessageID, QoS2)
	case SUBSCRIBE:
		s.handleSubscribe(c, p)
	case UNSUBSCRIBE:
		for _, filter := range p.Topics {
			s.unsubscribe(c, filter)
			_ = s.trigger(plugin.EventUnsubscribe, c, &Message{Topic: filter})
		}
		c.replyPacket(NewUnsubAckPacket(p.MessageID))
	case PINGREQ:
		c.replyPacket(NewPingRespPacket())
	case DISCONNECT:
		return errDisconnect
	default: // a second CONNECT or a packet that only servers send
		return fmt.Errorf("unexpected packet type %d", p.PacketType)
	}
	return nil
}

func (s *Server) handlePublish(c *Client, p *Packet) error {
	if err := topic.ValidateName(p.TopicName); err != nil {
		return err
	}
	if !c.wait(c.publishLimit) {
		return net.ErrClosed
	}
	m := Message{
		Topic: p.TopicName, Payload: p.Payload, QoS: p.Qos, Retain: p.Retain,
		ClientID: c.id, Timestamp: time.Now().UTC(),
	}
	switch p.Qos {
	case QoS0:
		s.acceptPublish(c, m)
	case QoS1:
		s.acceptPublish(c, m)
		c.replyPacket(NewPubAckPacket(p.MessageID))
	case QoS2:
		// The message counts once, at PUBREL. A repeated PUBLISH only gets another PUBREC.
		if _, repeated := c.incoming[p.MessageID]; !repeated {
			if len(c.incoming) >= maxInflight {
				return errors.New("too many QoS 2 messages without PUBREL")
			}
			c.incoming[p.MessageID] = m
		}
		c.replyPacket(NewPubRecPacket(p.MessageID))
	}
	return nil
}

// acceptPublish drops a message that is not allowed. MQTT 3.1.1 has no error answer, so the
// client gets a normal acknowledgement (MQTT-3.3.5-2).
func (s *Server) acceptPublish(c *Client, m Message) {
	err := s.authorizePublish(c, m.Topic)
	if err == nil {
		err = s.publish(c, m)
	}
	if err != nil {
		slog.Warn("message dropped", "client", c.id, "user", c.user, "topic", m.Topic, "error", err)
	}
}

func (s *Server) handleSubscribe(c *Client, p *Packet) {
	codes := make([]byte, len(p.Topics))
	for i, filter := range p.Topics {
		codes[i] = p.QoSs[i]
		if !c.wait(c.subscribeLimit) {
			return
		}
		if err := s.subscribe(c, filter, p.QoSs[i]); err != nil {
			slog.Warn("subscription refused", "client", c.id, "user", c.user, "filter", filter, "error", err)
			codes[i] = subscribeFailure
		}
	}
	c.replyPacket(NewSubAckPacket(p.MessageID, codes))
	for i, filter := range p.Topics {
		if codes[i] != subscribeFailure {
			s.sendRetained(c, filter, codes[i])
		}
	}
}

func (s *Server) authorizePublish(c *Client, name string) error {
	if s.services.Authorizer == nil {
		return nil
	}
	return s.services.Authorizer.AuthorizePublish(c.user, c.id, name)
}

func (s *Server) authorizeSubscribe(c *Client, filter string) error {
	if s.services.Authorizer == nil {
		return nil
	}
	return s.services.Authorizer.AuthorizeSubscribe(c.user, c.id, filter)
}

// trigger tells the plugins about an event. c is nil for a message from the API.
func (s *Server) trigger(event string, c *Client, m *Message) error {
	if s.services.Events == nil {
		return nil
	}
	ctx := &plugin.Context{Event: event, Timestamp: time.Now().Unix()}
	if c != nil {
		ctx.ClientID, ctx.Username = c.id, c.user
		ctx.Properties = map[string]any{plugin.PropertyIP: c.ip, plugin.PropertyConnectionID: c.connectionID}
	}
	if m != nil {
		ctx.Topic, ctx.Payload, ctx.QoS, ctx.Retained = m.Topic, m.Payload, m.QoS, m.Retain
		if c == nil {
			ctx.ClientID = m.ClientID
		}
	}
	return errors.Join(s.services.Events.TriggerEvent(ctx)...)
}

func remoteIP(conn net.Conn) string {
	host, _, err := net.SplitHostPort(conn.RemoteAddr().String())
	if err != nil {
		return conn.RemoteAddr().String()
	}
	return host
}
