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

	"github.com/mstgnz/gomqtt/v2/plugin"
	"github.com/mstgnz/gomqtt/v2/topic"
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
	packet, err := ReadPacketLimit(reader, s.config.MaxPacketSize, protocolLevel)
	if err != nil {
		return nil, err
	}
	if packet.PacketType != CONNECT { // MQTT-3.1.0-1
		return nil, fmt.Errorf("first packet has type %d, not CONNECT", packet.PacketType)
	}

	c := newClient(conn, s.config, &s.counters.sent)
	c.ip, c.connectionID = ip, rand.Text()
	ctx, cancel := context.WithDeadline(context.Background(), deadline)
	defer cancel()
	if code, err := s.checkConnect(ctx, c, packet); err != nil {
		if code != ConnAccepted {
			_ = s.sendConnAck(conn, code) // the connection closes in any case
		}
		return nil, err
	}
	if err := s.trigger(plugin.EventClientConnect, &c.publisher, nil); err != nil {
		_ = s.trigger(plugin.EventClientDisconnect, &c.publisher, nil) // other plugins may have counted it
		_ = s.sendConnAck(conn, ConnRefusedNotAuthorized)
		return nil, err
	}

	present, err := s.register(ctx, c, packet.CleanSession)
	if err != nil {
		_ = s.trigger(plugin.EventClientDisconnect, &c.publisher, nil)
		code := byte(ConnRefusedServerUnavailable)
		if r, ok := errors.AsType[refusal](err); ok {
			code = r.code
		}
		_ = s.sendConnAck(conn, code)
		return nil, err
	}
	// The writer does not run yet, so CONNACK is the first packet the client gets.
	if err := errors.Join(s.sendPacket(conn, NewConnAckPacket(present, ConnAccepted)), conn.SetDeadline(time.Time{})); err != nil {
		c.close("CONNACK not sent")
		s.logout(c, true)
		return nil, err
	}
	s.counters.connections.Add(1)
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
	if p.CleanSession {
		c.expiry = new(uint32(0))
	}

	switch {
	case !p.HasUsername():
		if !s.config.AllowAnonymous {
			return ConnRefusedNotAuthorized, errors.New("anonymous clients are not allowed")
		}
	case s.services.Authenticator != nil:
		user, err := s.services.Authenticator.Authenticate(ctx, p.Username, string(p.Password))
		if errors.Is(err, ErrBadCredentials) {
			s.counters.loginsRefused.Add(1)
			return ConnRefusedBadUsernameOrPassword, err
		}
		if err != nil || user == "" {
			return ConnRefusedServerUnavailable, fmt.Errorf("login check: %w", err)
		}
		c.user = user
		s.counters.loginsOK.Add(1)
	}

	if p.HasWill() {
		if err := topic.ValidateName(p.WillTopic); err != nil {
			return ConnAccepted, fmt.Errorf("will: %w", err)
		}
		if err := s.authorizePublish(&c.publisher, p.WillTopic); err != nil {
			return ConnRefusedNotAuthorized, fmt.Errorf("will topic %q: %w", p.WillTopic, err)
		}
		c.will = &Will{
			Message: Message{Topic: p.WillTopic, Payload: p.WillMessage, QoS: p.WillQoS, Retain: p.WillRetain, ClientID: c.id},
			from:    c.publisher,
		}
	}
	return ConnAccepted, nil
}

func (s *Server) sendConnAck(conn net.Conn, code byte) error {
	return s.sendPacket(conn, NewConnAckPacket(false, code)) // MQTT-3.2.2-4
}

// sendPacket writes directly. Only the login may use it, before the writer runs.
func (s *Server) sendPacket(conn net.Conn, p *Packet) error {
	packet, err := p.Encode()
	if err != nil {
		return err
	}
	if err := conn.SetWriteDeadline(time.Now().Add(s.config.WriteTimeout)); err != nil {
		return err
	}
	_, err = conn.Write(packet)
	return err
}

// logout ends the connection, and the session when it does not outlive it, and sends the will.
func (s *Server) logout(c *Client, graceful bool) {
	will := c.will
	if graceful {
		will = nil
	}
	func() {
		defer s.release(c) // also after a panic, or the client ID would stay blocked
		will = s.closeSession(c, will)
		s.saveClient(c, false)
	}()
	if !s.stopping() {
		s.publishWill(will)
	}
	_ = s.trigger(plugin.EventClientDisconnect, &c.publisher, nil) // nothing to refuse any more
}

// publishWill sends a will that its caller owns: the session has handed it out once.
// The rights of the user may have changed since the login.
func (s *Server) publishWill(will *Will) {
	if will == nil {
		return
	}
	m := will.Message
	m.Timestamp = time.Now().UTC()
	if will.MessageExpiry != nil {
		m.ValidUntil = m.Timestamp.Add(time.Duration(*will.MessageExpiry) * time.Second)
	}
	err := s.authorizePublish(&will.from, m.Topic)
	if err == nil {
		err = s.publish(&will.from, m)
	}
	if err != nil {
		slog.Warn("will message dropped", "client", will.from.id, "topic", m.Topic, "error", err)
	}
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
		packet, err := ReadPacketLimit(reader, s.config.MaxPacketSize, protocolLevel)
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
		c.session.release(p.MessageID)
		c.replyPacket(NewPubCompPacket(p.MessageID))
	case PUBACK:
		c.session.acknowledged(p.MessageID, QoS1)
	case PUBREC:
		c.session.received(p.MessageID)
		c.replyPacket(NewPubRelPacket(p.MessageID))
	case PUBCOMP:
		c.session.acknowledged(p.MessageID, QoS2)
	case SUBSCRIBE:
		s.counters.subscribes.Add(1)
		s.handleSubscribe(c, p)
	case UNSUBSCRIBE:
		s.counters.unsubscribes.Add(1)
		if err := s.unsubscribe(c.session, p.Topics, false); err != nil {
			return fmt.Errorf("unsubscribe not stored: %w", err) // there is no error answer
		}
		for _, filter := range p.Topics {
			_ = s.trigger(plugin.EventUnsubscribe, &c.publisher, &Message{Topic: filter})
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
	s.counters.received[p.Qos].Add(1) // the parser refuses QoS 3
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
		// Method B of MQTT 3.1.1 section 4.3.3: the message goes out at once and its packet ID
		// stays until PUBREL. A repeated PUBLISH only gets another PUBREC.
		repeat, err := c.session.isRepeat(p.MessageID, p.Dup)
		if err != nil {
			return err
		}
		if !repeat {
			s.acceptPublish(c, m)
			c.session.delivered(p.MessageID, m)
		}
		c.replyPacket(NewPubRecPacket(p.MessageID))
	}
	return nil
}

// acceptPublish drops a message that is not allowed. MQTT 3.1.1 has no error answer, so the
// client gets a normal acknowledgement (MQTT-3.3.5-2).
func (s *Server) acceptPublish(c *Client, m Message) {
	err := s.authorizePublish(&c.publisher, m.Topic)
	if err == nil {
		err = s.publish(&c.publisher, m)
	}
	if err != nil {
		slog.Warn("message dropped", "client", c.id, "user", c.user, "topic", m.Topic, "error", err)
	}
}

func (s *Server) handleSubscribe(c *Client, p *Packet) {
	codes := make([]byte, len(p.Topics))
	refuse := func(i int, err error) {
		slog.Warn("subscription refused", "client", c.id, "user", c.user, "filter", p.Topics[i], "error", err)
		codes[i] = subscribeFailure
	}
	accepted := make(map[string]byte) // the last QoS of a filter counts
	added := 0
	for i, filter := range p.Topics {
		codes[i] = p.QoSs[i]
		if !c.wait(c.subscribeLimit) {
			return
		}
		if err := s.mayAdd(c, filter, p.QoSs[i]); err != nil {
			refuse(i, err)
			continue
		}
		if _, again := accepted[filter]; !again && !s.subs.has(c.session, filter) {
			if s.subs.countOf(c.session)+added >= maxSubscriptions {
				refuse(i, errors.New("too many subscriptions"))
				continue
			}
			added++
		}
		accepted[filter] = p.QoSs[i]
	}
	subs := make([]Subscription, 0, len(accepted))
	for _, filter := range p.Topics {
		if qos, ok := accepted[filter]; ok {
			subs = append(subs, Subscription{Filter: filter, QoS: qos})
			delete(accepted, filter)
		}
	}
	err := s.subscribe(c.session, subs)
	for i, filter := range p.Topics {
		if codes[i] == subscribeFailure {
			continue
		}
		if err != nil {
			refuse(i, err)
		} else if denied := s.authorizeSubscribe(c.session, filter); denied != nil {
			// RecheckUser may have run between the check and the new subscription.
			if err := s.unsubscribe(c.session, []string{filter}, true); err != nil {
				slog.Error("ended subscription is still in the store", "client", c.id, "error", err)
			}
			refuse(i, denied)
		}
	}
	c.replyPacket(NewSubAckPacket(p.MessageID, codes))
	for i, filter := range p.Topics {
		if codes[i] != subscribeFailure {
			s.sendRetained(c, Subscription{Filter: filter, QoS: codes[i]})
		}
	}
}

func (s *Server) authorizePublish(from *publisher, name string) error {
	if s.services.Authorizer == nil {
		return nil
	}
	return s.services.Authorizer.AuthorizePublish(from.user, from.id, name)
}

func (s *Server) authorizeSubscribe(sess *session, filter string) error {
	if s.services.Authorizer == nil {
		return nil
	}
	return s.services.Authorizer.AuthorizeSubscribe(sess.user, sess.id, filter)
}

// trigger tells the plugins about an event. from is nil for a message from the API.
func (s *Server) trigger(event string, from *publisher, m *Message) error {
	if s.services.Events == nil {
		return nil
	}
	ctx := &plugin.Context{Event: event, Timestamp: time.Now().Unix()}
	if from != nil {
		ctx.ClientID, ctx.Username = from.id, from.user
		ctx.Properties = map[string]any{plugin.PropertyIP: from.ip, plugin.PropertyConnectionID: from.connectionID}
	}
	if m != nil {
		ctx.Topic, ctx.Payload, ctx.QoS, ctx.Retained = m.Topic, m.Payload, m.QoS, m.Retain
		if from == nil {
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
