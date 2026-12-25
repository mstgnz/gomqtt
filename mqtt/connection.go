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
		c.close(ReasonUnspecifiedError, "panic") // without one it is closed already
		<-writerDone
		s.logout(c, graceful)
		c.drain()
	}()
	go func() {
		defer close(writerDone)
		c.write()
	}()

	slog.Info("mqtt client connected", "client", c.id, "user", c.user, "ip", ip)
	err = s.readPackets(c, reader)
	graceful = errors.Is(err, errDisconnect)
	c.close(closeReason(err), "reader ended")
	slog.Info("mqtt client gone", "client", c.id, "reason", err)
}

// login reads CONNECT and answers it. It returns nil when the client was refused.
func (s *Server) login(conn net.Conn, reader io.Reader, ip string) (*Client, error) {
	deadline := time.Now().Add(s.config.ConnectTimeout)
	if err := conn.SetDeadline(deadline); err != nil {
		return nil, err
	}
	packet, err := ReadPacketLimit(reader, s.config.MaxPacketSize, protocolLevel)
	c := newClient(conn, s.config, &s.counters.sent)
	c.ip, c.connectionID = ip, rand.Text()
	if _, wrong := errors.AsType[*connectErrorV5](err); wrong || (err == nil && packet.isV5()) {
		c.version = protocolLevel5
	}
	if err != nil {
		s.refuseConnect(c, err)
		return nil, err
	}
	if packet.PacketType != CONNECT { // MQTT-3.1.0-1
		return nil, fmt.Errorf("first packet has type %d, not CONNECT", packet.PacketType)
	}

	ctx, cancel := context.WithDeadline(context.Background(), deadline)
	defer cancel()
	if err := s.checkConnect(ctx, c, packet); err != nil {
		s.refuseConnect(c, err)
		return nil, err
	}
	if err := s.trigger(plugin.EventClientConnect, &c.publisher, nil); err != nil {
		_ = s.trigger(plugin.EventClientDisconnect, &c.publisher, nil) // other plugins may have counted it
		s.refuseConnect(c, refusal{ConnRefusedNotAuthorized, err.Error()})
		return nil, err
	}

	present, err := s.register(ctx, c, packet.CleanSession)
	if err != nil {
		_ = s.trigger(plugin.EventClientDisconnect, &c.publisher, nil)
		s.refuseConnect(c, err)
		return nil, err
	}
	// The writer does not run yet, so CONNACK is the first packet the client gets.
	accepted := NewConnAckPacket(present, ConnAccepted)
	accepted.Properties = s.welcome(c, packet)
	if err := errors.Join(s.sendConnAck(c, accepted), conn.SetDeadline(time.Time{})); err != nil {
		c.close(0, "CONNACK not sent")
		s.logout(c, true)
		return nil, err
	}
	s.counters.connections.Add(1)
	return c, nil
}

// checkConnect fills in the client. The error decides about the answer, see refuseConnect.
func (s *Server) checkConnect(ctx context.Context, c *Client, p *Packet) error {
	if p.ProtocolVersion != c.version {
		return refusal{ConnRefusedUnacceptableProtocol, fmt.Sprintf("protocol level %d", p.ProtocolVersion)}
	}
	c.id = p.ClientID
	switch {
	case c.id == "" && !p.CleanSession && !c.isV5(): // MQTT-3.1.3-8 of 3.1.1
		return refusal{ConnRefusedIdentifierRejected, "empty client ID without a clean session"}
	case c.id == "":
		c.id = "auto-" + rand.Text()
	case len(c.id) > maxClientIDLength:
		return refusal{ConnRefusedIdentifierRejected, "client ID is too long"}
	}
	c.keepAlive = time.Duration(p.KeepAlive) * time.Second
	if c.isV5() {
		if err := s.checkConnectV5(c, p); err != nil {
			return err
		}
	} else if p.CleanSession {
		c.expiry = new(uint32(0))
	}

	switch {
	case !p.HasUsername():
		if !s.config.AllowAnonymous {
			return refusal{ConnRefusedNotAuthorized, "anonymous clients are not allowed"}
		}
	case s.services.Authenticator != nil:
		user, err := s.services.Authenticator.Authenticate(ctx, p.Username, string(p.Password))
		if errors.Is(err, ErrBadCredentials) {
			s.counters.loginsRefused.Add(1)
			return refusal{ConnRefusedBadUsernameOrPassword, err.Error()}
		}
		if err != nil || user == "" {
			return refusal{ConnRefusedServerUnavailable, fmt.Sprintf("login check: %v", err)}
		}
		c.user = user
		s.counters.loginsOK.Add(1)
	}

	if p.HasWill() {
		if err := topic.ValidateName(p.WillTopic); err != nil {
			return &reasonError{ReasonTopicNameInvalid, fmt.Errorf("will: %w", err)}
		}
		if err := s.authorizePublish(&c.publisher, p.WillTopic); err != nil {
			return refusal{ConnRefusedNotAuthorized, fmt.Sprintf("will topic %q: %v", p.WillTopic, err)}
		}
		c.will = &Will{
			Message: Message{
				Topic: p.WillTopic, Payload: p.WillMessage, QoS: p.WillQoS, Retain: p.WillRetain, ClientID: c.id,
				Properties: p.WillProperties.Raw,
			},
			MessageExpiry: p.WillProperties.MessageExpiry,
			Delay:         time.Duration(p.WillProperties.WillDelay) * time.Second,
			from:          c.publisher,
		}
	}
	return nil
}

// refuseConnect answers a CONNECT that failed. MQTT 3.1.1 has an answer for a refusal only, any
// other error just closes the connection.
func (s *Server) refuseConnect(c *Client, err error) {
	code := reasonOf(err)
	r, refused := errors.AsType[refusal](err)
	switch {
	case refused && c.isV5():
		code = connectReason(r.code)
	case refused:
		code = r.code
	case !c.isV5():
		return
	}
	_ = s.sendConnAck(c, NewConnAckPacket(false, code)) // the connection closes in any case
}

// sendConnAck writes directly, because the writer does not run before the end of the login.
func (s *Server) sendConnAck(c *Client, p *Packet) error {
	p.ProtocolVersion = c.version
	packet, err := p.Encode()
	if err != nil {
		return err
	}
	if !c.accepts(packet) {
		return errors.New("the client accepts no packet of this size")
	}
	if err := c.conn.SetWriteDeadline(time.Now().Add(s.config.WriteTimeout)); err != nil {
		return err
	}
	_, err = c.conn.Write(packet)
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
	m.expireAfter(will.MessageExpiry)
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
			deadline = time.Now().Add(c.keepAlive + c.keepAlive/2) // MQTT-3.1.2-22
		}
		if err := c.conn.SetReadDeadline(deadline); err != nil {
			return err
		}
		if c.isClosed() { // the new deadline may have replaced the one that close has set
			return net.ErrClosed
		}
		packet, err := ReadPacketLimit(reader, s.config.MaxPacketSize, c.version)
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
		delete(c.receiving, p.MessageID)
		c.replyPacket(withReason(NewPubCompPacket(p.MessageID), foundReason(c.session.release(p.MessageID))))
	case PUBACK: // an error code ends the delivery too
		c.session.acknowledged(p.MessageID, QoS1)
	case PUBREC:
		if p.ReturnCode >= ReasonUnspecifiedError {
			c.session.refused(p.MessageID)
			return nil
		}
		c.replyPacket(withReason(NewPubRelPacket(p.MessageID), foundReason(c.session.received(p.MessageID))))
	case PUBCOMP:
		c.session.acknowledged(p.MessageID, QoS2)
	case SUBSCRIBE:
		s.counters.subscribes.Add(1)
		return s.handleSubscribe(c, p)
	case UNSUBSCRIBE:
		s.counters.unsubscribes.Add(1)
		return s.handleUnsubscribe(c, p)
	case PINGREQ:
		c.replyPacket(NewPingRespPacket())
	case DISCONNECT:
		return s.handleDisconnect(c, p)
	default: // a second CONNECT, AUTH without a method, or a packet that only servers send
		return protocolError(fmt.Sprintf("unexpected packet type %d", p.PacketType))
	}
	return nil
}

// withReason sets the code of an answer. MQTT 3.1.1 leaves it out.
func withReason(p *Packet, code byte) *Packet {
	p.ReturnCode = code
	return p
}

func foundReason(found bool) byte {
	if found {
		return ReasonSuccess
	}
	return ReasonPacketIDNotFound
}

func (s *Server) handlePublish(c *Client, p *Packet) error {
	if c.isV5() {
		if err := s.checkPublishV5(c, p); err != nil {
			return err
		}
	}
	if err := topic.ValidateName(p.TopicName); err != nil {
		return &reasonError{ReasonTopicNameInvalid, err}
	}
	if !c.wait(c.publishLimit) {
		return net.ErrClosed
	}
	s.counters.received[p.Qos].Add(1) // the parser refuses QoS 3
	m := Message{
		Topic: p.TopicName, Payload: p.Payload, QoS: p.Qos, Retain: p.Retain,
		ClientID: c.id, Timestamp: time.Now().UTC(), Properties: p.Properties.Raw,
	}
	m.expireAfter(p.Properties.MessageExpiry)
	switch p.Qos {
	case QoS0:
		s.acceptPublish(c, m)
	case QoS1:
		code := s.acceptPublish(c, m)
		c.replyPacket(withReason(NewPubAckPacket(p.MessageID), code))
	case QoS2:
		// Method B of MQTT 3.1.1 section 4.3.3: the message goes out at once and its packet ID
		// stays until PUBREL. A repeated PUBLISH only gets another PUBREC.
		repeat, err := c.session.isRepeat(p.MessageID, p.Dup)
		if err != nil {
			return err
		}
		if !repeat {
			code := s.acceptPublish(c, m)
			if code != ReasonSuccess && c.isV5() { // there is no PUBREL, the packet ID is free again
				c.session.release(p.MessageID)
				c.replyPacket(withReason(NewPubRecPacket(p.MessageID), code))
				return nil
			}
			c.session.delivered(p.MessageID, m)
		}
		if c.isV5() {
			c.receiving[p.MessageID] = struct{}{}
		}
		c.replyPacket(NewPubRecPacket(p.MessageID))
	}
	return nil
}

// acceptPublish drops a message that is not allowed and returns the code for the answer. MQTT 3.1.1
// has no error answer, so its client gets a normal acknowledgement (MQTT-3.3.5-2 of 3.1.1).
func (s *Server) acceptPublish(c *Client, m Message) byte {
	err := s.authorizePublish(&c.publisher, m.Topic)
	if err == nil {
		err = s.publish(&c.publisher, m)
	}
	if err != nil {
		slog.Warn("message dropped", "client", c.id, "user", c.user, "topic", m.Topic, "error", err)
		return ReasonNotAuthorized
	}
	return ReasonSuccess
}

// requestedSubscriptions reads what a SUBSCRIBE packet asks for, one entry per filter.
func requestedSubscriptions(p *Packet) ([]Subscription, error) {
	subs := make([]Subscription, len(p.Topics))
	for i, filter := range p.Topics {
		subs[i] = Subscription{Filter: filter, QoS: p.QoSs[i]}
		if len(p.Options) > 0 { // one per filter in MQTT 5
			subs[i].NoLocal, subs[i].RetainAsPublished = p.Options[i].NoLocal, p.Options[i].RetainAsPublished
		}
		if len(p.Properties.SubscriptionIDs) > 0 {
			subs[i].ID = p.Properties.SubscriptionIDs[0]
		}
		if _, _, shared := topic.SplitShared(filter); shared && subs[i].NoLocal { // MQTT-3.8.3-4
			return nil, protocolError("No Local on a shared subscription")
		}
	}
	return subs, nil
}

func (s *Server) handleSubscribe(c *Client, p *Packet) error {
	asked, err := requestedSubscriptions(p)
	if err != nil {
		return err
	}
	codes := make([]byte, len(p.Topics))
	refuse := func(i int, err error) {
		slog.Warn("subscription refused", "client", c.id, "user", c.user, "filter", p.Topics[i], "error", err)
		codes[i] = subscribeFailure
		if c.isV5() {
			codes[i] = reasonOf(err)
		}
	}
	accepted := make(map[string]Subscription) // the last options of a filter count
	known := make([]bool, len(p.Topics))      // the subscription was there before
	added := 0
	for i, filter := range p.Topics {
		codes[i] = p.QoSs[i]
		if !c.wait(c.subscribeLimit) {
			return net.ErrClosed
		}
		if err := s.mayAdd(c, filter, p.QoSs[i]); err != nil {
			refuse(i, err)
			continue
		}
		_, again := accepted[filter]
		if known[i] = again || s.subs.has(c.session, filter); !known[i] {
			if s.subs.countOf(c.session)+added >= maxSubscriptions {
				refuse(i, &reasonError{ReasonQuotaExceeded, errors.New("too many subscriptions")})
				continue
			}
			added++
		}
		accepted[filter] = asked[i]
	}
	subs := make([]Subscription, 0, len(accepted))
	for _, filter := range p.Topics {
		if sub, ok := accepted[filter]; ok {
			subs = append(subs, sub)
			delete(accepted, filter)
		}
	}
	err = s.subscribe(c.session, subs)
	for i, filter := range p.Topics {
		if codes[i] >= subscribeFailure {
			continue
		}
		if err != nil {
			refuse(i, err)
		} else if denied := s.authorizeSubscribe(c.session, filter); denied != nil {
			// RecheckUser may have run between the check and the new subscription.
			if _, err := s.unsubscribe(c.session, []string{filter}, true); err != nil {
				slog.Error("ended subscription is still in the store", "client", c.id, "error", err)
			}
			refuse(i, &reasonError{ReasonNotAuthorized, denied})
		}
	}
	c.replyPacket(NewSubAckPacket(p.MessageID, codes))
	for i, code := range codes {
		if code < subscribeFailure && wantsRetained(p, i, known[i]) {
			s.sendRetained(c, asked[i])
		}
	}
	return nil
}

// wantsRetained applies the retain handling of a filter (MQTT-3.3.1-9 to MQTT-3.3.1-11). MQTT 3.1.1
// always sends the retained messages.
func wantsRetained(p *Packet, i int, known bool) bool {
	if len(p.Options) == 0 {
		return true
	}
	handling := p.Options[i].RetainHandling
	return handling == 0 || (handling == 1 && !known)
}

// handleUnsubscribe closes the connection of an MQTT 3.1.1 client when the store fails, because there
// is no error answer.
func (s *Server) handleUnsubscribe(c *Client, p *Packet) error {
	found, err := s.unsubscribe(c.session, p.Topics, false)
	if err != nil {
		slog.Error("unsubscribe not stored", "client", c.id, "error", err)
		if !c.isV5() {
			return fmt.Errorf("unsubscribe not stored: %w", err)
		}
	}
	ack := NewUnsubAckPacket(p.MessageID)
	ack.QoSs = make([]byte, len(p.Topics))
	for i, filter := range p.Topics {
		switch {
		case !found[filter]:
			ack.QoSs[i] = ReasonNoSubscriptionExisted
			if topic.ValidateFilter(filter) != nil {
				ack.QoSs[i] = ReasonTopicFilterInvalid
			}
		case err != nil:
			ack.QoSs[i] = ReasonUnspecifiedError
			continue
		default:
			delete(found, filter) // the same filter once more has no subscription
		}
		_ = s.trigger(plugin.EventUnsubscribe, &c.publisher, &Message{Topic: filter})
	}
	c.replyPacket(ack)
	return nil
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
