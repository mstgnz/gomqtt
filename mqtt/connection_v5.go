package mqtt

import (
	"errors"
	"fmt"
	"math"
	"os"
	"time"
)

const (
	maxTopicAlias = 10             // per client
	neverExpires  = math.MaxUint32 // session expiry in a packet: the session does not end
)

// requested translates the session expiry of a packet. nil means that the client sets no limit.
func requested(seconds *uint32) *uint32 {
	switch {
	case seconds == nil:
		return new(uint32(0)) // absent
	case *seconds == neverExpires:
		return nil
	default:
		return seconds
	}
}

// checkConnectV5 takes over what only an MQTT 5 client can say about its connection.
func (s *Server) checkConnectV5(c *Client, p *Packet) error {
	if p.Properties.AuthMethod != nil {
		return &reasonError{ReasonBadAuthMethod, errors.New("enhanced authentication is not supported")}
	}
	if p.ConnectFlags&flagPassword != 0 && !p.HasUsername() {
		return &reasonError{ReasonBadUsernameOrPassword, errors.New("password without a username")}
	}
	if p.HasWill() && p.WillRetain && !s.config.RetainAvailable { // MQTT-3.2.2-13
		return &reasonError{ReasonRetainNotSupported, errors.New("retained will")}
	}
	c.expiry = requested(p.Properties.SessionExpiry)
	if limit := p.Properties.ReceiveMaximum; limit > 0 {
		c.window = min(c.window, int(limit))
	}
	c.maxPacket = int(p.Properties.MaximumPacketSize)
	c.aliases = make(map[uint16]string)
	c.receiving = make(map[uint16]struct{})
	return nil
}

// welcome returns the properties of CONNACK: the limits of the broker, and what it has decided
// differently from what the client asked for.
func (s *Server) welcome(c *Client, asked *Packet) Properties {
	size := s.config.MaxPacketSize
	p := Properties{
		ReceiveMaximum:    maxInflight,
		TopicAliasMaximum: maxTopicAlias,
		MaximumPacketSize: uint32(min(1+len(encodeRemainingLength(size))+size, math.MaxUint32)), //nolint:gosec // not negative
		RetainUnavailable: !s.config.RetainAvailable,
	}
	if asked.ClientID == "" { // MQTT-3.1.3-7
		p.AssignedClientID = c.id
	}
	limit := int64(s.config.Sessions.Expiry / time.Second)
	if limit > 0 && limit < neverExpires && (c.expiry == nil || int64(*c.expiry) > limit) {
		p.SessionExpiry = new(uint32(limit))
	}
	return p
}

// checkPublishV5 checks what only MQTT 5 has in a PUBLISH packet, and puts the topic in the place of
// its alias.
func (s *Server) checkPublishV5(c *Client, p *Packet) error {
	if len(p.Properties.SubscriptionIDs) > 0 { // MQTT-3.3.4-6
		return protocolError("subscription identifier from a client")
	}
	if p.Retain && !s.config.RetainAvailable { // MQTT-3.2.2-14
		return &reasonError{ReasonRetainNotSupported, errors.New("retained message")}
	}
	if p.Qos > QoS0 { // a message with QoS 1 is answered before the next packet is read
		if _, again := c.receiving[p.MessageID]; !again && len(c.receiving) >= maxInflight { // MQTT-3.3.4-7
			return &reasonError{ReasonReceiveMaximumExceeded, errors.New("too many unfinished messages")}
		}
	}
	alias := p.Properties.TopicAlias
	switch {
	case alias == 0:
	case alias > maxTopicAlias: // MQTT-3.3.2-9
		return &reasonError{ReasonTopicAliasInvalid, fmt.Errorf("topic alias %d", alias)}
	case p.TopicName == "":
		name, ok := c.aliases[alias]
		if !ok {
			return protocolError(fmt.Sprintf("topic alias %d without a topic", alias))
		}
		p.TopicName = name
	default:
		c.aliases[alias] = p.TopicName
	}
	return nil
}

// handleDisconnect returns errDisconnect when the client leaves without its will.
func (s *Server) handleDisconnect(c *Client, p *Packet) error {
	if p.Properties.SessionExpiry != nil {
		expiry := requested(p.Properties.SessionExpiry)
		if c.expiry != nil && *c.expiry == 0 && (expiry == nil || *expiry > 0) {
			return protocolError("DISCONNECT keeps a session that had no expiry")
		}
		c.session.setExpiry(expiry)
	}
	if p.ReturnCode != ReasonSuccess { // MQTT-3.1.2-10
		return fmt.Errorf("client sent DISCONNECT with code %#x", p.ReturnCode)
	}
	return errDisconnect
}

// closeReason returns the code of the DISCONNECT for an error of the reader, and 0 when there is
// nobody or no reason to tell.
func closeReason(err error) byte {
	_, coded := errors.AsType[*reasonError](err)
	switch {
	case coded, errors.Is(err, ErrPacketTooLarge), errors.Is(err, ErrInvalidPacket):
		return reasonOf(err)
	case errors.Is(err, os.ErrDeadlineExceeded):
		return ReasonKeepAliveTimeout
	default:
		return ReasonSuccess
	}
}
