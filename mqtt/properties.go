package mqtt

import (
	"bytes"
	"encoding/binary"
	"fmt"

	"github.com/mstgnz/gomqtt/v2/topic"
)

// Property identifiers of MQTT 5, table 2-4.
const (
	propPayloadFormat       = 0x01
	propMessageExpiry       = 0x02
	propContentType         = 0x03
	propResponseTopic       = 0x08
	propCorrelationData     = 0x09
	propSubscriptionID      = 0x0B
	propSessionExpiry       = 0x11
	propAssignedClientID    = 0x12
	propServerKeepAlive     = 0x13
	propAuthMethod          = 0x15
	propAuthData            = 0x16
	propRequestProblemInfo  = 0x17
	propWillDelay           = 0x18
	propRequestResponseInfo = 0x19
	propResponseInfo        = 0x1A
	propServerReference     = 0x1C
	propReasonString        = 0x1F
	propReceiveMaximum      = 0x21
	propTopicAliasMaximum   = 0x22
	propTopicAlias          = 0x23
	propMaximumQoS          = 0x24
	propRetainAvailable     = 0x25
	propUserProperty        = 0x26
	propMaximumPacketSize   = 0x27
	propWildcardsAvailable  = 0x28
	propSubIDsAvailable     = 0x29
	propSharedAvailable     = 0x2A
)

type propertyKind byte

const (
	kindFlag propertyKind = iota + 1 // a byte that is 0 or 1
	kindUint16
	kindUint32
	kindVarint
	kindText
	kindBinary
	kindTextPair
)

// willProperties stands for the properties of a will, which have no packet type of their own.
const willProperties = RESERVED

// packetSet has one bit per packet type.
type packetSet uint16

func in(packetTypes ...byte) packetSet {
	var set packetSet
	for _, t := range packetTypes {
		set |= 1 << t
	}
	return set
}

func (s packetSet) has(packetType byte) bool { return s&(1<<packetType) != 0 }

type propertyRule struct {
	kind    propertyKind
	packets packetSet
	repeats packetSet // packets that may carry it more than once
	notZero bool
}

var (
	inMessage = in(PUBLISH, willProperties)
	inReply   = in(CONNACK, PUBACK, PUBREC, PUBREL, PUBCOMP, SUBACK, UNSUBACK, DISCONNECT, AUTH)
	inAll     = inReply | inMessage | in(CONNECT, SUBSCRIBE, UNSUBSCRIBE)
)

// propertyRules is indexed by the identifier. An entry without a kind does not exist.
var propertyRules = [...]propertyRule{
	propPayloadFormat:       {kind: kindFlag, packets: inMessage},
	propMessageExpiry:       {kind: kindUint32, packets: inMessage},
	propContentType:         {kind: kindText, packets: inMessage},
	propResponseTopic:       {kind: kindText, packets: inMessage},
	propCorrelationData:     {kind: kindBinary, packets: inMessage},
	propSubscriptionID:      {kind: kindVarint, packets: in(PUBLISH, SUBSCRIBE), repeats: in(PUBLISH), notZero: true},
	propSessionExpiry:       {kind: kindUint32, packets: in(CONNECT, CONNACK, DISCONNECT)},
	propAssignedClientID:    {kind: kindText, packets: in(CONNACK)},
	propServerKeepAlive:     {kind: kindUint16, packets: in(CONNACK)},
	propAuthMethod:          {kind: kindText, packets: in(CONNECT, CONNACK, AUTH)},
	propAuthData:            {kind: kindBinary, packets: in(CONNECT, CONNACK, AUTH)},
	propRequestProblemInfo:  {kind: kindFlag, packets: in(CONNECT)},
	propWillDelay:           {kind: kindUint32, packets: in(willProperties)},
	propRequestResponseInfo: {kind: kindFlag, packets: in(CONNECT)},
	propResponseInfo:        {kind: kindText, packets: in(CONNACK)},
	propServerReference:     {kind: kindText, packets: in(CONNACK, DISCONNECT)},
	propReasonString:        {kind: kindText, packets: inReply},
	propReceiveMaximum:      {kind: kindUint16, packets: in(CONNECT, CONNACK), notZero: true},
	propTopicAliasMaximum:   {kind: kindUint16, packets: in(CONNECT, CONNACK)},
	propTopicAlias:          {kind: kindUint16, packets: in(PUBLISH)},
	propMaximumQoS:          {kind: kindFlag, packets: in(CONNACK)},
	propRetainAvailable:     {kind: kindFlag, packets: in(CONNACK)},
	propUserProperty:        {kind: kindTextPair, packets: inAll, repeats: inAll},
	propMaximumPacketSize:   {kind: kindUint32, packets: in(CONNECT, CONNACK), notZero: true},
	propWildcardsAvailable:  {kind: kindFlag, packets: in(CONNACK)},
	propSubIDsAvailable:     {kind: kindFlag, packets: in(CONNACK)},
	propSharedAvailable:     {kind: kindFlag, packets: in(CONNACK)},
}

// Properties are the properties of an MQTT 5 packet or of its will. A zero value means that the
// property is absent; the fields where 0 has a meaning of its own are pointers.
type Properties struct {
	SessionExpiry     *uint32 // seconds
	MessageExpiry     *uint32 // seconds
	WillDelay         uint32  // seconds
	ReceiveMaximum    uint16
	TopicAliasMaximum uint16
	TopicAlias        uint16
	MaximumPacketSize uint32 // of the whole packet
	SubscriptionIDs   []uint32
	AssignedClientID  string
	AuthMethod        *string
	RetainUnavailable bool // Retain Available with the value 0

	// Raw has all other properties in their encoded form and in their order. The broker checks
	// them, but only forwards them (in a message) or ignores them.
	Raw []byte
}

// readProperties reads the length of the properties and the properties. packetType can be
// willProperties.
func readProperties(data []byte, index *int, packetType byte) (Properties, error) {
	var p Properties
	length, err := readVarint(data, index)
	if err != nil {
		return p, err
	}
	if int(length) > len(data)-*index {
		return p, ErrInvalidPacket
	}
	block := data[*index : *index+int(length)]
	*index += len(block)

	var seen uint64 // one bit per identifier
	for at := 0; at < len(block); {
		start := at
		id, err := readVarint(block, &at)
		if err != nil {
			return p, err
		}
		if id >= uint32(len(propertyRules)) || !propertyRules[id].packets.has(packetType) {
			return p, fmt.Errorf("%w: property %#x in packet type %d", ErrInvalidPacket, id, packetType)
		}
		rule := propertyRules[id]
		if seen&(1<<id) != 0 && !rule.repeats.has(packetType) {
			return p, protocolError(fmt.Sprintf("property %#x is there twice", id))
		}
		seen |= 1 << id
		number, text, err := readValue(block, &at, rule.kind)
		if err != nil {
			return p, err
		}
		if id == propTopicAlias && number == 0 { // section 3.3.4 gives it a code of its own
			return p, &reasonError{ReasonTopicAliasInvalid, fmt.Errorf("%w: topic alias 0", ErrInvalidPacket)}
		}
		if (rule.kind == kindFlag && number > 1) || (rule.notZero && number == 0) ||
			(id == propResponseTopic && topic.ValidateName(text) != nil) { // MQTT-3.3.2-14, MQTT-4.7.3-1
			return p, protocolError(fmt.Sprintf("value of property %#x", id))
		}
		if !p.set(id, number, text) {
			p.Raw = append(p.Raw, block[start:at]...)
		}
	}
	if seen&(1<<propAuthData) != 0 && p.AuthMethod == nil {
		return p, protocolError("authentication data without a method")
	}
	return p, nil
}

// readValue returns a number, or the text of a text property. The caller keeps the bytes of the
// other kinds.
func readValue(data []byte, index *int, kind propertyKind) (number uint32, text string, err error) {
	rest := data[*index:]
	switch kind {
	case kindFlag:
		if len(rest) < 1 {
			return 0, "", ErrInvalidPacket
		}
		*index++
		return uint32(rest[0]), "", nil
	case kindUint16:
		if len(rest) < 2 {
			return 0, "", ErrInvalidPacket
		}
		*index += 2
		return uint32(binary.BigEndian.Uint16(rest)), "", nil
	case kindUint32:
		if len(rest) < 4 {
			return 0, "", ErrInvalidPacket
		}
		*index += 4
		return binary.BigEndian.Uint32(rest), "", nil
	case kindVarint:
		number, err = readVarint(data, index)
		return number, "", err
	case kindText:
		text, err = readString(data, index)
		return 0, text, err
	case kindBinary:
		_, err = readBytes(data, index)
		return 0, "", err
	default: // kindTextPair
		if _, err = readString(data, index); err == nil {
			_, err = readString(data, index)
		}
		return 0, "", err
	}
}

// set returns false for a property without a field. The pointers get a copy, because &number would
// cost an allocation for every property that a stranger sends.
func (p *Properties) set(id, number uint32, text string) bool {
	switch id {
	case propSessionExpiry:
		p.SessionExpiry = new(number)
	case propMessageExpiry:
		p.MessageExpiry = new(number)
	case propWillDelay:
		p.WillDelay = number
	case propReceiveMaximum:
		p.ReceiveMaximum = uint16(number) //nolint:gosec // read as two bytes
	case propTopicAliasMaximum:
		p.TopicAliasMaximum = uint16(number) //nolint:gosec // read as two bytes
	case propTopicAlias:
		p.TopicAlias = uint16(number) //nolint:gosec // read as two bytes
	case propMaximumPacketSize:
		p.MaximumPacketSize = number
	case propSubscriptionID:
		p.SubscriptionIDs = append(p.SubscriptionIDs, number)
	case propAssignedClientID:
		p.AssignedClientID = text
	case propAuthMethod:
		p.AuthMethod = new(text)
	case propRetainAvailable:
		p.RetainUnavailable = number == 0
	default:
		return false
	}
	return true
}

func (p *Properties) empty() bool {
	return p.SessionExpiry == nil && p.MessageExpiry == nil && p.WillDelay == 0 && p.ReceiveMaximum == 0 &&
		p.TopicAliasMaximum == 0 && p.TopicAlias == 0 && p.MaximumPacketSize == 0 && len(p.SubscriptionIDs) == 0 &&
		p.AssignedClientID == "" && p.AuthMethod == nil && !p.RetainUnavailable && len(p.Raw) == 0
}

// encode writes the length of the properties and the properties.
func (p *Properties) encode(buf *bytes.Buffer) error {
	var block bytes.Buffer
	put16 := func(id byte, value uint16) {
		if value != 0 {
			block.Write(binary.BigEndian.AppendUint16([]byte{id}, value))
		}
	}
	put32 := func(id byte, value uint32) {
		block.Write(binary.BigEndian.AppendUint32([]byte{id}, value))
	}
	if p.SessionExpiry != nil {
		put32(propSessionExpiry, *p.SessionExpiry)
	}
	if p.MessageExpiry != nil {
		put32(propMessageExpiry, *p.MessageExpiry)
	}
	if p.WillDelay != 0 {
		put32(propWillDelay, p.WillDelay)
	}
	if p.MaximumPacketSize != 0 {
		put32(propMaximumPacketSize, p.MaximumPacketSize)
	}
	put16(propReceiveMaximum, p.ReceiveMaximum)
	put16(propTopicAliasMaximum, p.TopicAliasMaximum)
	put16(propTopicAlias, p.TopicAlias)
	if p.RetainUnavailable {
		block.Write([]byte{propRetainAvailable, 0})
	}
	for _, id := range p.SubscriptionIDs {
		block.WriteByte(propSubscriptionID)
		block.Write(encodeRemainingLength(int(id)))
	}
	if p.AssignedClientID != "" {
		block.WriteByte(propAssignedClientID)
		if err := encodeString(&block, p.AssignedClientID); err != nil {
			return err
		}
	}
	if p.AuthMethod != nil {
		block.WriteByte(propAuthMethod)
		if err := encodeString(&block, *p.AuthMethod); err != nil {
			return err
		}
	}
	block.Write(p.Raw)
	buf.Write(encodeRemainingLength(block.Len()))
	buf.Write(block.Bytes())
	return nil
}

// readVarint reads a variable byte integer. It must have the shortest form (MQTT-1.5.5-1).
func readVarint(data []byte, index *int) (uint32, error) {
	value, width := binary.Uvarint(data[*index:])
	if width <= 0 || width > 4 || (width > 1 && data[*index+width-1] == 0) {
		return 0, ErrInvalidPacket
	}
	*index += width
	return uint32(value), nil //nolint:gosec // four bytes hold 28 bits
}
