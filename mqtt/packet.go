package mqtt

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"

	"github.com/mstgnz/gomqtt/v2/topic"
)

// MQTT packet types. AUTH exists only in MQTT 5.
const (
	RESERVED    = 0
	CONNECT     = 1
	CONNACK     = 2
	PUBLISH     = 3
	PUBACK      = 4
	PUBREC      = 5
	PUBREL      = 6
	PUBCOMP     = 7
	SUBSCRIBE   = 8
	SUBACK      = 9
	UNSUBSCRIBE = 10
	UNSUBACK    = 11
	PINGREQ     = 12
	PINGRESP    = 13
	DISCONNECT  = 14
	AUTH        = 15
)

// QoS levels
const (
	QoS0 = 0 // At most once
	QoS1 = 1 // At least once
	QoS2 = 2 // Exactly once
)

// Connect return codes
const (
	ConnAccepted                     = 0x00
	ConnRefusedUnacceptableProtocol  = 0x01
	ConnRefusedIdentifierRejected    = 0x02
	ConnRefusedServerUnavailable     = 0x03
	ConnRefusedBadUsernameOrPassword = 0x04
	ConnRefusedNotAuthorized         = 0x05
)

// maxRemainingLength is the largest value of the four byte length field.
const maxRemainingLength = 268_435_455

const (
	protocolLevel  = 4 // MQTT 3.1.1
	protocolLevel5 = 5 // MQTT 5
)

var (
	// ErrInvalidPacket is returned when packet parsing fails
	ErrInvalidPacket = errors.New("invalid MQTT packet")
	// ErrPacketTooLarge is returned for a packet over the size limit
	ErrPacketTooLarge = errors.New("MQTT packet too large")
)

// CONNECT flag bits
const (
	flagReserved     = 0x01
	flagCleanSession = 0x02
	flagWill         = 0x04
	flagWillQoS      = 0x18
	flagWillRetain   = 0x20
	flagPassword     = 0x40
	flagUsername     = 0x80
)

// reservedFlags returns the only allowed low bits of the first byte (MQTT-2.2.2-2).
func reservedFlags(packetType byte) byte {
	switch packetType {
	case PUBREL, SUBSCRIBE, UNSUBSCRIBE:
		return 0x02
	default:
		return 0
	}
}

// SUBSCRIBE option bits of MQTT 5 above the QoS
const (
	optionNoLocal           = 0x04
	optionRetainAsPublished = 0x08
	optionRetainHandling    = 0x30
	optionReserved          = 0xC0
)

// SubscribeOptions are the options that MQTT 5 adds to the QoS of a subscription.
type SubscribeOptions struct {
	NoLocal           bool
	RetainAsPublished bool
	RetainHandling    byte // 0 send retained messages, 1 only for a new subscription, 2 never
}

// Packet represents an MQTT control packet. ProtocolVersion decides its layout: 5 for MQTT 5,
// anything else for MQTT 3.1.1.
type Packet struct {
	// Fixed header
	PacketType byte
	Dup        bool
	Qos        byte
	Retain     bool

	// Variable header fields - common across multiple packet types
	ProtocolName    string
	ProtocolVersion byte
	ConnectFlags    byte
	KeepAlive       uint16
	MessageID       uint16
	ReturnCode      byte       // of CONNACK; in MQTT 5 the reason code of every packet that has one
	Properties      Properties // MQTT 5 only

	// Payload fields
	ClientID       string
	Username       string
	Password       []byte
	WillTopic      string
	WillMessage    []byte
	WillQoS        byte
	WillRetain     bool
	WillProperties Properties // MQTT 5 only
	CleanSession   bool       // Clean Start in MQTT 5

	// For PUBLISH
	TopicName string
	Payload   []byte

	// For SUBSCRIBE/UNSUBSCRIBE
	Topics  []string
	QoSs    []byte             // in SUBACK and the UNSUBACK of MQTT 5 one code per filter
	Options []SubscribeOptions // MQTT 5 only
}

// HasUsername reports whether the CONNECT packet carries a username, even an empty one.
func (p *Packet) HasUsername() bool { return p.ConnectFlags&flagUsername != 0 }

// HasWill reports whether the CONNECT packet carries a will message.
func (p *Packet) HasWill() bool { return p.ConnectFlags&flagWill != 0 }

// NewConnectPacket creates a new CONNECT packet
func NewConnectPacket(clientID string, username string, password []byte, cleanSession bool) *Packet {
	packet := &Packet{
		PacketType:      CONNECT,
		ProtocolName:    "MQTT",
		ProtocolVersion: 4, // MQTT 3.1.1
		ClientID:        clientID,
		CleanSession:    cleanSession,
		KeepAlive:       60, // 60 seconds default
	}

	// Set username and password if provided
	if username != "" {
		packet.Username = username
		if password != nil {
			packet.Password = password
		}
	}

	return packet
}

// NewWillConnectPacket creates a connect packet with a will message
func NewWillConnectPacket(clientID string, willTopic string, willMessage []byte, willQoS byte, willRetain bool) *Packet {
	packet := NewConnectPacket(clientID, "", nil, true)
	packet.WillTopic = willTopic
	packet.WillMessage = willMessage
	packet.WillQoS = willQoS
	packet.WillRetain = willRetain
	return packet
}

// NewPublishPacket creates a new PUBLISH packet
func NewPublishPacket(topic string, payload []byte, qos byte, messageID uint16, dup bool, retain bool) *Packet {
	return &Packet{
		PacketType: PUBLISH,
		TopicName:  topic,
		Payload:    payload,
		Qos:        qos,
		MessageID:  messageID,
		Dup:        dup,
		Retain:     retain,
	}
}

// NewPubAckPacket creates a new PUBACK packet
func NewPubAckPacket(messageID uint16) *Packet {
	return &Packet{
		PacketType: PUBACK,
		MessageID:  messageID,
	}
}

// NewPubRecPacket creates a new PUBREC packet
func NewPubRecPacket(messageID uint16) *Packet {
	return &Packet{
		PacketType: PUBREC,
		MessageID:  messageID,
	}
}

// NewPubRelPacket creates a new PUBREL packet
func NewPubRelPacket(messageID uint16) *Packet {
	return &Packet{
		PacketType: PUBREL,
		MessageID:  messageID,
	}
}

// NewPubCompPacket creates a new PUBCOMP packet
func NewPubCompPacket(messageID uint16) *Packet {
	return &Packet{
		PacketType: PUBCOMP,
		MessageID:  messageID,
	}
}

// NewSubscribePacket creates a new SUBSCRIBE packet
func NewSubscribePacket(topics []string, qos []byte, messageID uint16) *Packet {
	return &Packet{
		PacketType: SUBSCRIBE,
		Topics:     topics,
		QoSs:       qos,
		MessageID:  messageID,
	}
}

// NewSubAckPacket creates a new SUBACK packet
func NewSubAckPacket(messageID uint16, returnCodes []byte) *Packet {
	return &Packet{
		PacketType: SUBACK,
		MessageID:  messageID,
		QoSs:       returnCodes, // Using QoSs field to store return codes
	}
}

// NewUnsubscribePacket creates a new UNSUBSCRIBE packet
func NewUnsubscribePacket(topics []string, messageID uint16) *Packet {
	return &Packet{
		PacketType: UNSUBSCRIBE,
		Topics:     topics,
		MessageID:  messageID,
	}
}

// NewUnsubAckPacket creates a new UNSUBACK packet
func NewUnsubAckPacket(messageID uint16) *Packet {
	return &Packet{
		PacketType: UNSUBACK,
		MessageID:  messageID,
	}
}

// NewPingReqPacket creates a new PINGREQ packet
func NewPingReqPacket() *Packet {
	return &Packet{
		PacketType: PINGREQ,
	}
}

// NewPingRespPacket creates a new PINGRESP packet
func NewPingRespPacket() *Packet {
	return &Packet{
		PacketType: PINGRESP,
	}
}

// NewDisconnectPacket creates a new DISCONNECT packet
func NewDisconnectPacket() *Packet {
	return &Packet{
		PacketType: DISCONNECT,
	}
}

// NewConnAckPacket creates a new CONNACK packet
func NewConnAckPacket(sessionPresent bool, returnCode byte) *Packet {
	packet := &Packet{
		PacketType: CONNACK,
		ReturnCode: returnCode,
	}

	if sessionPresent {
		packet.ConnectFlags = 1 // Bit 0 is the SP (Session Present) flag
	}

	return packet
}

// Encode serializes the packet into bytes ready for transmission
func (p *Packet) Encode() ([]byte, error) {
	var buf bytes.Buffer

	// Write temporary header (will be replaced later when we know the remaining length)
	buf.WriteByte(0) // Placeholder

	// Variable header + payload buffer
	var variableAndPayload bytes.Buffer
	var err error

	// Encode the variable header and payload for each packet type
	switch p.PacketType {
	case CONNECT:
		err = p.encodeConnect(&variableAndPayload)
	case CONNACK:
		err = p.encodeConnAck(&variableAndPayload)
	case PUBLISH:
		err = p.encodePublish(&variableAndPayload)
	case PUBACK, PUBREC, PUBREL, PUBCOMP:
		err = p.encodeAck(&variableAndPayload)
	case SUBSCRIBE:
		err = p.encodeSubscribe(&variableAndPayload)
	case SUBACK:
		err = p.encodeSubAck(&variableAndPayload)
	case UNSUBSCRIBE:
		err = p.encodeUnsubscribe(&variableAndPayload)
	case UNSUBACK:
		err = p.encodeUnsubAck(&variableAndPayload)
	case PINGREQ, PINGRESP:
		// These packets have no variable header or payload
	case DISCONNECT:
		err = p.encodeReason(&variableAndPayload)
	case AUTH:
		if !p.isV5() {
			return nil, errors.New("AUTH needs MQTT 5")
		}
		err = p.encodeReason(&variableAndPayload)
	default:
		return nil, fmt.Errorf("unsupported packet type: %d", p.PacketType)
	}

	if err != nil {
		return nil, err
	}

	// Encode the remaining length
	remainingLength := variableAndPayload.Len()
	if remainingLength > maxRemainingLength {
		return nil, fmt.Errorf("%w: %d bytes", ErrPacketTooLarge, remainingLength)
	}
	remainingLengthBytes := encodeRemainingLength(remainingLength)

	// Now build the final packet
	result := make([]byte, 1+len(remainingLengthBytes)+remainingLength)

	// Fixed header - first byte
	firstByte := p.PacketType << 4

	// Add flags if applicable
	switch p.PacketType {
	case PUBLISH:
		if p.Dup {
			firstByte |= 0x08
		}
		firstByte |= (p.Qos << 1) & 0x06
		if p.Retain {
			firstByte |= 0x01
		}
	case PUBREL, SUBSCRIBE, UNSUBSCRIBE:
		// These packets have the reserved flag bits set to 0,0,1,0
		firstByte |= 0x02
	}

	result[0] = byte(firstByte)

	// Add remaining length
	copy(result[1:], remainingLengthBytes)

	// Add variable header and payload
	copy(result[1+len(remainingLengthBytes):], variableAndPayload.Bytes())

	return result, nil
}

// encodeString writes a UTF-8 string to the buffer in MQTT format (2-byte length + data)
func encodeString(buf *bytes.Buffer, str string) error {
	return encodeBytes(buf, []byte(str))
}

// encodeBytes writes a byte array to the buffer in MQTT format (2-byte length + data)
func encodeBytes(buf *bytes.Buffer, data []byte) error {
	dataLen := len(data)
	if dataLen > 65535 {
		return fmt.Errorf("data too long: %d bytes", dataLen)
	}

	buf.Write(binary.BigEndian.AppendUint16(nil, uint16(dataLen)))
	buf.Write(data)
	return nil
}

func (p *Packet) isV5() bool { return p.ProtocolVersion == protocolLevel5 }

// encodeProperties writes nothing for MQTT 3.1.1.
func (p *Packet) encodeProperties(buf *bytes.Buffer, properties *Properties) error {
	if !p.isV5() {
		return nil
	}
	return properties.encode(buf)
}

// encodeReason writes the reason code and the properties. Both are left out when they say nothing
// and in MQTT 3.1.1.
func (p *Packet) encodeReason(buf *bytes.Buffer) error {
	if !p.isV5() || (p.ReturnCode == ReasonSuccess && p.Properties.empty()) {
		return nil
	}
	buf.WriteByte(p.ReturnCode)
	return p.Properties.encode(buf)
}

// encodeConnect encodes the variable header and payload for CONNECT packets
func (p *Packet) encodeConnect(buf *bytes.Buffer) error {
	// Protocol name
	if err := encodeString(buf, p.ProtocolName); err != nil {
		return err
	}

	// Protocol version
	buf.WriteByte(p.ProtocolVersion)

	// Connect flags
	var connectFlags byte
	if p.CleanSession {
		connectFlags |= 0x02
	}
	if p.WillTopic != "" {
		connectFlags |= 0x04 // Will flag
		connectFlags |= (p.WillQoS & 0x03) << 3
		if p.WillRetain {
			connectFlags |= 0x20
		}
	}
	// Only MQTT 5 allows a password without a username.
	hasPassword := len(p.Password) > 0 && (p.Username != "" || p.isV5())
	if p.Username != "" {
		connectFlags |= 0x80
	}
	if hasPassword {
		connectFlags |= 0x40
	}
	buf.WriteByte(connectFlags)

	// Keep alive
	buf.Write(binary.BigEndian.AppendUint16(nil, p.KeepAlive))
	errs := []error{p.encodeProperties(buf, &p.Properties)}

	// Payload: client ID, will, username, password
	errs = append(errs, encodeString(buf, p.ClientID))
	if p.WillTopic != "" {
		errs = append(errs, p.encodeProperties(buf, &p.WillProperties),
			encodeString(buf, p.WillTopic), encodeBytes(buf, p.WillMessage))
	}
	if p.Username != "" {
		errs = append(errs, encodeString(buf, p.Username))
	}
	if hasPassword {
		errs = append(errs, encodeBytes(buf, p.Password))
	}
	return errors.Join(errs...)
}

// encodeConnAck encodes the variable header for CONNACK packets
func (p *Packet) encodeConnAck(buf *bytes.Buffer) error {
	// Acknowledge flags
	buf.WriteByte(p.ConnectFlags & 0x01) // Session present flag

	// Return code
	buf.WriteByte(p.ReturnCode)

	return p.encodeProperties(buf, &p.Properties)
}

// encodePublish encodes the variable header and payload for PUBLISH packets
func (p *Packet) encodePublish(buf *bytes.Buffer) error {
	// Topic name
	if err := encodeString(buf, p.TopicName); err != nil {
		return err
	}

	// Message ID - only included for QoS > 0
	if p.Qos > 0 {
		buf.Write(binary.BigEndian.AppendUint16(nil, p.MessageID))
	}

	if err := p.encodeProperties(buf, &p.Properties); err != nil {
		return err
	}

	// Payload
	buf.Write(p.Payload)

	return nil
}

// encodeAck encodes PUBACK, PUBREC, PUBREL and PUBCOMP
func (p *Packet) encodeAck(buf *bytes.Buffer) error {
	buf.Write(binary.BigEndian.AppendUint16(nil, p.MessageID))
	return p.encodeReason(buf)
}

// encodeUnsubAck encodes UNSUBACK. Only MQTT 5 has a code per filter.
func (p *Packet) encodeUnsubAck(buf *bytes.Buffer) error {
	if p.isV5() {
		return p.encodeSubAck(buf)
	}
	buf.Write(binary.BigEndian.AppendUint16(nil, p.MessageID))
	return nil
}

// encodeSubscribe encodes the variable header and payload for SUBSCRIBE packets
func (p *Packet) encodeSubscribe(buf *bytes.Buffer) error {
	// Message ID
	buf.Write(binary.BigEndian.AppendUint16(nil, p.MessageID))

	if err := p.encodeProperties(buf, &p.Properties); err != nil {
		return err
	}

	// Payload: topic filters, each with its QoS and options
	for i, topic := range p.Topics {
		if err := encodeString(buf, topic); err != nil {
			return err
		}
		var options byte // QoS 0 if not specified
		if i < len(p.QoSs) {
			options = p.QoSs[i] & 0x03
		}
		if p.isV5() && i < len(p.Options) {
			options |= p.Options[i].encode()
		}
		buf.WriteByte(options)
	}

	return nil
}

func (o SubscribeOptions) encode() byte {
	bits := (o.RetainHandling << 4) & optionRetainHandling
	if o.NoLocal {
		bits |= optionNoLocal
	}
	if o.RetainAsPublished {
		bits |= optionRetainAsPublished
	}
	return bits
}

// encodeSubAck encodes the variable header and payload for SUBACK packets
func (p *Packet) encodeSubAck(buf *bytes.Buffer) error {
	// Message ID
	buf.Write(binary.BigEndian.AppendUint16(nil, p.MessageID))
	if err := p.encodeProperties(buf, &p.Properties); err != nil {
		return err
	}

	// Payload: return codes
	buf.Write(p.QoSs) // Using QoSs field to store return codes

	return nil
}

// encodeUnsubscribe encodes the variable header and payload for UNSUBSCRIBE packets
func (p *Packet) encodeUnsubscribe(buf *bytes.Buffer) error {
	// Message ID
	buf.Write(binary.BigEndian.AppendUint16(nil, p.MessageID))

	if err := p.encodeProperties(buf, &p.Properties); err != nil {
		return err
	}

	// Payload: topic filters
	for _, topic := range p.Topics {
		if err := encodeString(buf, topic); err != nil {
			return err
		}
	}

	return nil
}

// encodeRemainingLength encodes the remaining length according to the MQTT variable length spec
func encodeRemainingLength(length int) []byte {
	var result []byte

	for {
		digit := byte(length % 128) //nolint:gosec // below 128
		length = length / 128

		if length > 0 {
			digit = digit | 0x80
		}

		result = append(result, digit)

		if length == 0 {
			break
		}
	}

	return result
}

// ReadPacket reads one MQTT 3.1.1 packet of any size that the protocol allows.
func ReadPacket(reader io.Reader) (*Packet, error) {
	return ReadPacketLimit(reader, maxRemainingLength, protocolLevel)
}

// ReadPacketLimit reads one packet and refuses a larger one before it allocates memory for it.
// maxSize counts the bytes after the fixed header. version is the protocol level of the
// connection; a CONNECT packet carries its own.
func ReadPacketLimit(reader io.Reader, maxSize int, version byte) (*Packet, error) {
	// Read the first byte (control header)
	var header [1]byte
	if _, err := io.ReadFull(reader, header[:]); err != nil {
		return nil, err
	}

	// Extract packet type and flags
	packetType := header[0] >> 4
	flags := header[0] & 0x0F

	// Read the remaining length
	remainingLength, shortest, err := readRemainingLength(reader)
	if err != nil {
		return nil, err
	}
	if !shortest && version == protocolLevel5 { // MQTT-1.5.5-1
		return nil, fmt.Errorf("%w: length with needless bytes", ErrInvalidPacket)
	}

	if remainingLength > maxSize {
		return nil, fmt.Errorf("%w: %d bytes, limit %d", ErrPacketTooLarge, remainingLength, maxSize)
	}
	if packetType != PUBLISH && flags != reservedFlags(packetType) {
		return nil, fmt.Errorf("%w: reserved flags %#x in packet type %d", ErrInvalidPacket, flags, packetType)
	}

	// The buffer grows with the data that arrives, not with the length the client claims.
	var body bytes.Buffer
	if _, err := io.CopyN(&body, reader, int64(remainingLength)); err != nil {
		if errors.Is(err, io.EOF) {
			err = io.ErrUnexpectedEOF
		}
		return nil, err
	}
	buf := body.Bytes()

	packet := &Packet{PacketType: packetType, ProtocolVersion: version}

	// Parse according to packet type
	switch packetType {
	case CONNECT:
		_, err := parseConnect(packet, buf, flags)
		if err == nil && packet.isV5() && !shortest {
			err = fmt.Errorf("%w: length with needless bytes", ErrInvalidPacket)
		}
		if err != nil && packet.isV5() {
			err = &connectErrorV5{err}
		}
		if err != nil {
			return nil, err
		}
		return packet, nil
	case CONNACK:
		return parseConnAck(packet, buf, flags)
	case PUBLISH:
		packet.Dup = (flags & 0x08) > 0
		packet.Qos = (flags & 0x06) >> 1
		packet.Retain = (flags & 0x01) > 0
		return parsePublish(packet, buf)
	case PUBACK, PUBREC, PUBREL, PUBCOMP:
		return parseAck(packet, buf)
	case SUBSCRIBE:
		return parseSubscribe(packet, buf, flags)
	case SUBACK:
		return parseSubAck(packet, buf, flags)
	case UNSUBSCRIBE:
		return parseUnsubscribe(packet, buf, flags)
	case UNSUBACK:
		return parseUnsubAck(packet, buf)
	case PINGREQ, PINGRESP:
		// These packets have no variable header or payload
		if len(buf) > 0 {
			return nil, ErrInvalidPacket
		}
		return packet, nil
	case DISCONNECT:
		return parseReason(packet, buf)
	case AUTH:
		if packet.isV5() {
			return parseReason(packet, buf)
		}
	}
	return nil, &reasonError{ReasonMalformedPacket, fmt.Errorf("unknown packet type: %d", packetType)}
}

// readRemainingLength reads the remaining length field from the reader. shortest is false when
// the length has more bytes than it needs.
func readRemainingLength(reader io.Reader) (length int, shortest bool, err error) {
	var result int
	multiplier := 1
	var encodedByte byte

	for i := 0; i < 4; i++ {
		// Read the next byte
		if err := binary.Read(reader, binary.BigEndian, &encodedByte); err != nil {
			return 0, false, err
		}

		// Add to the result
		result += int(encodedByte&0x7F) * multiplier
		multiplier *= 128

		// Check if we're done
		if (encodedByte & 0x80) == 0 {
			shortest = i == 0 || encodedByte != 0
			break
		}

		// If we've read 4 bytes and the last one has continuation bit set, it's invalid
		if i == 3 && (encodedByte&0x80) != 0 {
			return 0, false, ErrInvalidPacket
		}
	}

	return result, shortest, nil
}

// readString reads a UTF-8 string in MQTT format (2-byte length + data). Ill-formed text is an
// error, so that no text field of any packet can carry it.
func readString(data []byte, index *int) (string, error) {
	if len(data) < *index+2 {
		return "", ErrInvalidPacket
	}

	length := int(binary.BigEndian.Uint16(data[*index : *index+2]))
	*index += 2

	if len(data) < *index+length {
		return "", ErrInvalidPacket
	}

	str := string(data[*index : *index+length])
	*index += length
	if !topic.ValidText(str) {
		return "", fmt.Errorf("%w: text is not UTF-8 or contains U+0000", ErrInvalidPacket)
	}

	return str, nil
}

// readBytes reads a byte array in MQTT format (2-byte length + data)
func readBytes(data []byte, index *int) ([]byte, error) {
	if len(data) < *index+2 {
		return nil, ErrInvalidPacket
	}

	length := int(binary.BigEndian.Uint16(data[*index : *index+2]))
	*index += 2

	if len(data) < *index+length {
		return nil, ErrInvalidPacket
	}

	bytes := data[*index : *index+length]
	*index += length

	return bytes, nil
}

// parseConnect parses a CONNECT packet
func parseConnect(packet *Packet, data []byte, flags byte) (*Packet, error) {
	if len(data) < 10 { // Minimum length for a Connect packet
		return nil, ErrInvalidPacket
	}

	index := 0

	// Protocol name
	protocolName, err := readString(data, &index)
	if err != nil {
		return nil, err
	}
	packet.ProtocolName = protocolName

	// Protocol version
	if index >= len(data) {
		return nil, ErrInvalidPacket
	}
	packet.ProtocolVersion = data[index]
	index++
	if packet.ProtocolVersion != protocolLevel && !packet.isV5() {
		// Another level has another layout. The server answers it with CONNACK 0x01.
		return packet, nil
	}

	// Connect flags
	if index >= len(data) {
		return nil, ErrInvalidPacket
	}
	connectFlags := data[index]
	packet.ConnectFlags = connectFlags
	index++

	// Parse connect flags
	packet.CleanSession = connectFlags&flagCleanSession != 0
	willFlag := connectFlags&flagWill != 0
	willQoS := (connectFlags & flagWillQoS) >> 3
	willRetain := connectFlags&flagWillRetain != 0
	passwordFlag := connectFlags&flagPassword != 0
	usernameFlag := connectFlags&flagUsername != 0
	if protocolName != "MQTT" ||
		connectFlags&flagReserved != 0 || // MQTT-3.1.2-3
		willQoS > QoS2 || // MQTT-3.1.2-14
		(!willFlag && (willQoS != 0 || willRetain)) || // MQTT-3.1.2-13, MQTT-3.1.2-15
		(passwordFlag && !usernameFlag && !packet.isV5()) { // MQTT-3.1.2-22 of 3.1.1
		return nil, fmt.Errorf("%w: CONNECT flags %#x", ErrInvalidPacket, connectFlags)
	}

	// Keep alive
	if index+2 > len(data) {
		return nil, ErrInvalidPacket
	}
	packet.KeepAlive = binary.BigEndian.Uint16(data[index : index+2])
	index += 2
	if packet.isV5() {
		if packet.Properties, err = readProperties(data, &index, CONNECT); err != nil {
			return nil, err
		}
	}

	// Client ID
	clientID, err := readString(data, &index)
	if err != nil {
		return nil, err
	}
	packet.ClientID = clientID

	// Will
	if willFlag {
		if packet.isV5() {
			if packet.WillProperties, err = readProperties(data, &index, willProperties); err != nil {
				return nil, err
			}
		}
		willTopic, err := readString(data, &index)
		if err != nil {
			return nil, err
		}
		packet.WillTopic = willTopic

		willMessage, err := readBytes(data, &index)
		if err != nil {
			return nil, err
		}
		packet.WillMessage = willMessage
		packet.WillQoS = byte(willQoS)
		packet.WillRetain = willRetain
	}

	// Username
	if usernameFlag {
		username, err := readString(data, &index)
		if err != nil {
			return nil, err
		}
		packet.Username = username
	}

	// Password
	if passwordFlag {
		password, err := readBytes(data, &index)
		if err != nil {
			return nil, err
		}
		packet.Password = password
	}
	if index != len(data) {
		return nil, ErrInvalidPacket
	}

	return packet, nil
}

// parseConnAck parses a CONNACK packet
func parseConnAck(packet *Packet, data []byte, flags byte) (*Packet, error) {
	if packet.isV5() {
		if len(data) < 3 || data[0] > 1 { // bits 7-1 are reserved
			return nil, ErrInvalidPacket
		}
		if !validReason(CONNACK, data[1]) || (data[0] == 1 && data[1] != ReasonSuccess) { // MQTT-3.2.2-6
			return nil, protocolError(fmt.Sprintf("CONNACK code %#x", data[1]))
		}
		packet.ConnectFlags, packet.ReturnCode = data[0], data[1]
		return parseRest(packet, data, 2)
	}
	if len(data) != 2 || data[0] > 1 || // bits 7-1 are reserved
		data[1] > ConnRefusedNotAuthorized ||
		(data[0] == 1 && data[1] != ConnAccepted) { // MQTT-3.2.2-4
		return nil, ErrInvalidPacket
	}

	packet.ConnectFlags = data[0] // Session present flag
	packet.ReturnCode = data[1]

	return packet, nil
}

// parsePublish parses a PUBLISH packet
func parsePublish(packet *Packet, data []byte) (*Packet, error) {
	if len(data) < 2 || packet.Qos > QoS2 || (packet.Qos == QoS0 && packet.Dup) { // MQTT-3.3.1-2, MQTT-3.3.1-4
		return nil, ErrInvalidPacket
	}

	index := 0

	// Topic name
	topicName, err := readString(data, &index)
	if err != nil {
		return nil, err
	}
	packet.TopicName = topicName

	// Message ID (only for QoS > 0)
	if packet.Qos > 0 {
		if index+2 > len(data) {
			return nil, ErrInvalidPacket
		}
		packet.MessageID = binary.BigEndian.Uint16(data[index : index+2])
		index += 2
		if packet.MessageID == 0 { // MQTT-2.3.1-1
			return nil, ErrInvalidPacket
		}
	}

	if packet.isV5() {
		if packet.Properties, err = readProperties(data, &index, PUBLISH); err != nil {
			return nil, err
		}
		if topicName == "" && packet.Properties.TopicAlias == 0 {
			return nil, protocolError("PUBLISH without a topic and an alias")
		}
	}

	// Payload
	if index < len(data) {
		packet.Payload = data[index:]
	} else {
		packet.Payload = []byte{}
	}

	return packet, nil
}

// parseAck parses PUBACK, PUBREC, PUBREL and PUBCOMP
func parseAck(packet *Packet, data []byte) (*Packet, error) {
	if len(data) < 2 {
		return nil, ErrInvalidPacket
	}
	packet.MessageID = binary.BigEndian.Uint16(data)
	if packet.isV5() && packet.MessageID == 0 { // MQTT-2.2.1-3
		return nil, ErrInvalidPacket
	}
	return parseReason(packet, data[2:])
}

// parseReason reads the reason code and the properties. Each of them may be absent. MQTT 3.1.1 has
// neither.
func parseReason(packet *Packet, data []byte) (*Packet, error) {
	if len(data) == 0 {
		return packet, nil
	}
	if !packet.isV5() {
		return nil, ErrInvalidPacket
	}
	packet.ReturnCode = data[0]
	if !validReason(packet.PacketType, packet.ReturnCode) {
		return nil, protocolError(fmt.Sprintf("reason code %#x in packet type %d", packet.ReturnCode, packet.PacketType))
	}
	if len(data) == 1 {
		return packet, nil
	}
	return parseRest(packet, data, 1)
}

// parseRest reads the properties of a packet that ends with them.
func parseRest(packet *Packet, data []byte, index int) (*Packet, error) {
	var err error
	if packet.Properties, err = readProperties(data, &index, packet.PacketType); err != nil {
		return nil, err
	}
	if index != len(data) {
		return nil, ErrInvalidPacket
	}
	return packet, nil
}

// parseUnsubAck parses an UNSUBACK packet
func parseUnsubAck(packet *Packet, data []byte) (*Packet, error) {
	if packet.isV5() {
		return parseCodes(packet, data)
	}
	if len(data) != 2 {
		return nil, ErrInvalidPacket
	}
	packet.MessageID = binary.BigEndian.Uint16(data)
	return packet, nil
}

// parseCodes parses the SUBACK and UNSUBACK of MQTT 5
func parseCodes(packet *Packet, data []byte) (*Packet, error) {
	if len(data) < 2 {
		return nil, ErrInvalidPacket
	}
	packet.MessageID = binary.BigEndian.Uint16(data)
	index := 2
	var err error
	if packet.Properties, err = readProperties(data, &index, packet.PacketType); err != nil {
		return nil, err
	}
	packet.QoSs = data[index:]
	if packet.MessageID == 0 || len(packet.QoSs) == 0 {
		return nil, ErrInvalidPacket
	}
	for _, code := range packet.QoSs {
		if !validReason(packet.PacketType, code) {
			return nil, protocolError(fmt.Sprintf("reason code %#x in packet type %d", code, packet.PacketType))
		}
	}
	return packet, nil
}

// parseSubscribe parses a SUBSCRIBE packet
func parseSubscribe(packet *Packet, data []byte, flags byte) (*Packet, error) {
	if len(data) < 2 { // At least message ID
		return nil, ErrInvalidPacket
	}

	index := 0

	// Message ID
	packet.MessageID = binary.BigEndian.Uint16(data[index : index+2])
	index += 2

	if packet.isV5() {
		var err error
		if packet.Properties, err = readProperties(data, &index, SUBSCRIBE); err != nil {
			return nil, err
		}
	}

	// Topic filters and QoS
	var topics []string
	var qos []byte

	for index < len(data) {
		// Topic filter
		topicFilter, err := readString(data, &index)
		if err != nil {
			return nil, err
		}
		topics = append(topics, topicFilter)

		// QoS
		if index >= len(data) {
			return nil, ErrInvalidPacket
		}
		bits := data[index]
		index++
		if packet.isV5() {
			options, err := readOptions(bits)
			if err != nil {
				return nil, err
			}
			packet.Options = append(packet.Options, options)
			bits &= 0x03
		}
		if bits > QoS2 { // MQTT-3.8.3-4
			return nil, ErrInvalidPacket
		}
		qos = append(qos, bits)
	}
	if packet.MessageID == 0 { // MQTT-2.3.1-1
		return nil, ErrInvalidPacket
	}
	if len(topics) == 0 { // MQTT-3.8.3-3
		return nil, protocolError("SUBSCRIBE without a filter")
	}

	packet.Topics = topics
	packet.QoSs = qos

	return packet, nil
}

// readOptions reads and checks the options byte of MQTT 5. The caller takes the QoS from it.
func readOptions(bits byte) (SubscribeOptions, error) {
	options := SubscribeOptions{
		NoLocal:           bits&optionNoLocal != 0,
		RetainAsPublished: bits&optionRetainAsPublished != 0,
		RetainHandling:    (bits & optionRetainHandling) >> 4,
	}
	if bits&optionReserved != 0 { // MQTT-3.8.3-5
		return options, ErrInvalidPacket
	}
	if bits&0x03 > QoS2 || options.RetainHandling > 2 {
		return options, protocolError(fmt.Sprintf("subscription options %#x", bits))
	}
	return options, nil
}

// parseSubAck parses a SUBACK packet
func parseSubAck(packet *Packet, data []byte, flags byte) (*Packet, error) {
	if packet.isV5() {
		return parseCodes(packet, data)
	}
	if len(data) < 3 { // Message ID and one return code
		return nil, ErrInvalidPacket
	}

	packet.MessageID = binary.BigEndian.Uint16(data[0:2])

	// Return codes
	packet.QoSs = data[2:] // Using QoSs field to store return codes
	for _, code := range packet.QoSs {
		if code > QoS2 && code != subscribeFailure { // MQTT-3.9.3-2
			return nil, ErrInvalidPacket
		}
	}

	return packet, nil
}

// parseUnsubscribe parses an UNSUBSCRIBE packet
func parseUnsubscribe(packet *Packet, data []byte, flags byte) (*Packet, error) {
	if len(data) < 2 { // At least message ID
		return nil, ErrInvalidPacket
	}

	index := 0

	// Message ID
	packet.MessageID = binary.BigEndian.Uint16(data[index : index+2])
	index += 2

	if packet.isV5() {
		var err error
		if packet.Properties, err = readProperties(data, &index, UNSUBSCRIBE); err != nil {
			return nil, err
		}
	}

	// Topic filters
	var topics []string

	for index < len(data) {
		// Topic filter
		topicFilter, err := readString(data, &index)
		if err != nil {
			return nil, err
		}
		topics = append(topics, topicFilter)
	}
	if packet.MessageID == 0 { // MQTT-2.3.1-1
		return nil, ErrInvalidPacket
	}
	if len(topics) == 0 { // MQTT-3.10.3-2
		return nil, protocolError("UNSUBSCRIBE without a filter")
	}

	packet.Topics = topics

	return packet, nil
}
