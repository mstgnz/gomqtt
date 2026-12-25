package mqtt

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"reflect"
	"slices"
	"strings"
	"testing"
)

func readV5(data []byte) (*Packet, error) {
	return ReadPacketLimit(bytes.NewReader(data), maxRemainingLength, protocolLevel5)
}

// frame puts a fixed header before the body.
func frame(packetType byte, body ...byte) []byte {
	return slices.Concat([]byte{packetType<<4 | reservedFlags(packetType)}, encodeRemainingLength(len(body)), body)
}

// packetsV5 has each packet of MQTT 5, with and without what it may leave out.
func packetsV5() []*Packet {
	userProperty := []byte{propUserProperty, 0, 1, 'k', 0, 1, 'v'}
	connect := NewConnectPacket("c", "ann", []byte("secret"), true)
	connect.Properties = Properties{
		SessionExpiry: new(uint32(0)), ReceiveMaximum: 10, TopicAliasMaximum: 5, MaximumPacketSize: 1000,
		AuthMethod: new(""), Raw: userProperty,
	}
	will := NewWillConnectPacket("c", "will", []byte("gone"), QoS2, true)
	will.WillProperties = Properties{WillDelay: 7, MessageExpiry: new(uint32(9)), Raw: []byte{propPayloadFormat, 1}}
	tokenOnly := NewConnectPacket("c", "", nil, true)
	tokenOnly.Password = []byte("token")

	connAck := NewConnAckPacket(true, ReasonSuccess)
	connAck.Properties = Properties{AssignedClientID: "auto", RetainUnavailable: true, Raw: []byte{propMaximumQoS, 1}}

	publish := NewPublishPacket("a/b", []byte("x"), QoS2, 7, true, false)
	publish.Properties = Properties{
		SubscriptionIDs: []uint32{1, 128, maxRemainingLength},
		Raw:             slices.Concat(userProperty, []byte{propContentType, 0, 1, 't', propCorrelationData, 0, 1, 0xFF}, userProperty),
	}
	alias := NewPublishPacket("", []byte("x"), QoS0, 0, false, true)
	alias.Properties.TopicAlias = 3

	subscribe := NewSubscribePacket([]string{"a/#", "+"}, []byte{QoS1, QoS2}, 3)
	subscribe.Properties.SubscriptionIDs = []uint32{5}
	subscribe.Options = []SubscribeOptions{{NoLocal: true, RetainHandling: 2}, {RetainAsPublished: true, RetainHandling: 1}}

	refused := NewPubRecPacket(1)
	refused.ReturnCode = ReasonNotAuthorized
	explained := NewPubAckPacket(1)
	explained.Properties.Raw = []byte{propReasonString, 0, 1, 'r'}
	unsubAck := NewUnsubAckPacket(4)
	unsubAck.QoSs = []byte{ReasonSuccess, ReasonNoSubscriptionExisted}
	disconnect := NewDisconnectPacket()
	disconnect.ReturnCode = ReasonDisconnectWithWill
	disconnect.Properties.SessionExpiry = new(uint32(60))
	auth := &Packet{PacketType: AUTH, ReturnCode: ReasonContinueAuthentication}
	auth.Properties = Properties{AuthMethod: new("SCRAM"), Raw: []byte{propAuthData, 0, 1, 1}}

	packets := []*Packet{
		connect, will, tokenOnly, connAck, NewConnAckPacket(false, ReasonBadAuthMethod),
		publish, alias, NewPublishPacket("a", nil, QoS0, 0, false, false),
		NewPubAckPacket(1), NewPubRecPacket(1), NewPubRelPacket(1), NewPubCompPacket(1), refused, explained,
		subscribe, NewSubAckPacket(3, []byte{ReasonGrantedQoS1, ReasonQuotaExceeded}),
		NewUnsubscribePacket([]string{"a/#", "+"}, 4), unsubAck,
		NewPingReqPacket(), NewPingRespPacket(), NewDisconnectPacket(), disconnect, auth,
	}
	for _, p := range packets {
		p.ProtocolVersion = protocolLevel5
	}
	return packets
}

func TestPacketsV5SurviveWritingAndReading(t *testing.T) {
	seen := map[byte]bool{}
	for _, p := range packetsV5() {
		encoded := encode(t, p)
		got, err := readV5(encoded)
		if err != nil {
			t.Errorf("type %d: %x: %v", p.PacketType, encoded, err)
			continue
		}
		seen[p.PacketType] = true
		if again := encode(t, got); !bytes.Equal(again, encoded) {
			t.Errorf("type %d: %x became %x", p.PacketType, encoded, again)
		}
		if !reflect.DeepEqual(got.Properties, p.Properties) || !reflect.DeepEqual(got.WillProperties, p.WillProperties) ||
			got.ReturnCode != p.ReturnCode || !bytes.Equal(got.Password, p.Password) || !bytes.Equal(got.QoSs, p.QoSs) {
			t.Errorf("type %d: %+v became %+v", p.PacketType, p, got)
		}
	}
	if len(seen) != AUTH {
		t.Errorf("%d packet types were tested, MQTT 5 has %d", len(seen), AUTH)
	}
}

// The bytes come from the layout in the standard, not from Encode.
func TestLayoutV5(t *testing.T) {
	for name, test := range map[string]struct {
		packet *Packet
		want   []byte
	}{
		"success is left out": {&Packet{PacketType: PUBACK, MessageID: 1}, []byte{0x40, 2, 0, 1}},
		"error code":          {&Packet{PacketType: PUBACK, MessageID: 1, ReturnCode: 0x87}, []byte{0x40, 4, 0, 1, 0x87, 0}},
		"disconnect":          {&Packet{PacketType: DISCONNECT}, []byte{0xE0, 0}},
		"publish":             {&Packet{PacketType: PUBLISH, TopicName: "a", Payload: []byte("x")}, []byte{0x30, 5, 0, 1, 'a', 0, 'x'}},
		"publish with expiry": {
			&Packet{PacketType: PUBLISH, TopicName: "a", Qos: 1, MessageID: 2, Properties: Properties{MessageExpiry: new(uint32(3))}},
			[]byte{0x32, 11, 0, 1, 'a', 0, 2, 5, 2, 0, 0, 0, 3},
		},
		"subscribe": {
			&Packet{PacketType: SUBSCRIBE, MessageID: 1, Topics: []string{"a"}, QoSs: []byte{1}, Options: []SubscribeOptions{{true, true, 2}}},
			[]byte{0x82, 7, 0, 1, 0, 0, 1, 'a', 0x2D},
		},
	} {
		test.packet.ProtocolVersion = protocolLevel5
		if got := encode(t, test.packet); !bytes.Equal(got, test.want) {
			t.Errorf("%s: %x, want %x", name, got, test.want)
		}
	}
}

// A 3.1.1 connection never sees the fields of MQTT 5.
func TestV5FieldsStayOutOf311(t *testing.T) {
	for _, p := range packetsV5() {
		if p.PacketType == CONNECT || p.PacketType == CONNACK || p.PacketType == SUBACK {
			continue // the version or the codes are part of the packet itself
		}
		p.ProtocolVersion = protocolLevel
		encoded, err := p.Encode()
		plain := *p
		plain.Properties, plain.Options, plain.ReturnCode = Properties{}, nil, 0
		if p.PacketType == AUTH {
			if err == nil {
				t.Error("AUTH was written for MQTT 3.1.1")
			}
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		if want := encode(t, &plain); !bytes.Equal(encoded, want) {
			t.Errorf("type %d: %x, want %x", p.PacketType, encoded, want)
		}
		if _, err := ReadPacket(bytes.NewReader(encoded)); err != nil {
			t.Errorf("type %d: %x: %v", p.PacketType, encoded, err)
		}
	}
}

// Valid packets as bytes from the standard, so that a mistake that Encode and the reader share
// does not hide.
func TestReadLayoutV5(t *testing.T) {
	const v5 = protocolLevel5
	connectHead := []byte{0, 4, 'M', 'Q', 'T', 'T', 5}
	for name, test := range map[string]struct {
		data []byte
		want Packet
	}{
		"code without a property length": {
			frame(PUBACK, 0, 1, 0x10),
			Packet{PacketType: PUBACK, MessageID: 1, ReturnCode: ReasonNoMatchingSubscribers},
		},
		"PUBREL, code only":     {frame(PUBREL, 0, 1, 0x92), Packet{PacketType: PUBREL, MessageID: 1, ReturnCode: ReasonPacketIDNotFound}},
		"DISCONNECT, code only": {frame(DISCONNECT, 4), Packet{PacketType: DISCONNECT, ReturnCode: ReasonDisconnectWithWill}},
		"AUTH without a body":   {frame(AUTH), Packet{PacketType: AUTH}},
		"will properties": {
			frame(CONNECT, slices.Concat(connectHead, []byte{
				0x06, 0, 9, // flags, keep alive
				5, 0x11, 0xFF, 0xFF, 0xFF, 0xFF, 0, 1, 'c', // properties, client ID
				5, 0x18, 0, 0, 0, 7, 0, 1, 't', 0, 1, 'm', // will properties, topic, payload
			})...),
			Packet{
				PacketType: CONNECT, ProtocolName: "MQTT", ConnectFlags: 0x06, KeepAlive: 9, ClientID: "c", CleanSession: true,
				WillTopic: "t", WillMessage: []byte("m"),
				Properties: Properties{SessionExpiry: new(uint32(0xFFFFFFFF))}, WillProperties: Properties{WillDelay: 7},
			},
		},
		"password without a username, topic alias maximum 0": {
			frame(CONNECT, slices.Concat(connectHead, []byte{0x42, 0, 0, 3, 0x22, 0, 0, 0, 1, 'c', 0, 1, 'p'})...),
			Packet{PacketType: CONNECT, ProtocolName: "MQTT", ConnectFlags: 0x42, ClientID: "c", CleanSession: true, Password: []byte("p")},
		},
		"each option alone": {
			frame(SUBSCRIBE, 0, 1, 0, 0, 1, 'a', 0x04, 0, 1, 'b', 0x08, 0, 1, 'c', 0x10, 0, 1, 'd', 0x02),
			Packet{
				PacketType: SUBSCRIBE, MessageID: 1, Topics: []string{"a", "b", "c", "d"}, QoSs: []byte{0, 0, 0, 2},
				Options: []SubscribeOptions{{NoLocal: true}, {RetainAsPublished: true}, {RetainHandling: 1}, {}},
			},
		},
		"UNSUBACK": {
			frame(UNSUBACK, 0, 1, 0, 0, 0x11),
			Packet{PacketType: UNSUBACK, MessageID: 1, QoSs: []byte{ReasonSuccess, ReasonNoSubscriptionExisted}},
		},
	} {
		test.want.ProtocolVersion = v5
		got, err := readV5(test.data)
		if err != nil {
			t.Errorf("%s: %v", name, err)
		} else if !reflect.DeepEqual(*got, test.want) {
			t.Errorf("%s: %+v, want %+v", name, *got, test.want)
		}
	}
}

// examples has a valid value for each type of table 2-4.
var examples = map[string][]byte{
	"byte": {1}, "varint": {1}, "two": {0, 1}, "four": {0, 0, 0, 1},
	"text": {0, 1, 'x'}, "binary": {0, 1, 0xFF}, "pair": {0, 1, 'x', 0, 1, 'y'},
}

// propertiesOfTheStandard is table 2-4, written again on purpose: the type, then the packets.
// W stands for a will.
var propertiesOfTheStandard = map[byte]string{
	0x01: "byte PUBLISH W", 0x02: "four PUBLISH W", 0x03: "text PUBLISH W", 0x08: "text PUBLISH W",
	0x09: "binary PUBLISH W", 0x0B: "varint PUBLISH SUBSCRIBE", 0x11: "four CONNECT CONNACK DISCONNECT",
	0x12: "text CONNACK", 0x13: "two CONNACK", 0x15: "text CONNECT CONNACK AUTH", 0x16: "binary CONNECT CONNACK AUTH",
	0x17: "byte CONNECT", 0x18: "four W", 0x19: "byte CONNECT", 0x1A: "text CONNACK", 0x1C: "text CONNACK DISCONNECT",
	0x1F: "text CONNACK PUBACK PUBREC PUBREL PUBCOMP SUBACK UNSUBACK DISCONNECT AUTH",
	0x21: "two CONNECT CONNACK", 0x22: "two CONNECT CONNACK", 0x23: "two PUBLISH", 0x24: "byte CONNACK", 0x25: "byte CONNACK",
	0x26: "pair CONNECT CONNACK PUBLISH W PUBACK PUBREC PUBREL PUBCOMP SUBSCRIBE SUBACK UNSUBSCRIBE UNSUBACK DISCONNECT AUTH",
	0x27: "four CONNECT CONNACK", 0x28: "byte CONNACK", 0x29: "byte CONNACK", 0x2A: "byte CONNACK",
}

// reasonsOfTheStandard is table 2-6, also written again.
var reasonsOfTheStandard = map[byte]string{
	0x00: "CONNACK PUBACK PUBREC PUBREL PUBCOMP UNSUBACK AUTH DISCONNECT SUBACK", 0x01: "SUBACK", 0x02: "SUBACK",
	0x04: "DISCONNECT", 0x10: "PUBACK PUBREC", 0x11: "UNSUBACK", 0x18: "AUTH", 0x19: "AUTH",
	0x80: "CONNACK PUBACK PUBREC SUBACK UNSUBACK DISCONNECT", 0x81: "CONNACK DISCONNECT", 0x82: "CONNACK DISCONNECT",
	0x83: "CONNACK PUBACK PUBREC SUBACK UNSUBACK DISCONNECT", 0x84: "CONNACK", 0x85: "CONNACK", 0x86: "CONNACK",
	0x87: "CONNACK PUBACK PUBREC SUBACK UNSUBACK DISCONNECT", 0x88: "CONNACK", 0x89: "CONNACK DISCONNECT",
	0x8A: "CONNACK", 0x8B: "DISCONNECT", 0x8C: "CONNACK DISCONNECT", 0x8D: "DISCONNECT", 0x8E: "DISCONNECT",
	0x8F: "SUBACK UNSUBACK DISCONNECT", 0x90: "CONNACK PUBACK PUBREC DISCONNECT", 0x91: "PUBACK PUBREC SUBACK UNSUBACK",
	0x92: "PUBREL PUBCOMP", 0x93: "DISCONNECT", 0x94: "DISCONNECT", 0x95: "CONNACK DISCONNECT", 0x96: "DISCONNECT",
	0x97: "CONNACK PUBACK PUBREC SUBACK DISCONNECT", 0x98: "DISCONNECT", 0x99: "CONNACK PUBACK PUBREC DISCONNECT",
	0x9A: "CONNACK DISCONNECT", 0x9B: "CONNACK DISCONNECT", 0x9C: "CONNACK DISCONNECT", 0x9D: "CONNACK DISCONNECT",
	0x9E: "SUBACK DISCONNECT", 0x9F: "CONNACK DISCONNECT", 0xA0: "DISCONNECT", 0xA1: "SUBACK DISCONNECT", 0xA2: "SUBACK DISCONNECT",
}

func TestEveryReasonInEveryPacket(t *testing.T) {
	for code := range 256 {
		for packetType, name := range packetNames {
			want := slices.Contains(strings.Fields(reasonsOfTheStandard[byte(code)]), name)
			if got := validReason(byte(packetType), byte(code)); got != want {
				t.Errorf("code %#x in %s: %v, want %v", code, name, got, want)
			}
		}
	}
}

var packetNames = []string{
	"W", "CONNECT", "CONNACK", "PUBLISH", "PUBACK", "PUBREC", "PUBREL", "PUBCOMP", "SUBSCRIBE", "SUBACK",
	"UNSUBSCRIBE", "UNSUBACK", "PINGREQ", "PINGRESP", "DISCONNECT", "AUTH",
}

// Every identifier from 0 to 255 against every packet type.
func TestEveryPropertyInEveryPacket(t *testing.T) {
	allowed := 0
	for id := range 256 {
		for packetType, name := range packetNames {
			kind, packets, want := strings.Cut(propertiesOfTheStandard[byte(id)], " ")
			want = want && slices.Contains(strings.Fields(packets), name)
			property := append(encodeRemainingLength(id), examples[kind]...)
			block := property
			if id == propAuthData { // needs a method beside it
				block = slices.Concat(property, []byte{propAuthMethod, 0, 1, 'm'})
			}
			index := 0
			p, err := readProperties(append(encodeRemainingLength(len(block)), block...), &index, byte(packetType))
			if (err == nil) != want {
				t.Errorf("property %#x in %s: error %v, allowed %v", id, name, err, want)
			}
			if !want {
				if reasonOf(err) != ReasonMalformedPacket {
					t.Errorf("property %#x in %s: reason %#x", id, name, reasonOf(err))
				}
				continue
			}
			allowed++
			if p.empty() && id != propRetainAvailable { // 1 is the default there
				t.Errorf("property %#x in %s was lost", id, name)
			}

			if kind == "text" || kind == "byte" { // not UTF-8, or a flag above 1
				wrong := slices.Clone(property)
				wrong[len(wrong)-1] = 0xFF
				index = 0
				if _, err := readProperties(append([]byte{byte(len(wrong))}, wrong...), &index, byte(packetType)); err == nil {
					t.Errorf("property %#x in %s: accepted %x", id, name, wrong)
				}
			}

			twice := slices.Concat(block, property)
			index = 0
			_, err = readProperties(append(encodeRemainingLength(len(twice)), twice...), &index, byte(packetType))
			repeats := id == propUserProperty || (id == propSubscriptionID && name == "PUBLISH")
			if (err == nil) != repeats || (err != nil && reasonOf(err) != ReasonProtocolError) {
				t.Errorf("property %#x twice in %s: %v", id, name, err)
			}

			for cut := 1; cut < len(property); cut++ { // the value ends too early
				index = 0
				if _, err := readProperties(append([]byte{byte(cut)}, property[:cut]...), &index, byte(packetType)); err == nil {
					t.Errorf("property %#x in %s: accepted with %d of %d bytes", id, name, cut, len(property))
				}
			}
		}
	}
	if allowed != 64 {
		t.Errorf("%d allowed pairs were tested, the standard has 64", allowed)
	}
}

func TestInvalidPacketsV5(t *testing.T) {
	connect := func(flags byte, rest ...byte) []byte {
		return frame(CONNECT, slices.Concat([]byte{0, 4, 'M', 'Q', 'T', 'T', 5, flags, 0, 0}, rest)...)
	}
	for name, test := range map[string]struct {
		data []byte
		code byte
	}{
		"length with a needless byte":      {[]byte{0xC0, 0x80, 0x00}, ReasonMalformedPacket},
		"CONNECT with a needless byte":     {[]byte{0x10, 0x8E, 0x00, 0, 4, 'M', 'Q', 'T', 'T', 5, 2, 0, 0, 0, 0, 1, 'c'}, ReasonMalformedPacket},
		"property length, needless byte":   {frame(PUBLISH, 0, 1, 'a', 0x80, 0x00), ReasonMalformedPacket},
		"property length over the packet":  {frame(PUBLISH, 0, 1, 'a', 9), ReasonMalformedPacket},
		"property length of five bytes":    {frame(PUBLISH, 0, 1, 'a', 0x80, 0x80, 0x80, 0x80, 1), ReasonMalformedPacket},
		"no property length":               {frame(PUBLISH, 0, 1, 'a'), ReasonMalformedPacket},
		"CONNECT with a reserved flag":     {connect(0x03, 0, 0, 1, 'c'), ReasonMalformedPacket},
		"CONNECT without properties":       {connect(0x02), ReasonMalformedPacket},
		"will property in CONNECT":         {connect(0x02, 5, propWillDelay, 0, 0, 0, 1, 0, 1, 'c'), ReasonMalformedPacket},
		"CONNECT property in the will":     {connect(0x06, 0, 0, 1, 'c', 3, propReceiveMaximum, 0, 1, 0, 1, 't', 0, 0), ReasonMalformedPacket},
		"receive maximum 0":                {connect(0x02, 3, propReceiveMaximum, 0, 0, 0, 1, 'c'), ReasonProtocolError},
		"packet size 0":                    {connect(0x02, 5, propMaximumPacketSize, 0, 0, 0, 0, 0, 1, 'c'), ReasonProtocolError},
		"flag with the value 2":            {connect(0x02, 2, propRequestProblemInfo, 2, 0, 1, 'c'), ReasonProtocolError},
		"authentication without a method":  {connect(0x02, 4, propAuthData, 0, 1, 1, 0, 1, 'c'), ReasonProtocolError},
		"topic alias 0":                    {frame(PUBLISH, 0, 1, 'a', 3, propTopicAlias, 0, 0), ReasonTopicAliasInvalid},
		"empty response topic":             {frame(PUBLISH, 0, 1, 'a', 3, propResponseTopic, 0, 0), ReasonProtocolError},
		"no topic and no alias":            {frame(PUBLISH, 0, 0, 0), ReasonProtocolError},
		"response topic with a wildcard":   {frame(PUBLISH, 0, 1, 'a', 4, propResponseTopic, 0, 1, '#'), ReasonProtocolError},
		"response topic with U+0000":       {frame(PUBLISH, 0, 1, 'a', 4, propResponseTopic, 0, 1, 0), ReasonMalformedPacket},
		"user property that is not UTF-8":  {frame(PUBLISH, 0, 1, 'a', 7, propUserProperty, 0, 1, 'k', 0, 1, 0xFF), ReasonMalformedPacket},
		"subscription identifier 0":        {frame(SUBSCRIBE, 0, 1, 2, propSubscriptionID, 0, 0, 1, 'a', 0), ReasonProtocolError},
		"subscribe QoS 3":                  {frame(SUBSCRIBE, 0, 1, 0, 0, 1, 'a', 3), ReasonProtocolError},
		"retain handling 3":                {frame(SUBSCRIBE, 0, 1, 0, 0, 1, 'a', 0x30), ReasonProtocolError},
		"reserved subscribe option":        {frame(SUBSCRIBE, 0, 1, 0, 0, 1, 'a', 0x40), ReasonMalformedPacket},
		"SUBSCRIBE without a filter":       {frame(SUBSCRIBE, 0, 1, 0), ReasonProtocolError},
		"SUBSCRIBE with ID 0":              {frame(SUBSCRIBE, 0, 0, 0, 0, 1, 'a', 0), ReasonMalformedPacket},
		"SUBSCRIBE, wrong property":        {frame(SUBSCRIBE, 0, 1, 2, propPayloadFormat, 0, 0, 1, 'a', 0), ReasonMalformedPacket},
		"UNSUBSCRIBE without a filter":     {frame(UNSUBSCRIBE, 0, 1, 0), ReasonProtocolError},
		"UNSUBSCRIBE, wrong property":      {frame(UNSUBSCRIBE, 0, 1, 2, propSubscriptionID, 1, 0, 1, 'a'), ReasonMalformedPacket},
		"PUBACK with ID 0":                 {frame(PUBACK, 0, 0), ReasonMalformedPacket},
		"PUBACK of one byte":               {frame(PUBACK, 1), ReasonMalformedPacket},
		"PUBACK with a DISCONNECT code":    {frame(PUBACK, 0, 1, ReasonServerShuttingDown), ReasonProtocolError},
		"PUBREL with a PUBACK code":        {frame(PUBREL, 0, 1, ReasonNotAuthorized), ReasonProtocolError},
		"bytes after the properties":       {frame(PUBACK, 0, 1, 0, 0, 9), ReasonMalformedPacket},
		"DISCONNECT with a SUBACK code":    {frame(DISCONNECT, ReasonGrantedQoS1), ReasonProtocolError},
		"CONNACK without properties":       {frame(CONNACK, 0, 0), ReasonMalformedPacket},
		"CONNACK error with a session":     {frame(CONNACK, 1, ReasonNotAuthorized, 0), ReasonProtocolError},
		"CONNACK with bytes after the end": {frame(CONNACK, 0, 0, 0, 1), ReasonMalformedPacket},
		"SUBACK of one byte":               {frame(SUBACK, 0), ReasonMalformedPacket},
		"SUBACK, wrong property":           {frame(SUBACK, 0, 1, 2, propPayloadFormat, 0, 1), ReasonMalformedPacket},
		"SUBACK without a code":            {frame(SUBACK, 0, 1, 0), ReasonMalformedPacket},
		"UNSUBACK with a SUBACK code":      {frame(UNSUBACK, 0, 1, 0, ReasonGrantedQoS1), ReasonProtocolError},
		"ping with a body":                 {frame(PINGREQ, 0), ReasonMalformedPacket},
		"packet type 0":                    {frame(RESERVED), ReasonMalformedPacket},
	} {
		p, err := readV5(test.data)
		if err == nil || p != nil {
			t.Errorf("%s: accepted: %+v", name, p)
		} else if got := reasonOf(err); got != test.code {
			t.Errorf("%s: reason %#x, want %#x (%v)", name, got, test.code, err)
		}
	}
}

func TestReasonOf(t *testing.T) {
	for _, test := range []struct {
		err  error
		code byte
	}{
		{fmt.Errorf("read: %w", ErrPacketTooLarge), ReasonPacketTooLarge},
		{fmt.Errorf("read: %w", ErrInvalidPacket), ReasonMalformedPacket},
		{fmt.Errorf("read: %w", protocolError("x")), ReasonProtocolError},
		{io.EOF, ReasonUnspecifiedError},
	} {
		if got := reasonOf(test.err); got != test.code {
			t.Errorf("%v: %#x, want %#x", test.err, got, test.code)
		}
	}
	if !errors.Is(protocolError("x"), ErrInvalidPacket) {
		t.Error("a protocol error is not an invalid packet any more")
	}
}

func TestConnectReason(t *testing.T) {
	want := []byte{
		ReasonSuccess, ReasonUnsupportedVersion, ReasonClientIDNotValid, ReasonServerUnavailable,
		ReasonBadUsernameOrPassword, ReasonNotAuthorized, ReasonUnspecifiedError,
	}
	for code, reason := range want {
		if got := connectReason(byte(code)); got != reason {
			t.Errorf("code %d: %#x, want %#x", code, got, reason)
		}
		if !validReason(CONNACK, reason) {
			t.Errorf("%#x is not a code of CONNACK", reason)
		}
	}
}

func TestEncodeRefusesTooLongPropertiesV5(t *testing.T) {
	long := strings.Repeat("a", 65536)
	for name, properties := range map[string]Properties{
		"client ID": {AssignedClientID: long}, "method": {AuthMethod: &long},
	} {
		for _, packetType := range []byte{CONNECT, CONNACK, PUBLISH, SUBSCRIBE, SUBACK, UNSUBSCRIBE, UNSUBACK, PUBACK} {
			p := &Packet{PacketType: packetType, ProtocolVersion: protocolLevel5, Properties: properties}
			if _, err := p.Encode(); err == nil {
				t.Errorf("%s in packet type %d: no error", name, packetType)
			}
		}
	}
}
