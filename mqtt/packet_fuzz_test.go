package mqtt

import (
	"bytes"
	"encoding/binary"
	"errors"
	"reflect"
	"testing"
)

// FuzzReadPacket feeds the parser with anything a stranger can send. It must not panic, must not
// read more than one packet, and what it accepts must survive writing and reading again.
func FuzzReadPacket(f *testing.F) {
	for _, p := range []*Packet{
		NewConnectPacket("c", "ann", []byte("secret"), true),
		NewWillConnectPacket("c", "will", []byte("gone"), QoS2, true),
		NewConnAckPacket(true, ConnAccepted),
		NewPublishPacket("a/b", []byte("x"), QoS0, 0, false, true),
		NewPublishPacket("a/b", []byte("x"), QoS2, 7, true, false),
		NewPubAckPacket(1), NewPubRecPacket(1), NewPubRelPacket(1), NewPubCompPacket(1),
		NewSubscribePacket([]string{"a/#", "+"}, []byte{QoS1, QoS2}, 3),
		NewSubAckPacket(3, []byte{QoS1, subscribeFailure}),
		NewUnsubscribePacket([]string{"a/#", "+"}, 4), NewUnsubAckPacket(4),
		NewPublishPacket("a", make([]byte, 124), QoS0, 0, false, false),   // the length has one byte
		NewPublishPacket("a", make([]byte, 125), QoS0, 0, false, false),   // two bytes
		NewPublishPacket("a", make([]byte, 16381), QoS0, 0, false, false), // three bytes
		NewPingReqPacket(), NewPingRespPacket(), NewDisconnectPacket(),
	} {
		encoded, err := p.Encode()
		if err != nil {
			f.Fatal(err)
		}
		f.Add(encoded, false)
	}
	for _, p := range packetsV5() {
		f.Add(encode(f, p), true)
	}
	for _, v5 := range []bool{false, true} {
		f.Add([]byte{0x30, 0xFF, 0xFF, 0xFF, 0x7F}, v5)       // the largest length and no data
		f.Add([]byte{0x30, 0x80, 0x80, 0x80, 0x80, 0x01}, v5) // a length of five bytes
		f.Add([]byte{0x30, 0x83, 0x00, 0, 1, 'a'}, v5)        // a length with a needless byte
	}

	f.Fuzz(func(t *testing.T, data []byte, v5 bool) {
		const limit = 1 << 16
		version := byte(protocolLevel)
		if v5 {
			version = protocolLevel5
		}
		reader := bytes.NewReader(data)
		p, err := ReadPacketLimit(reader, limit, version)
		if err != nil {
			if p != nil {
				t.Errorf("a packet and an error: %+v, %v", p, err)
			}
			return
		}
		if read, size := len(data)-reader.Len(), packetSize(data); read != size {
			t.Errorf("%d bytes read for a packet of %d", read, size)
		}
		if p.PacketType == CONNECT &&
			(!p.HasUsername() && p.Username != "" || !p.HasWill() && p.WillTopic != "" || p.ConnectFlags&flagPassword == 0 && p.Password != nil) {
			t.Errorf("a field without its flag: %+v", p)
		}
		if p.PacketType == CONNECT && !writable(p) {
			return
		}
		encoded, err := p.Encode()
		if err != nil {
			t.Fatalf("cannot write %+v: %v", p, err)
		}
		again, err := ReadPacketLimit(bytes.NewReader(encoded), maxRemainingLength, version)
		if err != nil {
			t.Fatalf("cannot read %x again: %v", encoded, err)
		}
		if !reflect.DeepEqual(p, again) {
			t.Errorf("%+v became %+v", p, again)
		}
		body, _ := binary.Uvarint(encoded[1:])
		if _, err := ReadPacketLimit(bytes.NewReader(encoded), int(body)-1, version); !errors.Is(err, ErrPacketTooLarge) {
			t.Errorf("a packet of %d bytes over a limit of %d: %v", body, int(body)-1, err)
		}
	})
}

// packetSize is the size of the first packet in data, with its header. MQTT writes the length
// like a varint of Go.
func packetSize(data []byte) int {
	body, width := binary.Uvarint(data[1:])
	return 1 + width + int(body)
}

// writable reports whether Encode can express the CONNECT packet. It leaves empty fields out and
// knows only the two supported versions, because the broker itself never sends a CONNECT.
func writable(p *Packet) bool {
	return (p.ProtocolVersion == protocolLevel || p.isV5()) && p.HasUsername() == (p.Username != "") && p.HasWill() == (p.WillTopic != "") &&
		(p.ConnectFlags&flagPassword != 0) == (len(p.Password) > 0)
}
