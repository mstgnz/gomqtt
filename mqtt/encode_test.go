package mqtt

import (
	"strings"
	"testing"
)

// The length of a string has two bytes. A longer one used to be left out without an error, which
// made a broken packet.
func TestEncodeRefusesTooLongStrings(t *testing.T) {
	long := strings.Repeat("a", 65536)
	for name, p := range map[string]*Packet{
		"connect client ID": NewConnectPacket(long, "u", []byte("p"), true),
		"connect username":  NewConnectPacket("c", long, []byte("p"), true),
		"connect password":  NewConnectPacket("c", "u", []byte(long), true),
		"publish topic":     NewPublishPacket(long, nil, QoS0, 0, false, false),
		"subscribe":         NewSubscribePacket([]string{long}, []byte{QoS0}, 1),
		"unsubscribe":       {PacketType: UNSUBSCRIBE, MessageID: 1, Topics: []string{long}},
	} {
		if _, err := p.Encode(); err == nil {
			t.Errorf("%s: no error", name)
		}
	}
}
