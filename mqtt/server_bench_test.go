package mqtt

import (
	"strconv"
	"testing"
)

func BenchmarkConnect(b *testing.B) {
	s := startServer(b, Config{}, Services{})
	for b.Loop() {
		c := connect(b, s, "bench")
		c.send(NewDisconnectPacket())
		_ = c.Close()
	}
}

func BenchmarkPublishQoS1(b *testing.B) {
	for _, subscribers := range []int{0, 10} {
		b.Run(strconv.Itoa(subscribers)+" subscribers", func(b *testing.B) {
			s := startServer(b, Config{}, Services{})
			for i := range subscribers {
				c := connect(b, s, "sub"+strconv.Itoa(i))
				c.subscribe(QoS0, "bench")
				go func() {
					for {
						if _, err := ReadPacket(c); err != nil {
							return
						}
					}
				}()
			}
			pub := connect(b, s, "pub")
			for b.Loop() {
				pub.send(NewPublishPacket("bench", []byte("payload"), QoS1, 1, false, false))
				pub.expect(PUBACK)
			}
		})
	}
}
