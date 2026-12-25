package mqtt

import "sync/atomic"

// Stats describes the broker now, and what it has done since its start.
type Stats struct {
	Clients       int // connected
	Subscriptions int // of all sessions, also of clients that are away
	Retained      int

	Connections   uint64    // accepted CONNECT packets
	LoginsOK      uint64    // correct usernames with passwords
	LoginsRefused uint64    // wrong ones
	Received      [3]uint64 // PUBLISH packets from clients by QoS, repeated ones included
	Sent          [3]uint64 // PUBLISH packets to clients by QoS, repeated ones included
	Subscribes    uint64    // SUBSCRIBE packets
	Unsubscribes  uint64    // UNSUBSCRIBE packets
}

type counters struct {
	connections, loginsOK, loginsRefused, subscribes, unsubscribes atomic.Uint64

	received, sent [3]atomic.Uint64
}

// Stats returns the current numbers.
func (s *Server) Stats() Stats {
	stats := Stats{
		Clients: s.ClientCount(), Subscriptions: s.SubscriptionCount(), Retained: s.RetainedMessageCount(),
		Connections: s.counters.connections.Load(), LoginsOK: s.counters.loginsOK.Load(), LoginsRefused: s.counters.loginsRefused.Load(),
		Subscribes: s.counters.subscribes.Load(), Unsubscribes: s.counters.unsubscribes.Load(),
	}
	for qos := range stats.Received {
		stats.Received[qos] = s.counters.received[qos].Load()
		stats.Sent[qos] = s.counters.sent[qos].Load()
	}
	return stats
}
