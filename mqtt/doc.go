// Package mqtt is an MQTT 3.1.1 broker: packets, connections, subscriptions and retained messages.
//
// The server talks to users, storage, plugins and the cluster only through the small interfaces in
// this package. cmd connects them. Each client has one goroutine that reads and one that writes
// from a bounded queue, so a slow client never holds up another one.
//
// Persistent sessions and MQTT 5 do not work yet. A client that asks for MQTT 5 is refused with
// return code 1.
package mqtt
