// Package mqtt is an MQTT 3.1.1 broker: packets, connections, sessions, subscriptions and retained
// messages.
//
// The server talks to users, storage, plugins and the cluster only through the small interfaces in
// this package. cmd connects them. Each client has one goroutine that reads and one that writes
// from a bounded queue, so a slow client never holds up another one.
//
// A session owns the subscriptions and the unfinished messages of a client ID. The memory decides;
// a journal copies the changes of persistent sessions to the SessionStore about once per second.
//
// MQTT 5 does not work yet. A client that asks for it is refused with return code 1.
package mqtt
