// Package mqtt is a broker for MQTT 3.1.1 and MQTT 5: packets, connections, sessions, subscriptions
// and retained messages.
//
// The server talks to users, storage, plugins and the cluster only through the small interfaces in
// this package. cmd connects them. Each client has one goroutine that reads and one that writes
// from a bounded queue, so a slow client never holds up another one.
//
// A session owns the subscriptions and the unfinished messages of a client ID. The memory decides;
// a journal copies the changes of persistent sessions to the SessionStore about once per second.
//
// The version belongs to the connection and not to the session: a client ID can change it. Rules that
// only MQTT 5 has are in connection_v5.go, properties.go and reason.go.
package mqtt
