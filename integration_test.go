package gomqtt

import (
	"context"
	"testing"
	"time"

	"github.com/mstgnz/gomqtt/v2/cluster"
	"github.com/mstgnz/gomqtt/v2/mqtt"
)

// TestClusterSharesRetainedMessages runs two brokers with real cluster nodes between them.
func TestClusterSharesRetainedMessages(t *testing.T) {
	if testing.Short() {
		t.Skip("needs fixed ports and several seconds")
	}
	start := func(name string, port int, seeds ...string) (*mqtt.Server, *cluster.Cluster) {
		server, err := mqtt.NewServer(mqtt.Config{Addr: "127.0.0.1:0", AllowAnonymous: true, RetainAvailable: true}, mqtt.Services{})
		if err != nil {
			t.Fatal(err)
		}
		node := cluster.NewCluster(name, "127.0.0.1", port, port+1, seeds, time.Second)
		node.RegisterCallbacks(nil, nil, func(topic string, payload []byte, qos byte, _ bool) {
			server.ApplyRetained(mqtt.Message{Topic: topic, Payload: payload, QoS: qos})
		})
		if err := node.Start(); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = node.Stop() })
		server.SetCluster(node)
		if err := server.Start(); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if err := server.Stop(ctx); err != nil {
				t.Error(err)
			}
		})
		return server, node
	}
	server1, node1 := start("node1", 7946)
	server2, _ := start("node2", 7948, "127.0.0.1:7946")

	wait := func(what string, done func() bool) {
		t.Helper()
		for deadline := time.Now().Add(15 * time.Second); !done(); time.Sleep(20 * time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatalf("timeout: %s", what)
			}
		}
	}
	wait("the nodes do not find each other", func() bool { return len(node1.GetNodes()) == 2 })

	publish := func(server *mqtt.Server, topic, payload string) {
		t.Helper()
		if err := server.PublishMessage("test", topic, []byte(payload), 1, true); err != nil {
			t.Fatal(err)
		}
	}
	publish(server1, "a", "from node 1")
	wait("node 2 has no message", func() bool { return server2.RetainedMessageCount() == 1 })
	publish(server2, "b", "from node 2")
	wait("node 1 has no message", func() bool { return server1.RetainedMessageCount() == 2 })
}
