// Package metrics shows the numbers of the broker to Prometheus.
package metrics

import (
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"

	"github.com/mstgnz/gomqtt/v2/mqtt"
)

// Broker is what the metrics read from the MQTT server.
type Broker interface {
	Stats() mqtt.Stats
}

// Metrics holds all metrics of one broker.
type Metrics struct {
	registry *prometheus.Registry
	memory   prometheus.Gauge
	size     prometheus.Histogram
	took     prometheus.Histogram
}

// New creates the metrics of the process. Watch adds those of a broker.
func New() *Metrics {
	m := &Metrics{
		registry: prometheus.NewRegistry(),
		memory: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "gomqtt_system_memory_bytes", Help: "Memory in use by the broker.",
		}),
		size: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name: "gomqtt_message_size_bytes", Help: "Payload size of the accepted messages.",
			Buckets: prometheus.ExponentialBuckets(10, 4, 8), // 10 to 163840 bytes
		}),
		took: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name: "gomqtt_message_processing_seconds", Help: "Time to route an accepted message to its receivers.",
			Buckets: prometheus.ExponentialBuckets(0.00001, 4, 10), // 10 microseconds to 2.6 seconds
		}),
	}
	m.registry.MustRegister(m.memory, m.size, m.took,
		collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	return m
}

// Watch shows the numbers of broker. Call it once.
func (m *Metrics) Watch(broker Broker) { m.registry.MustRegister(brokerCollector{broker}) }

// ObserveMessage records one accepted message.
func (m *Metrics) ObserveMessage(size int, took time.Duration) {
	m.size.Observe(float64(size))
	m.took.Observe(took.Seconds())
}

func describe(name, help string, labels ...string) *prometheus.Desc {
	return prometheus.NewDesc("gomqtt_"+name, help, labels, nil)
}

var (
	connectedClients    = describe("connected_clients", "Clients that are connected.")
	activeSubscriptions = describe("active_subscriptions", "Subscriptions of all sessions.")
	retainedMessages    = describe("retained_messages", "Retained messages.")
	connections         = describe("connections_total", "Accepted MQTT connections.")
	authSuccess         = describe("auth_success_total", "MQTT logins with a correct password.")
	authFailure         = describe("auth_failure_total", "MQTT logins with a wrong username or password.")
	messagesReceived    = describe("messages_received_total", "PUBLISH packets from clients.")
	messagesSent        = describe("messages_sent_total", "PUBLISH packets to clients.")
	qosReceived         = describe("qos_messages_received_total", "PUBLISH packets from clients by QoS.", "qos")
	qosSent             = describe("qos_messages_sent_total", "PUBLISH packets to clients by QoS.", "qos")
	subscribes          = describe("subscribe_operations_total", "SUBSCRIBE packets.")
	unsubscribes        = describe("unsubscribe_operations_total", "UNSUBSCRIBE packets.")
)

// brokerCollector reads the numbers when Prometheus asks for them.
type brokerCollector struct{ broker Broker }

func (c brokerCollector) Describe(out chan<- *prometheus.Desc) { prometheus.DescribeByCollect(c, out) }

func (c brokerCollector) Collect(out chan<- prometheus.Metric) {
	stats := c.broker.Stats()
	gauge := func(desc *prometheus.Desc, value int) {
		out <- prometheus.MustNewConstMetric(desc, prometheus.GaugeValue, float64(value))
	}
	counter := func(desc *prometheus.Desc, value uint64, labels ...string) {
		out <- prometheus.MustNewConstMetric(desc, prometheus.CounterValue, float64(value), labels...)
	}
	gauge(connectedClients, stats.Clients)
	gauge(activeSubscriptions, stats.Subscriptions)
	gauge(retainedMessages, stats.Retained)
	counter(connections, stats.Connections)
	counter(authSuccess, stats.LoginsOK)
	counter(authFailure, stats.LoginsRefused)
	counter(subscribes, stats.Subscribes)
	counter(unsubscribes, stats.Unsubscribes)
	var received, sent uint64
	for qos := range stats.Received {
		received += stats.Received[qos]
		sent += stats.Sent[qos]
		counter(qosReceived, stats.Received[qos], strconv.Itoa(qos))
		counter(qosSent, stats.Sent[qos], strconv.Itoa(qos))
	}
	counter(messagesReceived, received)
	counter(messagesSent, sent)
}
