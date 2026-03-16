// Package metrics defines all Prometheus metric definitions for GoMQ.
package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// --- Counters ---

var MessagesPublishedTotal = promauto.NewCounterVec(
	prometheus.CounterOpts{
		Name: "gomq_messages_published_total",
		Help: "Total messages published to topics",
	},
	[]string{"topic"},
)

var MessagesDeliveredTotal = promauto.NewCounterVec(
	prometheus.CounterOpts{
		Name: "gomq_messages_delivered_total",
		Help: "Total messages delivered to consumers",
	},
	[]string{"topic", "channel"},
)

var MessagesFinishedTotal = promauto.NewCounterVec(
	prometheus.CounterOpts{
		Name: "gomq_messages_finished_total",
		Help: "Total messages acknowledged by consumers",
	},
	[]string{"topic", "channel"},
)

var MessagesRequeuedTotal = promauto.NewCounterVec(
	prometheus.CounterOpts{
		Name: "gomq_messages_requeued_total",
		Help: "Total messages requeued (timeout or explicit REQ)",
	},
	[]string{"topic", "channel"},
)

var MessagesTimedOutTotal = promauto.NewCounterVec(
	prometheus.CounterOpts{
		Name: "gomq_messages_timed_out_total",
		Help: "Total messages timed out in-flight",
	},
	[]string{"topic", "channel"},
)

// --- Gauges ---

var ChannelDepth = promauto.NewGaugeVec(
	prometheus.GaugeOpts{
		Name: "gomq_channel_depth",
		Help: "Number of messages waiting in channel queue",
	},
	[]string{"topic", "channel"},
)

var InFlightCount = promauto.NewGaugeVec(
	prometheus.GaugeOpts{
		Name: "gomq_in_flight_count",
		Help: "Messages sent but not yet acknowledged",
	},
	[]string{"topic", "channel"},
)

var ClientsConnected = promauto.NewGauge(
	prometheus.GaugeOpts{
		Name: "gomq_clients_connected",
		Help: "Total active TCP connections",
	},
)

var TopicsCount = promauto.NewGauge(
	prometheus.GaugeOpts{
		Name: "gomq_topics_count",
		Help: "Number of active topics",
	},
)

var NodeState = promauto.NewGauge(
	prometheus.GaugeOpts{
		Name: "gomq_node_state",
		Help: "Node state: 0=follower, 1=candidate, 2=leader",
	},
)

var ReplicationLagMessages = promauto.NewGaugeVec(
	prometheus.GaugeOpts{
		Name: "gomq_replication_lag_messages",
		Help: "How far behind each follower is in message count",
	},
	[]string{"follower_id"},
)

// --- Histograms ---

var PublishLatency = promauto.NewHistogram(
	prometheus.HistogramOpts{
		Name:    "gomq_publish_latency_seconds",
		Help:    "End-to-end publish latency",
		Buckets: prometheus.ExponentialBuckets(0.0001, 2, 14), // 0.1ms to ~1.6s
	},
)

var BatchWriteSize = promauto.NewHistogram(
	prometheus.HistogramOpts{
		Name:    "gomq_batch_write_size",
		Help:    "Messages per batch flush",
		Buckets: []float64{1, 5, 10, 50, 100, 500},
	},
)

var BatchWriteLatency = promauto.NewHistogram(
	prometheus.HistogramOpts{
		Name:    "gomq_batch_write_latency_seconds",
		Help:    "Time per batch disk write",
		Buckets: prometheus.ExponentialBuckets(0.0001, 2, 14),
	},
)
