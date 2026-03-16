// Package config defines the GoMQ broker configuration with env var and flag parsing.
package config

import (
	"flag"
	"os"
	"strconv"
	"strings"
	"time"
)

// Config holds all broker configuration parameters.
type Config struct {
	// Node
	NodeID    uint64 `env:"GOMQ_NODE_ID" default:"1"`
	TCPAddr   string `env:"GOMQ_TCP_ADDR" default:"0.0.0.0:4150"`
	HTTPAddr  string `env:"GOMQ_HTTP_ADDR" default:"0.0.0.0:4151"`
	MetricsAddr string `env:"GOMQ_METRICS_ADDR" default:"0.0.0.0:9100"`
	DataDir   string `env:"GOMQ_DATA_DIR" default:"/var/gomq/data"`

	// WAL
	MaxSegmentSize int64 `env:"GOMQ_MAX_SEGMENT_SIZE" default:"67108864"` // 64MB
	BatchFlushMs   int   `env:"GOMQ_BATCH_FLUSH_MS" default:"50"`
	MaxBatchSize   int   `env:"GOMQ_MAX_BATCH_SIZE" default:"512"`
	FsyncEnabled   bool  `env:"GOMQ_FSYNC_ENABLED" default:"true"`

	// Protocol
	MaxMessageSize    int           `env:"GOMQ_MAX_MSG_SIZE" default:"1048576"` // 1MB
	ClientTimeout     time.Duration `env:"GOMQ_CLIENT_TIMEOUT" default:"60s"`
	HeartbeatInterval time.Duration `env:"GOMQ_HEARTBEAT_INTERVAL" default:"30s"`

	// Channel
	MemQueueSize int           `env:"GOMQ_MEM_QUEUE_SIZE" default:"4096"`
	MsgTimeout   time.Duration `env:"GOMQ_MSG_TIMEOUT" default:"60s"`
	MaxAttempts  uint16        `env:"GOMQ_MAX_ATTEMPTS" default:"5"`

	// Cluster
	ClusterEnabled     bool     `env:"GOMQ_CLUSTER_ENABLED" default:"false"`
	ClusterAddr        string   `env:"GOMQ_CLUSTER_ADDR" default:"0.0.0.0:4160"`
	ClusterPeers       []string `env:"GOMQ_CLUSTER_PEERS"`
	ReplicationMode    string   `env:"GOMQ_REPLICATION_MODE" default:"async"`
	SyncReplicas       int      `env:"GOMQ_SYNC_REPLICAS" default:"1"`
	ElectionTimeoutMin int      `env:"GOMQ_ELECTION_TIMEOUT_MIN" default:"150"` // ms
	ElectionTimeoutMax int      `env:"GOMQ_ELECTION_TIMEOUT_MAX" default:"300"` // ms
}

// NewDefaultConfig returns a Config with all default values.
func NewDefaultConfig() *Config {
	return &Config{
		NodeID:             1,
		TCPAddr:            "0.0.0.0:4150",
		HTTPAddr:           "0.0.0.0:4151",
		MetricsAddr:        "0.0.0.0:9100",
		DataDir:            "/var/gomq/data",
		MaxSegmentSize:     67108864,
		BatchFlushMs:       50,
		MaxBatchSize:       512,
		FsyncEnabled:       true,
		MaxMessageSize:     1048576,
		ClientTimeout:      60 * time.Second,
		HeartbeatInterval:  30 * time.Second,
		MemQueueSize:       4096,
		MsgTimeout:         60 * time.Second,
		MaxAttempts:        5,
		ClusterEnabled:     false,
		ClusterAddr:        "0.0.0.0:4160",
		ReplicationMode:    "async",
		SyncReplicas:       1,
		ElectionTimeoutMin: 150,
		ElectionTimeoutMax: 300,
	}
}

// ParseFlags parses command-line flags and environment variables into Config.
// CLI flags take precedence over env vars; env vars take precedence over defaults.
func ParseFlags() *Config {
	cfg := NewDefaultConfig()

	// Apply env vars first
	cfg.applyEnv()

	// Define CLI flags (override env vars if provided)
	flag.Uint64Var(&cfg.NodeID, "node-id", cfg.NodeID, "Node ID")
	flag.StringVar(&cfg.TCPAddr, "tcp-addr", cfg.TCPAddr, "TCP listen address")
	flag.StringVar(&cfg.HTTPAddr, "http-addr", cfg.HTTPAddr, "HTTP listen address")
	flag.StringVar(&cfg.MetricsAddr, "metrics-addr", cfg.MetricsAddr, "Prometheus metrics address")
	flag.StringVar(&cfg.DataDir, "data-dir", cfg.DataDir, "Data directory for WAL")
	flag.Int64Var(&cfg.MaxSegmentSize, "max-segment-size", cfg.MaxSegmentSize, "Max WAL segment size in bytes")
	flag.IntVar(&cfg.BatchFlushMs, "batch-flush-ms", cfg.BatchFlushMs, "Batch flush interval in ms")
	flag.IntVar(&cfg.MaxBatchSize, "max-batch-size", cfg.MaxBatchSize, "Max messages per batch")
	flag.BoolVar(&cfg.FsyncEnabled, "fsync", cfg.FsyncEnabled, "Enable fsync on writes")
	flag.IntVar(&cfg.MaxMessageSize, "max-msg-size", cfg.MaxMessageSize, "Max message size in bytes")
	flag.IntVar(&cfg.MemQueueSize, "mem-queue-size", cfg.MemQueueSize, "In-memory queue size per channel")
	flag.BoolVar(&cfg.ClusterEnabled, "cluster", cfg.ClusterEnabled, "Enable cluster mode")
	flag.StringVar(&cfg.ClusterAddr, "cluster-addr", cfg.ClusterAddr, "Cluster listen address")
	flag.StringVar(&cfg.ReplicationMode, "replication", cfg.ReplicationMode, "Replication mode: async|sync")
	flag.IntVar(&cfg.SyncReplicas, "sync-replicas", cfg.SyncReplicas, "Number of sync replicas required")

	// Special handling for cluster peers (comma-separated)
	var peersStr string
	flag.StringVar(&peersStr, "cluster-peers", "", "Comma-separated peer list (e.g., '2:host2:4160,3:host3:4160')")

	// Duration flags
	var clientTimeoutStr, heartbeatStr, msgTimeoutStr string
	flag.StringVar(&clientTimeoutStr, "client-timeout", "", "Client timeout (e.g., 60s)")
	flag.StringVar(&heartbeatStr, "heartbeat-interval", "", "Heartbeat interval (e.g., 30s)")
	flag.StringVar(&msgTimeoutStr, "msg-timeout", "", "Message in-flight timeout (e.g., 60s)")

	flag.Parse()

	// Apply duration overrides
	if clientTimeoutStr != "" {
		if d, err := time.ParseDuration(clientTimeoutStr); err == nil {
			cfg.ClientTimeout = d
		}
	}
	if heartbeatStr != "" {
		if d, err := time.ParseDuration(heartbeatStr); err == nil {
			cfg.HeartbeatInterval = d
		}
	}
	if msgTimeoutStr != "" {
		if d, err := time.ParseDuration(msgTimeoutStr); err == nil {
			cfg.MsgTimeout = d
		}
	}

	if peersStr != "" {
		cfg.ClusterPeers = strings.Split(peersStr, ",")
	}

	return cfg
}

// applyEnv reads environment variables and applies them to the config.
func (c *Config) applyEnv() {
	if v := os.Getenv("GOMQ_NODE_ID"); v != "" {
		if n, err := strconv.ParseUint(v, 10, 64); err == nil {
			c.NodeID = n
		}
	}
	if v := os.Getenv("GOMQ_TCP_ADDR"); v != "" {
		c.TCPAddr = v
	}
	if v := os.Getenv("GOMQ_HTTP_ADDR"); v != "" {
		c.HTTPAddr = v
	}
	if v := os.Getenv("GOMQ_METRICS_ADDR"); v != "" {
		c.MetricsAddr = v
	}
	if v := os.Getenv("GOMQ_DATA_DIR"); v != "" {
		c.DataDir = v
	}
	if v := os.Getenv("GOMQ_MAX_SEGMENT_SIZE"); v != "" {
		if n, err := strconv.ParseInt(v, 10, 64); err == nil {
			c.MaxSegmentSize = n
		}
	}
	if v := os.Getenv("GOMQ_BATCH_FLUSH_MS"); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			c.BatchFlushMs = n
		}
	}
	if v := os.Getenv("GOMQ_MAX_BATCH_SIZE"); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			c.MaxBatchSize = n
		}
	}
	if v := os.Getenv("GOMQ_FSYNC_ENABLED"); v != "" {
		c.FsyncEnabled = v == "true" || v == "1"
	}
	if v := os.Getenv("GOMQ_MAX_MSG_SIZE"); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			c.MaxMessageSize = n
		}
	}
	if v := os.Getenv("GOMQ_CLIENT_TIMEOUT"); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			c.ClientTimeout = d
		}
	}
	if v := os.Getenv("GOMQ_HEARTBEAT_INTERVAL"); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			c.HeartbeatInterval = d
		}
	}
	if v := os.Getenv("GOMQ_MEM_QUEUE_SIZE"); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			c.MemQueueSize = n
		}
	}
	if v := os.Getenv("GOMQ_MSG_TIMEOUT"); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			c.MsgTimeout = d
		}
	}
	if v := os.Getenv("GOMQ_MAX_ATTEMPTS"); v != "" {
		if n, err := strconv.ParseUint(v, 10, 16); err == nil {
			c.MaxAttempts = uint16(n)
		}
	}
	if v := os.Getenv("GOMQ_CLUSTER_ENABLED"); v != "" {
		c.ClusterEnabled = v == "true" || v == "1"
	}
	if v := os.Getenv("GOMQ_CLUSTER_ADDR"); v != "" {
		c.ClusterAddr = v
	}
	if v := os.Getenv("GOMQ_CLUSTER_PEERS"); v != "" {
		c.ClusterPeers = strings.Split(v, ",")
	}
	if v := os.Getenv("GOMQ_REPLICATION_MODE"); v != "" {
		c.ReplicationMode = v
	}
	if v := os.Getenv("GOMQ_SYNC_REPLICAS"); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			c.SyncReplicas = n
		}
	}
	if v := os.Getenv("GOMQ_ELECTION_TIMEOUT_MIN"); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			c.ElectionTimeoutMin = n
		}
	}
	if v := os.Getenv("GOMQ_ELECTION_TIMEOUT_MAX"); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			c.ElectionTimeoutMax = n
		}
	}
}
