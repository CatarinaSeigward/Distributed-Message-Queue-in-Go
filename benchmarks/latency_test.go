package benchmarks

import (
	"math"
	"sort"
	"testing"
	"time"

	"github.com/kaiwenlin/gomq/config"
	"github.com/kaiwenlin/gomq/internal/broker"
	"github.com/kaiwenlin/gomq/pkg/client"
)

// BenchmarkPublishLatency measures per-message publish latency.
func BenchmarkPublishLatency(b *testing.B) {
	addr := getFreePort(b)
	cfg := config.NewDefaultConfig()
	cfg.TCPAddr = addr
	cfg.DataDir = b.TempDir()
	cfg.HeartbeatInterval = 60 * time.Second
	cfg.BatchFlushMs = 50

	br := broker.NewBroker(cfg)
	if err := br.Start(); err != nil {
		b.Fatalf("start: %v", err)
	}
	defer br.Shutdown()
	time.Sleep(50 * time.Millisecond)

	p, err := client.NewProducer(addr)
	if err != nil {
		b.Fatalf("connect: %v", err)
	}
	defer p.Close()

	body := make([]byte, 256)
	latencies := make([]time.Duration, 0, b.N)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		start := time.Now()
		if err := p.Publish("bench-latency", body); err != nil {
			b.Fatalf("publish: %v", err)
		}
		latencies = append(latencies, time.Since(start))
	}
	b.StopTimer()

	if len(latencies) > 0 {
		sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
		b.ReportMetric(float64(percentile(latencies, 50).Microseconds()), "p50_us")
		b.ReportMetric(float64(percentile(latencies, 95).Microseconds()), "p95_us")
		b.ReportMetric(float64(percentile(latencies, 99).Microseconds()), "p99_us")

		b.Logf("P50=%v P95=%v P99=%v", percentile(latencies, 50), percentile(latencies, 95), percentile(latencies, 99))
	}
}

func percentile(sorted []time.Duration, pct float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(math.Ceil(pct/100*float64(len(sorted)))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}
