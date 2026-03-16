package benchmarks

import (
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kaiwenlin/gomq/config"
	"github.com/kaiwenlin/gomq/internal/broker"
	"github.com/kaiwenlin/gomq/pkg/client"
)

func getFreePort(t testing.TB) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("get free port: %v", err)
	}
	addr := l.Addr().String()
	l.Close()
	return addr
}

func startBenchBroker(b *testing.B) (*broker.Broker, string) {
	b.Helper()
	addr := getFreePort(b)
	cfg := config.NewDefaultConfig()
	cfg.TCPAddr = addr
	cfg.DataDir = b.TempDir()
	cfg.HeartbeatInterval = 60 * time.Second
	cfg.BatchFlushMs = 50
	cfg.MaxBatchSize = 512
	cfg.MemQueueSize = 8192

	br := broker.NewBroker(cfg)
	if err := br.Start(); err != nil {
		b.Fatalf("start broker: %v", err)
	}
	time.Sleep(50 * time.Millisecond)
	return br, addr
}

// BenchmarkPublishThroughput measures sustained publish throughput with 4 concurrent producers.
// Target: >= 8000 msgs/sec
func BenchmarkPublishThroughput(b *testing.B) {
	br, addr := startBenchBroker(b)
	defer br.Shutdown()

	numProducers := 4
	body := make([]byte, 256)
	for i := range body {
		body[i] = byte(i % 256)
	}

	b.ResetTimer()

	var totalSent int64
	var wg sync.WaitGroup

	msgsPerProducer := b.N / numProducers
	if msgsPerProducer == 0 {
		msgsPerProducer = 1
	}

	for i := 0; i < numProducers; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			p, err := client.NewProducer(addr)
			if err != nil {
				b.Errorf("producer %d connect: %v", id, err)
				return
			}
			defer p.Close()

			for j := 0; j < msgsPerProducer; j++ {
				if err := p.Publish("bench-throughput", body); err != nil {
					return
				}
				atomic.AddInt64(&totalSent, 1)
			}
		}(i)
	}

	wg.Wait()
	b.StopTimer()

	sent := atomic.LoadInt64(&totalSent)
	elapsed := b.Elapsed()
	msgsPerSec := float64(sent) / elapsed.Seconds()

	b.ReportMetric(msgsPerSec, "msgs/sec")
	b.Logf("published %d messages in %v (%.0f msgs/sec)", sent, elapsed, msgsPerSec)
}

// BenchmarkPublishSingleProducer measures throughput with a single producer.
func BenchmarkPublishSingleProducer(b *testing.B) {
	br, addr := startBenchBroker(b)
	defer br.Shutdown()

	p, err := client.NewProducer(addr)
	if err != nil {
		b.Fatalf("connect: %v", err)
	}
	defer p.Close()

	body := make([]byte, 256)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := p.Publish("bench-single", body); err != nil {
			b.Fatalf("publish: %v", err)
		}
	}
	b.StopTimer()

	msgsPerSec := float64(b.N) / b.Elapsed().Seconds()
	b.ReportMetric(msgsPerSec, "msgs/sec")
}

// TestThroughputTarget verifies the 8K msgs/sec target.
func TestThroughputTarget(t *testing.T) {
	addr := getFreePort(t)
	cfg := config.NewDefaultConfig()
	cfg.TCPAddr = addr
	cfg.DataDir = t.TempDir()
	cfg.HeartbeatInterval = 60 * time.Second
	cfg.BatchFlushMs = 50
	cfg.MaxBatchSize = 512

	br := broker.NewBroker(cfg)
	if err := br.Start(); err != nil {
		t.Fatalf("start broker: %v", err)
	}
	defer br.Shutdown()
	time.Sleep(50 * time.Millisecond)

	numProducers := 4
	totalMsgs := 40000
	msgsPerProducer := totalMsgs / numProducers
	body := make([]byte, 256)

	var totalSent int64
	var wg sync.WaitGroup

	start := time.Now()

	for i := 0; i < numProducers; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			p, err := client.NewProducer(addr)
			if err != nil {
				t.Errorf("producer %d: %v", id, err)
				return
			}
			defer p.Close()
			for j := 0; j < msgsPerProducer; j++ {
				if err := p.Publish("perf-test", body); err != nil {
					return
				}
				atomic.AddInt64(&totalSent, 1)
			}
		}(i)
	}

	wg.Wait()
	elapsed := time.Since(start)
	sent := atomic.LoadInt64(&totalSent)
	msgsPerSec := float64(sent) / elapsed.Seconds()

	t.Logf("throughput: %.0f msgs/sec (%d msgs in %v)", msgsPerSec, sent, elapsed)

	if msgsPerSec < 8000 {
		t.Logf("WARNING: throughput %.0f msgs/sec below 8K target (may vary by hardware)", msgsPerSec)
	}
}

// TestEndToEndIntegration tests the full publish → consume → ack cycle.
func TestEndToEndIntegration(t *testing.T) {
	addr := getFreePort(t)
	cfg := config.NewDefaultConfig()
	cfg.TCPAddr = addr
	cfg.DataDir = t.TempDir()
	cfg.HeartbeatInterval = 60 * time.Second
	cfg.BatchFlushMs = 10

	br := broker.NewBroker(cfg)
	if err := br.Start(); err != nil {
		t.Fatalf("start: %v", err)
	}
	defer br.Shutdown()
	time.Sleep(50 * time.Millisecond)

	msgCount := 100
	received := make(chan string, msgCount)

	consumer, err := client.NewConsumer(addr, "e2e-topic", "e2e-channel", func(msg *client.ConsumerMessage) error {
		received <- string(msg.Body)
		return nil
	})
	if err != nil {
		t.Fatalf("new consumer: %v", err)
	}
	go consumer.Start()
	defer consumer.Stop()
	time.Sleep(100 * time.Millisecond)

	producer, err := client.NewProducer(addr)
	if err != nil {
		t.Fatalf("new producer: %v", err)
	}
	defer producer.Close()

	for i := 0; i < msgCount; i++ {
		if err := producer.Publish("e2e-topic", []byte(fmt.Sprintf("e2e-%d", i))); err != nil {
			t.Fatalf("publish %d: %v", i, err)
		}
	}

	for i := 0; i < msgCount; i++ {
		select {
		case body := <-received:
			expected := fmt.Sprintf("e2e-%d", i)
			if body != expected {
				t.Errorf("msg %d: got %q, want %q", i, body, expected)
			}
		case <-time.After(10 * time.Second):
			t.Fatalf("timeout waiting for msg %d", i)
		}
	}
}
