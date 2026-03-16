// gomq-bench is a benchmarking tool for measuring GoMQ throughput and latency.
package main

import (
	"flag"
	"fmt"
	"log"
	"math"
	"os"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/kaiwenlin/gomq/pkg/client"
)

func main() {
	addr := flag.String("addr", "localhost:4150", "Broker TCP address")
	topic := flag.String("topic", "bench", "Topic name")
	msgSize := flag.Int("msg-size", 256, "Message body size in bytes")
	msgCount := flag.Int("msg-count", 100000, "Total messages to publish")
	producers := flag.Int("producers", 4, "Number of concurrent producers")
	flag.Parse()

	fmt.Fprintf(os.Stderr, "GoMQ Benchmark\n")
	fmt.Fprintf(os.Stderr, "  addr:      %s\n", *addr)
	fmt.Fprintf(os.Stderr, "  topic:     %s\n", *topic)
	fmt.Fprintf(os.Stderr, "  msg-size:  %d bytes\n", *msgSize)
	fmt.Fprintf(os.Stderr, "  msg-count: %d\n", *msgCount)
	fmt.Fprintf(os.Stderr, "  producers: %d\n", *producers)
	fmt.Fprintln(os.Stderr, "---")

	body := make([]byte, *msgSize)
	for i := range body {
		body[i] = byte(i % 256)
	}

	msgsPerProducer := *msgCount / *producers
	var totalSent int64
	var wg sync.WaitGroup

	// Collect per-message latencies
	allLatencies := make([][]time.Duration, *producers)

	start := time.Now()

	for i := 0; i < *producers; i++ {
		wg.Add(1)
		allLatencies[i] = make([]time.Duration, 0, msgsPerProducer)

		go func(id int) {
			defer wg.Done()

			p, err := client.NewProducer(*addr)
			if err != nil {
				log.Printf("[producer %d] connect error: %v", id, err)
				return
			}
			defer p.Close()

			for j := 0; j < msgsPerProducer; j++ {
				msgStart := time.Now()
				if err := p.Publish(*topic, body); err != nil {
					log.Printf("[producer %d] publish error: %v", id, err)
					return
				}
				allLatencies[id] = append(allLatencies[id], time.Since(msgStart))
				atomic.AddInt64(&totalSent, 1)
			}
		}(i)
	}

	wg.Wait()
	elapsed := time.Since(start)

	// Merge and sort all latencies
	var merged []time.Duration
	for _, lats := range allLatencies {
		merged = append(merged, lats...)
	}
	sort.Slice(merged, func(i, j int) bool { return merged[i] < merged[j] })

	sent := atomic.LoadInt64(&totalSent)
	throughput := float64(sent) / elapsed.Seconds()

	fmt.Println("\n=== Results ===")
	fmt.Printf("Total messages: %d\n", sent)
	fmt.Printf("Elapsed:        %v\n", elapsed.Round(time.Millisecond))
	fmt.Printf("Throughput:     %.0f msgs/sec\n", throughput)

	if len(merged) > 0 {
		fmt.Printf("\nLatency:\n")
		fmt.Printf("  P50:  %v\n", percentile(merged, 50))
		fmt.Printf("  P95:  %v\n", percentile(merged, 95))
		fmt.Printf("  P99:  %v\n", percentile(merged, 99))
		fmt.Printf("  Min:  %v\n", merged[0])
		fmt.Printf("  Max:  %v\n", merged[len(merged)-1])
	}
}

// percentile returns the Nth percentile value from a sorted slice.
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
