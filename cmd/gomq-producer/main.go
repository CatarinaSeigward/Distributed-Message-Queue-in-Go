// gomq-producer is a CLI tool for publishing messages to a GoMQ broker.
package main

import (
	"bufio"
	"flag"
	"fmt"
	"log"
	"os"
	"strings"
	"time"

	"github.com/kaiwenlin/gomq/pkg/client"
)

func main() {
	addr := flag.String("addr", "localhost:4150", "Broker TCP address")
	topic := flag.String("topic", "", "Topic name (required)")
	count := flag.Int("count", 0, "Number of messages (0 = read from stdin)")
	size := flag.Int("size", 256, "Message body size in bytes (for generated messages)")
	rate := flag.Int("rate", 0, "Messages per second (0 = unlimited)")
	flag.Parse()

	if *topic == "" {
		fmt.Fprintln(os.Stderr, "error: --topic is required")
		flag.Usage()
		os.Exit(1)
	}

	producer, err := client.NewProducer(*addr)
	if err != nil {
		log.Fatalf("failed to connect: %v", err)
	}
	defer producer.Close()

	if *count == 0 {
		// Read from stdin line by line
		scanner := bufio.NewScanner(os.Stdin)
		n := 0
		for scanner.Scan() {
			line := scanner.Text()
			if err := producer.Publish(*topic, []byte(line)); err != nil {
				log.Fatalf("publish error: %v", err)
			}
			n++
		}
		fmt.Fprintf(os.Stderr, "published %d messages from stdin\n", n)
	} else {
		// Generate messages with specified size
		body := []byte(strings.Repeat("x", *size))
		start := time.Now()

		for i := 0; i < *count; i++ {
			if err := producer.Publish(*topic, body); err != nil {
				log.Fatalf("publish error at message %d: %v", i, err)
			}

			if *rate > 0 {
				time.Sleep(time.Second / time.Duration(*rate))
			}
		}

		elapsed := time.Since(start)
		msgsPerSec := float64(*count) / elapsed.Seconds()
		fmt.Fprintf(os.Stderr, "published %d messages in %v (%.0f msgs/sec)\n", *count, elapsed, msgsPerSec)
	}
}
