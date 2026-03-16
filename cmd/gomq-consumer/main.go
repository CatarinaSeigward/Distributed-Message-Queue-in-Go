// gomq-consumer is a CLI tool for consuming messages from a GoMQ broker.
package main

import (
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/kaiwenlin/gomq/internal/message"
	"github.com/kaiwenlin/gomq/pkg/client"
)

func main() {
	addr := flag.String("addr", "localhost:4150", "Broker TCP address")
	topic := flag.String("topic", "", "Topic name (required)")
	channel := flag.String("channel", "", "Channel name (required)")
	flag.Parse()

	if *topic == "" || *channel == "" {
		fmt.Fprintln(os.Stderr, "error: --topic and --channel are required")
		flag.Usage()
		os.Exit(1)
	}

	handler := func(msg *client.ConsumerMessage) error {
		ts := time.Unix(0, msg.Timestamp)
		fmt.Printf("[%s] id=%x attempts=%d body=%s\n",
			ts.Format(time.RFC3339Nano),
			msg.ID,
			msg.Attempts,
			truncate(string(msg.Body), 200),
		)
		return nil
	}

	consumer, err := client.NewConsumer(*addr, *topic, *channel, handler)
	if err != nil {
		log.Fatalf("failed to connect: %v", err)
	}

	// Handle shutdown signals
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	go func() {
		<-sigCh
		log.Println("shutting down consumer...")
		consumer.Stop()
	}()

	if err := consumer.Start(); err != nil {
		log.Fatalf("consumer error: %v", err)
	}
}

// truncate returns at most maxLen characters of s, using the raw MessageID bytes for display.
func truncate(s string, maxLen int) string {
	_ = message.MessageID{} // import guard
	if len(s) <= maxLen {
		return s
	}
	return s[:maxLen] + "..."
}
