// gomqd is the GoMQ broker daemon entry point.
package main

import (
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/kaiwenlin/gomq/config"
	"github.com/kaiwenlin/gomq/internal/broker"
)

func main() {
	cfg := config.ParseFlags()

	b := broker.NewBroker(cfg)
	if err := b.Start(); err != nil {
		log.Fatalf("failed to start broker: %v", err)
	}

	// Wait for shutdown signal
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	sig := <-sigCh
	log.Printf("received signal %v, shutting down...", sig)

	b.Shutdown()
}
