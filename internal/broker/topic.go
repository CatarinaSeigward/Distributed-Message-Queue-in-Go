package broker

import (
	"fmt"
	"log"
	"path/filepath"
	"sync"
	"time"

	"github.com/kaiwenlin/gomq/config"
	"github.com/kaiwenlin/gomq/internal/message"
	"github.com/kaiwenlin/gomq/internal/wal"
)

// Topic manages a WAL and fans out messages to all channels.
// The publish pipeline uses a single goroutine draining inChan to avoid mutex contention.
type Topic struct {
	name       string
	channels   map[string]*Channel
	channelsMu sync.RWMutex

	wal         *wal.WAL
	batchWriter *wal.BatchWriter

	// Channel-based concurrency: replaces mutex for publish path
	inChan chan *message.Message

	config *config.Config
	exitCh chan struct{}
	wg     sync.WaitGroup

	// walWg tracks outstanding async WAL write goroutines to prevent
	// goroutine leaks and ensure all writes complete before shutdown.
	walWg sync.WaitGroup
}

// NewTopic creates a new topic with WAL storage in the given data directory.
func NewTopic(name string, dataDir string, cfg *config.Config) (*Topic, error) {
	topicDir := filepath.Join(dataDir, "topics", name)

	w, err := wal.NewWAL(topicDir, cfg.MaxSegmentSize)
	if err != nil {
		return nil, fmt.Errorf("create WAL for topic %s: %w", name, err)
	}

	bw := wal.NewBatchWriter(w,
		time.Duration(cfg.BatchFlushMs)*time.Millisecond,
		cfg.MaxBatchSize,
	)

	t := &Topic{
		name:        name,
		channels:    make(map[string]*Channel),
		wal:         w,
		batchWriter: bw,
		inChan:      make(chan *message.Message, 8192),
		config:      cfg,
		exitCh:      make(chan struct{}),
	}

	t.wg.Add(1)
	go t.messagePump()

	return t, nil
}

// Publish sends a message to the topic's publish pipeline.
func (t *Topic) Publish(msg *message.Message) error {
	select {
	case t.inChan <- msg:
		return nil
	case <-t.exitCh:
		return fmt.Errorf("topic %s is closed", t.name)
	}
}

// messagePump is the single goroutine that handles all publishes:
// reads from inChan -> fans out to channels immediately -> writes to WAL via BatchWriter.
// Fan-out happens before WAL for lower latency; WAL write is async via batch writer.
// This eliminates lock contention from multiple concurrent producers.
func (t *Topic) messagePump() {
	defer t.wg.Done()

	for {
		select {
		case msg := <-t.inChan:
			// Fan out to all channels immediately (low latency path)
			t.channelsMu.RLock()
			for _, ch := range t.channels {
				msgCopy := &message.Message{
					ID:        msg.ID,
					Timestamp: msg.Timestamp,
					Attempts:  msg.Attempts,
					Body:      msg.Body,
				}
				if err := ch.PushMessage(msgCopy); err != nil {
					log.Printf("[topic %s] channel %s push error: %v", t.name, ch.name, err)
				}
			}
			t.channelsMu.RUnlock()

			// Write to WAL via batch writer for durability (async batched).
			// Track with WaitGroup to prevent goroutine leak on shutdown.
			t.walWg.Add(1)
			go func(m *message.Message) {
				defer t.walWg.Done()
				if _, err := t.batchWriter.Write(m); err != nil {
					log.Printf("[topic %s] WAL write error: %v", t.name, err)
				}
			}(msg)

		case <-t.exitCh:
			return
		}
	}
}

// GetOrCreateChannel returns the named channel, creating it if it doesn't exist.
func (t *Topic) GetOrCreateChannel(name string) *Channel {
	t.channelsMu.Lock()
	defer t.channelsMu.Unlock()

	if ch, ok := t.channels[name]; ok {
		return ch
	}

	ch := NewChannel(name, t, t.config.MemQueueSize, t.config.MsgTimeout, t.config.MaxAttempts)
	t.channels[name] = ch
	return ch
}

// DeleteChannel removes and closes the named channel.
func (t *Topic) DeleteChannel(name string) {
	t.channelsMu.Lock()
	ch, ok := t.channels[name]
	if ok {
		delete(t.channels, name)
	}
	t.channelsMu.Unlock()

	if ok {
		ch.Close()
	}
}

// Close stops the topic's message pump, flushes the WAL, and closes all channels.
func (t *Topic) Close() {
	close(t.exitCh)
	t.wg.Wait()

	// Wait for all outstanding async WAL writes to complete
	t.walWg.Wait()

	// Close batch writer (flushes remaining)
	t.batchWriter.Close()

	// Close all channels
	t.channelsMu.RLock()
	for _, ch := range t.channels {
		ch.Close()
	}
	t.channelsMu.RUnlock()

	// Close WAL
	t.wal.Close()
}
