package wal

import (
	"fmt"
	"sync"
	"time"

	"github.com/kaiwenlin/gomq/internal/message"
)

// BatchWriter accumulates writes and flushes them in batches to reduce syscalls.
// Key performance optimization: reduces disk IOPS from thousands/sec to ~20/sec.
type BatchWriter struct {
	wal           *WAL
	inChan        chan *batchEntry // buffered channel for incoming writes
	flushInterval time.Duration   // max time before flushing (default 50ms)
	maxBatchSize  int             // max messages per batch (default 512)
	stopCh        chan struct{}
	stopped       chan struct{} // closed when flushLoop exits; signals Write() callers
	wg            sync.WaitGroup
}

// batchEntry represents a single write request with a result channel.
type batchEntry struct {
	msg    *message.Message
	result chan<- batchResult
}

// batchResult is the result sent back to the caller after a batch flush.
type batchResult struct {
	offset uint64
	err    error
}

// NewBatchWriter creates a new batch writer wrapping the given WAL.
func NewBatchWriter(wal *WAL, flushInterval time.Duration, maxBatchSize int) *BatchWriter {
	if flushInterval <= 0 {
		flushInterval = 50 * time.Millisecond
	}
	if maxBatchSize <= 0 {
		maxBatchSize = 512
	}

	bw := &BatchWriter{
		wal:           wal,
		inChan:        make(chan *batchEntry, 8192),
		flushInterval: flushInterval,
		maxBatchSize:  maxBatchSize,
		stopCh:        make(chan struct{}),
		stopped:       make(chan struct{}),
	}

	bw.wg.Add(1)
	go bw.flushLoop()

	return bw
}

// Write sends a message to the batch writer and blocks until the batch is flushed.
// Returns the assigned WAL offset.
func (bw *BatchWriter) Write(msg *message.Message) (uint64, error) {
	resultCh := make(chan batchResult, 1)
	entry := &batchEntry{
		msg:    msg,
		result: resultCh,
	}

	select {
	case bw.inChan <- entry:
	case <-bw.stopCh:
		return 0, fmt.Errorf("batch writer is shutting down")
	}

	// Block until the batch flush completes
	res := <-resultCh
	return res.offset, res.err
}

// flushLoop is the core goroutine that collects messages and flushes batches.
// Uses stopCh to signal shutdown instead of closing inChan, preventing
// "send on closed channel" panics from concurrent Write() callers.
func (bw *BatchWriter) flushLoop() {
	defer bw.wg.Done()
	defer close(bw.stopped)

	ticker := time.NewTicker(bw.flushInterval)
	defer ticker.Stop()

	batch := make([]*batchEntry, 0, bw.maxBatchSize)

	for {
		select {
		case entry := <-bw.inChan:
			batch = append(batch, entry)
			if len(batch) >= bw.maxBatchSize {
				bw.flush(batch)
				batch = make([]*batchEntry, 0, bw.maxBatchSize)
			}

		case <-ticker.C:
			if len(batch) > 0 {
				bw.flush(batch)
				batch = make([]*batchEntry, 0, bw.maxBatchSize)
			}

		case <-bw.stopCh:
			// Drain remaining entries from the channel without closing it.
			// This avoids the "send on closed channel" panic (bug C-6).
		drain:
			for {
				select {
				case entry := <-bw.inChan:
					batch = append(batch, entry)
				default:
					break drain
				}
			}
			if len(batch) > 0 {
				bw.flush(batch)
			}
			return
		}
	}
}

// flush writes a batch of messages to the WAL in a single operation.
func (bw *BatchWriter) flush(batch []*batchEntry) {
	msgs := make([]*message.Message, len(batch))
	for i, entry := range batch {
		msgs[i] = entry.msg
	}

	offsets, err := bw.wal.AppendBatch(msgs)

	// Fsync the active log file for durability via lock-protected method
	if err == nil {
		if syncErr := bw.wal.SyncActiveSegment(); syncErr != nil {
			err = fmt.Errorf("fsync: %w", syncErr)
		}
	}

	// Send results back to each caller
	for i, entry := range batch {
		result := batchResult{err: err}
		if err == nil && i < len(offsets) {
			result.offset = offsets[i]
		}
		entry.result <- result
	}
}

// Close gracefully shuts down the batch writer, flushing any remaining messages.
func (bw *BatchWriter) Close() error {
	close(bw.stopCh)
	bw.wg.Wait()
	return nil
}
