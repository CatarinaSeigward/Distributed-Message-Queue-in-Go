package wal

import (
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"

	"github.com/kaiwenlin/gomq/internal/message"
)

// WAL manages multiple segments for durable message storage.
type WAL struct {
	dir            string
	segments       []*Segment
	activeSegment  *Segment
	maxSegmentSize int64
	mu             sync.RWMutex
}

// NewWAL creates or recovers a WAL from the given directory.
// It scans for existing segment files, recovers them, and sets the active segment.
func NewWAL(dir string, maxSegmentSize int64) (*WAL, error) {
	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, fmt.Errorf("create WAL directory: %w", err)
	}

	if maxSegmentSize <= 0 {
		maxSegmentSize = DefaultMaxSegmentBytes
	}

	w := &WAL{
		dir:            dir,
		maxSegmentSize: maxSegmentSize,
	}

	// Discover existing segments by scanning for .log files
	baseOffsets, err := w.discoverSegments()
	if err != nil {
		return nil, fmt.Errorf("discover segments: %w", err)
	}

	if len(baseOffsets) == 0 {
		// No existing segments — create the first one
		seg, err := NewSegment(dir, 0, maxSegmentSize)
		if err != nil {
			return nil, fmt.Errorf("create initial segment: %w", err)
		}
		w.segments = []*Segment{seg}
		w.activeSegment = seg
	} else {
		// Recover existing segments
		for _, baseOffset := range baseOffsets {
			seg, err := NewSegment(dir, baseOffset, maxSegmentSize)
			if err != nil {
				return nil, fmt.Errorf("recover segment %d: %w", baseOffset, err)
			}
			w.segments = append(w.segments, seg)
		}
		w.activeSegment = w.segments[len(w.segments)-1]
	}

	return w, nil
}

// discoverSegments scans the WAL directory for .log files and returns sorted base offsets.
func (w *WAL) discoverSegments() ([]uint64, error) {
	entries, err := os.ReadDir(w.dir)
	if err != nil {
		return nil, err
	}

	var offsets []uint64
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".log") {
			continue
		}
		name := strings.TrimSuffix(entry.Name(), ".log")
		offset, err := strconv.ParseUint(name, 10, 64)
		if err != nil {
			continue // skip non-conforming files
		}
		offsets = append(offsets, offset)
	}

	sort.Slice(offsets, func(i, j int) bool { return offsets[i] < offsets[j] })
	return offsets, nil
}

// Append writes a message to the WAL and returns the assigned offset.
// Rotates to a new segment if the active segment is full.
func (w *WAL) Append(msg *message.Message) (uint64, error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.activeSegment.IsFull() {
		if err := w.rotate(); err != nil {
			return 0, fmt.Errorf("rotate segment: %w", err)
		}
	}

	return w.activeSegment.Append(msg)
}

// AppendBatch writes multiple messages in a single batch for performance.
// Returns the offsets assigned to each message.
func (w *WAL) AppendBatch(msgs []*message.Message) ([]uint64, error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.activeSegment.IsFull() {
		if err := w.rotate(); err != nil {
			return nil, fmt.Errorf("rotate segment: %w", err)
		}
	}

	return w.activeSegment.AppendBatch(msgs)
}

// rotate creates a new active segment.
// Syncs the old segment before switching to prevent data loss on crash.
// Must be called with w.mu held.
func (w *WAL) rotate() error {
	// Sync old segment before switching to ensure durability
	if err := w.activeSegment.Sync(); err != nil {
		return fmt.Errorf("sync old segment: %w", err)
	}

	nextBaseOffset := w.activeSegment.nextOffset
	seg, err := NewSegment(w.dir, nextBaseOffset, w.maxSegmentSize)
	if err != nil {
		return err
	}
	w.segments = append(w.segments, seg)
	w.activeSegment = seg
	return nil
}

// Read reads a message at the given absolute offset.
// Uses binary search to find the correct segment.
func (w *WAL) Read(offset uint64) (*message.Message, error) {
	w.mu.RLock()
	defer w.mu.RUnlock()

	seg := w.findSegment(offset)
	if seg == nil {
		return nil, fmt.Errorf("no segment contains offset %d", offset)
	}

	return seg.Read(offset)
}

// findSegment locates the segment containing the given offset via binary search.
// Must be called with w.mu held (read or write).
func (w *WAL) findSegment(offset uint64) *Segment {
	i := sort.Search(len(w.segments), func(i int) bool {
		return w.segments[i].baseOffset > offset
	})
	if i == 0 {
		return nil
	}
	seg := w.segments[i-1]
	if offset >= seg.baseOffset && offset < seg.nextOffset {
		return seg
	}
	return nil
}

// TruncateBefore removes all segments entirely before the given offset.
// Used for log compaction.
func (w *WAL) TruncateBefore(offset uint64) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	var remaining []*Segment
	for _, seg := range w.segments {
		if seg.nextOffset <= offset && seg != w.activeSegment {
			if err := seg.Remove(); err != nil {
				return fmt.Errorf("remove segment %d: %w", seg.baseOffset, err)
			}
		} else {
			remaining = append(remaining, seg)
		}
	}
	w.segments = remaining
	return nil
}

// Sync flushes all segments to disk.
func (w *WAL) Sync() error {
	w.mu.RLock()
	defer w.mu.RUnlock()

	for _, seg := range w.segments {
		if err := seg.Sync(); err != nil {
			return err
		}
	}
	return nil
}

// SyncActiveSegment syncs only the active segment to disk.
// This is used by the batch writer after flushing, protected by the WAL lock
// to prevent TOCTOU races where activeSegment could be swapped during rotation.
func (w *WAL) SyncActiveSegment() error {
	w.mu.RLock()
	defer w.mu.RUnlock()
	return w.activeSegment.Sync()
}

// Close syncs and closes all segments.
func (w *WAL) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()

	for _, seg := range w.segments {
		if err := seg.Close(); err != nil {
			return err
		}
	}
	return nil
}

// OldestOffset returns the base offset of the first segment.
func (w *WAL) OldestOffset() uint64 {
	w.mu.RLock()
	defer w.mu.RUnlock()
	if len(w.segments) == 0 {
		return 0
	}
	return w.segments[0].baseOffset
}

// NewestOffset returns the next offset to be assigned.
func (w *WAL) NewestOffset() uint64 {
	w.mu.RLock()
	defer w.mu.RUnlock()
	return w.activeSegment.nextOffset
}

// Dir returns the WAL directory path.
func (w *WAL) Dir() string {
	return w.dir
}
