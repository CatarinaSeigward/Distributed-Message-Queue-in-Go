package wal

import (
	"bytes"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"

	"github.com/kaiwenlin/gomq/internal/message"
)

const (
	// DefaultMaxSegmentBytes is the default maximum segment size (64MB).
	DefaultMaxSegmentBytes int64 = 64 * 1024 * 1024
	// indexInterval controls how often a sparse index entry is written.
	indexInterval uint64 = 100
)

// Segment represents a single pair of log + index files.
type Segment struct {
	baseOffset uint64
	nextOffset uint64
	logFile    *os.File
	index      *Index
	size       int64 // current .log file size in bytes
	maxBytes   int64 // max segment size
	mu         sync.Mutex
}

// segmentLogPath returns the path for the segment's log file.
func segmentLogPath(dir string, baseOffset uint64) string {
	return filepath.Join(dir, fmt.Sprintf("%020d.log", baseOffset))
}

// segmentIdxPath returns the path for the segment's index file.
func segmentIdxPath(dir string, baseOffset uint64) string {
	return filepath.Join(dir, fmt.Sprintf("%020d.idx", baseOffset))
}

// NewSegment creates or reopens a segment at the given base offset.
// On reopen, it performs recovery: verifies CRCs and truncates partial trailing records.
func NewSegment(dir string, baseOffset uint64, maxBytes int64) (*Segment, error) {
	logPath := segmentLogPath(dir, baseOffset)
	idxPath := segmentIdxPath(dir, baseOffset)

	logFile, err := os.OpenFile(logPath, os.O_RDWR|os.O_CREATE, 0644)
	if err != nil {
		return nil, fmt.Errorf("open log file: %w", err)
	}

	idx, err := NewIndex(idxPath)
	if err != nil {
		logFile.Close()
		return nil, fmt.Errorf("open index: %w", err)
	}

	seg := &Segment{
		baseOffset: baseOffset,
		nextOffset: baseOffset,
		logFile:    logFile,
		index:      idx,
		maxBytes:   maxBytes,
	}

	// Recover: scan all records to determine nextOffset and valid file size
	if err := seg.recover(); err != nil {
		logFile.Close()
		idx.Close()
		return nil, fmt.Errorf("segment recovery: %w", err)
	}

	return seg, nil
}

// recover scans the log file from the beginning, verifying CRCs.
// It sets nextOffset and size based on the last valid record.
// Any partial trailing record is truncated.
func (s *Segment) recover() error {
	if _, err := s.logFile.Seek(0, io.SeekStart); err != nil {
		return err
	}

	var validSize int64
	offset := s.baseOffset

	for {
		startPos := validSize
		msg, err := DecodeRecord(s.logFile)
		if err != nil {
			// Reached end or encountered a corrupt/partial record — truncate here
			break
		}
		_ = msg
		recordBytes := RecordSize(msg)
		validSize = startPos + int64(recordBytes)
		offset++
	}

	// Truncate any partial trailing data
	if err := s.logFile.Truncate(validSize); err != nil {
		return fmt.Errorf("truncate partial record: %w", err)
	}
	if _, err := s.logFile.Seek(validSize, io.SeekStart); err != nil {
		return err
	}

	// Rebuild index for recovered data
	relOffset := offset - s.baseOffset
	if err := s.index.TruncateAfter(relOffset); err != nil {
		return fmt.Errorf("truncate index: %w", err)
	}

	s.nextOffset = offset
	s.size = validSize

	return nil
}

// Append writes a message to the segment and returns the assigned offset.
func (s *Segment) Append(msg *message.Message) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	record, err := EncodeRecord(msg)
	if err != nil {
		return 0, fmt.Errorf("encode record: %w", err)
	}

	// Record current file position for index
	position := s.size

	n, err := s.logFile.Write(record)
	if err != nil {
		return 0, fmt.Errorf("write record: %w", err)
	}

	offset := s.nextOffset
	relOffset := offset - s.baseOffset

	// Write sparse index entry every indexInterval records
	if relOffset%indexInterval == 0 {
		if err := s.index.Append(relOffset, uint64(position)); err != nil {
			return 0, fmt.Errorf("write index entry: %w", err)
		}
	}

	s.size += int64(n)
	s.nextOffset++

	return offset, nil
}

// AppendBatch writes multiple encoded records as a single write call for performance.
// Returns the starting offset for the batch.
func (s *Segment) AppendBatch(msgs []*message.Message) ([]uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	var buf bytes.Buffer
	offsets := make([]uint64, 0, len(msgs))

	for _, msg := range msgs {
		record, err := EncodeRecord(msg)
		if err != nil {
			return nil, fmt.Errorf("encode record: %w", err)
		}

		position := s.size + int64(buf.Len())
		offset := s.nextOffset + uint64(len(offsets))
		relOffset := offset - s.baseOffset

		// Write sparse index entry every indexInterval records
		if relOffset%indexInterval == 0 {
			if err := s.index.Append(relOffset, uint64(position)); err != nil {
				return nil, fmt.Errorf("write index entry: %w", err)
			}
		}

		buf.Write(record)
		offsets = append(offsets, offset)
	}

	// Single write syscall for the entire batch
	n, err := s.logFile.Write(buf.Bytes())
	if err != nil {
		return nil, fmt.Errorf("write batch: %w", err)
	}

	s.size += int64(n)
	s.nextOffset += uint64(len(msgs))

	return offsets, nil
}

// Read reads a message at the given absolute offset.
// Uses the sparse index + LookupWithOffset to avoid O(n) linear scan.
func (s *Segment) Read(offset uint64) (*message.Message, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if offset < s.baseOffset || offset >= s.nextOffset {
		return nil, fmt.Errorf("offset %d out of range [%d, %d)", offset, s.baseOffset, s.nextOffset)
	}

	relOffset := offset - s.baseOffset

	// Use index to find the nearest position and its relative offset directly.
	// This avoids the O(n) linear scan that was needed when Lookup only returned position.
	position, startRelOffset := s.index.LookupWithOffset(relOffset)
	if _, err := s.logFile.Seek(int64(position), io.SeekStart); err != nil {
		return nil, fmt.Errorf("seek to position: %w", err)
	}

	// Scan forward from the indexed position to the desired offset
	for currentRelOffset := startRelOffset; currentRelOffset < relOffset; currentRelOffset++ {
		if _, err := DecodeRecord(s.logFile); err != nil {
			return nil, fmt.Errorf("scan forward at relative offset %d: %w", currentRelOffset, err)
		}
	}

	msg, err := DecodeRecord(s.logFile)
	if err != nil {
		return nil, fmt.Errorf("read record at offset %d: %w", offset, err)
	}

	return msg, nil
}

// IsFull returns true if the segment has reached its maximum size.
func (s *Segment) IsFull() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.size >= s.maxBytes
}

// Sync flushes all data to disk.
func (s *Segment) Sync() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.logFile.Sync(); err != nil {
		return err
	}
	return s.index.Sync()
}

// Close syncs and closes both log and index files.
func (s *Segment) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.logFile.Sync(); err != nil {
		return err
	}
	if err := s.logFile.Close(); err != nil {
		return err
	}
	return s.index.Close()
}

// Remove deletes the segment's log and index files from disk.
func (s *Segment) Remove() error {
	logPath := s.logFile.Name()
	idxPath := s.index.file.Name()

	if err := s.Close(); err != nil {
		return err
	}
	if err := os.Remove(logPath); err != nil && !os.IsNotExist(err) {
		return err
	}
	if err := os.Remove(idxPath); err != nil && !os.IsNotExist(err) {
		return err
	}
	return nil
}
