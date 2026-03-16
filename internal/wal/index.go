package wal

import (
	"encoding/binary"
	"fmt"
	"io"
	"os"
	"sort"
)

// Index format (sparse, every Nth message):
// [8 bytes: relative_offset (uint64)]
// [8 bytes: position_in_log_file (uint64)]

const indexEntrySize = 16

// IndexEntry maps a relative offset to a position in the log file.
type IndexEntry struct {
	RelativeOffset uint64
	Position       uint64
}

// Index manages a sparse offset-to-position mapping for a segment.
type Index struct {
	file    *os.File
	entries []IndexEntry
}

// NewIndex opens or creates an index file at the given path.
// It loads all existing entries into memory on open.
func NewIndex(path string) (*Index, error) {
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0644)
	if err != nil {
		return nil, fmt.Errorf("open index file: %w", err)
	}

	idx := &Index{file: f}
	if err := idx.loadEntries(); err != nil {
		f.Close()
		return nil, fmt.Errorf("load index entries: %w", err)
	}

	return idx, nil
}

// loadEntries reads all index entries from disk into memory.
func (idx *Index) loadEntries() error {
	idx.entries = nil
	if _, err := idx.file.Seek(0, io.SeekStart); err != nil {
		return err
	}

	for {
		var buf [indexEntrySize]byte
		_, err := io.ReadFull(idx.file, buf[:])
		if err == io.EOF || err == io.ErrUnexpectedEOF {
			break
		}
		if err != nil {
			return err
		}

		entry := IndexEntry{
			RelativeOffset: binary.BigEndian.Uint64(buf[0:8]),
			Position:       binary.BigEndian.Uint64(buf[8:16]),
		}
		idx.entries = append(idx.entries, entry)
	}

	return nil
}

// Append adds a new index entry and writes it to disk.
func (idx *Index) Append(relativeOffset, position uint64) error {
	entry := IndexEntry{
		RelativeOffset: relativeOffset,
		Position:       position,
	}

	var buf [indexEntrySize]byte
	binary.BigEndian.PutUint64(buf[0:8], relativeOffset)
	binary.BigEndian.PutUint64(buf[8:16], position)

	if _, err := idx.file.Write(buf[:]); err != nil {
		return fmt.Errorf("write index entry: %w", err)
	}

	idx.entries = append(idx.entries, entry)
	return nil
}

// Lookup finds the closest index entry at or before the given relative offset.
// Returns the position in the log file to start scanning from.
// If no entry is found (offset before first index), returns position 0.
func (idx *Index) Lookup(relativeOffset uint64) uint64 {
	if len(idx.entries) == 0 {
		return 0
	}

	// Binary search for the largest entry <= relativeOffset
	i := sort.Search(len(idx.entries), func(i int) bool {
		return idx.entries[i].RelativeOffset > relativeOffset
	})

	if i == 0 {
		return 0
	}
	return idx.entries[i-1].Position
}

// LookupWithOffset finds the closest index entry at or before the given relative offset.
// Returns both the file position and the relative offset of the index entry.
// This avoids the O(n) reverse lookup in Segment.Read() (bug H-1).
func (idx *Index) LookupWithOffset(relativeOffset uint64) (position uint64, entryRelOffset uint64) {
	if len(idx.entries) == 0 {
		return 0, 0
	}

	// Binary search for the largest entry <= relativeOffset
	i := sort.Search(len(idx.entries), func(i int) bool {
		return idx.entries[i].RelativeOffset > relativeOffset
	})

	if i == 0 {
		return 0, 0
	}
	entry := idx.entries[i-1]
	return entry.Position, entry.RelativeOffset
}

// TruncateAfter removes all index entries with RelativeOffset > relativeOffset
// and truncates the file accordingly.
func (idx *Index) TruncateAfter(relativeOffset uint64) error {
	// Find the first entry to remove
	keepCount := 0
	for _, e := range idx.entries {
		if e.RelativeOffset > relativeOffset {
			break
		}
		keepCount++
	}

	idx.entries = idx.entries[:keepCount]

	// Truncate the file
	newSize := int64(keepCount) * indexEntrySize
	if err := idx.file.Truncate(newSize); err != nil {
		return fmt.Errorf("truncate index: %w", err)
	}
	if _, err := idx.file.Seek(newSize, io.SeekStart); err != nil {
		return fmt.Errorf("seek after truncate: %w", err)
	}

	return nil
}

// Sync flushes index data to disk.
func (idx *Index) Sync() error {
	return idx.file.Sync()
}

// Close syncs and closes the index file.
func (idx *Index) Close() error {
	if err := idx.Sync(); err != nil {
		return err
	}
	return idx.file.Close()
}
