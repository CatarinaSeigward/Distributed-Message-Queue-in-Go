package wal

import (
	"bytes"
	"fmt"
	"os"
	"testing"

	"github.com/kaiwenlin/gomq/internal/message"
)

// --- Encoding tests ---

func TestEncodeDecodeRecord(t *testing.T) {
	msg := message.NewMessage([]byte("test payload"))
	record, err := EncodeRecord(msg)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}

	reader := bytes.NewReader(record)
	decoded, err := DecodeRecord(reader)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}

	if decoded.ID != msg.ID {
		t.Errorf("ID mismatch")
	}
	if !bytes.Equal(decoded.Body, msg.Body) {
		t.Errorf("body mismatch")
	}
}

func TestDecodeRecordCRCMismatch(t *testing.T) {
	msg := message.NewMessage([]byte("test"))
	record, _ := EncodeRecord(msg)
	// Corrupt the payload (byte after the 8-byte header)
	record[9] ^= 0xFF
	_, err := DecodeRecord(bytes.NewReader(record))
	if err == nil {
		t.Fatal("expected CRC error")
	}
}

// --- Segment tests ---

func TestSegmentAppendRead(t *testing.T) {
	dir := t.TempDir()
	seg, err := NewSegment(dir, 0, DefaultMaxSegmentBytes)
	if err != nil {
		t.Fatalf("new segment: %v", err)
	}
	defer seg.Close()

	msgs := make([]*message.Message, 10)
	for i := 0; i < 10; i++ {
		msgs[i] = message.NewMessage([]byte(fmt.Sprintf("msg-%d", i)))
		offset, err := seg.Append(msgs[i])
		if err != nil {
			t.Fatalf("append %d: %v", i, err)
		}
		if offset != uint64(i) {
			t.Errorf("expected offset %d, got %d", i, offset)
		}
	}

	// Read back each message
	for i := 0; i < 10; i++ {
		read, err := seg.Read(uint64(i))
		if err != nil {
			t.Fatalf("read %d: %v", i, err)
		}
		if !bytes.Equal(read.Body, msgs[i].Body) {
			t.Errorf("body mismatch at %d: got %q, want %q", i, read.Body, msgs[i].Body)
		}
	}
}

func TestSegmentIsFull(t *testing.T) {
	dir := t.TempDir()
	// Very small max size to trigger rotation
	seg, err := NewSegment(dir, 0, 100)
	if err != nil {
		t.Fatalf("new segment: %v", err)
	}
	defer seg.Close()

	// Write until full
	for i := 0; i < 10; i++ {
		seg.Append(message.NewMessage([]byte("data")))
		if seg.IsFull() {
			return // success
		}
	}
	t.Fatal("segment should have been full")
}

func TestSegmentRecovery(t *testing.T) {
	dir := t.TempDir()
	seg, err := NewSegment(dir, 0, DefaultMaxSegmentBytes)
	if err != nil {
		t.Fatalf("new segment: %v", err)
	}

	// Write 5 messages
	for i := 0; i < 5; i++ {
		seg.Append(message.NewMessage([]byte(fmt.Sprintf("msg-%d", i))))
	}
	seg.Close()

	// Append some garbage to simulate partial write
	logPath := segmentLogPath(dir, 0)
	f, _ := openFileAppend(logPath)
	f.Write([]byte{0xFF, 0xFF, 0xFF}) // partial record
	f.Close()

	// Reopen — should recover and truncate the partial record
	seg2, err := NewSegment(dir, 0, DefaultMaxSegmentBytes)
	if err != nil {
		t.Fatalf("reopen segment: %v", err)
	}
	defer seg2.Close()

	if seg2.nextOffset != 5 {
		t.Errorf("expected nextOffset=5 after recovery, got %d", seg2.nextOffset)
	}

	// Verify we can still read all 5 messages
	for i := 0; i < 5; i++ {
		_, err := seg2.Read(uint64(i))
		if err != nil {
			t.Fatalf("read %d after recovery: %v", i, err)
		}
	}
}

func openFileAppend(path string) (*os.File, error) {
	return os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0644)
}

// --- Index tests ---

func TestIndexAppendLookup(t *testing.T) {
	dir := t.TempDir()
	idx, err := NewIndex(dir + "/test.idx")
	if err != nil {
		t.Fatalf("new index: %v", err)
	}
	defer idx.Close()

	idx.Append(0, 0)
	idx.Append(100, 5000)
	idx.Append(200, 12000)

	// Lookup offset 150 should return position of entry 100
	pos := idx.Lookup(150)
	if pos != 5000 {
		t.Errorf("expected position 5000, got %d", pos)
	}

	// Lookup offset 50 should return position of entry 0
	pos = idx.Lookup(50)
	if pos != 0 {
		t.Errorf("expected position 0, got %d", pos)
	}

	// Lookup exact match at 200
	pos = idx.Lookup(200)
	if pos != 12000 {
		t.Errorf("expected position 12000, got %d", pos)
	}
}

func TestIndexPersistence(t *testing.T) {
	dir := t.TempDir()
	path := dir + "/test.idx"

	idx, _ := NewIndex(path)
	idx.Append(0, 0)
	idx.Append(100, 5000)
	idx.Close()

	// Reopen
	idx2, err := NewIndex(path)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer idx2.Close()

	if len(idx2.entries) != 2 {
		t.Fatalf("expected 2 entries, got %d", len(idx2.entries))
	}
	if idx2.entries[1].Position != 5000 {
		t.Errorf("expected position 5000, got %d", idx2.entries[1].Position)
	}
}

// --- WAL Manager tests ---

func TestWALAppendRead(t *testing.T) {
	dir := t.TempDir()
	w, err := NewWAL(dir, DefaultMaxSegmentBytes)
	if err != nil {
		t.Fatalf("new WAL: %v", err)
	}
	defer w.Close()

	msgs := make([]*message.Message, 20)
	for i := 0; i < 20; i++ {
		msgs[i] = message.NewMessage([]byte(fmt.Sprintf("wal-msg-%d", i)))
		offset, err := w.Append(msgs[i])
		if err != nil {
			t.Fatalf("append %d: %v", i, err)
		}
		if offset != uint64(i) {
			t.Errorf("expected offset %d, got %d", i, offset)
		}
	}

	// Read all messages back
	for i := 0; i < 20; i++ {
		read, err := w.Read(uint64(i))
		if err != nil {
			t.Fatalf("read %d: %v", i, err)
		}
		if !bytes.Equal(read.Body, msgs[i].Body) {
			t.Errorf("body mismatch at %d", i)
		}
	}
}

func TestWALSegmentRotation(t *testing.T) {
	dir := t.TempDir()
	// Very small segment size to trigger rotation
	w, err := NewWAL(dir, 200)
	if err != nil {
		t.Fatalf("new WAL: %v", err)
	}
	defer w.Close()

	for i := 0; i < 50; i++ {
		_, err := w.Append(message.NewMessage([]byte(fmt.Sprintf("rotate-msg-%d", i))))
		if err != nil {
			t.Fatalf("append %d: %v", i, err)
		}
	}

	if len(w.segments) <= 1 {
		t.Fatal("expected multiple segments after rotation")
	}

	// Verify all messages are readable across segments
	for i := 0; i < 50; i++ {
		_, err := w.Read(uint64(i))
		if err != nil {
			t.Fatalf("read %d across segments: %v", i, err)
		}
	}
}

func TestWALRecovery(t *testing.T) {
	dir := t.TempDir()
	w, err := NewWAL(dir, DefaultMaxSegmentBytes)
	if err != nil {
		t.Fatalf("new WAL: %v", err)
	}

	for i := 0; i < 10; i++ {
		w.Append(message.NewMessage([]byte(fmt.Sprintf("persist-%d", i))))
	}
	w.Close()

	// Reopen and verify
	w2, err := NewWAL(dir, DefaultMaxSegmentBytes)
	if err != nil {
		t.Fatalf("reopen WAL: %v", err)
	}
	defer w2.Close()

	if w2.NewestOffset() != 10 {
		t.Errorf("expected newest offset 10, got %d", w2.NewestOffset())
	}

	for i := 0; i < 10; i++ {
		_, err := w2.Read(uint64(i))
		if err != nil {
			t.Fatalf("read %d after recovery: %v", i, err)
		}
	}
}

func TestWALTruncateBefore(t *testing.T) {
	dir := t.TempDir()
	w, err := NewWAL(dir, 200) // small segments
	if err != nil {
		t.Fatalf("new WAL: %v", err)
	}
	defer w.Close()

	for i := 0; i < 50; i++ {
		w.Append(message.NewMessage([]byte(fmt.Sprintf("trunc-%d", i))))
	}

	segCountBefore := len(w.segments)
	w.TruncateBefore(25)

	if len(w.segments) >= segCountBefore {
		t.Error("expected fewer segments after truncation")
	}
}

// --- BatchWriter tests ---

func TestBatchWriter(t *testing.T) {
	dir := t.TempDir()
	w, err := NewWAL(dir, DefaultMaxSegmentBytes)
	if err != nil {
		t.Fatalf("new WAL: %v", err)
	}
	defer w.Close()

	bw := NewBatchWriter(w, 10_000_000, 10) // 10ms flush, batch of 10
	defer bw.Close()

	// Write messages concurrently
	done := make(chan error, 100)
	for i := 0; i < 100; i++ {
		go func(i int) {
			msg := message.NewMessage([]byte(fmt.Sprintf("batch-%d", i)))
			_, err := bw.Write(msg)
			done <- err
		}(i)
	}

	for i := 0; i < 100; i++ {
		if err := <-done; err != nil {
			t.Fatalf("write %d: %v", i, err)
		}
	}

	// Verify all messages were written
	if w.NewestOffset() != 100 {
		t.Errorf("expected 100 messages, got %d", w.NewestOffset())
	}
}
