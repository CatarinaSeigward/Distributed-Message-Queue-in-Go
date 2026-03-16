package message

import (
	"bytes"
	"testing"
)

func TestNewMessageID(t *testing.T) {
	id1 := NewMessageID()
	id2 := NewMessageID()
	if id1 == id2 {
		t.Fatal("expected unique message IDs")
	}
}

func TestMessageEncodeDecode(t *testing.T) {
	body := []byte("hello, gomq!")
	msg := NewMessage(body)
	msg.Attempts = 3

	encoded := msg.Encode()
	decoded, err := DecodeMessage(encoded)
	if err != nil {
		t.Fatalf("decode error: %v", err)
	}

	if decoded.ID != msg.ID {
		t.Errorf("ID mismatch: got %x, want %x", decoded.ID, msg.ID)
	}
	if decoded.Timestamp != msg.Timestamp {
		t.Errorf("Timestamp mismatch: got %d, want %d", decoded.Timestamp, msg.Timestamp)
	}
	if decoded.Attempts != msg.Attempts {
		t.Errorf("Attempts mismatch: got %d, want %d", decoded.Attempts, msg.Attempts)
	}
	if !bytes.Equal(decoded.Body, msg.Body) {
		t.Errorf("Body mismatch: got %q, want %q", decoded.Body, msg.Body)
	}
}

func TestDecodeMessageTooShort(t *testing.T) {
	_, err := DecodeMessage([]byte{1, 2, 3})
	if err == nil {
		t.Fatal("expected error for short data")
	}
}

func TestDecodeMessageTruncatedBody(t *testing.T) {
	msg := NewMessage([]byte("test"))
	encoded := msg.Encode()
	// Truncate the body
	_, err := DecodeMessage(encoded[:len(encoded)-2])
	if err == nil {
		t.Fatal("expected error for truncated body")
	}
}

func TestEmptyBody(t *testing.T) {
	msg := NewMessage([]byte{})
	encoded := msg.Encode()
	decoded, err := DecodeMessage(encoded)
	if err != nil {
		t.Fatalf("decode error: %v", err)
	}
	if len(decoded.Body) != 0 {
		t.Errorf("expected empty body, got %d bytes", len(decoded.Body))
	}
}
