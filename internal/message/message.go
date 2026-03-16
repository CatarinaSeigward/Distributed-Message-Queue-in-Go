// Package message defines the core message type used throughout GoMQ.
package message

import (
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"time"
)

// MessageID is a 128-bit unique identifier for each message.
type MessageID [16]byte

// Message represents a single message in the queue.
type Message struct {
	ID        MessageID
	Timestamp int64  // UnixNano
	Attempts  uint16 // delivery attempt count, incremented on requeue
	Body      []byte
}

// MessageHeaderSize is the fixed overhead: 16B ID + 8B timestamp + 2B attempts + 4B body_len.
// Exported so other packages (e.g., WAL encoding) can reference it instead of hardcoding.
const MessageHeaderSize = 16 + 8 + 2 + 4

// keep backward compat with internal uses
const messageHeaderSize = MessageHeaderSize

// NewMessageID generates a unique MessageID using 128 bits of cryptographic randomness.
// This eliminates the nanosecond-collision risk of the previous timestamp+random design.
func NewMessageID() MessageID {
	var id MessageID
	rand.Read(id[:])
	return id
}

// NewMessage creates a new Message with a generated ID and current timestamp.
func NewMessage(body []byte) *Message {
	return &Message{
		ID:        NewMessageID(),
		Timestamp: time.Now().UnixNano(),
		Attempts:  0,
		Body:     body,
	}
}

// Encode serializes the message into wire format:
// [16B ID][8B timestamp][2B attempts][4B body_len][body]
func (m *Message) Encode() []byte {
	buf := make([]byte, messageHeaderSize+len(m.Body))
	copy(buf[0:16], m.ID[:])
	binary.BigEndian.PutUint64(buf[16:24], uint64(m.Timestamp))
	binary.BigEndian.PutUint16(buf[24:26], m.Attempts)
	binary.BigEndian.PutUint32(buf[26:30], uint32(len(m.Body)))
	copy(buf[30:], m.Body)
	return buf
}

// DecodeMessage deserializes a message from wire format bytes.
func DecodeMessage(data []byte) (*Message, error) {
	if len(data) < messageHeaderSize {
		return nil, errors.New("message data too short")
	}

	msg := &Message{}
	copy(msg.ID[:], data[0:16])
	msg.Timestamp = int64(binary.BigEndian.Uint64(data[16:24]))
	msg.Attempts = binary.BigEndian.Uint16(data[24:26])

	bodyLen := binary.BigEndian.Uint32(data[26:30])
	if uint32(len(data)-messageHeaderSize) < bodyLen {
		return nil, fmt.Errorf("message body truncated: expected %d bytes, got %d", bodyLen, len(data)-messageHeaderSize)
	}

	msg.Body = make([]byte, bodyLen)
	copy(msg.Body, data[30:30+bodyLen])
	return msg, nil
}
