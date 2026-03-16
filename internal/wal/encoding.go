// Package wal implements a Write-Ahead Log for durable message storage.
package wal

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"

	"github.com/kaiwenlin/gomq/internal/message"
)

// Record on-disk format:
// [4 bytes: record_length (uint32, big-endian)] - length of CRC + payload
// [4 bytes: CRC32 checksum of payload]
// [N bytes: payload (serialized Message)]

const recordHeaderSize = 4 + 4 // record_length + CRC32

// EncodeRecord serializes a message into the on-disk record format.
func EncodeRecord(msg *message.Message) ([]byte, error) {
	payload := msg.Encode()
	totalSize := recordHeaderSize + len(payload)

	buf := make([]byte, totalSize)
	// record_length = CRC (4 bytes) + payload length
	binary.BigEndian.PutUint32(buf[0:4], uint32(4+len(payload)))
	// CRC32 of payload
	checksum := crc32.ChecksumIEEE(payload)
	binary.BigEndian.PutUint32(buf[4:8], checksum)
	// payload
	copy(buf[8:], payload)

	return buf, nil
}

// DecodeRecord reads a single record from the reader and returns the decoded message.
func DecodeRecord(reader io.Reader) (*message.Message, error) {
	// Read record length
	var lengthBuf [4]byte
	if _, err := io.ReadFull(reader, lengthBuf[:]); err != nil {
		return nil, fmt.Errorf("read record length: %w", err)
	}
	recordLen := binary.BigEndian.Uint32(lengthBuf[:])

	if recordLen < 4 {
		return nil, errors.New("invalid record: length too small")
	}

	// Read CRC + payload
	data := make([]byte, recordLen)
	if _, err := io.ReadFull(reader, data); err != nil {
		return nil, fmt.Errorf("read record data: %w", err)
	}

	// Extract and verify CRC
	storedCRC := binary.BigEndian.Uint32(data[0:4])
	payload := data[4:]
	actualCRC := crc32.ChecksumIEEE(payload)
	if storedCRC != actualCRC {
		return nil, fmt.Errorf("CRC mismatch: stored=%d actual=%d", storedCRC, actualCRC)
	}

	// Decode the message from payload
	msg, err := message.DecodeMessage(payload)
	if err != nil {
		return nil, fmt.Errorf("decode message: %w", err)
	}

	return msg, nil
}

// RecordSize returns the total on-disk size of a record for a given message.
// Uses message.MessageHeaderSize constant to avoid hardcoded magic numbers.
func RecordSize(msg *message.Message) int {
	return recordHeaderSize + message.MessageHeaderSize + len(msg.Body)
}
