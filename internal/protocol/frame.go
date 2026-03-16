package protocol

import (
	"encoding/binary"
	"fmt"
	"io"
)

// Frame format:
// [4 bytes: frame_size (uint32, total size of frame_type + frame_body)]
// [4 bytes: frame_type (uint32)]
// [N bytes: frame_body]

// Frame type constants
const (
	FrameTypeResponse uint32 = 0 // OK, Heartbeat
	FrameTypeError    uint32 = 1 // Error message
	FrameTypeMessage  uint32 = 2 // Message delivery to consumer
)

// Command type constants
const (
	CmdPublish   uint32 = 10 // PUB topic\n[4B body_size][body]
	CmdSubscribe uint32 = 11 // SUB topic channel\n
	CmdReady     uint32 = 12 // RDY count\n
	CmdFinish    uint32 = 13 // FIN messageID\n
	CmdRequeue   uint32 = 14 // REQ messageID delay\n
	CmdNop       uint32 = 15 // NOP (heartbeat)
	CmdClose     uint32 = 16 // CLS
)

// MaxFrameSize is the maximum allowed frame size (16MB).
// Prevents OOM from malicious or corrupt frame headers.
const MaxFrameSize = 16 * 1024 * 1024

// MagicV1 is the 4-byte magic number sent at connection start: " GMQ"
var MagicV1 = [4]byte{0x20, 0x47, 0x4D, 0x51}

// Predefined responses
var (
	// OKResponse is sent to acknowledge successful commands.
	OKResponse = []byte("OK")
	// HeartbeatResponse is sent as a periodic NOP.
	HeartbeatResponse = []byte("_heartbeat_")
)

// WriteFrame writes a single frame to the writer.
func WriteFrame(w io.Writer, frameType uint32, data []byte) error {
	// frame_size = 4 (frame_type) + len(data)
	frameSize := uint32(4 + len(data))

	var header [8]byte
	binary.BigEndian.PutUint32(header[0:4], frameSize)
	binary.BigEndian.PutUint32(header[4:8], frameType)

	if _, err := w.Write(header[:]); err != nil {
		return fmt.Errorf("write frame header: %w", err)
	}
	if len(data) > 0 {
		if _, err := w.Write(data); err != nil {
			return fmt.Errorf("write frame body: %w", err)
		}
	}
	return nil
}

// ReadFrame reads a single frame from the reader.
// Returns the frame type and body data.
// Enforces MaxFrameSize to prevent OOM from malicious frame headers.
func ReadFrame(r io.Reader) (frameType uint32, data []byte, err error) {
	var header [8]byte
	if _, err := io.ReadFull(r, header[:]); err != nil {
		return 0, nil, fmt.Errorf("read frame header: %w", err)
	}

	frameSize := binary.BigEndian.Uint32(header[0:4])
	frameType = binary.BigEndian.Uint32(header[4:8])

	if frameSize < 4 {
		return 0, nil, ErrInvalidFrame
	}

	if frameSize > MaxFrameSize {
		return 0, nil, fmt.Errorf("%w: frame size %d exceeds maximum %d", ErrMessageTooLarge, frameSize, MaxFrameSize)
	}

	bodySize := frameSize - 4
	if bodySize > 0 {
		data = make([]byte, bodySize)
		if _, err := io.ReadFull(r, data); err != nil {
			return 0, nil, fmt.Errorf("read frame body: %w", err)
		}
	}

	return frameType, data, nil
}

// WriteResponse writes a response frame (OK or error).
func WriteResponse(w io.Writer, data []byte) error {
	return WriteFrame(w, FrameTypeResponse, data)
}

// WriteError writes an error frame with the error message.
func WriteError(w io.Writer, errMsg string) error {
	return WriteFrame(w, FrameTypeError, []byte(errMsg))
}

// EncodeMessageFrame encodes a message for delivery to a consumer.
// Format: [8B timestamp][2B attempts][16B message_id][N bytes body]
func EncodeMessageFrame(timestamp int64, attempts uint16, id [16]byte, body []byte) []byte {
	buf := make([]byte, 8+2+16+len(body))
	binary.BigEndian.PutUint64(buf[0:8], uint64(timestamp))
	binary.BigEndian.PutUint16(buf[8:10], attempts)
	copy(buf[10:26], id[:])
	copy(buf[26:], body)
	return buf
}

// DecodeMessageFrame decodes a message frame received by a consumer.
func DecodeMessageFrame(data []byte) (timestamp int64, attempts uint16, id [16]byte, body []byte, err error) {
	if len(data) < 26 {
		return 0, 0, id, nil, ErrInvalidFrame
	}
	timestamp = int64(binary.BigEndian.Uint64(data[0:8]))
	attempts = binary.BigEndian.Uint16(data[8:10])
	copy(id[:], data[10:26])
	body = data[26:]
	return timestamp, attempts, id, body, nil
}
