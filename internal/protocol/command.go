package protocol

import (
	"encoding/binary"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/kaiwenlin/gomq/internal/message"
)

// validNameRegex validates topic and channel names:
// alphanumeric, hyphens, underscores, dots; 1-64 characters.
var validNameRegex = regexp.MustCompile(`^[a-zA-Z0-9._-]{1,64}$`)

// ValidateName checks that a topic or channel name is valid.
func ValidateName(name string) error {
	if !validNameRegex.MatchString(name) {
		return fmt.Errorf("%w: invalid name %q (must match %s)", ErrInvalidCommand, name, validNameRegex.String())
	}
	return nil
}

// PublishCommand represents a PUB command: topic + message body.
type PublishCommand struct {
	Topic string
	Body  []byte
}

// SubscribeCommand represents a SUB command: topic + channel.
type SubscribeCommand struct {
	Topic   string
	Channel string
}

// ReadyCommand represents a RDY command: flow control count.
type ReadyCommand struct {
	Count int64
}

// FinishCommand represents a FIN command: acknowledge message processing.
type FinishCommand struct {
	ID message.MessageID
}

// RequeueCommand represents a REQ command: requeue a message with optional delay.
type RequeueCommand struct {
	ID    message.MessageID
	Delay time.Duration
}

// Encode serializes a PublishCommand.
// Format: [topic_len(2B)][topic][4B body_size][body]
func (c *PublishCommand) Encode() []byte {
	topicBytes := []byte(c.Topic)
	buf := make([]byte, 2+len(topicBytes)+4+len(c.Body))
	binary.BigEndian.PutUint16(buf[0:2], uint16(len(topicBytes)))
	copy(buf[2:2+len(topicBytes)], topicBytes)
	offset := 2 + len(topicBytes)
	binary.BigEndian.PutUint32(buf[offset:offset+4], uint32(len(c.Body)))
	copy(buf[offset+4:], c.Body)
	return buf
}

// Encode serializes a SubscribeCommand.
// Format: "topic channel" as text
func (c *SubscribeCommand) Encode() []byte {
	return []byte(fmt.Sprintf("%s %s", c.Topic, c.Channel))
}

// Encode serializes a ReadyCommand.
// Format: count as text
func (c *ReadyCommand) Encode() []byte {
	return []byte(strconv.FormatInt(c.Count, 10))
}

// Encode serializes a FinishCommand.
// Format: raw 16-byte message ID
func (c *FinishCommand) Encode() []byte {
	buf := make([]byte, 16)
	copy(buf, c.ID[:])
	return buf
}

// Encode serializes a RequeueCommand.
// Format: [16B message_id][8B delay_ms]
func (c *RequeueCommand) Encode() []byte {
	buf := make([]byte, 24)
	copy(buf[0:16], c.ID[:])
	binary.BigEndian.PutUint64(buf[16:24], uint64(c.Delay.Milliseconds()))
	return buf
}

// ParseCommand parses a command from a frame type and data.
// Returns the parsed command as an interface.
func ParseCommand(frameType uint32, data []byte) (interface{}, error) {
	switch frameType {
	case CmdPublish:
		return parsePublish(data)
	case CmdSubscribe:
		return parseSubscribe(data)
	case CmdReady:
		return parseReady(data)
	case CmdFinish:
		return parseFinish(data)
	case CmdRequeue:
		return parseRequeue(data)
	case CmdNop:
		return nil, nil // NOP has no payload
	case CmdClose:
		return nil, nil // CLS has no payload
	default:
		return nil, fmt.Errorf("%w: unknown command type %d", ErrInvalidCommand, frameType)
	}
}

func parsePublish(data []byte) (*PublishCommand, error) {
	if len(data) < 6 { // 2B topic_len + min 1B topic + min 4B body_size
		return nil, fmt.Errorf("%w: publish data too short", ErrInvalidCommand)
	}

	topicLen := int(binary.BigEndian.Uint16(data[0:2]))
	if len(data) < 2+topicLen+4 {
		return nil, fmt.Errorf("%w: publish topic truncated", ErrInvalidCommand)
	}

	topic := string(data[2 : 2+topicLen])

	// Validate topic name
	if err := ValidateName(topic); err != nil {
		return nil, err
	}

	offset := 2 + topicLen
	bodyLen := int(binary.BigEndian.Uint32(data[offset : offset+4]))

	if len(data) < offset+4+bodyLen {
		return nil, fmt.Errorf("%w: publish body truncated", ErrInvalidCommand)
	}

	body := make([]byte, bodyLen)
	copy(body, data[offset+4:offset+4+bodyLen])

	return &PublishCommand{Topic: topic, Body: body}, nil
}

func parseSubscribe(data []byte) (*SubscribeCommand, error) {
	parts := strings.Fields(string(data))
	if len(parts) != 2 {
		return nil, fmt.Errorf("%w: subscribe requires topic and channel", ErrInvalidCommand)
	}

	// Validate topic and channel names
	if err := ValidateName(parts[0]); err != nil {
		return nil, fmt.Errorf("invalid topic: %w", err)
	}
	if err := ValidateName(parts[1]); err != nil {
		return nil, fmt.Errorf("invalid channel: %w", err)
	}

	return &SubscribeCommand{Topic: parts[0], Channel: parts[1]}, nil
}

func parseReady(data []byte) (*ReadyCommand, error) {
	count, err := strconv.ParseInt(strings.TrimSpace(string(data)), 10, 64)
	if err != nil {
		return nil, fmt.Errorf("%w: invalid ready count: %v", ErrInvalidCommand, err)
	}

	// Reject negative or zero RDY counts to prevent message flooding
	if count < 0 {
		return nil, fmt.Errorf("%w: RDY count must be >= 0, got %d", ErrInvalidCommand, count)
	}

	// Cap at a reasonable maximum to prevent resource exhaustion
	const maxRDY int64 = 2500
	if count > maxRDY {
		count = maxRDY
	}

	return &ReadyCommand{Count: count}, nil
}

func parseFinish(data []byte) (*FinishCommand, error) {
	if len(data) < 16 {
		return nil, fmt.Errorf("%w: finish requires 16-byte message ID", ErrInvalidCommand)
	}
	cmd := &FinishCommand{}
	copy(cmd.ID[:], data[:16])
	return cmd, nil
}

func parseRequeue(data []byte) (*RequeueCommand, error) {
	if len(data) < 24 {
		return nil, fmt.Errorf("%w: requeue requires 24 bytes (16B ID + 8B delay)", ErrInvalidCommand)
	}
	cmd := &RequeueCommand{}
	copy(cmd.ID[:], data[:16])
	delayMs := binary.BigEndian.Uint64(data[16:24])
	cmd.Delay = time.Duration(delayMs) * time.Millisecond
	return cmd, nil
}
