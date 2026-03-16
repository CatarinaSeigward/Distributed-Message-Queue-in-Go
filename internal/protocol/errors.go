// Package protocol defines the GoMQ binary TCP protocol.
package protocol

import "errors"

// Sentinel errors for protocol-level error conditions.
var (
	ErrTopicNotFound      = errors.New("topic not found")
	ErrInvalidFrame       = errors.New("invalid frame")
	ErrMessageTooLarge    = errors.New("message too large")
	ErrNotLeader          = errors.New("not leader")
	ErrReplicationTimeout = errors.New("replication timeout")
	ErrInvalidCommand     = errors.New("invalid command")
	ErrBadProtocol        = errors.New("bad protocol version")
)
