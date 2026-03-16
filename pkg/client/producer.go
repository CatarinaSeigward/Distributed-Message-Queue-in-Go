// Package client provides Go client libraries for GoMQ producers and consumers.
package client

import (
	"bufio"
	"fmt"
	"net"
	"sync"

	"github.com/kaiwenlin/gomq/internal/protocol"
)

// Producer is a client that publishes messages to a GoMQ broker.
// All public methods are safe for concurrent use.
type Producer struct {
	addr   string
	conn   net.Conn
	reader *bufio.Reader
	writer *bufio.Writer
	mu     sync.Mutex // protects the entire write-flush-read cycle
}

// NewProducer connects to a GoMQ broker at the given address.
func NewProducer(addr string) (*Producer, error) {
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("connect to %s: %w", addr, err)
	}

	p := &Producer{
		addr:   addr,
		conn:   conn,
		reader: bufio.NewReader(conn),
		writer: bufio.NewWriter(conn),
	}

	// Send magic version bytes
	if _, err := p.writer.Write(protocol.MagicV1[:]); err != nil {
		conn.Close()
		return nil, fmt.Errorf("send magic: %w", err)
	}
	if err := p.writer.Flush(); err != nil {
		conn.Close()
		return nil, fmt.Errorf("flush magic: %w", err)
	}

	return p, nil
}

// Publish sends a message to the given topic and waits for an OK response.
// Safe for concurrent use — serializes the write-flush-read cycle with a mutex.
func (p *Producer) Publish(topic string, body []byte) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	cmd := &protocol.PublishCommand{Topic: topic, Body: body}
	if err := protocol.WriteFrame(p.writer, protocol.CmdPublish, cmd.Encode()); err != nil {
		return fmt.Errorf("write publish frame: %w", err)
	}
	if err := p.writer.Flush(); err != nil {
		return fmt.Errorf("flush: %w", err)
	}

	// Read response
	frameType, data, err := protocol.ReadFrame(p.reader)
	if err != nil {
		return fmt.Errorf("read response: %w", err)
	}

	if frameType == protocol.FrameTypeError {
		return fmt.Errorf("broker error: %s", string(data))
	}
	if frameType != protocol.FrameTypeResponse {
		return fmt.Errorf("unexpected frame type: %d", frameType)
	}

	return nil
}

// Close closes the producer connection.
func (p *Producer) Close() error {
	p.mu.Lock()
	defer p.mu.Unlock()

	// Send CLS command
	protocol.WriteFrame(p.writer, protocol.CmdClose, nil)
	p.writer.Flush()
	return p.conn.Close()
}
