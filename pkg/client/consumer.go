package client

import (
	"bufio"
	"fmt"
	"log"
	"net"
	"sync"

	"github.com/kaiwenlin/gomq/internal/message"
	"github.com/kaiwenlin/gomq/internal/protocol"
)

// ConsumerMessage is the message delivered to the consumer handler.
type ConsumerMessage struct {
	ID        message.MessageID
	Timestamp int64
	Attempts  uint16
	Body      []byte
}

// Consumer is a client that subscribes to a topic/channel and receives messages.
type Consumer struct {
	addr    string
	topic   string
	channel string
	conn    net.Conn
	reader  *bufio.Reader
	writer  *bufio.Writer
	writeMu sync.Mutex // protects all writes to writer
	handler func(msg *ConsumerMessage) error

	rdyCount int64
	stopCh   chan struct{}
}

// NewConsumer creates a new consumer that subscribes to the given topic and channel.
func NewConsumer(addr, topic, channel string, handler func(*ConsumerMessage) error) (*Consumer, error) {
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("connect to %s: %w", addr, err)
	}

	c := &Consumer{
		addr:     addr,
		topic:    topic,
		channel:  channel,
		conn:     conn,
		reader:   bufio.NewReader(conn),
		writer:   bufio.NewWriter(conn),
		handler:  handler,
		rdyCount: 100,
		stopCh:   make(chan struct{}),
	}

	// Send magic version bytes
	if _, err := c.writer.Write(protocol.MagicV1[:]); err != nil {
		conn.Close()
		return nil, fmt.Errorf("send magic: %w", err)
	}
	if err := c.writer.Flush(); err != nil {
		conn.Close()
		return nil, fmt.Errorf("flush magic: %w", err)
	}

	return c, nil
}

// Start subscribes to the topic/channel and enters the message loop.
func (c *Consumer) Start() error {
	// Send SUB command
	sub := &protocol.SubscribeCommand{Topic: c.topic, Channel: c.channel}
	if err := c.writeFrameFlush(protocol.CmdSubscribe, sub.Encode()); err != nil {
		return fmt.Errorf("send SUB: %w", err)
	}

	// Read SUB OK response
	if err := c.readOK(); err != nil {
		return fmt.Errorf("SUB response: %w", err)
	}

	// Send initial RDY
	if err := c.sendRDY(c.rdyCount); err != nil {
		return fmt.Errorf("send RDY: %w", err)
	}

	// Enter message loop
	return c.messageLoop()
}

// writeFrameFlush writes a frame and flushes, protected by mutex.
func (c *Consumer) writeFrameFlush(frameType uint32, data []byte) error {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	if err := protocol.WriteFrame(c.writer, frameType, data); err != nil {
		return err
	}
	return c.writer.Flush()
}

// messageLoop reads incoming frames and processes messages.
func (c *Consumer) messageLoop() error {
	for {
		select {
		case <-c.stopCh:
			return nil
		default:
		}

		frameType, data, err := protocol.ReadFrame(c.reader)
		if err != nil {
			select {
			case <-c.stopCh:
				return nil
			default:
				return fmt.Errorf("read frame: %w", err)
			}
		}

		switch frameType {
		case protocol.FrameTypeMessage:
			if err := c.handleMessage(data); err != nil {
				log.Printf("[consumer] handle message error: %v", err)
			}
		case protocol.FrameTypeResponse:
			// Heartbeat or OK — ignore
			continue
		case protocol.FrameTypeError:
			log.Printf("[consumer] broker error: %s", string(data))
		}
	}
}

// handleMessage processes a received message frame.
func (c *Consumer) handleMessage(data []byte) error {
	ts, attempts, id, body, err := protocol.DecodeMessageFrame(data)
	if err != nil {
		return err
	}

	msg := &ConsumerMessage{
		ID:        id,
		Timestamp: ts,
		Attempts:  attempts,
		Body:      body,
	}

	// Call user handler
	if err := c.handler(msg); err != nil {
		// Handler failed — requeue immediately.
		// Propagate sendREQ error instead of silently swallowing it (bug M-4).
		if reqErr := c.sendREQ(id, 0); reqErr != nil {
			return fmt.Errorf("handler failed and REQ also failed: handler=%w, req=%v", err, reqErr)
		}
		return nil
	}

	// Handler succeeded — finish message
	return c.sendFIN(id)
}

// sendFIN sends a FIN command for the given message ID.
func (c *Consumer) sendFIN(id message.MessageID) error {
	cmd := &protocol.FinishCommand{ID: id}
	return c.writeFrameFlush(protocol.CmdFinish, cmd.Encode())
}

// sendREQ sends a REQ command for the given message ID with delay in milliseconds.
func (c *Consumer) sendREQ(id message.MessageID, delayMs uint64) error {
	cmd := &protocol.RequeueCommand{ID: id, Delay: 0}
	return c.writeFrameFlush(protocol.CmdRequeue, cmd.Encode())
}

// sendRDY sends a RDY command with the given count.
func (c *Consumer) sendRDY(count int64) error {
	cmd := &protocol.ReadyCommand{Count: count}
	return c.writeFrameFlush(protocol.CmdReady, cmd.Encode())
}

// readOK reads and validates an OK response from the broker.
func (c *Consumer) readOK() error {
	frameType, _, err := protocol.ReadFrame(c.reader)
	if err != nil {
		return err
	}
	if frameType == protocol.FrameTypeError {
		return fmt.Errorf("error response")
	}
	if frameType != protocol.FrameTypeResponse {
		return fmt.Errorf("unexpected frame type: %d", frameType)
	}
	return nil
}

// Stop signals the consumer to stop processing messages.
func (c *Consumer) Stop() error {
	close(c.stopCh)
	// Send CLS command (best effort, ignore errors)
	c.writeFrameFlush(protocol.CmdClose, nil)
	return c.conn.Close()
}
