// Package broker implements the GoMQ message broker core.
package broker

import (
	"bufio"
	"fmt"
	"io"
	"log"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/kaiwenlin/gomq/internal/message"
	"github.com/kaiwenlin/gomq/internal/protocol"
)

// Client represents a single TCP connection to the broker.
// Each client has two goroutines: readLoop and writeLoop.
type Client struct {
	id     int64
	conn   net.Conn
	reader *bufio.Reader
	writer *bufio.Writer

	writeChan chan []byte // buffered outgoing frame data
	writeMu   sync.Mutex // protects writer flush

	readyCount int64 // atomic: how many msgs client can accept
	inFlight   int64 // atomic: msgs sent but not yet ACKed

	subscribedTopic   string
	subscribedChannel string
	channel           *Channel // the channel this client is subscribed to

	broker    *Broker
	closeCh   chan struct{}
	closeOnce sync.Once
}

var clientIDCounter int64

// NewClient creates a new client from an accepted TCP connection.
func NewClient(conn net.Conn, broker *Broker) *Client {
	return &Client{
		id:        atomic.AddInt64(&clientIDCounter, 1),
		conn:      conn,
		reader:    bufio.NewReaderSize(conn, 16384),
		writer:    bufio.NewWriterSize(conn, 16384),
		writeChan: make(chan []byte, 256),
		broker:    broker,
		closeCh:   make(chan struct{}),
	}
}

// Start begins the client's read and write loops.
func (c *Client) Start() {
	go c.readLoop()
	go c.writeLoop()
}

// IsReadyForMessages returns true if the client can accept more messages.
func (c *Client) IsReadyForMessages() bool {
	return atomic.LoadInt64(&c.inFlight) < atomic.LoadInt64(&c.readyCount)
}

// SendMessage sends a message to the client (called by Channel).
// Only call if IsReadyForMessages() is true.
func (c *Client) SendMessage(msg *message.Message) error {
	atomic.AddInt64(&c.inFlight, 1)

	frame := protocol.EncodeMessageFrame(msg.Timestamp, msg.Attempts, msg.ID, msg.Body)
	data := encodeFrame(protocol.FrameTypeMessage, frame)

	select {
	case c.writeChan <- data:
		return nil
	case <-c.closeCh:
		atomic.AddInt64(&c.inFlight, -1)
		return fmt.Errorf("client closed")
	}
}

// FinishMessage decrements the in-flight counter after a FIN.
func (c *Client) FinishMessage() {
	atomic.AddInt64(&c.inFlight, -1)
}

// readLoop reads frames from the TCP connection and dispatches commands.
func (c *Client) readLoop() {
	defer c.Close()

	for {
		frameType, data, err := protocol.ReadFrame(c.reader)
		if err != nil {
			if err != io.EOF {
				log.Printf("[client %d] read error: %v", c.id, err)
			}
			return
		}

		if err := c.handleCommand(frameType, data); err != nil {
			log.Printf("[client %d] command error: %v", c.id, err)
			c.sendError(err.Error())
		}
	}
}

// handleCommand dispatches a parsed command.
func (c *Client) handleCommand(frameType uint32, data []byte) error {
	cmd, err := protocol.ParseCommand(frameType, data)
	if err != nil {
		return err
	}

	switch v := cmd.(type) {
	case *protocol.PublishCommand:
		return c.handlePublish(v)
	case *protocol.SubscribeCommand:
		return c.handleSubscribe(v)
	case *protocol.ReadyCommand:
		return c.handleReady(v)
	case *protocol.FinishCommand:
		return c.handleFinish(v)
	case *protocol.RequeueCommand:
		return c.handleRequeue(v)
	case nil:
		// NOP or CLS
		if frameType == protocol.CmdClose {
			c.Close()
		}
		return nil
	default:
		return fmt.Errorf("unknown command type: %T", v)
	}
}

func (c *Client) handlePublish(cmd *protocol.PublishCommand) error {
	if len(cmd.Body) > c.broker.config.MaxMessageSize {
		return protocol.ErrMessageTooLarge
	}

	msg := message.NewMessage(cmd.Body)
	if err := c.broker.Publish(cmd.Topic, msg); err != nil {
		return err
	}

	c.sendOK()
	return nil
}

func (c *Client) handleSubscribe(cmd *protocol.SubscribeCommand) error {
	if c.subscribedChannel != "" {
		return fmt.Errorf("already subscribed to %s/%s", c.subscribedTopic, c.subscribedChannel)
	}

	topic, err := c.broker.GetOrCreateTopic(cmd.Topic)
	if err != nil {
		return fmt.Errorf("get or create topic %s: %w", cmd.Topic, err)
	}
	ch := topic.GetOrCreateChannel(cmd.Channel)

	c.subscribedTopic = cmd.Topic
	c.subscribedChannel = cmd.Channel
	c.channel = ch

	ch.AddClient(c)
	c.sendOK()
	return nil
}

func (c *Client) handleReady(cmd *protocol.ReadyCommand) error {
	atomic.StoreInt64(&c.readyCount, cmd.Count)
	if c.channel != nil {
		c.channel.NotifyReady()
	}
	return nil
}

func (c *Client) handleFinish(cmd *protocol.FinishCommand) error {
	if c.channel == nil {
		return fmt.Errorf("not subscribed")
	}
	return c.channel.FinishMessage(c.id, cmd.ID)
}

func (c *Client) handleRequeue(cmd *protocol.RequeueCommand) error {
	if c.channel == nil {
		return fmt.Errorf("not subscribed")
	}
	return c.channel.RequeueMessage(c.id, cmd.ID, cmd.Delay)
}

// writeLoop writes frames to the TCP connection from the write channel.
func (c *Client) writeLoop() {
	defer c.Close()

	heartbeatTicker := time.NewTicker(c.broker.config.HeartbeatInterval)
	defer heartbeatTicker.Stop()

	for {
		select {
		case data := <-c.writeChan:
			c.writeMu.Lock()
			_, err := c.writer.Write(data)
			if err == nil {
				err = c.writer.Flush()
			}
			c.writeMu.Unlock()
			if err != nil {
				log.Printf("[client %d] write error: %v", c.id, err)
				return
			}

		case <-heartbeatTicker.C:
			c.sendHeartbeat()

		case <-c.closeCh:
			return
		}
	}
}

// sendOK queues an OK response frame.
func (c *Client) sendOK() {
	data := encodeFrame(protocol.FrameTypeResponse, protocol.OKResponse)
	select {
	case c.writeChan <- data:
	case <-c.closeCh:
	}
}

// sendError queues an error response frame.
func (c *Client) sendError(msg string) {
	data := encodeFrame(protocol.FrameTypeError, []byte(msg))
	select {
	case c.writeChan <- data:
	case <-c.closeCh:
	}
}

// sendHeartbeat sends a NOP heartbeat.
func (c *Client) sendHeartbeat() {
	data := encodeFrame(protocol.FrameTypeResponse, protocol.HeartbeatResponse)
	select {
	case c.writeChan <- data:
	case <-c.closeCh:
	}
}

// Close closes the client connection and cleans up resources.
func (c *Client) Close() {
	c.closeOnce.Do(func() {
		close(c.closeCh)
		c.conn.Close()

		// Remove from channel if subscribed
		if c.channel != nil {
			c.channel.RemoveClient(c.id)
		}

		// Remove from broker
		c.broker.removeClient(c.id)
	})
}

// encodeFrame builds the raw bytes for a frame (header + body).
func encodeFrame(frameType uint32, body []byte) []byte {
	frameSize := uint32(4 + len(body))
	buf := make([]byte, 4+frameSize)
	buf[0] = byte(frameSize >> 24)
	buf[1] = byte(frameSize >> 16)
	buf[2] = byte(frameSize >> 8)
	buf[3] = byte(frameSize)
	buf[4] = byte(frameType >> 24)
	buf[5] = byte(frameType >> 16)
	buf[6] = byte(frameType >> 8)
	buf[7] = byte(frameType)
	copy(buf[8:], body)
	return buf
}
