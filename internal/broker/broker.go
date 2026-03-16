package broker

import (
	"fmt"
	"io"
	"log"
	"net"
	"sync"

	"github.com/kaiwenlin/gomq/config"
	"github.com/kaiwenlin/gomq/internal/message"
	"github.com/kaiwenlin/gomq/internal/protocol"
)

// Broker is the main GoMQ message broker managing topics, clients, and the TCP listener.
type Broker struct {
	config   *config.Config
	listener net.Listener

	topics   map[string]*Topic
	topicsMu sync.RWMutex

	clients   map[int64]*Client
	clientsMu sync.RWMutex

	exitCh chan struct{}
	wg     sync.WaitGroup
}

// NewBroker creates a new broker with the given configuration.
func NewBroker(cfg *config.Config) *Broker {
	return &Broker{
		config:  cfg,
		topics:  make(map[string]*Topic),
		clients: make(map[int64]*Client),
		exitCh:  make(chan struct{}),
	}
}

// Start begins listening for TCP connections and serving clients.
func (b *Broker) Start() error {
	var err error
	b.listener, err = net.Listen("tcp", b.config.TCPAddr)
	if err != nil {
		return fmt.Errorf("listen on %s: %w", b.config.TCPAddr, err)
	}

	log.Printf("[broker] listening on %s", b.config.TCPAddr)

	b.wg.Add(1)
	go b.acceptLoop()

	return nil
}

// acceptLoop accepts incoming TCP connections.
func (b *Broker) acceptLoop() {
	defer b.wg.Done()

	for {
		conn, err := b.listener.Accept()
		if err != nil {
			select {
			case <-b.exitCh:
				return // shutdown
			default:
				log.Printf("[broker] accept error: %v", err)
				continue
			}
		}

		go b.handleConnection(conn)
	}
}

// handleConnection processes a new TCP connection.
// It validates the magic version number, then creates a Client.
func (b *Broker) handleConnection(conn net.Conn) {
	// Read 4-byte magic version number
	var magic [4]byte
	if _, err := io.ReadFull(conn, magic[:]); err != nil {
		log.Printf("[broker] failed to read magic from %s: %v", conn.RemoteAddr(), err)
		conn.Close()
		return
	}

	if magic != protocol.MagicV1 {
		log.Printf("[broker] bad protocol version from %s: %x", conn.RemoteAddr(), magic)
		conn.Close()
		return
	}

	client := NewClient(conn, b)

	b.clientsMu.Lock()
	b.clients[client.id] = client
	b.clientsMu.Unlock()

	log.Printf("[broker] client %d connected from %s", client.id, conn.RemoteAddr())
	client.Start()
}

// Publish routes a message to the named topic.
// Returns an error if the topic could not be created (e.g., WAL failure).
func (b *Broker) Publish(topicName string, msg *message.Message) error {
	topic, err := b.GetOrCreateTopic(topicName)
	if err != nil {
		return fmt.Errorf("get or create topic %s: %w", topicName, err)
	}
	return topic.Publish(msg)
}

// GetOrCreateTopic returns the named topic, creating it if it doesn't exist.
// Returns an error if the topic could not be created.
func (b *Broker) GetOrCreateTopic(name string) (*Topic, error) {
	b.topicsMu.RLock()
	if t, ok := b.topics[name]; ok {
		b.topicsMu.RUnlock()
		return t, nil
	}
	b.topicsMu.RUnlock()

	b.topicsMu.Lock()
	defer b.topicsMu.Unlock()

	// Double-check after acquiring write lock
	if t, ok := b.topics[name]; ok {
		return t, nil
	}

	t, err := NewTopic(name, b.config.DataDir, b.config)
	if err != nil {
		log.Printf("[broker] failed to create topic %s: %v", name, err)
		return nil, err
	}

	b.topics[name] = t
	log.Printf("[broker] created topic: %s", name)
	return t, nil
}

// removeClient removes a client from the broker's tracking map.
func (b *Broker) removeClient(id int64) {
	b.clientsMu.Lock()
	delete(b.clients, id)
	b.clientsMu.Unlock()
}

// Shutdown gracefully stops the broker:
// 1. Stop accepting new connections
// 2. Close all client connections
// 3. Close all topics (flushes WALs)
func (b *Broker) Shutdown() {
	log.Println("[broker] shutting down...")
	close(b.exitCh)

	// Stop listener
	if b.listener != nil {
		b.listener.Close()
	}
	b.wg.Wait()

	// Close all clients
	b.clientsMu.RLock()
	for _, c := range b.clients {
		c.Close()
	}
	b.clientsMu.RUnlock()

	// Close all topics (flushes WAL, closes batch writers)
	b.topicsMu.RLock()
	for _, t := range b.topics {
		t.Close()
	}
	b.topicsMu.RUnlock()

	log.Println("[broker] shutdown complete")
}
