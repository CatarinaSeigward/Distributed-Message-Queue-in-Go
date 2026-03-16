// Package cluster implements simplified Raft leader election and log replication.
package cluster

import (
	"encoding/binary"
	"fmt"
	"io"
	"log"
	"net"
	"sync"
)

// RPCType identifies the type of inter-node RPC message.
type RPCType uint8

const (
	RPCRequestVote  RPCType = iota // Candidate requests vote from peers
	RPCVoteGranted                 // Peer grants vote to candidate
	RPCHeartbeat                   // Leader sends heartbeat to followers
	RPCHeartbeatAck                // Follower acknowledges heartbeat
	RPCReplicateLog                // Leader sends log entries to follower
	RPCReplicateAck                // Follower acknowledges log entries
)

// RPCMessage is the wire format for inter-node communication.
type RPCMessage struct {
	Type    RPCType
	Term    uint64
	From    uint64
	Payload []byte
}

// rpcHeaderSize: 1B type + 8B term + 8B from + 4B payload_len = 21 bytes
const rpcHeaderSize = 21

// EncodeRPC serializes an RPCMessage to bytes.
func EncodeRPC(msg *RPCMessage) []byte {
	buf := make([]byte, rpcHeaderSize+len(msg.Payload))
	buf[0] = byte(msg.Type)
	binary.BigEndian.PutUint64(buf[1:9], msg.Term)
	binary.BigEndian.PutUint64(buf[9:17], msg.From)
	binary.BigEndian.PutUint32(buf[17:21], uint32(len(msg.Payload)))
	copy(buf[21:], msg.Payload)
	return buf
}

// DecodeRPC reads an RPCMessage from a reader.
func DecodeRPC(r io.Reader) (*RPCMessage, error) {
	var header [rpcHeaderSize]byte
	if _, err := io.ReadFull(r, header[:]); err != nil {
		return nil, err
	}

	msg := &RPCMessage{
		Type: RPCType(header[0]),
		Term: binary.BigEndian.Uint64(header[1:9]),
		From: binary.BigEndian.Uint64(header[9:17]),
	}

	payloadLen := binary.BigEndian.Uint32(header[17:21])
	if payloadLen > 0 {
		msg.Payload = make([]byte, payloadLen)
		if _, err := io.ReadFull(r, msg.Payload); err != nil {
			return nil, fmt.Errorf("read payload: %w", err)
		}
	}

	return msg, nil
}

// PeerConfig holds the address info for a cluster peer.
type PeerConfig struct {
	ID   uint64
	Addr string
}

// Transport handles inter-node TCP communication for Raft messages.
type Transport struct {
	addr     string
	listener net.Listener
	peers    map[uint64]*peerConn
	peersMu  sync.RWMutex
	inbound  chan *RPCMessage
	stopCh   chan struct{}
	wg       sync.WaitGroup
}

// peerConn manages an outbound connection to a single peer.
type peerConn struct {
	id   uint64
	addr string
	conn net.Conn
	mu   sync.Mutex
}

// NewTransport creates a new transport listening on the given address.
func NewTransport(addr string) *Transport {
	return &Transport{
		addr:    addr,
		peers:   make(map[uint64]*peerConn),
		inbound: make(chan *RPCMessage, 256),
		stopCh:  make(chan struct{}),
	}
}

// Start begins listening for incoming peer connections.
func (t *Transport) Start() error {
	var err error
	t.listener, err = net.Listen("tcp", t.addr)
	if err != nil {
		return fmt.Errorf("listen on %s: %w", t.addr, err)
	}

	t.wg.Add(1)
	go t.acceptLoop()

	return nil
}

// acceptLoop handles incoming peer connections.
func (t *Transport) acceptLoop() {
	defer t.wg.Done()

	for {
		conn, err := t.listener.Accept()
		if err != nil {
			select {
			case <-t.stopCh:
				return
			default:
				log.Printf("[transport] accept error: %v", err)
				continue
			}
		}
		go t.handlePeerConn(conn)
	}
}

// handlePeerConn reads RPCMessages from an inbound peer connection.
func (t *Transport) handlePeerConn(conn net.Conn) {
	defer conn.Close()

	for {
		msg, err := DecodeRPC(conn)
		if err != nil {
			select {
			case <-t.stopCh:
			default:
				if err != io.EOF {
					log.Printf("[transport] read peer error: %v", err)
				}
			}
			return
		}

		select {
		case t.inbound <- msg:
		case <-t.stopCh:
			return
		}
	}
}

// AddPeer registers a peer for outbound communication.
func (t *Transport) AddPeer(id uint64, addr string) {
	t.peersMu.Lock()
	defer t.peersMu.Unlock()
	t.peers[id] = &peerConn{id: id, addr: addr}
}

// Send sends an RPCMessage to a specific peer. Establishes connection on first use.
func (t *Transport) Send(peerID uint64, msg *RPCMessage) error {
	t.peersMu.RLock()
	peer, ok := t.peers[peerID]
	t.peersMu.RUnlock()

	if !ok {
		return fmt.Errorf("unknown peer: %d", peerID)
	}

	peer.mu.Lock()
	defer peer.mu.Unlock()

	// Lazy connect
	if peer.conn == nil {
		conn, err := net.Dial("tcp", peer.addr)
		if err != nil {
			return fmt.Errorf("connect to peer %d at %s: %w", peerID, peer.addr, err)
		}
		peer.conn = conn
	}

	data := EncodeRPC(msg)
	if _, err := peer.conn.Write(data); err != nil {
		// Connection broken, reset for reconnect
		peer.conn.Close()
		peer.conn = nil
		return fmt.Errorf("send to peer %d: %w", peerID, err)
	}

	return nil
}

// Broadcast sends an RPCMessage to all known peers.
func (t *Transport) Broadcast(msg *RPCMessage) {
	t.peersMu.RLock()
	defer t.peersMu.RUnlock()

	for id := range t.peers {
		if err := t.Send(id, msg); err != nil {
			log.Printf("[transport] broadcast to peer %d: %v", id, err)
		}
	}
}

// Receive returns the inbound message channel.
func (t *Transport) Receive() <-chan *RPCMessage {
	return t.inbound
}

// Close shuts down the transport.
func (t *Transport) Close() error {
	close(t.stopCh)
	if t.listener != nil {
		t.listener.Close()
	}
	t.wg.Wait()

	t.peersMu.Lock()
	for _, peer := range t.peers {
		if peer.conn != nil {
			peer.conn.Close()
		}
	}
	t.peersMu.Unlock()

	return nil
}
