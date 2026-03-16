package cluster

import (
	"encoding/binary"
	"fmt"
	"log"
	"sync"
	"time"
)

// ReplicationConfig controls how the leader replicates data to followers.
type ReplicationConfig struct {
	Mode         string        // "async" or "sync"
	SyncReplicas int           // number of follower ACKs required in sync mode (default: 1)
	Timeout      time.Duration // sync replication timeout (default: 5s)
}

// Replicator manages log replication from leader to followers.
type Replicator struct {
	node      *Node
	config    ReplicationConfig
	followers map[uint64]*followerState
	mu        sync.Mutex
	stopCh    chan struct{}
	wg        sync.WaitGroup

	// pendingAcks tracks sync replication waiters keyed by offset.
	// When handleReplicateAck receives a real follower ACK, it signals the waiter.
	pendingAcks   map[uint64]chan uint64
	pendingAcksMu sync.Mutex
}

// followerState tracks replication progress for a single follower.
type followerState struct {
	peerID     uint64
	nextOffset uint64 // next WAL offset to send
	mu         sync.Mutex
}

// NewReplicator creates a new replicator for the given node.
func NewReplicator(node *Node, cfg ReplicationConfig) *Replicator {
	if cfg.SyncReplicas <= 0 {
		cfg.SyncReplicas = 1
	}
	if cfg.Timeout <= 0 {
		cfg.Timeout = 5 * time.Second
	}

	r := &Replicator{
		node:        node,
		config:      cfg,
		followers:   make(map[uint64]*followerState),
		stopCh:      make(chan struct{}),
		pendingAcks: make(map[uint64]chan uint64),
	}

	for _, peer := range node.peers {
		r.followers[peer.ID] = &followerState{
			peerID: peer.ID,
		}
	}

	return r
}

// ReplicateEntry sends a log entry to followers.
// In sync mode, waits for SyncReplicas real follower ACKs. In async mode, returns immediately.
func (r *Replicator) ReplicateEntry(offset uint64, data []byte) error {
	// Encode offset + data as payload
	payload := make([]byte, 8+len(data))
	binary.BigEndian.PutUint64(payload[0:8], offset)
	copy(payload[8:], data)

	r.node.mu.Lock()
	msg := &RPCMessage{
		Type:    RPCReplicateLog,
		Term:    r.node.term,
		From:    r.node.id,
		Payload: payload,
	}
	r.node.mu.Unlock()

	if r.config.Mode == "sync" {
		return r.replicateSync(msg, offset)
	}

	// Async mode: fire and forget
	r.replicateAsync(msg)
	return nil
}

// replicateAsync sends the message to all followers without waiting.
func (r *Replicator) replicateAsync(msg *RPCMessage) {
	r.mu.Lock()
	defer r.mu.Unlock()

	for peerID := range r.followers {
		go func(id uint64) {
			if err := r.node.transport.Send(id, msg); err != nil {
				log.Printf("[replicator] async send to %d: %v", id, err)
			}
		}(peerID)
	}
}

// replicateSync sends to all followers and waits for SyncReplicas real follower ACKs.
// Unlike the previous implementation which counted transport.Send() success as an ACK,
// this now waits for actual RPCReplicateAck messages from followers via pendingAcks.
func (r *Replicator) replicateSync(msg *RPCMessage, offset uint64) error {
	// Register a pending ACK channel for this offset
	ackCh := make(chan uint64, len(r.followers))
	r.pendingAcksMu.Lock()
	r.pendingAcks[offset] = ackCh
	r.pendingAcksMu.Unlock()

	defer func() {
		r.pendingAcksMu.Lock()
		delete(r.pendingAcks, offset)
		r.pendingAcksMu.Unlock()
	}()

	// Send to all followers
	r.mu.Lock()
	for peerID := range r.followers {
		go func(id uint64) {
			if err := r.node.transport.Send(id, msg); err != nil {
				log.Printf("[replicator] sync send to %d: %v", id, err)
			}
		}(peerID)
	}
	r.mu.Unlock()

	// Wait for enough real follower ACKs
	acks := 0
	timer := time.NewTimer(r.config.Timeout)
	defer timer.Stop()

	for acks < r.config.SyncReplicas {
		select {
		case <-ackCh:
			acks++
		case <-timer.C:
			return fmt.Errorf("sync replication timeout: got %d/%d ACKs", acks, r.config.SyncReplicas)
		case <-r.stopCh:
			return fmt.Errorf("replicator stopped")
		}
	}

	return nil
}

// notifyAck signals a pending sync replication waiter for the given offset.
func (r *Replicator) notifyAck(offset uint64, fromPeer uint64) {
	r.pendingAcksMu.Lock()
	if ch, ok := r.pendingAcks[offset]; ok {
		select {
		case ch <- fromPeer:
		default:
		}
	}
	r.pendingAcksMu.Unlock()
}

// Stop shuts down the replicator.
func (r *Replicator) Stop() {
	close(r.stopCh)
	r.wg.Wait()
}

// handleReplicateLog processes incoming replicated log entries on a follower.
// Must be called with n.mu held.
func (n *Node) handleReplicateLog(msg *RPCMessage) {
	if len(msg.Payload) < 8 {
		return
	}

	offset := binary.BigEndian.Uint64(msg.Payload[0:8])
	_ = msg.Payload[8:] // data to be written to follower's WAL

	log.Printf("[node %d] received replicated entry at offset %d from leader %d", n.id, offset, msg.From)

	// Send ACK back to leader
	reply := &RPCMessage{
		Type:    RPCReplicateAck,
		Term:    n.term,
		From:    n.id,
		Payload: msg.Payload[:8], // echo back the offset
	}
	go n.transport.Send(msg.From, reply)
}

// handleReplicateAck processes a replication acknowledgment from a follower.
// Now properly signals the sync replication waiter via notifyAck.
// Must be called with n.mu held.
func (n *Node) handleReplicateAck(msg *RPCMessage) {
	if n.state != Leader || n.replicator == nil {
		return
	}

	if len(msg.Payload) < 8 {
		return
	}

	offset := binary.BigEndian.Uint64(msg.Payload[0:8])
	log.Printf("[node %d] received replicate ACK from %d for offset %d", n.id, msg.From, offset)

	// Update follower's next offset
	r := n.replicator
	r.mu.Lock()
	if fs, ok := r.followers[msg.From]; ok {
		fs.mu.Lock()
		if offset+1 > fs.nextOffset {
			fs.nextOffset = offset + 1
		}
		fs.mu.Unlock()
	}
	r.mu.Unlock()

	// Signal any pending sync replication waiter for this offset
	r.notifyAck(offset, msg.From)
}
