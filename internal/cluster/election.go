package cluster

import (
	"log"
	"time"
)

// startElection transitions the node to Candidate and initiates a new election.
// Must be called with n.mu held.
func (n *Node) startElection() {
	n.state = Candidate
	n.term++
	n.votedFor = n.id
	n.votesReceived = 1 // vote for self

	log.Printf("[node %d] starting election, term=%d", n.id, n.term)

	// Reset election timer for this election round
	n.resetElectionTimer()

	// Send RequestVote to all peers
	for _, peer := range n.peers {
		msg := &RPCMessage{
			Type: RPCRequestVote,
			Term: n.term,
			From: n.id,
		}
		go func(peerID uint64) {
			if err := n.transport.Send(peerID, msg); err != nil {
				log.Printf("[node %d] failed to send RequestVote to %d: %v", n.id, peerID, err)
			}
		}(peer.ID)
	}
}

// handleRequestVote processes an incoming RequestVote RPC.
// Must be called with n.mu held.
func (n *Node) handleRequestVote(msg *RPCMessage) {
	grant := false

	// Grant vote if:
	// 1. Candidate's term >= our term (already handled by the higher-term check in handleRPC)
	// 2. We haven't voted for someone else in this term
	if msg.Term >= n.term && (n.votedFor == 0 || n.votedFor == msg.From) {
		grant = true
		n.votedFor = msg.From
		n.term = msg.Term
		n.resetElectionTimer() // reset timer when granting vote
	}

	if grant {
		log.Printf("[node %d] granting vote to %d for term=%d", n.id, msg.From, msg.Term)
		reply := &RPCMessage{
			Type: RPCVoteGranted,
			Term: n.term,
			From: n.id,
		}
		go n.transport.Send(msg.From, reply)
	}
}

// handleVoteGranted processes an incoming vote grant.
// Must be called with n.mu held.
func (n *Node) handleVoteGranted(msg *RPCMessage) {
	if n.state != Candidate || msg.Term != n.term {
		return // stale vote
	}

	n.votesReceived++
	majority := (len(n.peers)+1)/2 + 1 // +1 includes self

	log.Printf("[node %d] received vote from %d (%d/%d)", n.id, msg.From, n.votesReceived, majority)

	if n.votesReceived >= majority {
		n.becomeLeader()
	}
}

// becomeLeader transitions the node to Leader state.
// Must be called with n.mu held.
func (n *Node) becomeLeader() {
	n.state = Leader
	n.leaderID = n.id

	log.Printf("[node %d] became Leader for term=%d", n.id, n.term)

	// Stop election timer — leaders don't need it
	if n.electionTimer != nil {
		n.electionTimer.Stop()
	}

	// Start sending heartbeats
	go n.heartbeatLoop()

	// Notify callback
	if n.OnLeaderChange != nil {
		n.OnLeaderChange(true)
	}
}

// heartbeatLoop sends periodic heartbeats to all followers.
func (n *Node) heartbeatLoop() {
	ticker := time.NewTicker(n.heartbeatInterval)
	defer ticker.Stop()

	for {
		select {
		case <-n.stopCh:
			return
		case <-ticker.C:
			n.mu.Lock()
			if n.state != Leader {
				n.mu.Unlock()
				return
			}
			term := n.term
			n.mu.Unlock()

			msg := &RPCMessage{
				Type: RPCHeartbeat,
				Term: term,
				From: n.id,
			}
			n.transport.Broadcast(msg)
		}
	}
}

// handleHeartbeat processes a heartbeat from the leader.
// Must be called with n.mu held.
func (n *Node) handleHeartbeat(msg *RPCMessage) {
	if msg.Term >= n.term {
		n.term = msg.Term
		n.leaderID = msg.From
		n.becomeFollower()
		n.resetElectionTimer()
	}

	// Send ACK
	reply := &RPCMessage{
		Type: RPCHeartbeatAck,
		Term: n.term,
		From: n.id,
	}
	go n.transport.Send(msg.From, reply)
}
