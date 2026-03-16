package cluster

import (
	"log"
	"math/rand"
	"sync"
	"time"
)

// NodeState represents the Raft state of a node.
type NodeState int

const (
	Follower  NodeState = iota // Default state, follows the leader
	Candidate                  // Requesting votes to become leader
	Leader                     // Accepts writes, replicates to followers
)

func (s NodeState) String() string {
	switch s {
	case Follower:
		return "Follower"
	case Candidate:
		return "Candidate"
	case Leader:
		return "Leader"
	default:
		return "Unknown"
	}
}

// Node implements the Raft state machine for leader election and replication.
type Node struct {
	id       uint64
	state    NodeState
	term     uint64
	votedFor uint64
	leaderID uint64

	peers []PeerConfig

	transport *Transport

	electionTimeoutMin time.Duration
	electionTimeoutMax time.Duration
	heartbeatInterval  time.Duration

	// Election state
	votesReceived int
	electionTimer *time.Timer

	// Replicator for leader mode
	replicator *Replicator

	mu     sync.Mutex
	stopCh chan struct{}
	wg     sync.WaitGroup

	// Callback when leadership changes
	OnLeaderChange func(isLeader bool)
}

// NodeConfig holds configuration for creating a cluster node.
type NodeConfig struct {
	ID                 uint64
	Peers              []PeerConfig
	TransportAddr      string
	ElectionTimeoutMin time.Duration
	ElectionTimeoutMax time.Duration
	HeartbeatInterval  time.Duration
	OnLeaderChange     func(isLeader bool)
}

// NewNode creates a new Raft node.
func NewNode(cfg NodeConfig) *Node {
	if cfg.ElectionTimeoutMin == 0 {
		cfg.ElectionTimeoutMin = 150 * time.Millisecond
	}
	if cfg.ElectionTimeoutMax == 0 {
		cfg.ElectionTimeoutMax = 300 * time.Millisecond
	}
	if cfg.HeartbeatInterval == 0 {
		cfg.HeartbeatInterval = 50 * time.Millisecond
	}

	return &Node{
		id:                 cfg.ID,
		state:              Follower,
		peers:              cfg.Peers,
		transport:          NewTransport(cfg.TransportAddr),
		electionTimeoutMin: cfg.ElectionTimeoutMin,
		electionTimeoutMax: cfg.ElectionTimeoutMax,
		heartbeatInterval:  cfg.HeartbeatInterval,
		OnLeaderChange:     cfg.OnLeaderChange,
		stopCh:             make(chan struct{}),
	}
}

// Start initializes the transport and begins the Raft state machine loop.
func (n *Node) Start() error {
	if err := n.transport.Start(); err != nil {
		return err
	}

	// Register peers
	for _, p := range n.peers {
		n.transport.AddPeer(p.ID, p.Addr)
	}

	n.resetElectionTimer()

	n.wg.Add(1)
	go n.run()

	log.Printf("[node %d] started as %s, term=%d", n.id, n.state, n.term)
	return nil
}

// run is the main Raft state machine loop.
func (n *Node) run() {
	defer n.wg.Done()

	for {
		select {
		case <-n.stopCh:
			return

		case msg := <-n.transport.Receive():
			n.handleRPC(msg)

		case <-n.electionTimer.C:
			n.mu.Lock()
			if n.state != Leader {
				n.startElection()
			}
			n.mu.Unlock()
		}
	}
}

// handleRPC dispatches incoming Raft RPC messages.
func (n *Node) handleRPC(msg *RPCMessage) {
	n.mu.Lock()
	defer n.mu.Unlock()

	// If we see a higher term, revert to follower
	if msg.Term > n.term {
		n.term = msg.Term
		n.votedFor = 0
		n.becomeFollower()
	}

	switch msg.Type {
	case RPCRequestVote:
		n.handleRequestVote(msg)
	case RPCVoteGranted:
		n.handleVoteGranted(msg)
	case RPCHeartbeat:
		n.handleHeartbeat(msg)
	case RPCReplicateLog:
		n.handleReplicateLog(msg)
	case RPCReplicateAck:
		n.handleReplicateAck(msg)
	}
}

// IsLeader returns true if this node is the current leader.
func (n *Node) IsLeader() bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.state == Leader
}

// State returns the current node state.
func (n *Node) State() NodeState {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.state
}

// Term returns the current term.
func (n *Node) Term() uint64 {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.term
}

// LeaderID returns the ID of the current leader (0 if unknown).
func (n *Node) LeaderID() uint64 {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.leaderID
}

// randomElectionTimeout returns a random duration between min and max election timeout.
func (n *Node) randomElectionTimeout() time.Duration {
	diff := n.electionTimeoutMax - n.electionTimeoutMin
	return n.electionTimeoutMin + time.Duration(rand.Int63n(int64(diff)))
}

// resetElectionTimer resets the election timer to a new random timeout.
func (n *Node) resetElectionTimer() {
	timeout := n.randomElectionTimeout()
	if n.electionTimer == nil {
		n.electionTimer = time.NewTimer(timeout)
	} else {
		if !n.electionTimer.Stop() {
			select {
			case <-n.electionTimer.C:
			default:
			}
		}
		n.electionTimer.Reset(timeout)
	}
}

// becomeFollower transitions the node to Follower state.
// Must be called with n.mu held.
func (n *Node) becomeFollower() {
	wasLeader := n.state == Leader
	n.state = Follower
	n.resetElectionTimer()

	if wasLeader {
		log.Printf("[node %d] stepped down to Follower, term=%d", n.id, n.term)
		if n.OnLeaderChange != nil {
			n.OnLeaderChange(false)
		}
		if n.replicator != nil {
			n.replicator.Stop()
			n.replicator = nil
		}
	}
}

// Stop shuts down the node.
func (n *Node) Stop() {
	close(n.stopCh)
	n.transport.Close()
	if n.electionTimer != nil {
		n.electionTimer.Stop()
	}
	n.wg.Wait()
}
