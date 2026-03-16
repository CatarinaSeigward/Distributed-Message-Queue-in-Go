package cluster

import (
	"fmt"
	"net"
	"testing"
	"time"
)

// getFreePort finds an available TCP port.
func getFreePort(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("get free port: %v", err)
	}
	addr := l.Addr().String()
	l.Close()
	return addr
}

// create3NodeCluster creates a 3-node cluster for testing.
func create3NodeCluster(t *testing.T) []*Node {
	t.Helper()

	addrs := make([]string, 3)
	for i := range addrs {
		addrs[i] = getFreePort(t)
	}

	nodes := make([]*Node, 3)
	for i := 0; i < 3; i++ {
		var peers []PeerConfig
		for j := 0; j < 3; j++ {
			if j != i {
				peers = append(peers, PeerConfig{ID: uint64(j + 1), Addr: addrs[j]})
			}
		}

		nodes[i] = NewNode(NodeConfig{
			ID:                 uint64(i + 1),
			Peers:              peers,
			TransportAddr:      addrs[i],
			ElectionTimeoutMin: 150 * time.Millisecond,
			ElectionTimeoutMax: 300 * time.Millisecond,
			HeartbeatInterval:  50 * time.Millisecond,
		})
	}

	return nodes
}

func TestLeaderElection(t *testing.T) {
	nodes := create3NodeCluster(t)

	for _, n := range nodes {
		if err := n.Start(); err != nil {
			t.Fatalf("start node %d: %v", n.id, err)
		}
	}
	defer func() {
		for _, n := range nodes {
			n.Stop()
		}
	}()

	// Wait for election to complete
	var leaderID uint64
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		for _, n := range nodes {
			if n.IsLeader() {
				leaderID = n.id
			}
		}
		if leaderID > 0 {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}

	if leaderID == 0 {
		t.Fatal("no leader elected within 5 seconds")
	}

	t.Logf("leader elected: node %d", leaderID)

	// Verify only one leader
	leaderCount := 0
	for _, n := range nodes {
		if n.IsLeader() {
			leaderCount++
		}
	}
	if leaderCount != 1 {
		t.Errorf("expected 1 leader, got %d", leaderCount)
	}
}

func TestLeaderFailover(t *testing.T) {
	nodes := create3NodeCluster(t)

	for _, n := range nodes {
		if err := n.Start(); err != nil {
			t.Fatalf("start node %d: %v", n.id, err)
		}
	}

	// Wait for initial leader
	var oldLeaderIdx int
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		for i, n := range nodes {
			if n.IsLeader() {
				oldLeaderIdx = i
				goto found
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatal("no initial leader elected")

found:
	oldLeaderID := nodes[oldLeaderIdx].id
	t.Logf("initial leader: node %d", oldLeaderID)

	// Stop the leader
	nodes[oldLeaderIdx].Stop()

	// Wait for a new leader to emerge from the remaining nodes
	var newLeaderID uint64
	deadline = time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		for i, n := range nodes {
			if i == oldLeaderIdx {
				continue // skip stopped node
			}
			if n.IsLeader() {
				newLeaderID = n.id
				goto newLeader
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	// Cleanup remaining nodes before failing
	for i, n := range nodes {
		if i != oldLeaderIdx {
			n.Stop()
		}
	}
	t.Fatal("no new leader elected after failover")

newLeader:
	t.Logf("new leader after failover: node %d", newLeaderID)
	if newLeaderID == oldLeaderID {
		t.Error("new leader should be different from the old one")
	}

	// Cleanup
	for i, n := range nodes {
		if i != oldLeaderIdx {
			n.Stop()
		}
	}
}

func TestRPCEncodeDecode(t *testing.T) {
	msg := &RPCMessage{
		Type:    RPCRequestVote,
		Term:    42,
		From:    7,
		Payload: []byte("test payload"),
	}

	data := EncodeRPC(msg)
	fmt.Printf("encoded %d bytes\n", len(data))

	if len(data) != rpcHeaderSize+len(msg.Payload) {
		t.Fatalf("expected %d bytes, got %d", rpcHeaderSize+len(msg.Payload), len(data))
	}
}
