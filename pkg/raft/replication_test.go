package raft

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	raftlitev1 "github.com/raftlite/proto/raftlite/v1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestReplication_BasicProposalAndCommit(t *testing.T) {
	tempBase := t.TempDir()
	net := NewMockNetwork()

	peerMap := map[string]string{
		"node-1": "127.0.0.1:9001",
		"node-2": "127.0.0.1:9002",
		"node-3": "127.0.0.1:9003",
	}

	nodes := make([]*RaftNode, 3)
	for i := 1; i <= 3; i++ {
		nodeID := fmt.Sprintf("node-%d", i)
		peers := make(map[string]string)
		for k, v := range peerMap {
			if k != nodeID {
				peers[k] = v
			}
		}

		cfg := DefaultConfig(nodeID, peers, filepath.Join(tempBase, nodeID))
		cfg.ElectionTimeoutMin = 80 * time.Millisecond
		cfg.ElectionTimeoutMax = 160 * time.Millisecond
		cfg.HeartbeatInterval = 25 * time.Millisecond

		n, err := NewRaftNode(cfg, net)
		require.NoError(t, err)
		net.Register(n)
		nodes[i-1] = n
	}

	for _, n := range nodes {
		n.Start()
		defer n.Stop()
	}

	// 1. Wait for Leader election
	var leader *RaftNode
	assert.Eventually(t, func() bool {
		for _, n := range nodes {
			_, role, _, _, _, _ := n.GetStatus()
			if role == RoleLeader {
				leader = n
				return true
			}
		}
		return false
	}, 3*time.Second, 20*time.Millisecond)

	require.NotNil(t, leader)

	// 2. Propose command on active leader
	var idx uint64
	var ok bool
	assert.Eventually(t, func() bool {
		for _, n := range nodes {
			if n.IsLeader() {
				idx, _, ok = n.Propose([]byte("test-command-1"), raftlitev1.LogEntryType_ENTRY_TYPE_COMMAND)
				if ok {
					leader = n
					return true
				}
			}
		}
		return false
	}, 2*time.Second, 20*time.Millisecond)

	require.True(t, ok)
	assert.GreaterOrEqual(t, idx, uint64(1))

	// 3. Verify entry commits across quorum
	assert.Eventually(t, func() bool {
		committedCount := 0
		for _, n := range nodes {
			_, _, _, commitIdx, _, _ := n.GetStatus()
			if commitIdx >= idx {
				committedCount++
			}
		}
		return committedCount >= 2
	}, 3*time.Second, 20*time.Millisecond)
}

func TestHandleAppendEntries_CommitIndexBoundedByLastNewEntry(t *testing.T) {
	dir := t.TempDir()
	cfg := DefaultConfig("node-1", map[string]string{"node-2": ""}, dir)
	node, err := NewRaftNode(cfg, NewMockNetwork())
	require.NoError(t, err)
	defer node.Stop()

	// Follower has log up to index 2, but index 2 is an unverified stale entry from term 1.
	node.state.mu.Lock()
	node.state.currentTerm = 2
	node.state.log = append(node.state.log,
		&raftlitev1.LogEntry{Term: 1, Index: 1},
		&raftlitev1.LogEntry{Term: 1, Index: 2},
	)
	node.state.mu.Unlock()

	// Heartbeat verifies only up to PrevLogIndex=1 with LeaderCommit=2.
	resp, err := node.HandleAppendEntries(&raftlitev1.AppendEntriesRequest{
		Term:         2,
		LeaderId:     "node-2",
		PrevLogIndex: 1,
		PrevLogTerm:  1,
		Entries:      nil,
		LeaderCommit: 2,
	})
	require.NoError(t, err)
	require.True(t, resp.Success)

	_, _, _, commitIdx, _, _ := node.GetStatus()
	assert.Equal(t, uint64(1), commitIdx, "commitIndex must not exceed PrevLogIndex + len(Entries)")
}

type slowPeerTransport struct {
	slowPeer string
}

func (s *slowPeerTransport) SendRequestVote(ctx context.Context, targetPeer string, req *raftlitev1.RequestVoteRequest) (*raftlitev1.RequestVoteResponse, error) {
	return &raftlitev1.RequestVoteResponse{Term: req.Term, VoteGranted: false}, nil
}

func (s *slowPeerTransport) SendAppendEntries(ctx context.Context, targetPeer string, req *raftlitev1.AppendEntriesRequest) (*raftlitev1.AppendEntriesResponse, error) {
	if targetPeer == s.slowPeer {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return &raftlitev1.AppendEntriesResponse{Term: req.Term, Success: true}, nil
}

func TestReadIndex_ReturnsImmediatelyOnQuorum(t *testing.T) {
	dir := t.TempDir()
	peers := map[string]string{"node-2": "127.0.0.1:9002", "node-3": "127.0.0.1:9003"}
	cfg := DefaultConfig("node-1", peers, dir)
	node, err := NewRaftNode(cfg, &slowPeerTransport{slowPeer: "node-3"})
	require.NoError(t, err)
	defer node.Stop()

	node.state.mu.Lock()
	node.state.currentTerm = 1
	node.state.commitIndex = 5
	node.becomeLeaderLocked()
	node.state.mu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	start := time.Now()
	idx, err := node.ReadIndex(ctx)
	require.NoError(t, err)
	assert.Equal(t, uint64(5), idx)
	assert.Less(t, time.Since(start), 500*time.Millisecond, "ReadIndex should return immediately upon majority quorum")
}
