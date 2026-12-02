package raft

import (
	"context"
	"errors"

	raftpb "github.com/xD0ri4nx/Raft/proto"
)

// A full batch of maximum-size commands fits below gRPC's default message limit.
const maxAppendBatch = 32

func (n *Node) AppendEntries(_ context.Context, req *raftpb.AppendEntriesRequest) (*raftpb.AppendEntriesResponse, error) {
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.failure != nil {
		return nil, n.failure
	}
	response := &raftpb.AppendEntriesResponse{Term: n.state.Term}
	if _, member := n.peers[req.GetLeaderId()]; !member || req.GetTerm() < n.state.Term {
		return response, nil
	}
	if err := n.observeTermLocked(req.GetTerm()); err != nil {
		return nil, err
	}
	response.Term = n.state.Term

	if n.role != Follower || n.leaderID != req.GetLeaderId() {
		n.logger.Info("following leader", "leader", req.GetLeaderId(), "term", n.state.Term)
	}
	n.role = Follower
	n.leaderID = req.GetLeaderId()
	n.resetElectionLocked()

	prev := req.GetPrevLogIndex()
	if prev > n.lastIndexLocked() || n.termAtLocked(prev) != req.GetPrevLogTerm() {
		return response, nil
	}

	entries := req.GetEntries()
	previousTerm := req.GetPrevLogTerm()
	for _, item := range entries {
		if item.GetTerm() == 0 || item.GetTerm() < previousTerm || item.GetTerm() > n.state.Term {
			return nil, errors.New("invalid entry term in AppendEntries")
		}
		previousTerm = item.GetTerm()
	}
	changed := false
	for offset, item := range entries {
		index := prev + uint64(offset) + 1
		if index <= n.lastIndexLocked() && n.termAtLocked(index) == item.GetTerm() {
			continue
		}
		if index <= n.state.CommitIndex {
			return nil, errors.New("AppendEntries conflicts with a committed entry")
		}
		if index <= n.lastIndexLocked() {
			n.logger.Info("truncated conflicting log", "from_index", index, "term", n.state.Term)
		}
		n.state.Log = n.state.Log[:index-1]
		for _, suffix := range entries[offset:] {
			n.state.Log = append(n.state.Log, entry{Term: suffix.GetTerm(), Command: suffix.GetCommand()})
		}
		changed = true
		break
	}

	// Only the prefix covered by this request is known to match the leader.
	commit := min(req.GetLeaderCommit(), prev+uint64(len(entries)))
	if commit > n.state.CommitIndex {
		n.state.CommitIndex = commit
		changed = true
	}
	if changed {
		if err := n.persistLocked(); err != nil {
			return nil, err
		}
		n.applyLocked()
	}
	response.Success = true
	return response, nil
}

func (n *Node) wakePeersLocked() {
	if n.role != Leader || n.failure != nil {
		return
	}
	for _, peer := range n.peers {
		select {
		case peer.wake <- struct{}{}:
		default:
		}
	}
}

// A single worker owns each peer's RPC stream so older replies cannot undo progress.
func (n *Node) replicate(ctx context.Context, id string, peer *peerProgress) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-peer.wake:
			for ctx.Err() == nil && n.sendAppend(ctx, id, peer) {
			}
		}
	}
}

func (n *Node) sendAppend(ctx context.Context, id string, peer *peerProgress) bool {
	n.mu.Lock()
	if n.role != Leader || n.failure != nil {
		n.mu.Unlock()
		return false
	}
	prev := peer.next - 1
	last := min(n.lastIndexLocked(), prev+maxAppendBatch)
	req := &raftpb.AppendEntriesRequest{
		Term: n.state.Term, LeaderId: n.id, PrevLogIndex: prev,
		PrevLogTerm: n.termAtLocked(prev), LeaderCommit: n.state.CommitIndex,
	}
	for _, item := range n.state.Log[prev:last] {
		req.Entries = append(req.Entries, &raftpb.LogEntry{Term: item.Term, Command: item.Command})
	}
	n.mu.Unlock()

	callCtx, cancel := context.WithTimeout(ctx, rpcTimeout)
	resp, err := peer.client.AppendEntries(callCtx, req)
	cancel()
	if err != nil {
		return false
	}

	n.mu.Lock()
	defer n.mu.Unlock()
	if n.failure != nil || n.observeTermLocked(resp.GetTerm()) != nil ||
		n.role != Leader || n.state.Term != req.GetTerm() || resp.GetTerm() != req.GetTerm() {
		return false
	}
	if !resp.GetSuccess() {
		if peer.next == 1 {
			return false
		}
		peer.next--
		n.logger.Debug("retrying log replication", "peer", id, "next_index", peer.next)
		return true
	}

	peer.match = last
	peer.next = last + 1
	return n.advanceCommitLocked() == nil && last < n.lastIndexLocked()
}

func (n *Node) advanceCommitLocked() error {
	for index := n.lastIndexLocked(); index > n.state.CommitIndex; index-- {
		if n.termAtLocked(index) != n.state.Term {
			break
		}
		replicas := 1
		for _, peer := range n.peers {
			if peer.match >= index {
				replicas++
			}
		}
		if replicas < n.majority() {
			continue
		}
		n.state.CommitIndex = index
		if err := n.persistLocked(); err != nil {
			return err
		}
		n.logger.Info("advanced commit index", "index", index, "term", n.state.Term, "replicas", replicas)
		n.applyLocked()
		n.wakePeersLocked()
		break
	}
	return nil
}
