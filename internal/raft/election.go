package raft

import (
	"context"
	"sync"

	raftpb "github.com/xD0ri4nx/Raft/proto"
)

func (n *Node) RequestVote(_ context.Context, req *raftpb.RequestVoteRequest) (*raftpb.RequestVoteResponse, error) {
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.failure != nil {
		return nil, n.failure
	}
	response := &raftpb.RequestVoteResponse{Term: n.state.Term}
	if _, member := n.peers[req.GetCandidateId()]; !member || req.GetTerm() < n.state.Term {
		return response, nil
	}
	if err := n.observeTermLocked(req.GetTerm()); err != nil {
		return nil, err
	}
	response.Term = n.state.Term

	lastIndex := n.lastIndexLocked()
	lastTerm := n.termAtLocked(lastIndex)
	upToDate := req.GetLastLogTerm() > lastTerm ||
		(req.GetLastLogTerm() == lastTerm && req.GetLastLogIndex() >= lastIndex)
	if upToDate && (n.state.VotedFor == "" || n.state.VotedFor == req.GetCandidateId()) {
		if n.state.VotedFor == "" {
			n.state.VotedFor = req.GetCandidateId()
			if err := n.persistLocked(); err != nil {
				return nil, err
			}
		}
		n.resetElectionLocked()
		response.VoteGranted = true
		n.logger.Debug("granted vote", "term", n.state.Term, "candidate", req.GetCandidateId())
	}
	return response, nil
}

func (n *Node) startElectionLocked(ctx context.Context, workers *sync.WaitGroup) {
	n.role = Candidate
	n.leaderID = ""
	n.state.Term++
	n.state.VotedFor = n.id
	n.votes = 1
	n.resetElectionLocked()
	if err := n.persistLocked(); err != nil {
		return
	}
	lastIndex := n.lastIndexLocked()
	req := &raftpb.RequestVoteRequest{
		Term: n.state.Term, CandidateId: n.id,
		LastLogIndex: lastIndex, LastLogTerm: n.termAtLocked(lastIndex),
	}
	n.logger.Info("started election", "term", n.state.Term)
	if n.votes >= n.majority() {
		n.becomeLeaderLocked()
		return
	}
	for id, peer := range n.peers {
		workers.Add(1)
		go func() {
			defer workers.Done()
			callCtx, cancel := context.WithTimeout(ctx, rpcTimeout)
			defer cancel()
			resp, err := peer.client.RequestVote(callCtx, req)
			if err != nil {
				return
			}

			n.mu.Lock()
			defer n.mu.Unlock()
			if n.failure != nil || n.observeTermLocked(resp.GetTerm()) != nil {
				return
			}
			if n.role != Candidate || n.state.Term != req.GetTerm() ||
				resp.GetTerm() != req.GetTerm() || !resp.GetVoteGranted() {
				return
			}
			n.votes++
			n.logger.Debug("received vote", "term", n.state.Term, "peer", id, "votes", n.votes)
			if n.votes >= n.majority() {
				n.becomeLeaderLocked()
			}
		}()
	}
}

func (n *Node) becomeLeaderLocked() {
	// Committing a current-term no-op also commits any inherited prefix.
	n.state.Log = append(n.state.Log, entry{Term: n.state.Term})
	if err := n.persistLocked(); err != nil {
		return
	}
	n.role = Leader
	n.leaderID = n.id
	for _, peer := range n.peers {
		peer.next = n.lastIndexLocked()
		peer.match = 0
	}
	n.logger.Info("became leader", "term", n.state.Term, "votes", n.votes)
	if err := n.advanceCommitLocked(); err == nil {
		n.wakePeersLocked()
	}
}
