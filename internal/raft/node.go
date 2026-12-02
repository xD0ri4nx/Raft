package raft

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"sync"
	"time"
	"unicode/utf8"

	raftpb "github.com/xD0ri4nx/Raft/proto"
)

type Role string

const (
	Follower  Role = "Follower"
	Candidate Role = "Candidate"
	Leader    Role = "Leader"

	heartbeatInterval = 50 * time.Millisecond
	rpcTimeout        = 125 * time.Millisecond
	maxCommandBytes   = 64 * 1024
)

var (
	ErrNotLeader      = errors.New("node is not the leader")
	ErrInvalidCommand = errors.New("command must contain 1 to 65536 bytes of valid UTF-8")
)

type AppliedEntry struct {
	Index   uint64 `json:"index"`
	Term    uint64 `json:"term"`
	Command string `json:"command"`
}

type Status struct {
	ID          string         `json:"id"`
	Role        Role           `json:"role"`
	LeaderID    string         `json:"leaderId"`
	Term        uint64         `json:"term"`
	CommitIndex uint64         `json:"commitIndex"`
	LastApplied uint64         `json:"lastApplied"`
	LogLength   uint64         `json:"logLength"`
	Applied     []AppliedEntry `json:"applied"`
}

type peerProgress struct {
	client raftpb.RaftClient
	wake   chan struct{}
	next   uint64
	match  uint64
}

type Node struct {
	raftpb.UnimplementedRaftServer

	// mu protects the durable state and all election, replication and application state.
	mu      sync.Mutex
	id      string
	peers   map[string]*peerProgress
	logger  *slog.Logger
	storage storage
	state   diskState

	role        Role
	leaderID    string
	deadline    time.Time
	votes       int
	lastApplied uint64
	applied     []AppliedEntry

	failure error
	failed  chan struct{}
}

func NewNode(id, dataDir string, clients map[string]raftpb.RaftClient, logger *slog.Logger) (*Node, error) {
	if id == "" || dataDir == "" {
		return nil, errors.New("node ID and data directory are required")
	}
	if logger == nil {
		logger = slog.Default()
	}
	store := storage{dir: dataDir}
	state, err := store.load()
	if err != nil {
		return nil, fmt.Errorf("load Raft state: %w", err)
	}
	node := &Node{
		id: id, peers: make(map[string]*peerProgress), logger: logger.With("node", id),
		storage: store, state: state, role: Follower, failed: make(chan struct{}),
	}
	for peerID, client := range clients {
		if peerID == "" || peerID == id || client == nil {
			return nil, fmt.Errorf("invalid peer %q", peerID)
		}
		node.peers[peerID] = &peerProgress{client: client, wake: make(chan struct{}, 1)}
	}
	node.resetElectionLocked()
	node.logger.Info("loaded Raft state", "term", state.Term, "log_length", len(state.Log), "commit_index", state.CommitIndex)
	node.applyLocked()
	return node, nil
}

// Run drives elections and replication until cancellation or a storage failure.
// Call it once per node.
func (n *Node) Run(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	var workers sync.WaitGroup
	defer func() {
		cancel()
		workers.Wait()
	}()
	for id, peer := range n.peers {
		workers.Add(1)
		go func() {
			defer workers.Done()
			n.replicate(ctx, id, peer)
		}()
	}

	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	heartbeat := time.NewTicker(heartbeatInterval)
	defer heartbeat.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-n.failed:
			n.mu.Lock()
			err := n.failure
			n.mu.Unlock()
			return err
		case <-heartbeat.C:
			n.mu.Lock()
			n.wakePeersLocked()
			n.mu.Unlock()
		case <-ticker.C:
			n.mu.Lock()
			if n.failure == nil && n.role != Leader && !time.Now().Before(n.deadline) {
				n.startElectionLocked(ctx, &workers)
			}
			n.mu.Unlock()
		}
	}
}

func (n *Node) Snapshot() Status {
	n.mu.Lock()
	defer n.mu.Unlock()
	return Status{
		ID: n.id, Role: n.role, LeaderID: n.leaderID, Term: n.state.Term,
		CommitIndex: n.state.CommitIndex, LastApplied: n.lastApplied,
		LogLength: n.lastIndexLocked(), Applied: append([]AppliedEntry{}, n.applied...),
	}
}

// Propose returns the position of a durably accepted command. The command can
// still be overwritten if leadership changes before it commits.
func (n *Node) Propose(command string) (AppliedEntry, string, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if command == "" || len(command) > maxCommandBytes || !utf8.ValidString(command) {
		return AppliedEntry{}, n.leaderID, ErrInvalidCommand
	}
	if n.failure != nil {
		return AppliedEntry{}, n.leaderID, n.failure
	}
	if n.role != Leader {
		return AppliedEntry{}, n.leaderID, ErrNotLeader
	}
	item := entry{Term: n.state.Term, Command: command}
	n.state.Log = append(n.state.Log, item)
	if err := n.persistLocked(); err != nil {
		return AppliedEntry{}, n.id, err
	}
	index := n.lastIndexLocked()
	if err := n.advanceCommitLocked(); err != nil {
		return AppliedEntry{}, n.id, err
	}
	n.wakePeersLocked()
	return AppliedEntry{Index: index, Term: item.Term, Command: item.Command}, n.id, nil
}

func (n *Node) persistLocked() error {
	if err := n.storage.save(n.state); err != nil {
		// After a failed write the durable state may be uncertain. Stop processing Raft traffic.
		n.failure = fmt.Errorf("persist Raft state: %w", err)
		close(n.failed)
		return n.failure
	}
	return nil
}

func (n *Node) lastIndexLocked() uint64 {
	return uint64(len(n.state.Log))
}

func (n *Node) termAtLocked(index uint64) uint64 {
	if index == 0 {
		return 0
	}
	return n.state.Log[index-1].Term
}

func (n *Node) applyLocked() {
	for n.lastApplied < n.state.CommitIndex {
		n.lastApplied++
		item := n.state.Log[n.lastApplied-1]
		if item.Command == "" {
			continue // An election no-op has no state machine effect.
		}
		n.applied = append(n.applied, AppliedEntry{Index: n.lastApplied, Term: item.Term, Command: item.Command})
		n.logger.Info("applied command", "index", n.lastApplied, "term", item.Term, "command", item.Command)
	}
}

func (n *Node) resetElectionLocked() {
	n.deadline = time.Now().Add((150 + time.Duration(rand.IntN(201))) * time.Millisecond)
}

// observeTermLocked persists a higher term even if the RPC is later rejected.
func (n *Node) observeTermLocked(term uint64) error {
	if term <= n.state.Term {
		return nil
	}
	n.state.Term = term
	n.state.VotedFor = ""
	n.role = Follower
	n.leaderID = ""
	n.resetElectionLocked()
	return n.persistLocked()
}

func (n *Node) majority() int {
	return (len(n.peers)+1)/2 + 1
}
