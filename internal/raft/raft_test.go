package raft

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"reflect"
	"testing"
	"time"

	raftpb "github.com/xD0ri4nx/Raft/proto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

var testLogger = slog.New(slog.NewTextHandler(io.Discard, nil))

// Direct calls keep individual consensus rules independent of network timing.
type directPeer struct {
	raftpb.RaftClient
	target *Node
}

func (p directPeer) AppendEntries(ctx context.Context, req *raftpb.AppendEntriesRequest, _ ...grpc.CallOption) (*raftpb.AppendEntriesResponse, error) {
	return p.target.AppendEntries(ctx, req)
}

func nodeWithState(t *testing.T, id string, state diskState, clients map[string]raftpb.RaftClient) *Node {
	t.Helper()
	dir := t.TempDir()
	if err := (storage{dir: dir}).save(state); err != nil {
		t.Fatal(err)
	}
	node, err := NewNode(id, dir, clients, testLogger)
	if err != nil {
		t.Fatal(err)
	}
	return node
}

func TestVoteFreshnessAndPersistence(t *testing.T) {
	clients := map[string]raftpb.RaftClient{"b": directPeer{}, "c": directPeer{}}
	node := nodeWithState(t, "a", diskState{Term: 3, Log: []entry{{Term: 1}, {Term: 3}}}, clients)
	vote := func(candidate string, term, lastTerm, lastIndex uint64, granted bool, expectedTerm uint64) {
		t.Helper()
		resp, err := node.RequestVote(context.Background(), &raftpb.RequestVoteRequest{
			CandidateId: candidate, Term: term, LastLogTerm: lastTerm, LastLogIndex: lastIndex,
		})
		if err != nil || resp.GetVoteGranted() != granted || resp.GetTerm() != expectedTerm {
			t.Fatalf("vote for %s in term %d: got %v, %v; want granted=%t, term=%d",
				candidate, term, resp, err, granted, expectedTerm)
		}
	}
	vote("b", 2, 2, 100, false, 3) // stale election term
	vote("b", 4, 2, 100, false, 4) // longer log, older last term
	vote("b", 4, 3, 1, false, 4)   // same last term, shorter log
	vote("b", 4, 3, 2, true, 4)
	vote("c", 4, 4, 2, false, 4) // fresher candidate cannot take a second vote

	restarted, err := NewNode("a", node.storage.dir, clients, testLogger)
	if err != nil {
		t.Fatal(err)
	}
	node = restarted
	vote("c", 4, 4, 2, false, 4)
	vote("b", 4, 3, 2, true, 4) // retry is idempotent
	vote("c", 5, 4, 1, true, 5) // newer last term takes precedence over length
}

func TestReplicationRepairsDivergentSuffix(t *testing.T) {
	follower := nodeWithState(t, "a", diskState{Term: 2, CommitIndex: 1, Log: []entry{
		{Term: 1, Command: "shared"}, {Term: 2, Command: "abandoned"}, {Term: 2, Command: "orphan"},
	}}, map[string]raftpb.RaftClient{"b": directPeer{}})
	ctx := context.Background()
	resp, err := follower.AppendEntries(ctx, &raftpb.AppendEntriesRequest{
		Term: 3, LeaderId: "b", PrevLogIndex: 1, PrevLogTerm: 1, LeaderCommit: 3,
	})
	if err != nil || !resp.GetSuccess() || follower.Snapshot().CommitIndex != 1 {
		t.Fatalf("heartbeat committed unmatched suffix: response=%v err=%v status=%+v", resp, err, follower.Snapshot())
	}
	resp, err = follower.AppendEntries(ctx, &raftpb.AppendEntriesRequest{Term: 2, LeaderId: "b"})
	if err != nil || resp.GetSuccess() || resp.GetTerm() != 3 {
		t.Fatalf("stale heartbeat accepted: response=%v err=%v", resp, err)
	}

	leader := nodeWithState(t, "b", diskState{Term: 3, CommitIndex: 1, Log: []entry{
		{Term: 1, Command: "shared"}, {Term: 3, Command: "replacement"}, {Term: 3, Command: "next"},
	}}, map[string]raftpb.RaftClient{"a": directPeer{target: follower}})
	leader.role = Leader
	peer := leader.peers["a"]
	peer.next = 4
	for _, wantNext := range []uint64{3, 2} {
		if !leader.sendAppend(ctx, "a", peer) || peer.next != wantNext {
			t.Fatalf("nextIndex after rejection = %d, want %d", peer.next, wantNext)
		}
	}
	leader.sendAppend(ctx, "a", peer) // repair the suffix and commit on the leader
	leader.sendAppend(ctx, "a", peer) // advertise the new commit index
	if peer.match != 3 || leader.Snapshot().CommitIndex != 3 {
		t.Fatalf("leader failed to record replication: match=%d status=%+v", peer.match, leader.Snapshot())
	}
	want := []AppliedEntry{{1, 1, "shared"}, {2, 3, "replacement"}, {3, 3, "next"}}
	if got := follower.Snapshot(); got.LastApplied != 3 || !reflect.DeepEqual(got.Applied, want) {
		t.Fatalf("follower did not replace and apply the divergent suffix: %+v", got)
	}
}

func TestCommitRequiresMajorityInCurrentTerm(t *testing.T) {
	node := nodeWithState(t, "a", diskState{Term: 2, Log: []entry{{Term: 1, Command: "inherited"}}},
		map[string]raftpb.RaftClient{"b": directPeer{}, "c": directPeer{}})
	node.peers["b"].match = 1
	advance := func(want uint64) {
		t.Helper()
		if err := node.advanceCommitLocked(); err != nil {
			t.Fatal(err)
		}
		if got := node.Snapshot(); got.CommitIndex != want || got.LastApplied != want {
			t.Fatalf("want commit and apply through %d, got %+v", want, got)
		}
	}
	advance(0) // majority for index 1, but from an earlier term
	node.state.Log = append(node.state.Log, entry{Term: 2, Command: "current"})
	advance(0) // only the leader has index 2
	node.peers["c"].match = 2
	advance(2)
	want := []AppliedEntry{{1, 1, "inherited"}, {2, 2, "current"}}
	if got := node.Snapshot().Applied; !reflect.DeepEqual(got, want) {
		t.Fatalf("applied %v, want %v", got, want)
	}
}

func TestClusterElectsReplicatesAndRecovers(t *testing.T) {
	type member struct {
		id, address, dir string
		listener         net.Listener
		node             *Node
		stop             func()
	}
	members := make([]member, 3)
	for i := range members {
		listener, err := net.Listen("tcp4", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { listener.Close() })
		members[i] = member{id: fmt.Sprint(i), address: listener.Addr().String(), dir: t.TempDir(), listener: listener}
	}
	start := func(m *member) {
		t.Helper()
		if m.listener == nil {
			listener, err := net.Listen("tcp4", m.address)
			if err != nil {
				t.Fatal(err)
			}
			m.listener = listener
			t.Cleanup(func() { listener.Close() })
		}
		clients := make(map[string]raftpb.RaftClient)
		for _, other := range members {
			if other.id == m.id {
				continue
			}
			conn, err := grpc.NewClient("passthrough:///"+other.address,
				grpc.WithTransportCredentials(insecure.NewCredentials()))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { conn.Close() })
			clients[other.id] = raftpb.NewRaftClient(conn)
		}
		node, err := NewNode(m.id, m.dir, clients, testLogger)
		if err != nil {
			t.Fatal(err)
		}
		server := grpc.NewServer(grpc.WaitForHandlers(true))
		raftpb.RegisterRaftServer(server, node)
		go func(l net.Listener) { _ = server.Serve(l) }(m.listener)
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { done <- node.Run(ctx) }()
		m.node = node
		m.stop = func() {
			server.Stop()
			cancel()
			if err := <-done; err != nil {
				t.Error(err)
			}
			m.stop = nil
			m.listener = nil
		}
	}
	t.Cleanup(func() {
		for i := range members {
			if members[i].stop != nil {
				members[i].stop()
			}
		}
	})
	for i := range members {
		start(&members[i])
	}

	waitLeader := func(afterTerm uint64) *member {
		t.Helper()
		var elected *member
		eventually(t, "a single leader with a quorum", func() bool {
			elected = nil
			for i := range members {
				m := &members[i]
				if m.stop == nil {
					continue
				}
				status := m.node.Snapshot()
				if status.Role == Leader {
					if elected != nil || status.Term <= afterTerm {
						return false
					}
					elected = m
				}
			}
			return elected != nil
		})
		return elected
	}
	propose := func(leader *member, command string) AppliedEntry {
		t.Helper()
		item, _, err := leader.node.Propose(command)
		if err != nil {
			t.Fatal(err)
		}
		return item
	}
	waitApplied := func(want ...AppliedEntry) {
		t.Helper()
		eventually(t, "all live nodes to apply the expected commands in order", func() bool {
			for _, m := range members {
				if m.stop == nil {
					continue
				}
				status := m.node.Snapshot()
				if !reflect.DeepEqual(status.Applied, want) || status.LastApplied < want[len(want)-1].Index {
					return false
				}
			}
			return true
		})
	}

	first := waitLeader(0)
	before := propose(first, "before failure")
	waitApplied(before)
	first.stop()

	replacement := waitLeader(before.Term)
	after := propose(replacement, "after failure")
	waitApplied(before, after)

	// Verify the stopped leader's committed prefix before it can receive RPCs.
	recovered, err := NewNode(first.id, first.dir, nil, testLogger)
	if err != nil {
		t.Fatal(err)
	}
	if got := recovered.Snapshot(); got.Term != before.Term || !reflect.DeepEqual(got.Applied, []AppliedEntry{before}) {
		t.Fatalf("recovered node failed to replay its durable prefix: %+v", got)
	}
	start(first)
	waitApplied(before, after)
}

func eventually(t *testing.T, description string, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if condition() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", description)
}
