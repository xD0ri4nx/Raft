# AGENTS.md — Academic Raft Cluster (Project 17)

## 1. Mission & Scope
You are an expert Distributed Systems Engineer tasked with implementing **Project 17: Raft Consensus Algorithm** strictly according to the academic requirements:
> *"Implementarea unui cluster Raft cu leader election, log replication, commit și recuperare după defectarea nodurilor."*

**Scope Constraint:** Keep the project clean, focused, and easy to demonstrate to a university professor. Do **not** add Kubernetes, Terraform, or heavy cloud infrastructure here. Use lightweight local multi-process execution over loopback gRPC ports so every Raft invariant can be observed clearly in terminal logs and automated tests.

---

## 2. Target Environment: NixOS & NixOS-WSL
This project **must** run reproducibly on both native **NixOS** and **NixOS-WSL** (`nixos-wsl`).

### Mandatory Nix & Portability Rules
- **Flake-First Development:** Provide a `flake.nix` with a `devShells.default` containing `go`, `protobuf`, `protoc-gen-go`, `protoc-gen-go-grpc`, `gnumake`, `curl`, and `jq`.
- **No FHS Assumptions:** Never hardcode `/bin/bash`, `/usr/bin/env`, or global `/usr/local` paths in Go code or Makefiles. Always use `#!/usr/bin/env bash` in scripts.
- **WSL2 Compatibility:** Bind local listeners to `127.0.0.1` (avoiding Windows/WSL2 firewall prompts) and store persistent node data in relative project directories (e.g., `./data/node-1`) so filesystem `fsync` and atomic `rename` work reliably on the Linux ext4 filesystem inside WSL2 (never on `/mnt/c`).

---

## 3. Architecture & Directory Structure
Organize the codebase cleanly:
```text
raft-academic/
├── flake.nix
├── Makefile
├── proto/
│   └── raft.proto
├── internal/
│   └── raft/
│       ├── node.go        # Core Raft state machine, timers, RPC handlers
│       ├── storage.go     # Atomic disk persistence (HardState + Log)
│       └── raft_test.go   # Unit & integration tests with -race
├── cmd/
│   └── server/
│       └── main.go        # CLI flags (-id, -port, -http-port, -peers, -data-dir)
└── scripts/
    └── demo.sh            # End-to-end automated demo for the professor
```

---

## 4. Strict Algorithmic Requirements

### A. Cluster Communication
- Use **gRPC** and **Protocol Buffers** (`RequestVote` and `AppendEntries` RPCs).
- Expose a simple HTTP endpoint (`/propose?cmd=...` and `/status`) on each node for client interaction and live inspection.

### B. Leader Election
- Implement states: `Follower`, `Candidate`, `Leader`.
- Use randomized election timeouts (e.g., 150–350 ms) and periodic leader heartbeats (e.g., 50 ms).
- Enforce **at most one vote per term** (`votedFor`).
- Enforce **Election Safety / Log Freshness**: A follower only grants a vote if the candidate's log is at least as up-to-date as its own:
  $$(lastCandidateTerm > myLastTerm) \lor (lastCandidateTerm == myLastTerm \land lastCandidateIndex \ge myLastIndex)$$
- Transition to `Leader` upon receiving a strict majority of votes ($N/2 + 1$).

### C. Log Replication
- Leader appends client commands to its local log and replicates them via `AppendEntries`.
- Maintain `nextIndex[]` and `matchIndex[]` per peer.
- Enforce **Log Matching Property**: Followers reject `AppendEntries` if they do not have an entry at `prevLogIndex` matching `prevLogTerm`.
- Handle conflicts by truncating diverging follower entries and appending the leader's entries.
- Decrement `nextIndex` on rejection until logs converge.

### D. Commit & State Machine
- Leader advances `commitIndex` to $N$ only when a majority of nodes have replicated index $N$ **and** `log[N].Term == currentTerm` (Raft §5.4.2 safety rule).
- Followers update `commitIndex` based on `leaderCommit`.
- Apply committed entries in order (`lastApplied` $\to$ `commitIndex`) to an in-memory state machine (e.g., a simple command log or key-value map) and log each application clearly.

### E. Recovery After Node Failure
- Persist `currentTerm`, `votedFor`, and `log` to disk **before** responding to RPCs.
- Use **atomic writes**: write to a `.tmp` file, call `file.Sync()`, close, and `os.Rename()` to `state.json`.
- On startup, load persisted state from disk. When a crashed node restarts, it must rejoin the cluster, receive missing entries from the active leader, and bring its state machine up to date without data loss.

---

## 5. Verification & Deliverable Checklist
Before considering the task complete, you must:
1. Run `go test -v -race ./...` and ensure all tests pass with zero data races.
2. Provide `scripts/demo.sh` that:
   - Starts a 3-node cluster locally.
   - Verifies initial leader election.
   - Submits commands via `/propose` and verifies replication + commit across all 3 nodes.
   - Kills the leader process (`kill -9`).
   - Verifies a new leader is elected and accepts new writes.
   - Restarts the killed node and verifies it recovers its disk state and catches up on missed entries.
3. Ensure structured, human-readable logs (`log/slog`) so the student can easily narrate the output during the grading presentation.