# Academic Raft cluster

Project 17 implements Raft leader election, log replication, majority commit, and crash recovery. Each node is a separate Go process. Nodes communicate over gRPC and expose an HTTP endpoint for proposals and live state inspection. Both ports bind to `127.0.0.1`.

## Run on NixOS or NixOS-WSL

On WSL, clone into the Linux filesystem, such as `~/Raft`. Keep node data there so the Linux filesystem handles file synchronization and atomic replacement.

```sh
nix develop
make test
make demo
```

The demo starts three nodes, confirms they commit a command, kills the leader with `SIGKILL`, and commits a second command with the surviving quorum. It checks the crashed node's durable prefix before restarting it, then verifies that all three nodes apply the same commands in order. The script stops its processes and leaves logs and disk state in a new `./data/demo.*` directory. It uses ports 5001–5003 for gRPC and 8001–8003 for HTTP. Set `RAFT_GRPC_BASE_PORT` and `RAFT_HTTP_BASE_PORT` before running the demo to use different port ranges.

Use `make proto` to regenerate the checked-in Go bindings after editing `proto/raft.proto`.

## Run and inspect nodes manually

Build with `make build`, then run one command in each of three terminals:

```sh
bin/raft-server -id node-1 -port 5001 -http-port 8001 -peers node-2=127.0.0.1:5002,node-3=127.0.0.1:5003
bin/raft-server -id node-2 -port 5002 -http-port 8002 -peers node-1=127.0.0.1:5001,node-3=127.0.0.1:5003
bin/raft-server -id node-3 -port 5003 -http-port 8003 -peers node-1=127.0.0.1:5001,node-2=127.0.0.1:5002
```

Each node has a fixed peer list and its own data directory, which defaults to `./data/<id>`. Reuse the same IDs, peer lists, and directories when restarting a node. Use `-data-dir` to set a different directory and `-debug` to include voting and replication retries in the structured logs.

Query `/status` on any node to see its role, term, known leader, commit index, and applied commands. If node 1 is the leader:

```sh
curl -fsS http://127.0.0.1:8001/status | jq .
curl -fsS -X POST -G --data-urlencode 'cmd=hello Raft' http://127.0.0.1:8001/propose | jq .
```

A proposal returns HTTP 202 after the leader saves it locally. Match its index, term, and command in `/status` under `applied` to confirm that it committed. A follower or candidate returns HTTP 409 with its current leader hint, which can be empty during an election. The leader appends an internal no-op when elected, so log indexes can include gaps between user commands.

The race-enabled tests cover persistent voting, log freshness, repair of divergent logs, the current-term majority rule, and election and recovery in a three-node gRPC cluster.
