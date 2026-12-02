#!/usr/bin/env bash
set -euo pipefail

cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.."
if [[ ! -x bin/raft-server ]]; then
    make build
fi

grpc_base=${RAFT_GRPC_BASE_PORT:-5000}
http_base=${RAFT_HTTP_BASE_PORT:-8000}
mkdir -p ./data
run_dir=$(mktemp -d ./data/demo.XXXXXX)
declare -a pids=()

cleanup() {
    local result=$? pid
    trap - EXIT
    for pid in "${pids[@]}"; do
        kill "$pid" 2>/dev/null || true
    done
    for pid in "${pids[@]}"; do
        wait "$pid" 2>/dev/null || true
    done
    if (( result != 0 )); then
        printf 'Demo failed. Recent node logs:\n' >&2
        tail -n 15 "$run_dir"/node-*.log >&2 || true
    fi
    printf 'Node logs and state are in %s\n' "$run_dir"
    exit "$result"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

start_node() {
    local node=$1 other peers=""
    for other in 1 2 3; do
        if (( other != node )); then
            peers+="${peers:+,}node-$other=127.0.0.1:$((grpc_base + other))"
        fi
    done
    bin/raft-server -id "node-$node" -port "$((grpc_base + node))" \
        -http-port "$((http_base + node))" -peers "$peers" \
        -data-dir "$run_dir/node-$node" >>"$run_dir/node-$node.log" 2>&1 &
    pids[$node]=$!
}

node_status() {
    local node=$1
    curl -fsS --noproxy 127.0.0.1 --max-time 1 "http://127.0.0.1:$((http_base + node))/status" 2>/dev/null |
        jq -ec --arg id "node-$node" 'select(.id == $id)'
}

find_leader() {
    local down=$1 previous_term=$2 node status leader="" term
    for node in 1 2 3; do
        if (( node == down )); then
            continue
        fi
        status=$(node_status "$node") || return 1
        if jq -e --argjson previous "$previous_term" '.role == "Leader" and .term > $previous' <<<"$status" >/dev/null; then
            [[ -z "$leader" ]] || return 1
            leader=$node
            term=$(jq -r '.term' <<<"$status")
        fi
    done
    [[ -n "$leader" ]] || return 1
    printf '%s %s\n' "$leader" "$term"
}

wait_until() {
    local description=$1 deadline=$((SECONDS + 15))
    shift
    until "$@"; do
        if (( SECONDS >= deadline )); then
            printf 'Timed out waiting for %s\n' "$description" >&2
            return 1
        fi
        sleep 0.1
    done
}

propose() {
    local node=$1 command=$2
    curl -fsS --noproxy 127.0.0.1 --max-time 2 -X POST -G --data-urlencode "cmd=$command" \
        "http://127.0.0.1:$((http_base + node))/propose" |
        jq -ec --arg command "$command" 'select(.command == $command and .index > 0 and .term > 0)'
}

all_applied() {
    local expected=$1 node status
    shift
    for node in "$@"; do
        status=$(node_status "$node") || return 1
        jq -e --argjson expected "$expected" '
            .applied == $expected and
            .commitIndex >= $expected[-1].index and
            .lastApplied == .commitIndex and
            .logLength >= .commitIndex
        ' <<<"$status" >/dev/null || return 1
    done
}

for node in 1 2 3; do
    start_node "$node"
done
election=$(wait_until "initial leader" find_leader 0 0)
read -r leader term <<<"$election"
printf 'Elected node-%s in term %s\n' "$leader" "$term"

first=$(propose "$leader" "before leader crash")
expected=$(jq -cn --argjson first "$first" '[$first]')
wait_until "the first command to commit on all three nodes" all_applied "$expected" 1 2 3
printf 'All three nodes committed and applied %s\n' "$first"

printf 'Killing node-%s with SIGKILL\n' "$leader"
kill -9 "${pids[$leader]}"
wait "${pids[$leader]}" 2>/dev/null || true
unset 'pids[leader]'

election=$(wait_until "replacement leader" find_leader "$leader" "$term")
read -r replacement new_term <<<"$election"
printf 'Elected node-%s in term %s\n' "$replacement" "$new_term"
second=$(propose "$replacement" "after leader crash")
expected=$(jq -c --argjson second "$second" '. + [$second]' <<<"$expected")
survivors=()
for node in 1 2 3; do
    if (( node != leader )); then
        survivors+=("$node")
    fi
done
wait_until "the surviving quorum to commit the second command" all_applied "$expected" "${survivors[@]}"
printf 'Both surviving nodes committed and applied %s\n' "$second"

jq -e --argjson first "$first" --argjson second "$second" '
    .commitIndex >= $first.index and
    (.log[$first.index - 1] == ($first | {term, command})) and
    (.log | length) < $second.index
' "$run_dir/node-$leader/state.json" >/dev/null
printf 'Restarting node-%s from disk with its committed prefix\n' "$leader"
start_node "$leader"
wait_until "the restarted node to catch up with the other nodes" all_applied "$expected" 1 2 3
for node in 1 2 3; do
    node_status "$node"
done
printf 'All three nodes now show the same committed commands in order.\n'
