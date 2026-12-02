#!/usr/bin/env bash
# Start a fresh, empty storage node in the background and print its host:port
# as the last line (mrc-check's --start-node, D5b). MRC_NODE_SEQ (1, 2, ...)
# picks the port: 7100 + MRC_NODE_SEQ, or the next free one, up to 50 tries.
# Uses the binary that start-cluster.sh built.
set -eu
source "$(dirname "$0")/lib.sh"

TRIES=50
seq=${MRC_NODE_SEQ:-1}
case $seq in
    '' | *[!0-9]*) fail "MRC_NODE_SEQ must be a number, not '$seq'" ;;
esac
first=$((7100 + 10#$seq))
[ -x target/release/mrc-node ] || fail "target/release/mrc-node is missing; run cargo build --release"

for port in $(seq "$first" $((first + TRIES - 1))); do
    [ "$port" -le 65535 ] || break
    file="run/node-$port.pid"
    # Our own node has this port: leave its pid file and log alone.
    if [ -f "$file" ] && is_running "$(cat "$file")" mrc-node; then
        continue
    fi
    if start node "$port" --advertise "$MRC_HOST:$port"; then
        echo "$MRC_HOST:$port"
        exit 0
    fi
    if is_running "$PID" mrc-node; then
        stop_pid_file "$file" >&2 || true
        fail "the node on port $port did not become ready; see run/node-$port.log"
    fi
    rm -f "$file"
    if ! grep -q 'address already in use' "run/node-$port.log"; then
        tail -n 5 "run/node-$port.log" >&2
        fail "the node on port $port did not start"
    fi
done
fail "no free port from $first on ($TRIES tries)"
