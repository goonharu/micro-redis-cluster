#!/usr/bin/env bash
# Build and start a cluster on this machine: a coordinator, 3 storage nodes and
# 2 routers, on the ports of D5a. Stop it with scripts/stop-cluster.sh.
set -eu
source "$(dirname "$0")/lib.sh"

COORDINATOR=7070
NODES="7001 7002 7003"
ROUTERS="6379 6380"

for process in coordinator-$COORDINATOR \
    $(printf 'node-%s ' $NODES) $(printf 'router-%s ' $ROUTERS); do
    file="run/$process.pid"
    if [ -f "$file" ] && is_running "$(cat "$file")" "mrc-${process%-*}"; then
        fail "$process is already running; stop it with scripts/stop-cluster.sh"
    fi
done

cargo build --release
keep_logs

# If anything fails to start, stop what this run started.
started=""
cleanup() {
    status=$?
    trap - EXIT
    if [ "$status" -ne 0 ]; then
        for process in $started; do
            stop_pid_file "run/$process.pid" >&2 || true
        done
    fi
    exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT TERM

launch() {
    started="$started $1-$2"
    if ! start "$@"; then
        echo "--- run/$1-$2.log" >&2
        tail -n 5 "run/$1-$2.log" >&2 || true
        fail "$1 on port $2 did not start"
    fi
    echo "started $1 on $MRC_HOST:$2 (pid $PID)"
}

# Nodes first: the coordinator pushes them the first ring and publishes it
# only once every node has installed it (D8). Routers last: they fetch it.
members=()
for port in $NODES; do
    launch node "$port" --advertise "$MRC_HOST:$port"
    members+=(--node "$MRC_HOST:$port")
done
launch coordinator "$COORDINATOR" "${members[@]}"
for port in $ROUTERS; do
    launch router "$port" --advertise "$MRC_HOST:$port" \
        --coordinator "$MRC_HOST:$COORDINATOR"
done

cat <<EOF

The cluster is running. Logs and pid files are in run/
(the previous run's logs in run/prev/).
  Talk to it:  redis-cli -h $MRC_HOST -p 6379     (or -p 6380)
  Status:      ./target/release/cluster-ctl --coordinator $MRC_HOST:$COORDINATOR status
  Stop it:     ./scripts/stop-cluster.sh
EOF
