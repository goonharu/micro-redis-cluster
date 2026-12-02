#!/usr/bin/env bash
# Stop the storage node at MRC_NODE_ADDR (mrc-check's --stop-node, D5e), through
# its pid file. Only for nodes that run on this machine.
set -eu
source "$(dirname "$0")/lib.sh"

addr=${MRC_NODE_ADDR:-}
[ -n "$addr" ] || fail "MRC_NODE_ADDR is not set (host:port of the node to stop)"
host=${addr%:*}
port=${addr##*:}
case $port in
    '' | *[!0-9]*) fail "MRC_NODE_ADDR must be host:port, not '$addr'" ;;
esac
[ "$host" = "$MRC_HOST" ] || fail "$addr is not on this machine (MRC_HOST is $MRC_HOST)"
file="run/node-$port.pid"
[ -f "$file" ] || fail "no pid file for $addr ($file)"
stop_pid_file "$file"
