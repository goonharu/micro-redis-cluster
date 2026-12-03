#!/usr/bin/env bash
# Build mrc-check (from the course tools repo) and run it against the cluster
# that start-cluster.sh started. Extra arguments go to mrc-check, for example:
#   ./scripts/check.sh --schedule ""            # traffic only, no changes
#   ./scripts/check.sh --duration 5m --repeat
# MRC_CHECK_ROUTERS picks the routers it drives (M3-G1):
#   2 (default): both routers, and router 6380 may be paused (M4's gate);
#   1: router 6379 only, never paused (M3's gate):
#      MRC_CHECK_ROUTERS=1 ./scripts/check.sh
# The history is saved here as mrc-history-<run id>.jsonl (S21).
set -eu
source "$(dirname "$0")/lib.sh"

case ${MRC_CHECK_ROUTERS:-2} in
    1) routers=(--router "$MRC_HOST:6379") ;;
    2) routers=(--router "$MRC_HOST:6379" --router "$MRC_HOST:6380"
        --router-pid @run/router-6380.pid) ;;
    *) fail "MRC_CHECK_ROUTERS must be 1 or 2, not '$MRC_CHECK_ROUTERS'" ;;
esac

TOOLS=../goms-2026-t1-tools
[ -d "$TOOLS" ] || fail "the course tools repo is not at $TOOLS"
# --locked: the tools repo is read-only for us; only its target/ is written.
cargo build --release --locked --manifest-path "$TOOLS/Cargo.toml" -p mrc-check

exec "$TOOLS/target/release/mrc-check" run \
    "${routers[@]}" \
    --node "$MRC_HOST:7001" --node "$MRC_HOST:7002" --node "$MRC_HOST:7003" \
    --start-node ./scripts/start-node.sh \
    --stop-node ./scripts/stop-node.sh \
    --ctl "./target/release/cluster-ctl --coordinator $MRC_HOST:7070" \
    "$@"
