#!/usr/bin/env bash
# Stop every process with a pid file in run/, and remove the pid files. A pid
# file that names some other program is reported and skipped (M1 G17).
set -eu
source "$(dirname "$0")/lib.sh"

failed=0
for file in run/*.pid; do
    [ -e "$file" ] || continue
    stop_pid_file "$file" || failed=1
done
exit "$failed"
