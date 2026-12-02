# Shared by the scripts in this folder; sourced, not run. Works with the bash
# 3.2 and BSD tools that macOS ships (D5).

# Run from the repository root, wherever the script was called from.
cd "$(dirname "${BASH_SOURCE[0]}")/.."

MRC_BIND=${MRC_BIND:-127.0.0.1} # address to listen on (D5c)
MRC_HOST=${MRC_HOST:-127.0.0.1} # address others connect to (D5c)

# Where this machine reaches a process bound to MRC_BIND.
case $MRC_BIND in
    0.0.0.0 | ::) LOCAL_HOST=127.0.0.1 ;;
    *) LOCAL_HOST=$MRC_BIND ;;
esac

fail() {
    echo "error: $*" >&2
    exit 1
}

# send PORT COMMAND: send a command without arguments to a local process and
# print the first lines of its reply. Prints nothing if nobody answers.
send() {
    (
        exec 3<>"/dev/tcp/$LOCAL_HOST/$1" || exit 0
        printf '*1\r\n$%d\r\n%s\r\n' "${#2}" "$2" >&3
        for _ in 1 2 3 4 5 6 7; do
            IFS= read -r -t 1 line <&3 || break
            printf '%s\n' "${line%$'\r'}"
            # A PING reply is one line; do not wait for more.
            [ "$line" = $'+PONG\r' ] && break
            # Nor after the last line this file needs from MRC.INFO.
            case $line in pid:*) break ;; esac
        done
    ) 2>/dev/null || true
}

# is_running PID NAME: whether PID is alive and is the program NAME (M1 G17).
# Linux cuts program names at 15 characters; ours fit.
is_running() {
    local comm
    comm=$(ps -p "$1" -o comm= 2>/dev/null) || return 1
    [ "$(basename -- "$comm")" = "$2" ]
}

# wait_ready PID NAME PORT: wait up to about 5s until PORT answers PING and
# the process answering is PID (D5b, M1 G16). Fails if PID exits or the time
# is up.
wait_ready() {
    local _
    for _ in $(seq 1 50); do
        is_running "$1" "$2" || return 1
        if [ "$(send "$3" PING)" = "+PONG" ] &&
            send "$3" MRC.INFO | grep -qx "pid:$1"; then
            return 0
        fi
        sleep 0.1
    done
    return 1
}

# start ROLE PORT [FLAGS...]: start a built release binary in the background
# with its pid file and log (D5d), and wait until it is ready. Sets PID.
start() {
    local role=$1 port=$2
    shift 2
    local log="run/$role-$port.log"
    mkdir -p run
    # The binary itself, never `cargo run`: $! must be its own pid (D5d).
    nohup "target/release/mrc-$role" --port "$port" --bind "$MRC_BIND" "$@" \
        </dev/null >"$log" 2>&1 &
    PID=$!
    echo "$PID" >"run/$role-$port.pid"
    # The new process is the shell, then nohup, before it is the binary.
    local _
    for _ in $(seq 1 40); do
        is_running "$PID" "mrc-$role" && break
        ps -p "$PID" >/dev/null 2>&1 || return 1
        sleep 0.05
    done
    wait_ready "$PID" "mrc-$role" "$port"
}

# keep_logs: move the logs in run/ to run/prev/, in place of the ones there, so
# a new run never overwrites the last one's. A running process keeps its log.
keep_logs() {
    local log name moved=0
    for log in run/*.log; do
        [ -e "$log" ] || continue
        name=$(basename "$log" .log) # e.g. node-7101
        if [ -f "run/$name.pid" ] &&
            is_running "$(cat "run/$name.pid")" "mrc-${name%-*}"; then
            continue
        fi
        # Clear the older logs only once there is something to replace them.
        if [ "$moved" -eq 0 ]; then
            mkdir -p run/prev
            rm -f run/prev/*.log
            moved=1
        fi
        mv "$log" run/prev/
    done
}

# stop_pid_file FILE: stop the process a pid file names, if it is really ours
# (M1 G17), and remove the file. Returns 1 if the process would not stop.
stop_pid_file() {
    local file=$1 name pid _
    name=$(basename "$file" .pid) # e.g. router-6380
    local program="mrc-${name%-*}"
    pid=$(cat "$file")
    case $pid in
        '' | *[!0-9]*)
            echo "skipped $name: $file does not hold a pid"
            rm -f "$file"
            return 0
            ;;
    esac
    if ! ps -p "$pid" >/dev/null 2>&1; then
        echo "skipped $name: not running (pid $pid)"
        rm -f "$file"
        return 0
    fi
    if ! is_running "$pid" "$program"; then
        echo "skipped $name: pid $pid is now another program: $(ps -p "$pid" -o comm=)"
        rm -f "$file"
        return 0
    fi
    kill -TERM "$pid" 2>/dev/null || true
    # A paused process (SIGSTOP) gets the signal only once it continues.
    kill -CONT "$pid" 2>/dev/null || true
    for _ in $(seq 1 50); do
        if ! is_running "$pid" "$program"; then
            echo "stopped $name (pid $pid)"
            rm -f "$file"
            return 0
        fi
        sleep 0.1
    done
    echo "error: $name (pid $pid) did not stop" >&2
    return 1
}
