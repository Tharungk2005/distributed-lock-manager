#!/usr/bin/env bash
# Scripted live demonstration of the Distributed Lock Manager.
#
#   bash scripts/demo.sh all            # all five demos (about 2 minutes; longer with --step)
#   bash scripts/demo.sh deadlock       # one demo: basic | deadlock | crash | status | recovery | predict
#   bash scripts/demo.sh all --step     # wait for Enter before every step (live viva)
#   PORT=6000 DELAY=2 bash scripts/demo.sh basic
#
# Everything shown is real: one lock_server process and independent
# lock_client processes talk over TCP. Each client reads its commands from a
# named pipe (FIFO) so this script can type into several clients in turn.
# The crash demo kills a client with SIGKILL (kill -9); the recovery demo
# kills the SERVER with SIGKILL and restarts it from its journal.

set -u
cd "$(dirname "$0")/.."

PORT="${PORT:-5050}"
DELAY="${DELAY:-1.5}"
SCENARIO="all"
STEP=0
for arg in "$@"; do
    case "$arg" in
        --step) STEP=1 ;;
        basic|deadlock|crash|status|recovery|predict|all) SCENARIO="$arg" ;;
        *) echo "usage: $0 [basic|deadlock|crash|status|recovery|predict|all] [--step]"; exit 2 ;;
    esac
done

for exe in lock_server lock_client lock_bench; do
    [[ -x "bin/$exe" ]] || { echo "bin/$exe missing - run 'make' first"; exit 1; }
done

WORK="$(mktemp -d /tmp/dlm-demo.XXXXXX)"
declare -A CPID=() CFD=()
SERVER_PID=""

title() { printf '\n\033[1;36m================ %s ================\033[0m\n' "$*"; }
say()   { printf '\n\033[1;33m>>> %s\033[0m\n' "$*"; }
pause() {
    if (( STEP )); then
        read -rp $'\033[2m    [press Enter]\033[0m ' _ </dev/tty
    else
        sleep "${1:-$DELAY}"
    fi
}

color_for() {
    case "$1" in
        A) echo 32 ;; B) echo 34 ;; C) echo 33 ;; D) echo 36 ;; *) echo 37 ;;
    esac
}

start_server() {
    : > "$WORK/server.log"
    ./bin/lock_server --port "$PORT" "$@" \
        > >(tee -a "$WORK/server.log" | sed -u $'s/^/    \e[35m[SERVER]\e[0m /') 2>&1 &
    SERVER_PID=$!
    for _ in $(seq 100); do
        grep -q "listening on" "$WORK/server.log" 2>/dev/null && return 0
        if ! kill -0 "$SERVER_PID" 2>/dev/null; then
            echo "lock_server failed to start (is port $PORT in use? try PORT=6000)"; exit 1
        fi
        sleep 0.05
    done
    echo "lock_server did not start"; exit 1
}

stop_server() {
    [[ -n "$SERVER_PID" ]] || return 0
    kill -TERM "$SERVER_PID" 2>/dev/null
    wait "$SERVER_PID" 2>/dev/null
    SERVER_PID=""
    sleep 0.3
}

# start_client NAME [lock_client options] : a real lock_client process reading from a FIFO
start_client() {
    local name="$1" fd col
    col="$(color_for "$name")"
    mkfifo "$WORK/$name.in"
    ./bin/lock_client --port "$PORT" --name "$name" "${@:2}" < "$WORK/$name.in" \
        > >(sed -u $'s/^/\e['"$col"$'m/; s/$/\e[0m/') 2>&1 &
    CPID[$name]=$!
    exec {fd}>"$WORK/$name.in"
    CFD[$name]=$fd
    sleep 0.4
}

# send NAME COMMAND... : type a command into client NAME
send() {
    local name="$1"; shift
    echo "$*" >&"${CFD[$name]}"
    sleep 0.6
}

close_fifo() {
    local name="$1"
    if [[ -n "${CFD[$name]:-}" ]]; then
        local fd="${CFD[$name]}"
        exec {fd}>&-
        unset "CFD[$name]"
    fi
    rm -f "$WORK/$name.in"
}

stop_client() {
    local name="$1"
    send "$name" QUIT
    close_fifo "$name"
    wait "${CPID[$name]}" 2>/dev/null
    unset "CPID[$name]"
}

crash_client() {
    local name="$1"
    say "kill -9 ${CPID[$name]}   (client $name crashes: no QUIT, no UNLOCK)"
    kill -9 "${CPID[$name]}"
    wait "${CPID[$name]}" 2>/dev/null
    unset "CPID[$name]"
    close_fifo "$name"
    sleep 0.8
}

# forget_client NAME : the client process already exited on its own
forget_client() {
    local name="$1"
    wait "${CPID[$name]}" 2>/dev/null
    unset "CPID[$name]"
    close_fifo "$name"
}

cleanup() {
    for name in "${!CFD[@]}"; do close_fifo "$name"; done
    for pid in "${CPID[@]}"; do kill -9 "$pid" 2>/dev/null; done
    [[ -n "$SERVER_PID" ]] && kill -TERM "$SERVER_PID" 2>/dev/null
    wait 2>/dev/null
    rm -rf "$WORK"
}
trap cleanup EXIT
trap 'exit 130' INT TERM

# ---------------------------------------------------------------- DEMO 1
demo_basic() {
    title "DEMO 1: basic lock coordination"
    say "Start the lock server (separate process) on port $PORT"
    start_server
    say "Start two independent client processes, A and B"
    start_client A
    start_client B
    pause
    say "A requests lock X -> granted immediately"
    send A LOCK X
    pause
    say "B requests the same lock X -> it is busy, so B is QUEUED (B's process is not blocked)"
    send B LOCK X
    pause
    say "Ownership validation: B tries to UNLOCK X, which it does not own"
    send B UNLOCK X
    pause
    say "STATUS: X is owned by A, B is in X's wait queue; wait-for graph edge B -> A"
    send A STATUS
    pause
    say "A releases X -> the server hands X to the first waiter (B) and notifies it asynchronously"
    send A UNLOCK X
    pause
    send B STATUS
    pause
    stop_client A
    stop_client B
    stop_server
}

# ---------------------------------------------------------------- DEMO 2
demo_deadlock() {
    title "DEMO 2: deadlock detection and recovery"
    start_server
    start_client A
    start_client B
    say "Step 1: A acquires X"
    send A LOCK X
    say "Step 2: B acquires Y"
    send B LOCK Y
    pause
    say "Step 3: A requests Y (held by B) -> A waits. Wait-for graph: A -> B"
    send A LOCK Y
    send A STATUS
    pause
    say "Step 4: B requests X (held by A) -> B -> A closes the cycle A -> B -> A"
    say "        The server builds the wait-for graph, runs DFS, finds the cycle and aborts the YOUNGEST request (B's)"
    send B LOCK X
    pause 2
    say "After recovery: no cycle; B still holds Y; A still waits for Y"
    send B STATUS
    pause
    say "B (the victim) backs off: releases its locks -> A is granted Y and makes progress"
    send B UNLOCKALL
    pause
    send A STATUS
    pause
    stop_client A
    stop_client B
    stop_server
}

# ---------------------------------------------------------------- DEMO 3
demo_crash() {
    title "DEMO 3: client crash and automatic cleanup"
    start_server
    start_client A
    start_client B
    start_client C
    say "A acquires X; B and C queue for X (FIFO: B first, then C)"
    send A LOCK X
    send B LOCK X
    send C LOCK X
    send A STATUS
    pause
    crash_client A
    say "The server saw EOF on A's socket: it released X and handed it to B (the first waiter)"
    pause
    say "Now a WAITING client crashes: C's pending request must disappear from X's queue"
    crash_client C
    send B STATUS
    pause
    stop_client B
    stop_server
}

# ---------------------------------------------------------------- DEMO 4
demo_status() {
    title "DEMO 4: status view and performance"
    start_server
    start_client A
    start_client B
    start_client C
    say "Build some state: A holds X and Y, B holds Z, B waits for X, C waits for X"
    send A LOCK X
    send A LOCK Y
    send B LOCK Z
    send B LOCK X
    send C LOCK X
    pause
    say "STATUS = live lock table, FIFO queues, wait-for graph edges, cycle check"
    send C STATUS
    pause 2
    stop_client A
    stop_client B
    stop_client C
    stop_server

    say "Benchmark (server restarted with --log-level error so 1000s of log lines do not flood the screen)"
    start_server --log-level error
    say "Uncontended: every client locks its own resource (latency = LOCK -> OK GRANTED)"
    ./bin/lock_bench --port "$PORT" --mode uncontended --clients 4 --ops 1000 --header | column -s, -t
    say "Contended: 4 clients fight for ONE lock (latency includes time spent queued)"
    ./bin/lock_bench --port "$PORT" --mode contended --clients 4 --ops 300 --header | column -s, -t
    say "Deadlock resolution: time from the cycle-closing LOCK until the victim's EVENT ABORTED"
    ./bin/lock_bench --port "$PORT" --mode deadlock --ops 200 --header | column -s, -t
    stop_server
    say "Full benchmark with graphs:  python3 scripts/run_benchmark.py && python3 scripts/plot_results.py"
}

# ---------------------------------------------------------------- DEMO 5
demo_recovery() {
    title "DEMO 5: SERVER crash and recovery (journal + RESUME)"
    local state="$WORK/state"
    say "Server started with --state-dir: every grant/release is written to a journal on disk BEFORE the client is told"
    start_server --state-dir "$state" --recovery-grace-ms 6000
    start_client A --reconnect
    start_client B
    start_client C --reconnect
    say "A holds X and Y, B holds Z, C waits for X.  (A and C run with --reconnect, B does not)"
    send A LOCK X
    send A LOCK Y
    send B LOCK Z
    send C LOCK X
    say "The journal file $state/dlm.journal - one CRC-32-checked line per change:"
    sed 's/^/        /' "$state/dlm.journal"
    pause
    say "kill -9 $SERVER_PID   (the SERVER crashes: no cleanup code runs, the in-memory lock table is gone)"
    kill -9 "$SERVER_PID"
    wait "$SERVER_PID" 2>/dev/null
    SERVER_PID=""
    sleep 0.8
    forget_client B
    pause
    say "Restart on the SAME --state-dir: replay the journal, reserve the recovered locks for 6 s"
    start_server --state-dir "$state" --recovery-grace-ms 6000
    sleep 1.2
    say "A reconnected by itself and sent RESUME <session>: it owns X and Y again. C was told its queued request was lost"
    pause
    start_client D
    say "D tries B's lock Z: it is RESERVED for B during the grace period, so D has to queue"
    send D TRYLOCK Z
    send D LOCK Z
    send C LOCK X
    send D STATUS
    say "B never comes back. When the grace period ends, Z is released and handed to the waiter D"
    sleep 5
    pause
    send A UNLOCK X
    say "A releases X: the FIFO hand-off to C works exactly as before the crash"
    pause
    stop_client A
    stop_client C
    stop_client D
    stop_server
    say "After a CLEAN shutdown every lock is released (last journal records below), so a restart recovers nothing:"
    sed 's/^/        /' "$state/dlm.journal" | tail -3
}

# ---------------------------------------------------------------- DEMO 6
demo_predict() {
    title "DEMO 6: deadlock PREDICTION (lock-order learning) - the novelty"
    say "Part 1 (warn mode): A and B use OPPOSITE lock orders, but at DIFFERENT times, so no deadlock can happen"
    start_server
    start_client A
    start_client B
    say "A takes X then Y: the server learns the order X -> Y"
    send A LOCK X
    send A LOCK Y
    send A UNLOCKALL
    pause
    say "Later B takes Y then X. Nothing deadlocks - detection sees nothing - but the PREDICTION fires"
    send B LOCK Y
    send B LOCK X
    pause
    send B STATUS
    pause
    stop_client A
    stop_client B
    stop_server

    say "Part 2 (prevent mode): the classic deadlock is REFUSED before it can form"
    start_server --deadlock-prediction prevent
    start_client A
    start_client B
    send A LOCK X
    send B LOCK Y
    say "A waits for Y: the server learns X -> Y"
    send A LOCK Y
    say "B now asks for X while holding Y (order Y -> X). Detection would wait for the cycle; prediction refuses it now"
    send B LOCK X
    pause
    say "B follows the hint and releases Y: A gets Y. No deadlock, no victim, no wasted work"
    send B UNLOCK Y
    pause
    send A STATUS
    stop_client A
    stop_client B
    stop_server
}

case "$SCENARIO" in
    basic) demo_basic ;;
    deadlock) demo_deadlock ;;
    crash) demo_crash ;;
    status) demo_status ;;
    recovery) demo_recovery ;;
    predict) demo_predict ;;
    all) demo_basic; demo_deadlock; demo_crash; demo_status; demo_recovery; demo_predict ;;
esac
title "demo finished"
