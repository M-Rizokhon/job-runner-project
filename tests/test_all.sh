#!/bin/bash
# Runs the 13 official tests: Details 1 section 5.4 (rows 1-12), Details 2 section 4 (row 13).
#
#   bash tests/test_all.sh          all rows, about two minutes
#   bash tests/test_all.sh 5 7      only rows 5 and 7
#   PORT=6000 bash tests/test_all.sh
#
# Linux only. Every row starts its own server and worker in a temporary folder,
# so the real jobs.log and out/ in the project are never touched.

ROOT=$(cd "$(dirname "$0")/.." && pwd)
PORT=${PORT:-5000}
DIR=$(mktemp -d)
SERVER= WORKER= SILENT= FAILED=0 PROBLEMS=

client() { "$ROOT/client" 127.0.0.1 "$PORT" "$@"; }

# check <what> <got> <expected>: remember a problem if they differ.
check() { [ "$2" = "$3" ] || PROBLEMS="$PROBLEMS
       $1: got '$2', expected '$3'"; }

# wait_line <file> <text>: wait up to 3 s until a program has printed its start line.
wait_line() {
    for _ in $(seq 1 60); do grep -qF "$2" "$1" 2>/dev/null && return 0; sleep 0.05; done
    check "start line" "$(cat "$1" 2>/dev/null)" "$2"
    return 1
}

# exec keeps the same PID, so $! is the real server or worker, not a subshell.
start_server() {
    (cd "$DIR" && exec "$ROOT/server" "$PORT") >"$DIR/server.txt" 2>&1 &
    SERVER=$!
    wait_line "$DIR/server.txt" "server: listening on port $PORT"
}
start_worker() {
    (cd "$DIR" && exec "$ROOT/worker" 127.0.0.1 "$PORT" "$1") >"$DIR/worker.txt" 2>&1 &
    WORKER=$!
    wait_line "$DIR/worker.txt" "worker: connected to 127.0.0.1:$PORT, K=$1"
}
start() { rm -rf "$DIR/jobs.log" "$DIR/out"; start_server && start_worker "${1:-1}"; }

# stop_pid <signal> <pid>: send a signal and collect the process.
stop_pid() { [ -n "$2" ] && { kill "-$1" "$2"; wait "$2"; } 2>/dev/null; }
stop() {
    stop_pid TERM "$SILENT"; stop_pid TERM "$WORKER"; stop_pid TERM "$SERVER"
    SILENT= WORKER= SERVER=
}
trap 'stop; rm -rf "$DIR"' EXIT
trap 'exit 130' INT TERM

# Bash's epoch clock keeps subsecond precision; all deadlines are aggregate.
now_us() { printf '%s\n' "${EPOCHREALTIME/./}"; }

# wait_done_until <absolute microsecond deadline> <id>...
wait_done_until() {
    local end=$1 id left remaining duration; shift
    while :; do
        left=0
        for id in "$@"; do
            remaining=$((end - $(now_us)))
            [ "$remaining" -gt 0 ] || { check "completion deadline" expired "all DONE 0"; return 1; }
            printf -v duration '%d.%06d' $((remaining / 1000000)) $((remaining % 1000000))
            [ "$(timeout "$duration" "$ROOT/client" 127.0.0.1 "$PORT" status "$id")" = "$id DONE 0" ] || left=$((left + 1))
        done
        [ "$(now_us)" -le "$end" ] || { check "completion deadline" expired "all DONE 0"; return 1; }
        [ $left = 0 ] && return 0
        sleep 0.2
    done
}
wait_done() { local end=$(( $(now_us) + $1 * 1000000 )); shift; wait_done_until "$end" "$@"; }
running() { pgrep -xfc "$1"; }              # how many processes have exactly this command line
open_files() { ls "/proc/$1/fd" | wc -l; }

row_1() { # three programs are built and print their start lines
    local name
    (cd "$ROOT" && make) >"$DIR/make.txt" 2>&1; check "make exit code" $? 0
    for name in server worker client; do check "$name exists" "$([ -x "$ROOT/$name" ] && echo yes)" yes; done
    start
}
row_2() { # echo hello
    start; local id; id=$(client submit "echo hello" 10); sleep 2
    check status "$(client status "$id")" "$id DONE 0"
    client fetch "$id" >"$DIR/fetch"; check "fetch exit code" $? 0
    printf 'hello\n' >"$DIR/expected"
    check "exact fetch bytes" "$(cmp -s "$DIR/fetch" "$DIR/expected" && echo yes)" yes
}
row_3() { # exit codes and standard error
    start; local a b; a=$(client submit "exit 3" 10); b=$(client submit "ls /nonexistent" 10); sleep 2
    check "exit 3" "$(client status "$a")" "$a DONE 3"
    check "ls" "$(client status "$b")" "$b DONE 2"
    check "ls output" "$(client fetch "$b" | grep -c "No such file")" 1
}
row_4() { # timeout kills the job and everything it started
    start; local id; id=$(client submit "sleep 100" 2); sleep 4
    check status "$(client status "$id")" "$id KILLED TIMEOUT"
    check "sleep 100 still running" "$(running "sleep 100")" 0
}
row_5() { # cancel a running job; status directly after it must already be right
    start; local id; id=$(client submit "sleep 30" 60); sleep 1
    check "before cancel" "$(client status "$id")" "$id RUNNING"
    check cancel "$(client cancel "$id")" "$id CANCELLED"
    check "after cancel" "$(client status "$id")" "$id CANCELLED"
    check "sleep 30 still running" "$(running "sleep 30")" 0
}
row_6() { # K=1: never more than one job at once
    start 1; local ids="" i most=0 now end
    end=$(( $(now_us) + 12000000 ))
    for i in 1 2 3; do ids="$ids $(client submit "sleep 3" 10)"; done
    while [ "$(now_us)" -lt "$end" ]; do
        now=$(running "sleep 3"); [ "$now" -gt $most ] && most=$now
        [ "$(for i in $ids; do client status "$i"; done | grep -c "DONE 0")" = 3 ] && break
        sleep 0.5
    done
    check "most jobs at once" $most 1
    wait_done_until "$end" $ids
}
row_7() { # eight clients in the same second
    start; local i pid code finished started end pids=""
    rm -f "$DIR"/id.*
    started=$(now_us); end=$((started + 25000000))
    for i in 1 2 3 4 5 6 7 8; do
        (
            timeout 2 "$ROOT/client" 127.0.0.1 "$PORT" submit "sleep 2" 10 >"$DIR/id.$i" 2>"$DIR/id.$i.err"
            code=$?
            printf '%s %s\n' "$code" "$(now_us)" >"$DIR/id.$i.result"
        ) &
        pids="$pids $!"
    done
    for pid in $pids; do wait "$pid"; done
    for i in 1 2 3 4 5 6 7 8; do
        read -r code finished <"$DIR/id.$i.result"
        check "client $i submit exit code" "$code" 0
        [ "$finished" -le $((started + 2000000)) ] || check "client $i ID deadline" late "within 2 s"
        grep -qxE 'T[0-9]+-[1-9][0-9]*' "$DIR/id.$i" || check "client $i valid ID" no yes
    done
    check "different ids within 2 s" "$(cat "$DIR"/id.[1-8] | sort -u | wc -l)" 8
    wait_done_until "$end" $(cat "$DIR"/id.[1-8])
}
row_8() { # a silent client must not block the others
    start
    # Keep the coprocess stdin open without sending any bytes.
    coproc SILENT_PEER { exec nc 127.0.0.1 "$PORT"; }
    SILENT=$SILENT_PEER_PID
    sleep 0.1
    check "submit exit code" "$(timeout 2 "$ROOT/client" 127.0.0.1 "$PORT" submit "echo x" 10 >/dev/null; echo $?)" 0
    sleep 10
    check "silent connection stayed open for 10 s" "$(kill -0 "$SILENT" 2>/dev/null && echo yes)" yes
}
row_9() { # the professor's exact never-issued-ID example
    start; local code
    client status T12-99999 >"$DIR/unknown.out" 2>"$DIR/unknown.err"; code=$?
    check "unknown exit code" "$code" 2
    printf 'T12-99999 UNKNOWN\n' >"$DIR/expected"
    check "exact UNKNOWN stdout" "$(cmp -s "$DIR/unknown.out" "$DIR/expected" && echo yes)" yes
    check "empty UNKNOWN stderr" "$([ ! -s "$DIR/unknown.err" ] && echo yes)" yes
}
row_10() { # no zombies after a normal, a failed, a timed out and a cancelled job
    start 3; local id
    client submit "echo hi" 10 >/dev/null; client submit "exit 3" 10 >/dev/null
    client submit "sleep 100" 1 >/dev/null; id=$(client submit "sleep 30" 60)
    sleep 2; client cancel "$id" >/dev/null
    check zombies "$(ps -o stat= --ppid "$WORKER" | grep -c Z)" 0
}
row_11() { # no leaked file descriptors after 100 jobs
    start; local s w i ids=""
    s=$(open_files "$SERVER"); w=$(open_files "$WORKER")
    for i in $(seq 1 100); do ids="$ids $(client submit "echo hi" 10)"; done
    wait_done 30 $ids; sleep 0.5
    check "server open files" "$(open_files "$SERVER")" "$s"
    check "worker open files" "$(open_files "$WORKER")" "$w"
}
row_12() { # clean shutdown on SIGTERM, then the same port again at once
    start; local id; id=$(client submit "sleep 30" 60); sleep 1
    kill -TERM "$WORKER"; sleep 2
    check status "$(client status "$id")" "$id KILLED SIGNAL 9"
    check "sleep 30 still running" "$(running "sleep 30")" 0
    check "worker still running" "$(ps -o pid= -p "$WORKER" | wc -l)" 0
    kill -TERM "$SERVER"; timeout 2 tail --pid="$SERVER" -f /dev/null
    check "server exits within 2 s" $? 0
    wait "$SERVER"; start_server
}
row_13() { # kill -9 the server: no accepted job is lost (needs the journal)
    start; local a b c d
    a=$(client submit "echo a" 10); sleep 2
    b=$(client submit "sleep 4" 20); c=$(client submit "echo c" 10); sleep 1
    check "B is RUNNING at crash" "$(client status "$b")" "$b RUNNING"
    check "C is QUEUED at crash" "$(client status "$c")" "$c QUEUED"
    stop_pid KILL "$SERVER"; stop_pid TERM "$WORKER"
    start_server && start_worker 1; sleep 12
    check "status A" "$(client status "$a")" "$a DONE 0"
    check "status B" "$(client status "$b")" "$b DONE 0"
    check "status C" "$(client status "$c")" "$c DONE 0"
    client fetch "$a" >"$DIR/fetch-a"; check "fetch A exit code" $? 0
    client fetch "$c" >"$DIR/fetch-c"; check "fetch C exit code" $? 0
    printf 'a\n' >"$DIR/expected-a"; printf 'c\n' >"$DIR/expected-c"
    check "exact fetch A bytes" "$(cmp -s "$DIR/fetch-a" "$DIR/expected-a" && echo yes)" yes
    check "exact fetch C bytes" "$(cmp -s "$DIR/fetch-c" "$DIR/expected-c" && echo yes)" yes
    d=$(client submit "echo d" 10)
    check "D is a new id" "$(printf '%s\n' "$a" "$b" "$c" "$d" | sort -u | wc -l)" 4
}

[ "$(uname)" = Linux ] || { echo "These tests need Linux (pgrep -c, /proc)."; exit 2; }
for tool in make nc pgrep ps timeout cmp; do
    command -v $tool >/dev/null || { echo "Please install: $tool"; exit 2; }
done
if (exec 3<>"/dev/tcp/127.0.0.1/$PORT") 2>/dev/null; then
    echo "Port $PORT is already used. Stop the old server, or use PORT=6000."; exit 2
fi
(cd "$ROOT" && make) >"$DIR/make.txt" 2>&1 || { cat "$DIR/make.txt"; echo "FAIL  make"; exit 1; }

[ $# -gt 0 ] || set -- 1 2 3 4 5 6 7 8 9 10 11 12 13
for row in "$@"; do
    declare -F "row_$row" >/dev/null || { echo "There is no row $row."; exit 2; }
    PROBLEMS=
    "row_$row"
    stop
    if [ -z "$PROBLEMS" ]; then echo "PASS  row $row"
    else echo "FAIL  row $row$PROBLEMS"; FAILED=$((FAILED + 1)); fi
done
echo "$(($# - FAILED)) of $# rows passed"
[ $FAILED = 0 ]
