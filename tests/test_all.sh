#!/bin/bash
# Runs the 13 official tests: Details 1 section 5.4 (rows 1-12), Details 2 section 4 (row 13).
#
#   bash tests/test_all.sh          all rows, about two minutes
#   bash tests/test_all.sh 5 7      only rows 5 and 7
#   PORT=6000 bash tests/test_all.sh
#
# Linux only. Every row starts its own server and worker in a temporary folder,
# so the real jobs.log and out/ in the project are never touched.

# ROOT: the project folder (one level above tests/), where server, worker and client are built.
# PORT: the port the test server listens on (5000 unless PORT is set).
# DIR:  a new temporary folder; the test server and worker run inside it.
ROOT=$(cd "$(dirname "$0")/.." && pwd)
PORT=${PORT:-5000}
DIR=$(mktemp -d)
# Process IDs of the programs this script started, the number of failed rows,
# and the list of problems found in the current row.
SERVER= WORKER= SILENT= FAILED=0 PROBLEMS=

# client <arguments>: run the real client against the test server, for example "client status T5-1".
client() { "$ROOT/client" 127.0.0.1 "$PORT" "$@"; }

# check <what> <got> <expected>: remember a problem if they differ.
# A row passes only if none of its checks found a problem.
check() { [ "$2" = "$3" ] || PROBLEMS="$PROBLEMS
       $1: got '$2', expected '$3'"; }

# wait_line <file> <text>: wait up to 3 s until a program has printed its start line.
# This makes sure the program has really started before the test goes on.
wait_line() {
    for _ in $(seq 1 60); do grep -qF "$2" "$1" 2>/dev/null && return 0; sleep 0.05; done
    check "start line" "$(cat "$1" 2>/dev/null)" "$2"
    return 1
}

# start_server: start the server inside the temporary folder (its output goes to server.txt)
# and wait for its "listening" line.
# exec keeps the same PID, so $! is the real server or worker, not a subshell.
start_server() {
    (cd "$DIR" && exec "$ROOT/server" "$PORT") >"$DIR/server.txt" 2>&1 &
    SERVER=$!
    wait_line "$DIR/server.txt" "server: listening on port $PORT"
}
# start_worker <K>: start a worker that runs up to K jobs at a time (output in worker.txt)
# and wait until it says it is connected.
start_worker() {
    (cd "$DIR" && exec "$ROOT/worker" 127.0.0.1 "$PORT" "$1") >"$DIR/worker.txt" 2>&1 &
    WORKER=$!
    wait_line "$DIR/worker.txt" "worker: connected to 127.0.0.1:$PORT, K=$1"
}
# start [K]: begin a row from a clean state (no old jobs.log or out/ folder),
# then start the server and one worker (K = 1 if no number is given).
start() { rm -rf "$DIR/jobs.log" "$DIR/out"; start_server && start_worker "${1:-1}"; }

# stop_pid <signal> <pid>: send a signal and collect the process.
stop_pid() { [ -n "$2" ] && { kill "-$1" "$2"; wait "$2"; } 2>/dev/null; }
# stop: stop everything the current row started (silent client, worker, server).
stop() {
    stop_pid TERM "$SILENT"; stop_pid TERM "$WORKER"; stop_pid TERM "$SERVER"
    SILENT= WORKER= SERVER=
}
# When the script ends for any reason, stop all programs and delete the temporary folder.
# Ctrl+C (INT) or a TERM signal also ends the script, which runs the cleanup above.
trap 'stop; rm -rf "$DIR"' EXIT
trap 'exit 130' INT TERM

# Bash's epoch clock keeps subsecond precision; all deadlines are aggregate.
now_us() { printf '%s\n' "${EPOCHREALTIME/./}"; }

# wait_done_until <absolute microsecond deadline> <id>...
# Asks STATUS of every job again and again until all of them are "DONE 0".
# If the deadline passes first, the row fails.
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
# wait_done <seconds> <id>...: the same, with a time limit of <seconds> from now.
wait_done() { local end=$(( $(now_us) + $1 * 1000000 )); shift; wait_done_until "$end" "$@"; }
running() { pgrep -xfc "$1"; }              # how many processes have exactly this command line
# open_files <pid>: how many files a process has open right now (entries in /proc/<pid>/fd).
open_files() { ls "/proc/$1/fd" | wc -l; }

# ===== The 13 official tests =====
# Each row_N function below is one row of the official test table. It starts its own
# server and worker, runs its checks, and the main loop at the bottom stops everything after it.

# Row 1. Build and startup: "make" must succeed, the three programs must exist,
# and the server and worker must print their start lines.
row_1() { # three programs are built and print their start lines
    local name
    (cd "$ROOT" && make) >"$DIR/make.txt" 2>&1; check "make exit code" $? 0
    for name in server worker client; do check "$name exists" "$([ -x "$ROOT/$name" ] && echo yes)" yes; done
    start
}
# Row 2. Basic submit, status and fetch: "echo hello" must finish as DONE 0, and FETCH
# must return exactly the bytes "hello" and a newline, nothing more.
row_2() { # echo hello
    start; local id; id=$(client submit "echo hello" 10); sleep 2
    check status "$(client status "$id")" "$id DONE 0"
    client fetch "$id" >"$DIR/fetch"; check "fetch exit code" $? 0
    printf 'hello\n' >"$DIR/expected"
    check "exact fetch bytes" "$(cmp -s "$DIR/fetch" "$DIR/expected" && echo yes)" yes
}
# Row 3. Exit codes and stderr: "exit 3" must give DONE 3. "ls /nonexistent" must give
# DONE 2, and its error message (written to stderr) must be in the fetched output.
row_3() { # exit codes and standard error
    start; local a b; a=$(client submit "exit 3" 10); b=$(client submit "ls /nonexistent" 10); sleep 2
    check "exit 3" "$(client status "$a")" "$a DONE 3"
    check "ls" "$(client status "$b")" "$b DONE 2"
    check "ls output" "$(client fetch "$b" | grep -c "No such file")" 1
}
# Row 4. Timeout: a job that sleeps 100 s with a 2 s timeout must become KILLED TIMEOUT,
# and no "sleep 100" process may be left running.
row_4() { # timeout kills the job and everything it started
    start; local id; id=$(client submit "sleep 100" 2); sleep 4
    check status "$(client status "$id")" "$id KILLED TIMEOUT"
    check "sleep 100 still running" "$(running "sleep 100")" 0
}
# Row 5. Cancelling a running job: the reply must be CANCELLED, a STATUS sent right after
# it must already say CANCELLED, and the "sleep 30" process must be gone.
row_5() { # cancel a running job; status directly after it must already be right
    start; local id; id=$(client submit "sleep 30" 60); sleep 1
    check "before cancel" "$(client status "$id")" "$id RUNNING"
    check cancel "$(client cancel "$id")" "$id CANCELLED"
    check "after cancel" "$(client status "$id")" "$id CANCELLED"
    check "sleep 30 still running" "$(running "sleep 30")" 0
}
# Row 6. Worker capacity K=1: three 3-second jobs are submitted to a worker with K=1.
# While they run, the test counts the "sleep 3" processes: never more than one at a time.
# All three jobs must be DONE 0 within 12 s.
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
# Row 7. Eight clients at once: eight clients submit at the same moment. Each one must
# get a valid and different ID within 2 s, and all eight jobs must be DONE 0 within 25 s.
row_7() { # eight clients in the same second
    start; local i pid code finished started end pids=""
    rm -f "$DIR"/id.*
    started=$(now_us); end=$((started + 25000000))
    # Start the eight clients in the background; each saves its ID, exit code and finish time.
    for i in 1 2 3 4 5 6 7 8; do
        (
            timeout 2 "$ROOT/client" 127.0.0.1 "$PORT" submit "sleep 2" 10 >"$DIR/id.$i" 2>"$DIR/id.$i.err"
            code=$?
            printf '%s %s\n' "$code" "$(now_us)" >"$DIR/id.$i.result"
        ) &
        pids="$pids $!"
    done
    for pid in $pids; do wait "$pid"; done
    # Check every client: exit code 0, answer within 2 s, and an ID that looks like T5-12.
    for i in 1 2 3 4 5 6 7 8; do
        read -r code finished <"$DIR/id.$i.result"
        check "client $i submit exit code" "$code" 0
        [ "$finished" -le $((started + 2000000)) ] || check "client $i ID deadline" late "within 2 s"
        grep -qxE 'T[0-9]+-[1-9][0-9]*' "$DIR/id.$i" || check "client $i valid ID" no yes
    done
    check "different ids within 2 s" "$(cat "$DIR"/id.[1-8] | sort -u | wc -l)" 8
    wait_done_until "$end" $(cat "$DIR"/id.[1-8])
}
# Row 8. Silent client: a connection that sends nothing must not block anyone else.
# While it is open, a normal submit must still work within 2 s, and the silent
# connection must still be open after 10 s (the server did not close it).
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
# Row 9. Unknown job ID: STATUS of an ID that was never issued (T12-99999, the example
# from the handout) must print exactly "T12-99999 UNKNOWN", print nothing to stderr,
# and exit with code 2.
row_9() { # the professor's exact never-issued-ID example
    start; local code
    client status T12-99999 >"$DIR/unknown.out" 2>"$DIR/unknown.err"; code=$?
    check "unknown exit code" "$code" 2
    printf 'T12-99999 UNKNOWN\n' >"$DIR/expected"
    check "exact UNKNOWN stdout" "$(cmp -s "$DIR/unknown.out" "$DIR/expected" && echo yes)" yes
    check "empty UNKNOWN stderr" "$([ ! -s "$DIR/unknown.err" ] && echo yes)" yes
}
# Row 10. Zero zombies: after a normal job, a failed job, a timed-out job and a cancelled
# job (K=3, so they run together), the worker must have no zombie child (state Z).
row_10() { # no zombies after a normal, a failed, a timed out and a cancelled job
    start 3; local id
    client submit "echo hi" 10 >/dev/null; client submit "exit 3" 10 >/dev/null
    client submit "sleep 100" 1 >/dev/null; id=$(client submit "sleep 30" 60)
    sleep 2; client cancel "$id" >/dev/null
    check zombies "$(ps -o stat= --ppid "$WORKER" | grep -c Z)" 0
}
# Row 11. Zero descriptor leaks: the server and the worker must have the same number of
# open files after 100 jobs as they had before them.
row_11() { # no leaked file descriptors after 100 jobs
    start; local s w i ids=""
    s=$(open_files "$SERVER"); w=$(open_files "$WORKER")
    for i in $(seq 1 100); do ids="$ids $(client submit "echo hi" 10)"; done
    wait_done 30 $ids; sleep 0.5
    check "server open files" "$(open_files "$SERVER")" "$s"
    check "worker open files" "$(open_files "$WORKER")" "$w"
}
# Row 12. SIGTERM shutdown: SIGTERM to the worker must kill its running job (status
# KILLED SIGNAL 9), leave no "sleep 30" process, and end the worker. SIGTERM to the
# server must end it within 2 s, and a new server must start on the same port at once.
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
# Row 13. Crash recovery: kill the server with kill -9 while job A is done, B is running
# and C is still queued. After a restart of the server and the worker, all three jobs must
# end DONE 0, A's and C's output must be fetched exactly, and a new job D must get a new ID.
row_13() { # kill -9 the server: no accepted job is lost (needs the journal)
    start; local a b c d
    a=$(client submit "echo a" 10); sleep 2
    b=$(client submit "sleep 4" 20); c=$(client submit "echo c" 10); sleep 1
    check "B is RUNNING at crash" "$(client status "$b")" "$b RUNNING"
    check "C is QUEUED at crash" "$(client status "$c")" "$c QUEUED"
    # The crash: kill -9 gives the server no chance to save anything at the last moment.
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

# ===== Main part: check the computer, build the programs, then run the rows =====

# The tests read /proc and use the Linux versions of pgrep and ps.
[ "$(uname)" = Linux ] || { echo "These tests need Linux (pgrep -c, /proc)."; exit 2; }
# Every tool the tests use must be installed.
for tool in make nc pgrep ps timeout cmp; do
    command -v $tool >/dev/null || { echo "Please install: $tool"; exit 2; }
done
# Stop early if something already listens on the port, for example an old server.
if (exec 3<>"/dev/tcp/127.0.0.1/$PORT") 2>/dev/null; then
    echo "Port $PORT is already used. Stop the old server, or use PORT=6000."; exit 2
fi
# Build server, worker and client first; if the build fails, show the compiler output.
(cd "$ROOT" && make) >"$DIR/make.txt" 2>&1 || { cat "$DIR/make.txt"; echo "FAIL  make"; exit 1; }

# With no row numbers on the command line, run all 13 rows.
[ $# -gt 0 ] || set -- 1 2 3 4 5 6 7 8 9 10 11 12 13
# For each row: clear its problem list, run it, stop its programs, then print PASS or FAIL.
for row in "$@"; do
    declare -F "row_$row" >/dev/null || { echo "There is no row $row."; exit 2; }
    PROBLEMS=
    "row_$row"
    stop
    if [ -z "$PROBLEMS" ]; then echo "PASS  row $row"
    else echo "FAIL  row $row$PROBLEMS"; FAILED=$((FAILED + 1)); fi
done
# Summary line; the exit code is 0 only if no row failed.
echo "$(($# - FAILED)) of $# rows passed"
[ $FAILED = 0 ]
