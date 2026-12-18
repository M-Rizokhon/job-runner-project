# Job Runner

A C job runner for the Operating Systems course. The client submits commands,
the server tracks jobs and stores output, and the worker executes commands.

## Team 5 and component ownership

Team leader: **Raximjonov Muxammad -Rizoxon**, who also owns Worker and limits.
These are the team's current declarations, supplied by the team leader.

| Component | Owner |
| --- | --- |
| Protocol and client | Jonibek Sharipov |
| Scheduler and policy | Kamronbek Sheraliyev |
| Worker and limits | Raximjonov Muxammad -Rizoxon |
| Durability and recovery | Asliddin Tursunov |
| Operations and report | Orzubek Rustamov |
| Testing and load | Sardorbek Qamchibekov |

Build with `make`. Executables are created in the project root. The Makefile
links `jobs.c` into the server only; the worker uses `runner.c` for execution.
`test_job` is the standalone command-execution demo (`make test_job`).

Run in separate terminals, starting the server and worker first:

```sh
./server 5000
./worker 127.0.0.1 5000
./client 127.0.0.1 5000 submit "echo hello" 10
./client 127.0.0.1 5000 status T5-1
./client 127.0.0.1 5000 fetch T5-1
```

The existing team number is **5**, configured in `src/config.h`, so the first ID
is `T5-1`; 12 in the spec is an example, not a configuration change.
`TEAM_NUMBER` can also be overridden at compile time, for example with
`make -B CPPFLAGS='-DTEAM_NUMBER=12' all test_jobs`. This forces a rebuild so
an older binary cannot retain the previous team number. `connect_to` currently
accepts numeric IPv4 addresses.

The server creates `out/` in its working directory. Completed output lives in
`out/<id>`, including empty output files. It writes and syncs a temporary file,
renames it, and syncs the output directory before recording a terminal state.
FETCH streams the recorded byte count from the file. Missing, nonregular, or
wrong-sized files produce `4 ERR output unavailable` and a server error log.
A read error after the header closes the connection, so the client detects a
truncated body. FETCH treats CANCELLED as finished, with its captured output,
which may be empty.

The client writes ordinary reply text with codes 0, 1, and 2 to stdout; code 4
goes to stderr. UNKNOWN includes the requested ID (`T5-99 UNKNOWN`), as does
the code-1 cancel reply (`T5-1 ALREADY FINISHED`). Successful FETCH writes
only output bytes, with no extra newline. Its code-1 NOT FINISHED reply is the
exception: `<id> NOT FINISHED` goes to stderr and stdout stays empty. FETCH's
code-2 UNKNOWN still goes to stdout. Local errors, including cannot-connect,
go to stderr. Exit codes:

| Code | Meaning |
| --- | --- |
| 0 | Success (submission accepted, status obtained, or output fetched) |
| 1 | NOT FINISHED or ALREADY FINISHED |
| 2 | UNKNOWN job ID |
| 3 | Cannot connect |
| 4 | Usage, protocol, transport, or file error |

Submission success does not imply successful command execution; check STATUS.

## Job records and transitions

`src/jobs.h` / `src/jobs.c` contain the server table. Each job is allocated
separately, and a growable array stores pointers, so an existing `Job *` stays
valid until `jobs_destroy`. Records hold the command, timeout, priority,
assignment, submission/start/finish timestamps, result number, killed reason,
and output length. They do not hold output bytes or a stored status string.
`status_text` is the single formatter for server status replies and logs.

There are exactly five states: QUEUED, RUNNING, DONE, KILLED, CANCELLED. KILLED
has TIMEOUT or SIGNAL as its reason. All state and associated transition
metadata changes go through `set_state`, which returns 0 on success and -1
(with errno) without changing the job on failure. It accepts `JobStateData`
for assignment, result number/reason, and output length. Legal transitions:

- Initial allocation to QUEUED.
- QUEUED to RUNNING or CANCELLED.
- RUNNING to QUEUED, DONE, KILLED, or CANCELLED.
- Terminal states never change, including repeated terminal updates.

RUNNING to QUEUED clears the worker assignment, start time, and output length.
Worker ERROR results are logged and requeued rather than adding a sixth state.
Worker loss, invalid results, and output-save failures also leave jobs queued.

`create_job` validates the command, timeout, and priority and issues monotonically
increasing `T<TEAM_NUMBER>-<n>` IDs. `find_job` checks the exact team prefix,
canonical positive decimal sequence, and uint64 overflow before scanning the
table. Invalid or never-issued IDs return NULL. Leading-zero IDs are invalid.
STATUS/FETCH requests must supply exactly one ID, or receive `4 ERR bad request`.
Before lookup, the server rejects IDs over 63 bytes or outside ASCII letters,
digits, and hyphens with `4 ERR bad id`. Other unissued IDs receive an ID-bearing
UNKNOWN reply, so oversized or unsafe text is never echoed unchecked.

## Limits and journal format

`MAX_COMMAND` is **2048 bytes**, excluding its NUL terminator. Commands cannot
contain CR or LF. SUBMIT rejects larger commands with `4 ERR command too long`.
The 4096-byte protocol buffer allows 4095 wire bytes including newline. A full
command plus the largest ID and timeout fits both RUN and journal records.
Output is capped at 65536 bytes; excess execution output is drained and dropped.

Serialization produces these record strings without a trailing newline:

```text
SUBMIT <id> <timeout> <priority> <command...>
STATE <id> <state> <reason> <number> <worker> <output_len> <submitted> <started> <finished>
```

`serialize_job` produces the SUBMIT record: the command is last and its spaces
and quotes are preserved. `serialize_state` produces the STATE record. State is
one of the five uppercase names; reason is NONE, TIMEOUT, or SIGNAL; worker is
-1 when unassigned. Times are epoch seconds, with 0 for a time not yet set.
Both serializers reject insufficient buffers and records exceeding 4095 bytes.
The instructor's unchanged `src/journal.h` owns the newline delimiter; `journal_append` must not receive an
already newline-terminated record.

`persistence.c` uses the supplied journal API. It locks `jobs.log` before
`journal_open` repairs its incomplete tail, marks descriptors close-on-exec,
and reads complete records with `journal_read_open` / `journal_next` /
`journal_read_close`. Unrecognized records are logged and skipped without
mutating the table. Actual read or allocation failures abort startup. Valid
records restore their explicit IDs, including gaps, and the highest issued
counter. Replayed records are not appended again. Recovered RUNNING jobs are
journalled back to QUEUED before the server accepts requests.

`set_state` prepares a proposed job copy, then the persistence callback calls
`journal_append` before committing it. Initial creation writes SUBMIT before
exposing or acknowledging the job; completed output is saved and synced before
the terminal state is journalled. Failed changes are not published in memory.
The instructor header is kept unchanged: the adapter repairs and syncs a failed
append before retrying an interruption or one short write. If repair fails or
cannot be synced, further state changes are rejected until restart; STATUS and
FETCH can still read previously committed information. The server logs this
condition rather than acknowledging jobs into an uncertain journal.

A separate guard descriptor holds the exclusive journal lock for the server's
lifetime, including tail repair; it is a fixed descriptor, not a per-job leak.
Both descriptors are closed after all connection threads stop. Restart the
server in the same working directory to retain `jobs.log` and `out/`. Interrupted
jobs run again from the beginning, so commands with external side effects can
repeat them. Queued aging credit currently starts over after recovery.
`out/` and `jobs.log` are ignored by Git.

## Timeouts and cancellation

The worker puts every job in its own process group (`setpgid`) and kills the whole
group with `kill(-pid, SIGKILL)`, so `sh` and everything it started die together.
It stores the reason before killing, because `waitpid` only reports "signal 9":
a timeout becomes KILLED TIMEOUT, a cancel becomes CANCELLED, and worker shutdown
becomes KILLED SIGNAL 9. Deadlines use the monotonic clock, one per job.

Cancelling a QUEUED job only changes the table. For a RUNNING job the server sends
CANCEL to the job's worker and answers the client **after** the worker reports that
the job has stopped. The client's thread sleeps on the condition variable
`job_stopped` until then, so a STATUS right after the reply never says RUNNING.
If a job finishes while its cancel is on the way, the cancel wins. If the worker
disconnects, the job is CANCELLED. If it does not answer within 5 seconds, the
client gets `4 ERR cancel not confirmed` and the request stays remembered.

## Threads and locks

The server starts one thread per connection, so a silent client blocks nobody.
The worker starts one thread per running job, at most K, while its main thread
keeps reading RUN and CANCEL. The server's locks are always taken in this order:

1. `dispatch_lock`: one dispatch or cancel at a time, so RUN is sent before CANCEL.
2. a worker's `send_lock`: one whole message at a time on that worker's socket.
3. `table_lock`: the job table, worker table, and ID counter. It is never held
   while reading from or writing to a socket.

The server logs accepted connections, durable job acceptance, dispatch, and
completion. If captured output has no final newline, the human log gets a
separator before its next event; the saved file and FETCH response do not.

## Tests

```sh
make test
```

`tests/test_all.sh` runs the 13 official rows of the project handout on Linux, in
about two minutes. Give row numbers to run only some of them:

```sh
bash tests/test_all.sh
bash tests/test_all.sh 5 7
```

Row 13 checks journal-based crash recovery. The suite checks all eight clients
against one 25-second deadline and keeps the silent connection open for at least
ten seconds. It uses temporary journals and output directories.

`test_jobs` tests the table without networking: pointer stability through growth,
IDs/overflow, timestamps, state guards, status formatting, and serialization.
Python integration tests use temporary working directories and local sockets.
They cover raw protocol failures, file-backed output and write failures, client
exit codes and binary framing, and a real client/server/worker workflow.
`tests/test_persistence.py` additionally covers unknown and malformed journal
records, explicit recovered IDs, torn tails, replay interruptions/read errors,
and failed append/repair handling. Its I/O fault wrappers are linked only into
the test server; production binaries contain no fault-injection hooks. A
checksum test protects the instructor header supplied for this version.
