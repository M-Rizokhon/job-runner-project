# Job Runner

A C job runner for the Operating Systems course. The client submits commands,
the server tracks jobs and stores output, and the worker executes commands.

## Team 5 and component ownership

**Team leader:** Raximjonov Muxammad -Rizoxon, who also owns Worker and limits.

These are the team's current declarations, supplied by the team leader.

| Component | Owner |
| --- | --- |
| Protocol and client | Jonibek Sharipov |
| Scheduler and policy | Kamronbek Sheraliyev |
| Worker and limits | Raximjonov Muxammad -Rizoxon |
| Durability and recovery | Asliddin Tursunov |
| Operations and report | Orzubek Rustamov |
| Testing and load | Sardorbek Qamchibekov |

## Contents

- [Build](#build)
- [Quick start](#quick-start)
- [Output storage](#output-storage)
- [Client replies and exit codes](#client-replies-and-exit-codes)
- [Job records and transitions](#job-records-and-transitions)
- [Limits and journal format](#limits-and-journal-format)
- [Timeouts and cancellation](#timeouts-and-cancellation)
- [Threads and locks](#threads-and-locks)
- [Tests](#tests)

## Build

From the repository root:

```sh
make
```

The executables are created in the project root:

- `server`
- `worker`
- `client`

The Makefile links `jobs.c` into the server only. The worker uses `runner.c`
for execution.

The standalone command-execution demo can be built separately:

```sh
make test_job
```

## Quick start

Use separate terminals, starting the server and worker first.

**Terminal 1 — server**

```sh
./server 5000
```

**Terminal 2 — worker**

```sh
./worker 127.0.0.1 5000
```

**Terminal 3 — client**

```sh
./client 127.0.0.1 5000 submit "echo hello" 10
./client 127.0.0.1 5000 status T5-1
./client 127.0.0.1 5000 fetch T5-1
```

Use the ID returned by `submit` in the `status` and `fetch` commands.

The team number is **5**, configured in `src/config.h`, so the first ID is
`T5-1`. The number 12 in the specification is an example.

`TEAM_NUMBER` can also be overridden at compile time:

```sh
make -B CPPFLAGS='-DTEAM_NUMBER=12' all test_jobs
```

This forces a rebuild so an older binary cannot retain the previous team
number. `connect_to` currently accepts numeric IPv4 addresses.

## Output storage

The server creates `out/` in its working directory. Completed output lives in
`out/<id>`, including empty output files.

Before recording a terminal state, the server:

1. Writes and syncs a temporary output file.
2. Renames it to the final output path.
3. Syncs the output directory.

FETCH streams the recorded byte count from the file. Missing, nonregular, or
wrong-sized files produce `4 ERR output unavailable` and a server error log.

A read error after the header closes the connection, allowing the client to
detect a truncated body.

FETCH treats `CANCELLED` as finished. Its captured output may be empty.

## Client replies and exit codes

Ordinary replies with codes `0`, `1`, and `2` go to stdout. Replies with code
`4` go to stderr.

UNKNOWN includes the requested ID:

```text
T5-99 UNKNOWN
```

The code-1 cancellation reply also includes the ID:

```text
T5-1 ALREADY FINISHED
```

Successful FETCH writes only the output bytes, with no extra newline.

FETCH's code-1 reply is the exception to ordinary reply routing:
`<id> NOT FINISHED` goes to stderr, and stdout stays empty. FETCH's code-2
UNKNOWN reply still goes to stdout.

Local errors, including connection failure, go to stderr.

| Code | Meaning |
| --- | --- |
| `0` | Success: submission accepted, status obtained, or output fetched |
| `1` | NOT FINISHED or ALREADY FINISHED |
| `2` | UNKNOWN job ID |
| `3` | Cannot connect |
| `4` | Usage, protocol, transport, or file error |

Submission success does not imply successful command execution. Check STATUS
for the job's result.

## Job records and transitions

`src/jobs.h` and `src/jobs.c` contain the server's job table.

Each job is allocated separately, and a growable array stores pointers.
An existing `Job *` therefore stays valid until `jobs_destroy`.

Records contain:

- Command, timeout, and priority.
- Worker assignment.
- Submission, start, and finish timestamps.
- Result number and killed reason.
- Output length.

Records do not contain output bytes or a stored status string. `status_text`
is the single formatter for server status replies and logs.

There are exactly five states:

```text
QUEUED   RUNNING   DONE   KILLED   CANCELLED
```

`KILLED` has `TIMEOUT` or `SIGNAL` as its reason.

All state and associated transition metadata changes go through `set_state`.
It accepts `JobStateData` for assignment, result number/reason, and output
length. It returns `0` on success or `-1` with `errno` on failure, leaving the
job unchanged.

| Current state | Allowed next states |
| --- | --- |
| Initial allocation | `QUEUED` |
| `QUEUED` | `RUNNING`, `CANCELLED` |
| `RUNNING` | `QUEUED`, `DONE`, `KILLED`, `CANCELLED` |
| `DONE`, `KILLED`, `CANCELLED` | No further transitions |

Terminal states never change, including repeated terminal updates.

`RUNNING` to `QUEUED` clears the worker assignment, start time, and output
length. Worker ERROR results are logged and requeued rather than adding a
sixth state. Worker loss, invalid results, and output-save failures also leave
jobs queued.

`create_job` validates the command, timeout, and priority, then issues
monotonically increasing `T<TEAM_NUMBER>-<n>` IDs.

`find_job` checks the exact team prefix, canonical positive decimal sequence,
and uint64 overflow before scanning the table. Invalid or never-issued IDs
return `NULL`. Leading-zero IDs are invalid.

STATUS and FETCH requests must supply exactly one ID; otherwise, they receive
`4 ERR bad request`.

Before lookup, the server rejects IDs over 63 bytes or outside ASCII letters,
digits, and hyphens with `4 ERR bad id`. Other unissued IDs receive an
ID-bearing UNKNOWN reply, so oversized or unsafe text is never echoed
unchecked.

## Limits and journal format

### Limits

| Item | Limit |
| --- | --- |
| Command | 2048 bytes, excluding its NUL terminator |
| Protocol buffer | 4096 bytes |
| Protocol line | 4095 wire bytes, including newline |
| Captured output | 65536 bytes: 64 KiB |

Commands cannot contain CR or LF. SUBMIT rejects commands exceeding
`MAX_COMMAND` with `4 ERR command too long`.

A full command plus the largest ID and timeout fits both RUN and journal
records.

Excess execution output is drained and dropped after the output cap is
reached.

### Journal records

Serialization produces these strings without a trailing newline:

```text
SUBMIT <id> <timeout> <priority> <command...>
STATE <id> <state> <reason> <number> <worker> <output_len> <submitted> <started> <finished>
```

`serialize_job` produces the SUBMIT record. The command is last, preserving
its spaces and quotes.

`serialize_state` produces the STATE record:

- State is one of the five uppercase names.
- Reason is `NONE`, `TIMEOUT`, or `SIGNAL`.
- Worker is `-1` when unassigned.
- Times are epoch seconds, with `0` for a time not yet set.

Both serializers reject insufficient buffers and records exceeding
4095 bytes.

The instructor's unchanged `src/journal.h` owns the newline delimiter.
`journal_append` must not receive an already newline-terminated record.

### Recovery and write ordering

`persistence.c` uses the supplied journal API. It locks `jobs.log` before
`journal_open` repairs its incomplete tail, marks descriptors close-on-exec,
and reads complete records with `journal_read_open`, `journal_next`, and
`journal_read_close`.

Unrecognized records are logged and skipped without mutating the table.
Actual read or allocation failures abort startup.

Valid records restore their explicit IDs, including gaps, and the highest
issued counter. Replayed records are not appended again. Recovered RUNNING
jobs are journalled back to QUEUED before the server accepts requests.

`set_state` prepares a proposed job copy. The persistence callback then calls
`journal_append` before committing it.

Initial creation writes SUBMIT before exposing or acknowledging the job.
Completed output is saved and synced before the terminal state is journalled.
Failed changes are not published in memory.

The instructor header is kept unchanged. The adapter repairs and syncs a
failed append before retrying an interruption or one short write. If repair
fails or cannot be synced, further state changes are rejected until restart.
STATUS and FETCH can still read previously committed information.

The server logs this condition rather than acknowledging jobs into an
uncertain journal.

A separate guard descriptor holds the exclusive journal lock for the server's
lifetime, including tail repair. It is a fixed descriptor, not a per-job leak.
Both descriptors are closed after all connection threads stop.

Restart the server in the same working directory to retain `jobs.log` and
`out/`. Interrupted jobs run again from the beginning, so commands with
external side effects can repeat them.

Queued aging credit currently starts over after recovery.

`out/` and `jobs.log` are ignored by Git.

## Timeouts and cancellation

The worker puts every job in its own process group using `setpgid` and kills
the whole group with `kill(-pid, SIGKILL)`, so the shell and everything it
started die together.

It stores the reason before killing, because `waitpid` only reports the
signal number:

| Cause | Reported result |
| --- | --- |
| Timeout | `KILLED TIMEOUT` |
| Cancellation | `CANCELLED` |
| Worker shutdown | `KILLED SIGNAL 9` |

Deadlines use the monotonic clock, one per job.

The server handles QUEUED cancellations locally. For a RUNNING job, it sends
CANCEL to the job's worker and answers the client **after** the worker reports
that the job has stopped.

The client's thread waits on the `job_stopped` condition variable until then,
so a STATUS immediately after the reply never says RUNNING.

If a job finishes while its cancel is on the way, the cancel wins. If the
worker disconnects, the job is CANCELLED.

If the worker does not answer within five seconds, the client receives
`4 ERR cancel not confirmed`, and the request stays remembered.

## Threads and locks

The server starts one thread per connection, so a silent client blocks nobody.

The worker starts one thread per running job, at most K, while its main thread
keeps reading RUN and CANCEL.

The server's locks are always taken in this order:

1. `dispatch_lock`: one dispatch or cancel at a time, so RUN is sent before
   CANCEL.
2. A worker's `send_lock`: one whole message at a time on that worker's socket.
3. `table_lock`: the job table, worker table, and ID counter. It is never held
   while reading from or writing to a socket.

The server logs accepted connections, durable job acceptance, dispatch, and
completion.

If captured output has no final newline, the human log gets a separator before
its next event. The saved file and FETCH response do not.

## Tests

Run the job-table unit tests and Python integration tests:

```sh
make test
```

Run the 13 official rows from the project handout:

```sh
bash tests/test_all.sh
```

The official suite runs on Linux and takes about two minutes. Supply row
numbers to run only selected checks:

```sh
bash tests/test_all.sh 5 7
```

Row 13 checks journal-based crash recovery. The suite checks all eight clients
against one 25-second deadline and keeps the silent connection open for at
least ten seconds. It uses temporary journals and output directories.

`test_jobs` tests the table without networking:

- Pointer stability through growth.
- IDs and overflow.
- Timestamps and state guards.
- Status formatting and serialization.

The Python integration tests use temporary working directories and local
sockets. They cover raw protocol failures, file-backed output and write
failures, client exit codes, binary framing, and a real client/server/worker
workflow.

`tests/test_persistence.py` additionally covers unknown and malformed journal
records, explicit recovered IDs, torn tails, replay interruptions/read errors,
and failed append/repair handling.

Its I/O fault wrappers are linked only into the test server. Production
binaries contain no fault-injection hooks.

A checksum test protects the instructor header supplied for this version.
