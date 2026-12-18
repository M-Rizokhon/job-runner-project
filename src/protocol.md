# Protocol

Each connection carries newline-terminated text headers. A 4096-byte buffer
allows at most 4095 wire bytes including newline. CRLF headers are accepted.
Commands are at most MAX_COMMAND (2048) bytes and contain no CR or LF.
Output bodies are raw bytes, limited to JOB_OUTPUT_MAX (65536).

## Client to server

```text
SUBMIT <timeout> <priority> <command...>\n
STATUS <id>\n
FETCH <id>\n
CANCEL <id>\n
```

Timeout is a positive integer; priority is 0 through 9. Commands are the final
field, preserving spaces and quotes. IDs are `T<TEAM_NUMBER>-<n>` with canonical
positive uint64 decimal n; the configured team is currently 5.

## Server to client

```text
0 <id>\n                         # successful SUBMIT
0 <id> QUEUED\n                  # example STATUS
0 <id> RUNNING\n
0 <id> DONE <exit_code>\n
0 <id> KILLED TIMEOUT\n
0 <id> KILLED SIGNAL <signal>\n
0 <id> CANCELLED\n               # also the successful CANCEL reply
0 OUTPUT <len>\n                 # FETCH: followed by exactly len bytes
1 <id> NOT FINISHED\n
1 <id> ALREADY FINISHED\n        # CANCEL of a finished job
2 <id> UNKNOWN\n
4 ERR bad request\n
4 ERR bad id\n
4 ERR <message>\n
```

No newline is added after a FETCH body. Length zero sends only the header.
DONE, KILLED, and CANCELLED count as finished. Missing/unreadable or corrupted
output files return `4 ERR output unavailable` before sending a success header.
CANCEL of a RUNNING job is answered only after its worker reports that the job
stopped, or disconnects. After 5 seconds without that, the reply is
`4 ERR cancel not confirmed`.

The client exits with the reply code; cannot-connect is local code 3 and
usage/protocol/transport errors use 4. Successful line replies go to stdout;
ordinary line replies with codes 1 and 2 also print their text to stdout.
Code 4 prints to stderr. FETCH's code-1 NOT FINISHED reply is the exception:
it prints `<id> NOT FINISHED` to stderr and leaves stdout empty. FETCH UNKNOWN
(code 2) prints `<id> UNKNOWN` to stdout. Successful FETCH prints only raw
output bytes. Code 3 is local-only and is not a valid server reply.

STATUS, FETCH, and CANCEL require exactly one nonempty ID argument. Missing or extra
arguments return `4 ERR bad request`. IDs longer than 63 bytes or containing
characters other than ASCII letters, digits, and hyphens return `4 ERR bad id`.
Safe, bounded IDs that were never issued (including wrong-team or overflowing
sequences) return `2 <id> UNKNOWN`. These restrictions bound echoed text.

## Worker to server

```text
WORKER <K>\n
RESULT <id> <kind> <num> <len>\n
```

RESULT is followed by exactly len bytes, with no added delimiter. K is 1 through
MAX_WORKER_K (1024). Known result kinds:

- DONE: num is the exit status, 0 through 255.
- TIMEOUT: num is 0.
- SIGNAL: num is a positive signal number.
- CANCELLED: num is 0.
- ERROR: num is 0; internal worker execution failure, logged and requeued.

ERROR is a worker result, not an additional server job state. Invalid results or
worker disconnects close the worker connection and return the job to QUEUED.
The server saves output completely before recording DONE, KILLED, or CANCELLED.

## Server to worker

```text
RUN <id> <timeout> <command...>\n
CANCEL <id>\n                    # kill the job and send its RESULT
```

The worker runs up to K jobs at once and enforces each timeout. Up to 32 workers
may be connected. A CANCEL for a job that already ended is ignored, because its
RESULT is already on the way.
