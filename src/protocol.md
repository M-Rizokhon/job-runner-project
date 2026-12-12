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
0 <id> CANCELLED\n
0 OUTPUT <len>\n                 # FETCH: followed by exactly len bytes
1 NOT FINISHED\n
1 ALREADY FINISHED\n             # reserved for future cancellation
2 UNKNOWN\n
4 ERR <message>\n
```

No newline is added after a FETCH body. Length zero sends only the header.
DONE, KILLED, and CANCELLED count as finished. Missing/unreadable or corrupted
output files return `4 ERR output unavailable` before sending a success header.
CANCEL currently returns `4 ERR not implemented`.

The client exits with the reply code; cannot-connect is local code 3 and
usage/protocol/transport errors use 4. Successful line replies go to stdout;
error text goes to stderr. Successful FETCH prints only raw output bytes.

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
CANCEL <id>\n                    # reserved for the cancellation phase
```

The worker currently executes jobs sequentially; timeout is parsed but not yet
enforced. One server worker connection is retained, with newcomers replacing it.
