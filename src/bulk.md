client.c:
```
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include "net_utils.h"

/* Keep local usage/transport/protocol errors distinct from spec codes 1 and 2. */
#define CLIENT_ERROR 4

static int usage(const char *program)
{
    fprintf(stderr,
        "Usage: %s <host> <port> submit \"<command>\" <timeout> [priority]\n"
        "       %s <host> <port> status|fetch|cancel <id>\n", program, program);
    return CLIENT_ERROR;
}

static int receive_header(int fd, char *line, size_t size, int *code, char **text)
{
    ssize_t n = read_line(fd, line, size);
    if (n <= 0) {
        if (n == -1) perror("client: read_line");
        else fprintf(stderr, "client: server closed before replying\n");
        return -1;
    }
    if (memchr(line, '\0', (size_t)n) != NULL) goto malformed;
    line[--n] = '\0';
    if (n > 0 && line[n - 1] == '\r') line[--n] = '\0';
    *text = strchr(line, ' ');
    if (*text == NULL) goto malformed;
    *(*text)++ = '\0';
    long value;
    if (line[0] == '\0' || **text == '\0' ||
        strspn(line, "0123456789") != strlen(line) ||
        parse_long(line, &value) == -1 || value < 0 || value > 4 || value == 3)
        goto malformed; /* Code 3 is local-only: cannot connect. */
    *code = (int)value;
    return 0;

malformed:
    fprintf(stderr, "client: malformed reply\n");
    return -1;
}

static int read_reply(int fd)
{
    char line[PROTOCOL_LINE_SIZE], *text;
    int code;
    if (receive_header(fd, line, sizeof line, &code, &text) == -1) return CLIENT_ERROR;
    FILE *destination = code == 4 ? stderr : stdout;
    if (fprintf(destination, "%s\n", text) < 0 || fflush(destination) == EOF) {
        perror("client: writing reply");
        return CLIENT_ERROR;
    }
    return code;
}

static int read_fetch(int fd)
{
    char line[PROTOCOL_LINE_SIZE], *text;
    int code;
    if (receive_header(fd, line, sizeof line, &code, &text) == -1) return CLIENT_ERROR;
    if (code != 0) {
        /* Only FETCH's NOT FINISHED reply overrides ordinary code-1 routing. */
        FILE *destination = (code == 1 || code == 4) ? stderr : stdout;
        if (fprintf(destination, "%s\n", text) < 0 || fflush(destination) == EOF) {
            perror("client: writing reply");
            return CLIENT_ERROR;
        }
        return code;
    }
    long length;
    if (strncmp(text, "OUTPUT ", 7) != 0 || text[7] == '\0' ||
        strspn(text + 7, "0123456789") != strlen(text + 7) ||
        parse_long(text + 7, &length) == -1 || length < 0 || length > JOB_OUTPUT_MAX) {
        fprintf(stderr, "client: malformed OUTPUT header\n");
        return CLIENT_ERROR;
    }
    unsigned char output[JOB_OUTPUT_MAX];
    if (length > 0) {
        ssize_t n = read_exact(fd, output, (size_t)length);
        if (n != length) {
            if (n == -1) perror("client: reading output");
            else fprintf(stderr, "client: server closed before output\n");
            return CLIENT_ERROR;
        }
        if (fwrite(output, 1, (size_t)length, stdout) != (size_t)length) {
            perror("client: writing output");
            return CLIENT_ERROR;
        }
    }
    if (fflush(stdout) == EOF) {
        perror("client: flushing output");
        return CLIENT_ERROR;
    }
    return 0;
}

int main(int argc, char *argv[])
{
    if (argc < 4) return usage(argv[0]);
    const char *host = argv[1], *action = argv[3];
    long port;
    if (parse_long(argv[2], &port) == -1 || port < 1 || port > 65535)
        return usage(argv[0]);

    char request[PROTOCOL_LINE_SIZE];
    int length;
    if (strcmp(action, "submit") == 0) {
        if (argc != 6 && argc != 7) return usage(argv[0]);
        const char *command = argv[4];
        long timeout, priority = 0;
        if (command[0] == '\0' || parse_long(argv[5], &timeout) == -1 || timeout < 1 ||
            (argc == 7 && (parse_long(argv[6], &priority) == -1 || priority < 0 || priority > 9)))
            return usage(argv[0]);
        if (strpbrk(command, "\r\n") != NULL) {
            fprintf(stderr, "client: command must not contain a newline\n");
            return CLIENT_ERROR;
        }
        if (strlen(command) > MAX_COMMAND) {
            fprintf(stderr, "client: command too long\n");
            return CLIENT_ERROR;
        }
        length = snprintf(request, sizeof request, "SUBMIT %ld %ld %s\n",
                          timeout, priority, command);
    } else if (strcmp(action, "status") == 0 || strcmp(action, "fetch") == 0 ||
               strcmp(action, "cancel") == 0) {
        if (argc != 5 || argv[4][0] == '\0' || strpbrk(argv[4], " \t\r\n\v\f"))
            return usage(argv[0]);
        const char *word = strcmp(action, "status") == 0 ? "STATUS" :
                           strcmp(action, "fetch") == 0 ? "FETCH" : "CANCEL";
        length = snprintf(request, sizeof request, "%s %s\n", word, argv[4]);
    } else {
        return usage(argv[0]);
    }
    if (length < 0 || (size_t)length >= sizeof request) {
        fprintf(stderr, "client: request line too long\n");
        return CLIENT_ERROR;
    }
    int fd = connect_to(host, (int)port);
    if (fd == -1) {
        fprintf(stderr, "client: cannot connect to %s:%ld\n", host, port);
        return 3;
    }
    if (send_all(fd, request, (size_t)length) == -1) {
        perror("client: send_all");
        close(fd);
        return CLIENT_ERROR;
    }
    int result = strcmp(action, "fetch") == 0 ? read_fetch(fd) : read_reply(fd);
    close(fd);
    return result;
}
```



config.h:
```
#ifndef CONFIG_H
#define CONFIG_H

#ifndef TEAM_NUMBER
#define TEAM_NUMBER 5
#endif

#define PROTOCOL_LINE_SIZE 4096
/* Maximum command bytes, excluding the terminating NUL. */
#define MAX_COMMAND 2048
#define JOB_OUTPUT_MAX 65536
#define MAX_WORKER_K 1024

#endif
```



jobs.c:
```
#include "jobs.h"
#include <errno.h>
#include <inttypes.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>



/* Reserve ample prefix space for IDs, numeric fields, and journal metadata. */
_Static_assert(MAX_COMMAND + 256 < PROTOCOL_LINE_SIZE,
               "commands must fit RUN and submission journal lines");

void jobs_init(Jobs *jobs)
{
    *jobs = (Jobs){0};
}

void jobs_destroy(Jobs *jobs)
{
    for (size_t i = 0; i < jobs->count; i++) free(jobs->items[i]);
    free(jobs->items);
    jobs_init(jobs);
}

int jobs_restore_counter(Jobs *jobs, uint64_t last_issued)
{
    if (jobs == NULL || last_issued < jobs->last_id) {
        errno = EINVAL;
        return -1;
    }
    jobs->last_id = last_issued;
    return 0;
}

int job_finished(const Job *job)
{
    return job != NULL && (job->state == JOB_STATE_DONE ||
           job->state == JOB_STATE_KILLED || job->state == JOB_STATE_CANCELLED);
}

int set_state(Job *job, JobState state, const JobStateData *data)
{
    JobStateData value = { .worker_id = -1 };
    if (data != NULL) value = *data;

    if (job == NULL) {
        errno = EINVAL;
        return -1;
    }
    if (job_finished(job)) {
        errno = EALREADY;
        return -1;
    }

    int initial = job->state == 0;
    int legal = (initial && state == JOB_STATE_QUEUED) ||
        (job->state == JOB_STATE_QUEUED &&
         (state == JOB_STATE_RUNNING || state == JOB_STATE_CANCELLED)) ||
        (job->state == JOB_STATE_RUNNING &&
         (state == JOB_STATE_QUEUED || state == JOB_STATE_DONE ||
          state == JOB_STATE_KILLED || state == JOB_STATE_CANCELLED));

    if (!legal || value.output_len > JOB_OUTPUT_MAX ||
        (state != JOB_STATE_RUNNING && value.worker_id != -1) ||
        (state == JOB_STATE_RUNNING && value.worker_id < 0) ||
        ((state == JOB_STATE_QUEUED || state == JOB_STATE_RUNNING) && value.output_len != 0)) {
        errno = EINVAL;
        return -1;
    }

    int valid_result;
    if (state == JOB_STATE_KILLED) {
        valid_result = (value.reason == KILL_TIMEOUT && value.number == 0) ||
                       (value.reason == KILL_SIGNAL && value.number > 0);
    } else {
        valid_result = value.reason == KILL_NONE &&
            (state == JOB_STATE_DONE ? value.number >= 0 && value.number <= 255
                                     : value.number == 0);
    }
    if (!valid_result) {
        errno = EINVAL;
        return -1;
    }

    time_t now = time(NULL);
    if (now == (time_t)-1) {
        errno = EIO;
        return -1;
    }

    Job next = *job;
    next.state = state;
    next.reason = value.reason;
    next.number = value.number;
    next.worker_id = value.worker_id;
    next.output_len = value.output_len;
    if (initial) next.submitted = now;
    if (state == JOB_STATE_RUNNING) next.started = now;
    if (state == JOB_STATE_QUEUED) next.started = 0;
    next.finished = (state == JOB_STATE_DONE || state == JOB_STATE_KILLED ||
                    state == JOB_STATE_CANCELLED) ? now : 0;

    /* Part 2: serialize next and append successfully before committing it.
     * Initial creation needs its SUBMIT record first; replay must not append.
     */
    *job = next;
    return 0;
}

Job *create_job(Jobs *jobs, const char *command, long timeout, int priority)
{
    if (jobs == NULL || command == NULL || command[0] == '\0' ||
        timeout < 1 || priority < 0 || priority > 9 ||
        strchr(command, '\n') != NULL || strchr(command, '\r') != NULL) {
        errno = EINVAL;
        return NULL;
    }
    size_t length = strlen(command);
    if (length > MAX_COMMAND) {
        errno = EMSGSIZE;
        return NULL;
    }
    if (jobs->last_id == UINT64_MAX) {
        errno = EOVERFLOW;
        return NULL;
    }

    if (jobs->count == jobs->capacity) {
        if (jobs->capacity > SIZE_MAX / 2) {
            errno = EOVERFLOW;
            return NULL;
        }
        size_t capacity = jobs->capacity ? jobs->capacity * 2 : 16;
        if (capacity > SIZE_MAX / sizeof *jobs->items) {
            errno = EOVERFLOW;
            return NULL;
        }
        Job **items = realloc(jobs->items, capacity * sizeof *items);
        if (items == NULL) return NULL;
        jobs->items = items;
        jobs->capacity = capacity;
    }

    Job *job = calloc(1, sizeof *job);
    if (job == NULL) return NULL;
    job->sequence = jobs->last_id + 1;
    int n = snprintf(job->id, sizeof job->id, "T%d-%" PRIu64,
                     TEAM_NUMBER, job->sequence);
    if (n < 0 || (size_t)n >= sizeof job->id) {
        free(job);
        errno = EOVERFLOW;
        return NULL;
    }
    memcpy(job->command, command, length + 1);
    job->timeout = timeout;
    job->priority = priority;
    if (set_state(job, JOB_STATE_QUEUED, NULL) == -1) {
        free(job);
        return NULL;
    }
    jobs->items[jobs->count++] = job;
    jobs->last_id = job->sequence;
    return job;
}

Job *find_job(const Jobs *jobs, const char *id)
{
    if (jobs == NULL || id == NULL) return NULL;
    char prefix[32];
    int n = snprintf(prefix, sizeof prefix, "T%d-", TEAM_NUMBER);
    if (n < 0 || (size_t)n >= sizeof prefix ||
        strncmp(id, prefix, (size_t)n) != 0) return NULL;

    const unsigned char *p = (const unsigned char *)id + n;
    if (*p < '1' || *p > '9') return NULL;
    uint64_t sequence = 0;
    for (; *p != '\0'; p++) {
        if (*p < '0' || *p > '9') return NULL;
        unsigned digit = *p - '0';
        if (sequence > (UINT64_MAX - digit) / 10) return NULL;
        sequence = sequence * 10 + digit;
    }
    if (sequence > jobs->last_id) return NULL;
    for (size_t i = 0; i < jobs->count; i++) {
        if (jobs->items[i]->sequence == sequence) return jobs->items[i];
    }
    return NULL;
}

static int checked_length(int n, size_t size)
{
    if (n < 0 || (size_t)n >= size || n >= PROTOCOL_LINE_SIZE) {
        errno = EMSGSIZE;
        return -1;
    }
    return n;
}

static const char *state_name(JobState state)
{
    switch (state) {
    case JOB_STATE_QUEUED: return "QUEUED";
    case JOB_STATE_RUNNING: return "RUNNING";
    case JOB_STATE_DONE: return "DONE";
    case JOB_STATE_KILLED: return "KILLED";
    case JOB_STATE_CANCELLED: return "CANCELLED";
    }
    return NULL;
}

int status_text(const Job *job, char *buf, size_t size)
{
    if (job == NULL || buf == NULL || size == 0 || state_name(job->state) == NULL) {
        errno = EINVAL;
        return -1;
    }
    int n;
    if (job->state == JOB_STATE_DONE) {
        n = snprintf(buf, size, "%s DONE %d", job->id, job->number);
    } else if (job->state == JOB_STATE_KILLED && job->reason == KILL_SIGNAL) {
        n = snprintf(buf, size, "%s KILLED SIGNAL %d", job->id, job->number);
    } else if (job->state == JOB_STATE_KILLED && job->reason == KILL_TIMEOUT) {
        n = snprintf(buf, size, "%s KILLED TIMEOUT", job->id);
    } else if (job->state == JOB_STATE_KILLED) {
        errno = EINVAL;
        return -1;
    } else {
        n = snprintf(buf, size, "%s %s", job->id, state_name(job->state));
    }
    return checked_length(n, size);
}

/* Submission record without newline: command is the last, unsplit field. */
int serialize_job(const Job *job, char *buf, size_t size)
{
    if (job == NULL || buf == NULL || size == 0 ||
        strlen(job->command) > MAX_COMMAND ||
        strchr(job->command, '\n') != NULL || strchr(job->command, '\r') != NULL) {
        errno = EINVAL;
        return -1;
    }
    return checked_length(snprintf(buf, size, "SUBMIT %s %ld %d %s",
                          job->id, job->timeout, job->priority, job->command), size);
}

int serialize_state(const Job *job, char *buf, size_t size)
{
    if (job == NULL || buf == NULL || size == 0 || state_name(job->state) == NULL) {
        errno = EINVAL;
        return -1;
    }
    const char *reason = job->reason == KILL_TIMEOUT ? "TIMEOUT" :
                         job->reason == KILL_SIGNAL ? "SIGNAL" : "NONE";
    return checked_length(snprintf(buf, size,
        "STATE %s %s %s %d %d %zu %" PRIdMAX " %" PRIdMAX " %" PRIdMAX,
        job->id, state_name(job->state), reason, job->number, job->worker_id,
        job->output_len, (intmax_t)job->submitted, (intmax_t)job->started,
        (intmax_t)job->finished), size);
}
```



jobs.h:
```
#ifndef JOBS_H
#define JOBS_H

#include <stddef.h>
#include <stdint.h>
#include <time.h>
#include "config.h"

typedef enum {
    JOB_STATE_QUEUED = 1,
    JOB_STATE_RUNNING,
    JOB_STATE_DONE,
    JOB_STATE_KILLED,
    JOB_STATE_CANCELLED
} JobState;

typedef enum { KILL_NONE, KILL_TIMEOUT, KILL_SIGNAL } KillReason;

typedef struct {
    char id[64];
    uint64_t sequence;
    char command[MAX_COMMAND + 1];
    long timeout;
    int priority;
    JobState state;
    KillReason reason;
    int number;
    int worker_id;              /* -1 unless assigned to a worker. */
    time_t submitted, started, finished;
    size_t output_len;          /* Bytes live in out/<id>, not in this record. */
} Job;

typedef struct {
    Job **items;                /* Each Job has a stable, separate allocation. */
    size_t count, capacity;
    uint64_t last_id;
} Jobs;

typedef struct {
    KillReason reason;
    int number;
    int worker_id;
    size_t output_len;
} JobStateData;

void jobs_init(Jobs *jobs);
void jobs_destroy(Jobs *jobs);
/* Recovery must restore the largest issued sequence before accepting submits. */
int jobs_restore_counter(Jobs *jobs, uint64_t last_issued);
Job *create_job(Jobs *jobs, const char *command, long timeout, int priority);
Job *find_job(const Jobs *jobs, const char *id);
int job_finished(const Job *job);
/* NULL data means no reason, number 0, no worker, and zero output bytes. */
int set_state(Job *job, JobState state, const JobStateData *data);
/* These return characters written (excluding NUL), or -1 with errno set. */
int status_text(const Job *job, char *buf, size_t size);
/* Journal record text excludes the newline; journal_append owns that delimiter. */
int serialize_job(const Job *job, char *buf, size_t size);
int serialize_state(const Job *job, char *buf, size_t size);

#endif
```



net_utils.c:
```
#include "net_utils.h"
#include <stdlib.h>
#include <errno.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <unistd.h>

/*
 * send_all - send exactly len bytes on a connected socket.
 *
 * Loops over send() until everything is sent. Retries on EINTR.
 * Uses MSG_NOSIGNAL, so a closed peer gives EPIPE instead of SIGPIPE.
 *
 * Returns:
 *    0  all len bytes were sent (also when len == 0)
 *   -1  error, errno set:
 *         - whatever send() set (EPIPE, ECONNRESET, ...)
 *         - EPIPE if send() returned 0 for a non-empty request
 */
int send_all(int fd, const void* buf, size_t len) {
    const char* ptr = buf;
    size_t remaining = len;

    while (remaining > 0) {
        ssize_t n = send(fd, ptr, remaining, MSG_NOSIGNAL);

        if (n == -1) {
            if (errno == EINTR) continue;
            else return -1;
        } 

        if (n == 0) {
            errno = EPIPE;
            return -1;
        }

        ptr += n;
        remaining -= (size_t)n;
    }

    return 0;
}




/*
 * read_exact - read exactly n bytes from a connected socket into buf.
 *
 * Loops over recv() until n bytes have arrived. Retries on EINTR.
 * Caller must pass n > 0 (n == 0 returns 0, which looks like EOF).
 *
 * Returns:
 *    n  all n bytes were read
 *    0  clean EOF: the peer closed before any byte was read
 *   -1  error, errno set:
 *         - whatever recv() set
 *         - ECONNRESET if the peer closed after some bytes but before n
 *           (truncated message)
 *
 * On -1, the contents of buf are unspecified.
 */
ssize_t read_exact(int fd, void *buf, size_t n)
{
    char* ptr = buf;
    size_t remaining = n;

    while (remaining > 0) {
        ssize_t k = recv(fd, ptr, remaining, 0);

        if (k == -1) {
            if (errno == EINTR) continue;
            else return -1;
        }

        if (k == 0) {
            if (remaining == n) return 0;
            errno = ECONNRESET;
            return -1;
        }

        ptr += k;
        remaining -= (size_t)k;
    }

    return (ssize_t)n;
}



/*
 * read_line - read one line, up to and including '\n', into buf.
 *
 * Reads one byte per recv() call, so it never consumes bytes beyond the
 * newline. Retries on EINTR. The '\n' is kept in buf (a '\r' before it,
 * if any, is also kept; stripping is the caller's job). On success buf is
 * NUL-terminated.
 *
 * maxlen is the total size of buf, including room for the '\0', so a line
 * can be at most maxlen - 1 bytes including its '\n'.
 *
 * Returns:
 *   >0  length of the line, including '\n', excluding '\0'
 *    0  clean EOF: the peer closed before any byte was read
 *   -1  error, errno set:
 *         - EINVAL     maxlen == 0
 *         - EMSGSIZE   buffer filled before a '\n' arrived (line too long;
 *                      the rest of the line is still in the socket, so the
 *                      caller should usually close the connection)
 *         - ECONNRESET peer closed mid-line (some bytes, no '\n')
 *         - whatever recv() set for other errors
 *
 * buf is only valid when the return value is > 0.
 */
ssize_t read_line(int fd, char *buf, size_t maxlen)
{   
    if (maxlen == 0) {
        errno = EINVAL;
        return -1;
    }

    size_t i = 0;  
    while (i < maxlen - 1) {
        char c;
        ssize_t k = recv(fd, &c, 1, 0);

        if (k == 1) {
            buf[i++] = c;
            if (c == '\n') {
                buf[i] = '\0';
                return (ssize_t)i;
            }

        } else if (k == -1) {
            if (errno == EINTR) continue;
            else return -1;
        } else {   // k == 0
            if (i == 0) return 0;
            errno = ECONNRESET;
            return -1;
        }

    }

    errno = EMSGSIZE;
    return -1;
}









int connect_to(const char* host, int port) {
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd == -1) return -1;

    struct sockaddr_in addr = {0};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(port);
    if (inet_pton(AF_INET, host, &addr.sin_addr) != 1) {
        close(fd);
        errno = EINVAL;
        return -1;
    }


    if (connect(fd, (struct sockaddr *)&addr, sizeof addr) == -1) {
        int saved = errno;      // close() may overwrite errno
        close(fd);
        errno = saved;
        return -1;
    }

    return fd;
}








int parse_long(const char* s, long* out) {
    char* end;
    errno = 0;
    long val = strtol(s, &end, 10);

    if (end == s) return -1;     // no digits
    if (*end != '\0') return -1;   // trailing junk (e.g. "123abc")
    if (errno == ERANGE) return -1;    // out of range for long

    *out = val;
    return 0;
}
```



net_utils.h:
```
#ifndef NET_UTILS_H
#define NET_UTILS_H

#include <stddef.h>
#include <sys/types.h>
#include "config.h"

int send_all(int fd, const void* buf, size_t len);
ssize_t read_exact(int fd, void* buf, size_t n);
ssize_t read_line(int fd, char* buf, size_t maxlen);
int connect_to(const char* host, int port);
int parse_long(const char* s, long* out);

#endif



```



protocol.md:
````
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
1 <id> NOT FINISHED\n
1 <id> ALREADY FINISHED\n        # reserved for future cancellation
2 <id> UNKNOWN\n
4 ERR bad request\n
4 ERR bad id\n
4 ERR <message>\n
```

No newline is added after a FETCH body. Length zero sends only the header.
DONE, KILLED, and CANCELLED count as finished. Missing/unreadable or corrupted
output files return `4 ERR output unavailable` before sending a success header.
CANCEL currently returns `4 ERR not implemented`.

The client exits with the reply code; cannot-connect is local code 3 and
usage/protocol/transport errors use 4. Successful line replies go to stdout;
ordinary line replies with codes 1 and 2 also print their text to stdout.
Code 4 prints to stderr. FETCH's code-1 NOT FINISHED reply is the exception:
it prints `<id> NOT FINISHED` to stderr and leaves stdout empty. FETCH UNKNOWN
(code 2) prints `<id> UNKNOWN` to stdout. Successful FETCH prints only raw
output bytes. Code 3 is local-only and is not a valid server reply.

STATUS and FETCH require exactly one nonempty ID argument. Missing or extra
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
CANCEL <id>\n                    # reserved for the cancellation phase
```

The worker currently executes jobs sequentially; timeout is parsed but not yet
enforced. One server worker connection is retained, with newcomers replacing it.
````



runner.c:
```
#include <unistd.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/wait.h>
#include <errno.h>
#include "runner.h"



struct job_result run_job(const char* command) {
    struct job_result res;
    res.num = 0;   // 0 by default
    res.kind = JOB_ERROR;
    res.output_len = 0;

    int fds[2];
    if (pipe(fds) == -1) {
        perror("pipe");
        return res;
    }

    pid_t pid = fork();

    if (pid < 0) {
        perror("fork");
        close(fds[0]);
        close(fds[1]);
        return res;
    } else if (pid == 0) {
        setpgid(0, 0);
        if (dup2(fds[1], STDOUT_FILENO) == -1 || dup2(fds[1], STDERR_FILENO) == -1) {
            perror("dup2");
            _exit(127);
        }
        close(fds[0]);
        close(fds[1]);   
        execl("/bin/sh", "sh", "-c", command, (char*)NULL);

        perror("execl");
        _exit(127);
    } else {
        close(fds[1]);
        char chunk[4096];
        
        for (;;) {
            ssize_t n = read(fds[0], chunk, sizeof chunk);

            if (n > 0) {
                size_t room = sizeof res.output - res.output_len;
                size_t take = (size_t)n < room ? (size_t)n : room;
                memcpy(res.output + res.output_len, chunk, take);
                res.output_len += take;
            } else if (n == 0) {
                break;
            } else if (errno == EINTR) {
                continue;
            } else {
                perror("read");
                break;
            }
        }

        close(fds[0]);




        int status;
        pid_t r;
        do {
            r = waitpid(pid, &status, 0);
        } while (r < 0 && errno == EINTR);


        if (r < 0) {
            res.kind = JOB_ERROR;
        } else if (WIFEXITED(status)) {
            res.kind = JOB_DONE;
            res.num = WEXITSTATUS(status);
        } else if (WIFSIGNALED(status)) {
            res.kind = JOB_KILLED_SIGNAL;
            res.num = WTERMSIG(status);
        }
    }

    return res;

}


void result_to_string(const struct job_result* res, char* buf, size_t size) {
    switch(res->kind) {
    case JOB_DONE:
        snprintf(buf, size, "DONE %d", res->num);
        return;
    
    case JOB_KILLED_TIMEOUT:
        snprintf(buf, size, "KILLED TIMEOUT");
        return;
    
    case JOB_KILLED_SIGNAL:
        snprintf(buf, size, "KILLED SIGNAL %d", res->num);
        return;
    
    case JOB_CANCELLED:
        snprintf(buf, size, "CANCELLED");
        return;
    
    case JOB_ERROR:
        snprintf(buf, size, "ERROR");
        return;
    }

    snprintf(buf, size, "ERROR");
}

```



runner.h:
```
#ifndef RUNNER_H
#define RUNNER_H

#include <stddef.h>

#include "config.h"

enum job_kind { JOB_DONE, JOB_KILLED_TIMEOUT, JOB_KILLED_SIGNAL, JOB_CANCELLED, JOB_ERROR };

struct job_result {
    enum job_kind kind;
    int num;                        // exit code (DONE) or signal number (KILLED_SIGNAL), else 0
    char output[JOB_OUTPUT_MAX];    // captured stdout+stderr, NOT null-terminated
    size_t output_len;              // number of valid bytes in output
};

struct job_result run_job(const char *command);
void result_to_string(const struct job_result *res, char *buf, size_t size);

#endif
```



server.c:
```
#define _POSIX_C_SOURCE 200809L
#include <stdio.h>
#include <stdlib.h>
#include <unistd.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <netinet/in.h>
#include <fcntl.h>
#include <string.h>
#include <errno.h>
#include <limits.h>
#include "net_utils.h"
#include "jobs.h"

static int worker_fd = -1;
static int worker_k = 0;
static Jobs jobs;

static int reply(int fd, const char *text)
{
    return send_all(fd, text, strlen(text));
}

static void disconnect_worker(void)
{
    if (worker_fd != -1) close(worker_fd);
    worker_fd = -1;
    worker_k = 0;
}

static void requeue(Job *job, const char *reason)
{
    if (job->state == JOB_STATE_RUNNING && set_state(job, JOB_STATE_QUEUED, NULL) == -1) {
        perror("server: requeueing job");
        return;
    }
    fprintf(stderr, "server: job %s returned to QUEUED; %s\n", job->id, reason);
}

/* Complete and sync a temporary file before publishing it as out/<id>. */
static int write_output(const Job *job, const void *output, size_t length)
{
    char path[128], temporary[128];
    snprintf(path, sizeof path, "out/%s", job->id);
    snprintf(temporary, sizeof temporary, "out/.%s.XXXXXX", job->id);
    int fd = mkstemp(temporary);
    if (fd == -1) return -1;

    const char *bytes = output;
    size_t offset = 0;
    while (offset < length) {
        ssize_t n = write(fd, bytes + offset, length - offset);
        if (n == -1 && errno == EINTR) continue;
        if (n <= 0) {
            if (n == 0) errno = EIO;
            goto failed;
        }
        offset += (size_t)n;
    }
    if (fsync(fd) == -1) goto failed;
    if (close(fd) == -1) {
        int saved = errno;
        unlink(temporary);
        errno = saved;
        return -1;
    }
    if (rename(temporary, path) == -1) {
        int saved = errno;
        unlink(temporary);
        errno = saved;
        return -1;
    }
    /* Sync the directory entry as well as the file's contents. */
    int directory = open("out", O_RDONLY);
    if (directory == -1) return -1;
    int synced = fsync(directory);
    int sync_error = errno;
    if (close(directory) == -1 && synced == 0) return -1;
    errno = sync_error;
    return synced;

failed:;
    int saved = errno;
    close(fd);
    unlink(temporary);
    errno = saved;
    return -1;
}

static void receive_result(Job *job)
{
    char header[PROTOCOL_LINE_SIZE];
    ssize_t n = read_line(worker_fd, header, sizeof header);
    if (n <= 0) {
        if (n == -1) perror("server: reading RESULT header");
        else fprintf(stderr, "server: worker closed before RESULT\n");
        goto lost_worker;
    }
    if (memchr(header, '\0', (size_t)n) != NULL) goto bad_result;
    header[--n] = '\0';
    if (n > 0 && header[n - 1] == '\r') header[--n] = '\0';

    char *fields[5];
    char *cursor = header;
    for (int i = 0; i < 5; i++) {
        fields[i] = cursor;
        char *space = strchr(cursor, ' ');
        if (i < 4) {
            if (space == NULL) goto bad_result;
            *space = '\0';
            cursor = space + 1;
        } else if (space != NULL) {
            goto bad_result;
        }
        if (fields[i][0] == '\0') goto bad_result;
    }
    if (strcmp(fields[0], "RESULT") != 0 || strcmp(fields[1], job->id) != 0)
        goto bad_result;

    long number, body_length;
    if (strspn(fields[3], "0123456789") != strlen(fields[3]) ||
        strspn(fields[4], "0123456789") != strlen(fields[4]) ||
        parse_long(fields[3], &number) == -1 || number < 0 || number > INT_MAX ||
        parse_long(fields[4], &body_length) == -1 ||
        body_length < 0 || body_length > JOB_OUTPUT_MAX) goto bad_result;

    JobState state;
    JobStateData result = { .worker_id = -1, .number = (int)number,
                           .output_len = (size_t)body_length };
    if (strcmp(fields[2], "DONE") == 0 && number <= 255) {
        state = JOB_STATE_DONE;
    } else if (strcmp(fields[2], "TIMEOUT") == 0 && number == 0) {
        state = JOB_STATE_KILLED;
        result.reason = KILL_TIMEOUT;
    } else if (strcmp(fields[2], "SIGNAL") == 0 && number > 0) {
        state = JOB_STATE_KILLED;
        result.reason = KILL_SIGNAL;
    } else if (strcmp(fields[2], "CANCELLED") == 0 && number == 0) {
        state = JOB_STATE_CANCELLED;
    } else if (strcmp(fields[2], "ERROR") == 0 && number == 0) {
        /* Internal worker failures are retryable, not a sixth job state. */
        state = JOB_STATE_QUEUED;
    } else {
        goto bad_result;
    }

    unsigned char output[JOB_OUTPUT_MAX];
    if (body_length > 0) {
        ssize_t received = read_exact(worker_fd, output, (size_t)body_length);
        if (received != body_length) {
            if (received == -1) perror("server: reading RESULT body");
            else fprintf(stderr, "server: worker closed during RESULT body\n");
            goto lost_worker;
        }
    }
    if (state == JOB_STATE_QUEUED) {
        requeue(job, "worker reported ERROR");
        return;
    }
    if (write_output(job, output, (size_t)body_length) == -1) {
        perror("server: saving output");
        requeue(job, "output could not be saved");
        return;
    }
    /* Output is completely written before publishing a terminal state. */
    if (set_state(job, state, &result) == -1) {
        perror("server: recording result state");
        requeue(job, "result state could not be recorded");
        return;
    }
    char status[128];
    if (status_text(job, status, sizeof status) == -1) {
        perror("server: formatting status");
        return;
    }
    printf("job %s finished: %s\n", job->id, strchr(status, ' ') + 1);
    fwrite(output, 1, job->output_len, stdout);
    fflush(stdout);
    return;

bad_result:
    fprintf(stderr, "server: malformed RESULT for job %s\n", job->id);
lost_worker:
    disconnect_worker();
    requeue(job, "worker disconnected");
}

static void dispatch_job(Job *job)
{
    if (worker_fd == -1) {
        printf("server: job %s queued: no worker connected\n", job->id);
        return;
    }
    char message[PROTOCOL_LINE_SIZE];
    int length = snprintf(message, sizeof message, "RUN %s %ld %s\n",
                          job->id, job->timeout, job->command);
    if (length < 0 || (size_t)length >= sizeof message) {
        fprintf(stderr, "server: job %s remains queued: RUN line too long\n", job->id);
        return;
    }
    if (send_all(worker_fd, message, (size_t)length) == -1) {
        perror("server: sending RUN");
        disconnect_worker();
        requeue(job, "worker disconnected");
        return;
    }
    JobStateData assignment = { .worker_id = worker_fd };
    if (set_state(job, JOB_STATE_RUNNING, &assignment) == -1) {
        perror("server: assigning worker");
        disconnect_worker();
        return;
    }
    printf("server: job %s dispatched\n", job->id);
    /* The concurrent-server phase will replace this blocking wait. */
    receive_result(job);
}

static void handle_submit(int fd, char *rest)
{
    if (rest == NULL) {
        reply(fd, "4 ERR bad SUBMIT\n");
        return;
    }
    char *priority_text = strchr(rest, ' ');
    if (priority_text == NULL) {
        reply(fd, "4 ERR bad SUBMIT\n");
        return;
    }
    *priority_text++ = '\0';
    char *command = strchr(priority_text, ' ');
    if (command == NULL) {
        reply(fd, "4 ERR bad SUBMIT\n");
        return;
    }
    *command++ = '\0';
    if (strlen(command) > MAX_COMMAND) {
        reply(fd, "4 ERR command too long\n");
        return;
    }
    long timeout, priority;
    if (parse_long(rest, &timeout) == -1 || timeout < 1 ||
        parse_long(priority_text, &priority) == -1 || priority < 0 || priority > 9 ||
        command[0] == '\0' || strchr(command, '\n') || strchr(command, '\r')) {
        reply(fd, "4 ERR bad SUBMIT\n");
        return;
    }
    Job *job = create_job(&jobs, command, timeout, (int)priority);
    if (job == NULL) {
        perror("server: creating job");
        reply(fd, "4 ERR cannot create job\n");
        return;
    }
    char response[80];
    snprintf(response, sizeof response, "0 %s\n", job->id);
    if (reply(fd, response) == -1) perror("server: replying to submitter");
    dispatch_job(job);
}

/* Check request arity and bound/sanitize IDs before lookup or echoing. */
static int valid_id_argument(int fd, const char *id)
{
    if (id == NULL || id[0] == '\0' || strpbrk(id, " \t\r\n\v\f") != NULL) {
        reply(fd, "4 ERR bad request\n");
        return 0;
    }
    if (strlen(id) >= sizeof ((Job *)0)->id) {
        reply(fd, "4 ERR bad id\n");
        return 0;
    }
    for (const unsigned char *p = (const unsigned char *)id; *p != '\0'; p++) {
        int safe = (*p >= 'A' && *p <= 'Z') || (*p >= 'a' && *p <= 'z') ||
                   (*p >= '0' && *p <= '9') || *p == '-';
        if (!safe) {
            reply(fd, "4 ERR bad id\n");
            return 0;
        }
    }
    return 1;
}

/* id must come from a validated request or a stored job. */
static int reply_id_message(int fd, int code, const char *id, const char *text)
{
    char response[128];
    int n = snprintf(response, sizeof response, "%d %s %s\n", code, id, text);
    if (n < 0 || (size_t)n >= sizeof response)
        return reply(fd, "4 ERR response too long\n");
    return reply(fd, response);
}

static void handle_status(int fd, const char *id)
{
    if (!valid_id_argument(fd, id)) return;
    Job *job = find_job(&jobs, id);
    if (job == NULL) {
        reply_id_message(fd, 2, id, "UNKNOWN");
        return;
    }
    char status[128], response[144];
    if (status_text(job, status, sizeof status) == -1) {
        reply(fd, "4 ERR cannot format status\n");
        return;
    }
    int n = snprintf(response, sizeof response, "0 %s\n", status);
    if (n < 0 || (size_t)n >= sizeof response) {
        reply(fd, "4 ERR response too long\n");
        return;
    }
    reply(fd, response);
}

static void handle_fetch(int fd, const char *id)
{
    if (!valid_id_argument(fd, id)) return;
    Job *job = find_job(&jobs, id);
    if (job == NULL) {
        reply_id_message(fd, 2, id, "UNKNOWN");
        return;
    }
    /* CANCELLED is terminal and may have captured output, including zero bytes. */
    if (!job_finished(job)) {
        reply_id_message(fd, 1, job->id, "NOT FINISHED");
        return;
    }
    char path[128];
    snprintf(path, sizeof path, "out/%s", job->id);
    int file = open(path, O_RDONLY | O_NONBLOCK);
    struct stat info;
    if (file == -1) goto unavailable;
    if (fstat(file, &info) == -1) goto unavailable_close;
    if (!S_ISREG(info.st_mode) || info.st_size < 0 ||
        (uintmax_t)info.st_size != job->output_len) {
        errno = EIO;
        goto unavailable_close;
    }
    char header[80];
    snprintf(header, sizeof header, "0 OUTPUT %zu\n", job->output_len);
    if (reply(fd, header) == -1) {
        perror("server: sending FETCH header");
        close(file);
        return;
    }
    char chunk[4096];
    size_t remaining = job->output_len;
    while (remaining > 0) {
        size_t wanted = remaining < sizeof chunk ? remaining : sizeof chunk;
        ssize_t n = read(file, chunk, wanted);
        if (n == -1 && errno == EINTR) continue;
        if (n <= 0) {
            if (n == 0) errno = EIO;
            perror("server: reading FETCH output");
            break; /* Header was sent: close the connection to signal truncation. */
        }
        if (send_all(fd, chunk, (size_t)n) == -1) {
            perror("server: sending FETCH output");
            break;
        }
        remaining -= (size_t)n;
    }
    close(file);
    return;

unavailable_close:;
    int saved = errno;
    close(file);
    errno = saved;
unavailable:
    fprintf(stderr, "server: cannot fetch %s: %s\n", path, strerror(errno));
    reply(fd, "4 ERR output unavailable\n");
}

/* 1 transfers ownership of fd to worker_fd; otherwise main must close it. */
static int handle_connection(int fd)
{
    char line[PROTOCOL_LINE_SIZE];
    ssize_t n = read_line(fd, line, sizeof line);
    if (n <= 0) {
        if (n == -1 && errno == EMSGSIZE) reply(fd, "4 ERR line too long\n");
        else if (n == -1) perror("server: read_line");
        return 0;
    }
    if (memchr(line, '\0', (size_t)n) != NULL) {
        reply(fd, "4 ERR malformed line\n");
        return 0;
    }
    line[--n] = '\0';
    if (n > 0 && line[n - 1] == '\r') line[--n] = '\0';
    char *rest = strchr(line, ' ');
    if (rest != NULL) *rest++ = '\0';

    if (strcmp(line, "WORKER") == 0) {
        long k;
        if (rest == NULL || parse_long(rest, &k) == -1 || k < 1 || k > MAX_WORKER_K) {
            reply(fd, "4 ERR bad K\n");
            return 0;
        }
        /* This phase supports one worker; a newcomer replaces the old one. */
        disconnect_worker();
        worker_fd = fd;
        worker_k = (int)k;
        printf("server: worker connected, K=%d\n", worker_k);
        return 1;
    }
    if (strcmp(line, "SUBMIT") == 0) handle_submit(fd, rest);
    else if (strcmp(line, "STATUS") == 0) handle_status(fd, rest);
    else if (strcmp(line, "FETCH") == 0) handle_fetch(fd, rest);
    else if (strcmp(line, "CANCEL") == 0) reply(fd, "4 ERR not implemented\n");
    else reply(fd, "4 ERR unknown command\n");
    return 0;
}

int main(int argc, char *argv[])
{
    setvbuf(stdout, NULL, _IOLBF, 0);
    long port;
    if (argc != 2 || parse_long(argv[1], &port) == -1 || port < 1 || port > 65535) {
        fprintf(stderr, "Usage: %s <port>\n", argv[0]);
        return EXIT_FAILURE;
    }
    if (mkdir("out", 0777) == -1 && errno != EEXIST) {
        perror("server: creating out directory");
        return EXIT_FAILURE;
    }
    struct stat output_directory;
    if (stat("out", &output_directory) == -1 || !S_ISDIR(output_directory.st_mode)) {
        fprintf(stderr, "server: out must be a directory\n");
        return EXIT_FAILURE;
    }
    jobs_init(&jobs);
    int server_fd = socket(AF_INET, SOCK_STREAM, 0);
    if (server_fd == -1) {
        perror("socket");
        return EXIT_FAILURE;
    }
    int opt = 1;
    if (setsockopt(server_fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof opt) == -1) {
        perror("setsockopt");
        close(server_fd);
        return EXIT_FAILURE;
    }
    struct sockaddr_in addr = {0};
    addr.sin_family = AF_INET;
    addr.sin_port = htons((unsigned short)port);
    addr.sin_addr.s_addr = htonl(INADDR_ANY);
    if (bind(server_fd, (struct sockaddr *)&addr, sizeof addr) == -1 ||
        listen(server_fd, SOMAXCONN) == -1) {
        perror("server: bind/listen");
        close(server_fd);
        return EXIT_FAILURE;
    }
    printf("server: listening on port %ld\n", port);
    for (;;) {
        int client_fd = accept(server_fd, NULL, NULL);
        if (client_fd == -1) {
            if (errno == EINTR || errno == ECONNABORTED) continue;
            perror("accept");
            sleep(1);
            continue;
        }
        if (!handle_connection(client_fd)) close(client_fd);
    }
}
```



test_job.c:
```
#include "runner.h"
#include <stdio.h>


int main(int argc, char* argv[]) {  
    if (argc <= 1) return 0;

    const char* command = argv[1];
    struct job_result res = run_job(command);

    fwrite(res.output, 1, res.output_len, stdout);

    char buf[100];
    result_to_string(&res, buf, sizeof buf);
    printf("%s\n", buf);
    

    return 0;
}






```



worker.c:
```
#include <stdio.h>
#include <stdlib.h>
#include <limits.h>
#include "net_utils.h"
#include <unistd.h>
#include <string.h>
#include "runner.h"

/*
 * Parse the portion after "RUN ".
 * Only split the ID and timeout; leave the command untouched.
 */
static int parse_run(char *rest, char **id,
                     long *timeout, char **command)
{
    if (rest == NULL) {
        return -1;
    }

    *id = rest;

    char *timeout_text = strchr(rest, ' ');
    if (timeout_text == NULL) {
        return -1;
    }

    *timeout_text = '\0';
    timeout_text++;

    *command = strchr(timeout_text, ' ');
    if (*command == NULL) {
        return -1;
    }

    **command = '\0';
    (*command)++;

    /* Match the server's 64-byte ID storage, including '\0'. */
    if ((*id)[0] == '\0' || strlen(*id) >= 64) {
        return -1;
    }

    /* IDs must not contain whitespace or control characters. */
    for (const unsigned char *p = (const unsigned char *)*id;
         *p != '\0'; p++) {
        if (*p <= 32 || *p == 127) {
            return -1;
        }
    }

    if (parse_long(timeout_text, timeout) != 0 || *timeout < 1) {
        return -1;
    }

    if ((*command)[0] == '\0' || strlen(*command) > MAX_COMMAND ||
        strpbrk(*command, "\r\n") != NULL) {
        return -1;
    }

    return 0;
}

static const char *protocol_kind(enum job_kind kind)
{
    switch (kind) {
    case JOB_DONE:
        return "DONE";
    case JOB_KILLED_TIMEOUT:
        return "TIMEOUT";
    case JOB_KILLED_SIGNAL:
        return "SIGNAL";
    case JOB_CANCELLED:
        return "CANCELLED";
    case JOB_ERROR:
        return "ERROR";
    }

    return NULL;
}

int main(int argc, char* argv[]) {  
    setvbuf(stdout, NULL, _IOLBF, 0);

    if (argc != 3 && argc != 4) {
        fprintf(stderr, "Usage: %s <host> <port> [K]\n", argv[0]);
        return EXIT_FAILURE;
    }

    const char* host = argv[1];

    long port_value;
    long k_value = 1;

    if (parse_long(argv[2], &port_value) != 0 ||
        port_value < 1 || port_value > 65535 || 
        (argc == 4 && (parse_long(argv[3], &k_value) != 0 ||
        k_value < 1 || k_value > MAX_WORKER_K))) {
        
        fprintf(stderr, "Usage: %s <host> <port> [K]\n", argv[0]);
        return EXIT_FAILURE;
    }

    int port = (int)port_value;
    int k = (int)k_value;

    int worker_fd = connect_to(host, port);
    if (worker_fd == -1) {
        perror("worker: connect");
        return EXIT_FAILURE;
    }


    char hello[64];
    int len = snprintf(hello, sizeof hello, "WORKER %d\n", k);
    
    if (len < 0 || (size_t)len >= sizeof hello) {
        fprintf(stderr, "worker: failed to format hello\n");
        close(worker_fd);
        return EXIT_FAILURE;
    }

    if (send_all(worker_fd, hello, (size_t)len) == -1) {
        perror("worker: send_all");
        close(worker_fd);
        return EXIT_FAILURE;
    }

    printf("worker: connected to %s:%d, K=%d\n", host, port, k);
    
    
    char line[PROTOCOL_LINE_SIZE];

    for (;;) {
        ssize_t n = read_line(worker_fd, line, sizeof line);

        if (n == 0) {
            printf("worker: server closed the connection\n");
            close(worker_fd);
            return EXIT_SUCCESS;
        }

        if (n == -1) {
            perror("worker: read_line");
            close(worker_fd);
            return EXIT_FAILURE;
        }

        /* Reject embedded NUL bytes in a text protocol line. */
        if (memchr(line, '\0', (size_t)n) != NULL) {
            fprintf(stderr, "worker: malformed line\n");
            continue;
        }

        /* Strip '\n' and an optional preceding '\r'. */
        line[--n] = '\0';

        if (n > 0 && line[n - 1] == '\r') {
            line[--n] = '\0';
        }

        /* Separate the protocol word from its arguments. */
        char *rest = strchr(line, ' ');

        if (rest != NULL) {
            *rest = '\0';
            rest++;
        }

        /* Ignore unknown protocol words for this phase. */
        if (strcmp(line, "RUN") != 0) {
            continue;
        }

        char *id;
        char *command;
        long timeout;

        if (parse_run(rest, &id, &timeout, &command) == -1) {
            fprintf(stderr, "worker: malformed RUN line\n");
            continue;
        }

        /*
         * TODO: enforce timeout when timeout support is implemented.
         * For now, run_job runs synchronously without a time limit.
         */
        (void)timeout;

        /*
         * One local result for this iteration.
         * Do not pass this large structure to helpers by value.
         */
        struct job_result res = run_job(command);

        const char *kind = protocol_kind(res.kind);

        if (kind == NULL || res.output_len > sizeof res.output) {
            fprintf(stderr, "worker: invalid job result\n");
            close(worker_fd);
            return EXIT_FAILURE;
        }

        /* Other result kinds use 0 for the numeric field. */
        int num = 0;

        if (res.kind == JOB_DONE || res.kind == JOB_KILLED_SIGNAL) {
            num = res.num;
        }

        char header[256];
        int length = snprintf(header, sizeof header,
                              "RESULT %s %s %d %zu\n",
                              id, kind, num, res.output_len);

        if (length < 0 || (size_t)length >= sizeof header) {
            fprintf(stderr, "worker: RESULT header too long\n");
            close(worker_fd);
            return EXIT_FAILURE;
        }

        if (send_all(worker_fd, header, (size_t)length) == -1) {
            perror("worker: sending RESULT header");
            close(worker_fd);
            return EXIT_FAILURE;
        }

        if (res.output_len > 0 &&
            send_all(worker_fd, res.output, res.output_len) == -1) {
            perror("worker: sending RESULT body");
            close(worker_fd);
            return EXIT_FAILURE;
        }

        /* No extra newline: the body is exactly output_len bytes. */
    }
}





```
