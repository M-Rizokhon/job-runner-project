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
    if (state != JOB_STATE_RUNNING) next.cancel_requested = 0;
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
    job->ready_to_run = 1;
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
    int cancel_requested;       /* Protected by the server's table_lock. */
    int ready_to_run;           /* SUBMIT acknowledgment attempted before dispatch. */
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

/* No internal locking. Concurrent callers must hold their table mutex for all
 * table/record access, including status/serialization; set_state copies Job.
 * Init/destroy run before/after connection threads, respectively.
 */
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
    int fd = socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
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
#define _GNU_SOURCE
#include <unistd.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/wait.h>
#include <errno.h>
#include <fcntl.h>
#include <signal.h>
#include <poll.h>
#include <time.h>
#include <sys/prctl.h>
#include "runner.h"

extern char **environ;

int runner_control_init(RunnerControl *control)
{
    control->pid = 0;
    control->reason = RUN_STOP_NONE;
    int error = pthread_mutex_init(&control->lock, NULL);
    if (error) { errno = error; return -1; }
    return 0;
}

void runner_control_destroy(RunnerControl *control)
{
    pthread_mutex_destroy(&control->lock);
}

void runner_request_stop(RunnerControl *control, RunnerStop reason)
{
    pthread_mutex_lock(&control->lock);
    if (control->reason == RUN_STOP_NONE) control->reason = reason;
    if (control->pid > 0) (void)kill(-control->pid, SIGKILL);
    pthread_mutex_unlock(&control->lock);
}

static double monotonic_time(void)
{
    struct timespec value;
    if (clock_gettime(CLOCK_MONOTONIC, &value) == -1) return -1;
    return (double)value.tv_sec + (double)value.tv_nsec / 1000000000.0;
}

/* The sole fork site. The child uses only async-signal-safe operations before exec. */
struct job_result run_job_controlled(const char *command, long timeout,
                                     RunnerControl *provided)
{
    struct job_result result = { .kind = JOB_ERROR };
    RunnerControl local;
    RunnerControl *control = provided ? provided : &local;
    if (!provided && runner_control_init(control) == -1) return result;
    /* Adopt orphaned members of our job groups so killed shells leave no zombies. */
    if (prctl(PR_SET_CHILD_SUBREAPER, 1) == -1) goto finished;
    int fds[2];
    if (pipe2(fds, O_CLOEXEC) == -1) goto finished;
    int flags = fcntl(fds[0], F_GETFL);
    if (flags == -1 || fcntl(fds[0], F_SETFL, flags | O_NONBLOCK) == -1) {
        close(fds[0]); close(fds[1]); goto finished;
    }
    double started = monotonic_time();
    if (started < 0) { close(fds[0]); close(fds[1]); goto finished; }
    pid_t parent = getpid();
    pid_t pid = fork();
    if (pid == -1) { close(fds[0]); close(fds[1]); goto finished; }
    if (pid == 0) {
        if (setpgid(0, 0) == -1 || prctl(PR_SET_PDEATHSIG, SIGKILL) == -1 ||
            getppid() != parent) _exit(127);
        sigset_t empty;
        sigemptyset(&empty);
        (void)sigprocmask(SIG_SETMASK, &empty, NULL);
        if (dup2(fds[1], STDOUT_FILENO) == -1 || dup2(fds[1], STDERR_FILENO) == -1) {
            static const char message[] = "runner: dup2 failed\n";
            (void)write(STDERR_FILENO, message, sizeof message - 1);
            _exit(127);
        }
        close(fds[0]); close(fds[1]);
        char *const arguments[] = { "sh", "-c", (char *)command, NULL };
        execve("/bin/sh", arguments, environ);
        static const char message[] = "runner: exec failed\n";
        (void)write(STDERR_FILENO, message, sizeof message - 1);
        _exit(127);
    }
    (void)setpgid(pid, pid);
    close(fds[1]);
    pthread_mutex_lock(&control->lock);
    control->pid = pid;
    if (control->reason != RUN_STOP_NONE) (void)kill(-pid, SIGKILL);
    pthread_mutex_unlock(&control->lock);

    int eof = 0, exited = 0, io_error = 0;
    double stop_started = -1;
    while (!eof || !exited) {
        double now = monotonic_time();
        if (now < 0) {
            io_error = 1;
            runner_request_stop(control, RUN_STOP_ERROR);
        } else if (timeout > 0 && now - started >= (double)timeout) {
            runner_request_stop(control, RUN_STOP_TIMEOUT);
        }
        pthread_mutex_lock(&control->lock);
        RunnerStop reason = control->reason;
        pthread_mutex_unlock(&control->lock);
        if (reason != RUN_STOP_NONE && stop_started < 0) stop_started = now;

        /* Bound each drain pass so a continuously-writing job cannot hide its deadline. */
        for (int reads = 0; !eof && reads < 32; reads++) {
            char chunk[4096];
            ssize_t n = read(fds[0], chunk, sizeof chunk);
            if (n > 0) {
                size_t room = sizeof result.output - result.output_len;
                size_t take = (size_t)n < room ? (size_t)n : room;
                memcpy(result.output + result.output_len, chunk, take);
                result.output_len += take;
            } else if (n == 0) eof = 1;
            else if (errno == EINTR) continue;
            else if (errno == EAGAIN || errno == EWOULDBLOCK) break;
            else {
                io_error = 1;
                eof = 1;
                runner_request_stop(control, RUN_STOP_ERROR);
            }
        }
        siginfo_t info = {0};
        /* WNOWAIT keeps the PID reserved until the group/output is finished. */
        if (waitid(P_PID, (id_t)pid, &info, WEXITED | WNOHANG | WNOWAIT) == 0)
            exited = info.si_pid == pid;
        else if (errno != EINTR) { io_error = 1; exited = 1; }
        if (eof && exited) break;
        /* Escaped descendants must not keep a killed job's pipe open forever. */
        if (reason != RUN_STOP_NONE && stop_started >= 0 && now - stop_started >= 0.5)
            eof = 1;
        struct pollfd descriptor = { .fd = eof ? -1 : fds[0], .events = POLLIN };
        if (poll(&descriptor, 1, 25) == -1 && errno != EINTR) {
            io_error = 1;
            runner_request_stop(control, RUN_STOP_ERROR);
        }
    }
    close(fds[0]);
    int status;
    pthread_mutex_lock(&control->lock);
    /* The leader is still waitable: its PID cannot be reused while we clean its group. */
    if (exited && !io_error) (void)kill(-pid, SIGKILL);
    pid_t waited;
    do { waited = waitpid(pid, &status, 0); } while (waited == -1 && errno == EINTR);
    control->pid = 0; /* Clear atomically with reap: cancellation cannot hit a reused PID. */
    RunnerStop reason = control->reason;
    pthread_mutex_unlock(&control->lock);
    double reap_deadline = monotonic_time() + 0.5;
    for (;;) {
        int descendant_status;
        pid_t descendant = waitpid(-pid, &descendant_status, WNOHANG);
        if (descendant > 0 || (descendant == -1 && errno == EINTR)) continue;
        if (descendant == -1 || monotonic_time() >= reap_deadline) break;
        (void)poll(NULL, 0, 5);
    }
    if (reason == RUN_STOP_TIMEOUT) result.kind = JOB_KILLED_TIMEOUT;
    else if (reason == RUN_STOP_CANCEL) result.kind = JOB_CANCELLED;
    else if (reason == RUN_STOP_SIGNAL) { result.kind = JOB_KILLED_SIGNAL; result.num = SIGKILL; }
    else if (reason == RUN_STOP_ERROR || waited == -1 || io_error) result.kind = JOB_ERROR;
    else if (WIFEXITED(status)) { result.kind = JOB_DONE; result.num = WEXITSTATUS(status); }
    else if (WIFSIGNALED(status)) { result.kind = JOB_KILLED_SIGNAL; result.num = WTERMSIG(status); }
finished:
    if (!provided) runner_control_destroy(control);
    return result;
}

struct job_result run_job(const char *command)
{
    return run_job_controlled(command, 0, NULL);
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
#include <pthread.h>
#include <sys/types.h>

#include "config.h"

enum job_kind { JOB_DONE, JOB_KILLED_TIMEOUT, JOB_KILLED_SIGNAL, JOB_CANCELLED, JOB_ERROR };

struct job_result {
    enum job_kind kind;
    int num;                        // exit code (DONE) or signal number (KILLED_SIGNAL), else 0
    char output[JOB_OUTPUT_MAX];    // captured stdout+stderr, NOT null-terminated
    size_t output_len;              // number of valid bytes in output
};

struct job_result run_job(const char *command);
typedef enum {
    RUN_STOP_NONE, RUN_STOP_TIMEOUT, RUN_STOP_CANCEL, RUN_STOP_SIGNAL, RUN_STOP_ERROR
} RunnerStop;

typedef struct {
    pthread_mutex_t lock;
    pid_t pid;
    RunnerStop reason;
} RunnerControl;

int runner_control_init(RunnerControl *control);
void runner_control_destroy(RunnerControl *control);
/* Records the reason before killing the process group; safe before fork too. */
void runner_request_stop(RunnerControl *control, RunnerStop reason);
struct job_result run_job_controlled(const char *command, long timeout,
                                     RunnerControl *control);
void result_to_string(const struct job_result *res, char *buf, size_t size);

#endif
```



server.c:
```
#define _GNU_SOURCE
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
#include <pthread.h>
#include <poll.h>
#include <signal.h>
#include "net_utils.h"
#include "jobs.h"
#include "scheduler.h"
#include <sys/time.h>

typedef struct Connection {
    int fd;
    struct Connection *next;
} Connection;

static Connection *connections;
static size_t connection_count;
static pthread_cond_t connections_changed = PTHREAD_COND_INITIALIZER;
static volatile sig_atomic_t stop_requested;
static int signal_pipe[2] = { -1, -1 };
static Jobs jobs;
static Scheduler scheduler;
/* Serializes dispatch order without blocking other threads' table access. */
static pthread_mutex_t dispatch_lock = PTHREAD_MUTEX_INITIALIZER;
static void dispatch_pending(void);
static int finish_cancelled_locked(Job *job);
/* Protects jobs, all worker fields except send_lock, and dispatch reservations.
 * Never hold this mutex across recv/read_line/read_exact or a FETCH file read.
 * Job addresses remain stable until shutdown. Snapshot fields under the lock
 * before I/O: even unchanged request fields are rewritten by set_state's commit.
 */
static pthread_mutex_t table_lock = PTHREAD_MUTEX_INITIALIZER;

static void termination_signal(int signal_number)
{
    (void)signal_number;
    int saved = errno;
    stop_requested = 1;
    if (signal_pipe[1] != -1) {
        char byte = 1;
        (void)write(signal_pipe[1], &byte, 1);
    }
    errno = saved;
}

static int reply(int fd, const char *text)
{
    return send_all(fd, text, strlen(text));
}

/* Caller holds table_lock; the connection thread alone closes its original fd. */
static void lose_worker(int id)
{
    Worker *worker = scheduler_find_worker(&scheduler, id);
    if (worker == NULL) return;
    shutdown(worker->socket_fd, SHUT_RDWR);
    scheduler_remove_worker(&scheduler, id);
    for (size_t i = 0; i < jobs.count; i++) {
        Job *job = jobs.items[i];
        if (job->state == JOB_STATE_RUNNING && job->worker_id == id) {
            if (job->cancel_requested && finish_cancelled_locked(job) == 0) continue;
            if (set_state(job, JOB_STATE_QUEUED, NULL) == -1)
                perror("server: requeueing job");
            else fprintf(stderr, "server: job %s returned to QUEUED; worker disconnected\n", job->id);
        }
    }
}

/* Complete and sync a temporary file before publishing it as out/<id>. */
static int prepare_output(const Job *job, const void *output, size_t length,
                          char temporary[128])
{
    snprintf(temporary, 128, "out/.%s.XXXXXX", job->id);
    int fd = mkostemp(temporary, O_CLOEXEC);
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
    return 0;
failed:;
    int saved = errno;
    close(fd);
    unlink(temporary);
    errno = saved;
    return -1;
}

/* Caller holds table_lock and has revalidated the job's worker assignment.
 * Publishing under that lock prevents a stale attempt overwriting a newer result.
 */
static int publish_output(const Job *job, const char *temporary)
{
    char path[128];
    snprintf(path, sizeof path, "out/%s", job->id);
    if (rename(temporary, path) == -1) return -1;
    int directory = open("out", O_RDONLY | O_CLOEXEC);
    if (directory == -1) return -1;
    int synced = fsync(directory), saved = errno;
    if (close(directory) == -1 && synced == 0) return -1;
    errno = saved;
    return synced;
}

/* Caller holds table_lock. Used for queued cancellation or a lost worker.
 * Even a cancellation with no bytes must publish an empty output file first.
 */
static int finish_cancelled_locked(Job *job)
{
    char temporary[128];
    if (prepare_output(job, "", 0, temporary) == -1) return -1;
    if (publish_output(job, temporary) == -1) {
        int saved = errno;
        unlink(temporary);
        errno = saved;
        return -1;
    }
    if (set_state(job, JOB_STATE_CANCELLED, NULL) == -1) return -1;
    char text[128];
    if (status_text(job, text, sizeof text) > 0)
        printf("job %s finished: %s\n", job->id, strchr(text, ' ') + 1);
    return 0;
}

/* Reads outside table_lock. One connection thread owns each RESULT stream. */
static int receive_result(int fd, int worker_id)
{
    char header[PROTOCOL_LINE_SIZE];
    ssize_t n = read_line(fd, header, sizeof header);
    if (n <= 0) return -1;
    if (memchr(header, '\0', (size_t)n) != NULL) goto bad_result;
    header[--n] = '\0';
    if (n > 0 && header[n - 1] == '\r') header[--n] = '\0';
    char *fields[5], *cursor = header;
    for (int i = 0; i < 5; i++) {
        fields[i] = cursor;
        char *space = strchr(cursor, ' ');
        if (i < 4) {
            if (space == NULL) goto bad_result;
            *space = '\0';
            cursor = space + 1;
        } else if (space != NULL) goto bad_result;
        if (fields[i][0] == '\0') goto bad_result;
    }
    if (strcmp(fields[0], "RESULT") != 0) goto bad_result;
    long number, body_length;
    if (strspn(fields[3], "0123456789") != strlen(fields[3]) ||
        strspn(fields[4], "0123456789") != strlen(fields[4]) ||
        parse_long(fields[3], &number) == -1 || number < 0 || number > INT_MAX ||
        parse_long(fields[4], &body_length) == -1 ||
        body_length < 0 || body_length > JOB_OUTPUT_MAX) goto bad_result;
    JobState state;
    JobStateData result = { .worker_id = -1, .number = (int)number,
                           .output_len = (size_t)body_length };
    if (strcmp(fields[2], "DONE") == 0 && number <= 255) state = JOB_STATE_DONE;
    else if (strcmp(fields[2], "TIMEOUT") == 0 && number == 0) {
        state = JOB_STATE_KILLED;
        result.reason = KILL_TIMEOUT;
    } else if (strcmp(fields[2], "SIGNAL") == 0 && number > 0) {
        state = JOB_STATE_KILLED;
        result.reason = KILL_SIGNAL;
    } else if (strcmp(fields[2], "CANCELLED") == 0 && number == 0)
        state = JOB_STATE_CANCELLED;
    else if (strcmp(fields[2], "ERROR") == 0 && number == 0) state = JOB_STATE_QUEUED;
    else goto bad_result;

    pthread_mutex_lock(&table_lock);
    Job *job = find_job(&jobs, fields[1]);
    int matches = job && job->state == JOB_STATE_RUNNING && job->worker_id == worker_id;
    Job snapshot;
    if (matches) snapshot = *job;
    pthread_mutex_unlock(&table_lock);
    unsigned char output[JOB_OUTPUT_MAX];
    if (body_length > 0 && read_exact(fd, output, (size_t)body_length) != body_length)
        return -1;
    if (!matches) {
        fprintf(stderr, "server: ignoring unassigned RESULT from worker %d\n", worker_id);
        return 0; /* Body was consumed, preserving the next header boundary. */
    }
    char temporary[128] = "";
    int saved_output = prepare_output(&snapshot, output, (size_t)body_length, temporary) == 0;
    if (state != JOB_STATE_QUEUED && !saved_output) perror("server: saving output");

    char status[128] = "";
    pthread_mutex_lock(&table_lock);
    Worker *worker = scheduler_find_worker(&scheduler, worker_id);
    if (worker && job->state == JOB_STATE_RUNNING && job->worker_id == worker_id) {
        if (job->cancel_requested) {
            state = JOB_STATE_CANCELLED;
            result.reason = KILL_NONE;
            result.number = 0;
        }
        if (state == JOB_STATE_QUEUED || !saved_output || publish_output(job, temporary) == -1) {
            if (saved_output) perror("server: publishing output");
            if (set_state(job, JOB_STATE_QUEUED, NULL) == -1) perror("server: requeueing job");
            fprintf(stderr, "server: job %s returned to QUEUED; %s\n", job->id,
                    state == JOB_STATE_QUEUED ? "worker reported ERROR" : "output could not be saved");
        } else if (set_state(job, state, &result) == -1) {
            perror("server: recording result state");
            if (set_state(job, JOB_STATE_QUEUED, NULL) == -1) perror("server: requeueing job");
        } else if (status_text(job, status, sizeof status) == -1) {
            perror("server: formatting status");
        }
        scheduler_release(&scheduler, worker_id);
    }
    pthread_mutex_unlock(&table_lock);
    if (temporary[0]) unlink(temporary);
    if (status[0]) {
        flockfile(stdout);
        printf("job %s finished: %s\n", snapshot.id, strchr(status, ' ') + 1);
        fwrite(output, 1, (size_t)body_length, stdout);
        fflush(stdout);
        funlockfile(stdout);
    }
    dispatch_pending();
    return 0;
bad_result:
    fprintf(stderr, "server: malformed RESULT from worker %d\n", worker_id);
    return -1;
}

/* Called without table_lock after submit, registration, result, and worker loss.
 * Reservations happen before RUN can be received; socket sends never hold table_lock.
 */
static void dispatch_pending(void)
{
    pthread_mutex_lock(&dispatch_lock);
    for (;;) {
        pthread_mutex_lock(&table_lock);
        if (stop_requested) { pthread_mutex_unlock(&table_lock); break; }
        Job *job;
        Worker *worker;
        int reserved = scheduler_reserve(&scheduler, &jobs, &job, &worker);
        if (reserved <= 0) {
            pthread_mutex_unlock(&table_lock);
            if (reserved < 0) perror("server: reserving job");
            break;
        }
        int id = worker->id;
        int fd = fcntl(worker->socket_fd, F_DUPFD_CLOEXEC, 0);
        if (fd == -1) {
            lose_worker(id);
            pthread_mutex_unlock(&table_lock);
            continue;
        }
        char message[PROTOCOL_LINE_SIZE];
        char job_id[64];
        memcpy(job_id, job->id, sizeof job_id);
        int length = snprintf(message, sizeof message, "RUN %s %ld %s\n",
                              job->id, job->timeout, job->command);
        pthread_mutex_unlock(&table_lock);
        pthread_mutex_lock(&worker->send_lock);
        pthread_mutex_lock(&table_lock);
        int valid = scheduler_find_worker(&scheduler, id) != NULL &&
                    job->state == JOB_STATE_RUNNING && job->worker_id == id;
        pthread_mutex_unlock(&table_lock);
        int sent = valid && length > 0 && (size_t)length < sizeof message &&
                   send_all(fd, message, (size_t)length) == 0;
        pthread_mutex_unlock(&worker->send_lock);
        close(fd);
        if (!sent) {
            pthread_mutex_lock(&table_lock);
            lose_worker(id);
            pthread_mutex_unlock(&table_lock);
        } else printf("server: job %s dispatched, worker=%d\n", job_id, id);
    }
    pthread_mutex_unlock(&dispatch_lock);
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
    char job_id[64];
    pthread_mutex_lock(&table_lock);
    Job *job = create_job(&jobs, command, timeout, (int)priority);
    if (job) {
        job->ready_to_run = 0;
        memcpy(job_id, job->id, sizeof job_id);
    }
    pthread_mutex_unlock(&table_lock);
    if (job == NULL) {
        perror("server: creating job");
        reply(fd, "4 ERR cannot create job\n");
        return;
    }
    char response[80];
    snprintf(response, sizeof response, "0 %s\n", job_id);
    if (reply(fd, response) == -1) perror("server: replying to submitter");
    pthread_mutex_lock(&table_lock);
    job->ready_to_run = 1;
    int no_worker = scheduler_next_worker(&scheduler) == NULL;
    pthread_mutex_unlock(&table_lock);
    if (no_worker) printf("server: job %s queued: no worker connected\n", job_id);
    dispatch_pending();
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
    char status[128], response[144];
    pthread_mutex_lock(&table_lock);
    Job *job = find_job(&jobs, id);
    int formatted = job ? status_text(job, status, sizeof status) : -1;
    pthread_mutex_unlock(&table_lock);
    if (job == NULL) {
        reply_id_message(fd, 2, id, "UNKNOWN");
        return;
    }
    if (formatted == -1) {
        reply(fd, "4 ERR cannot format status\n");
        return;
    }
    int n = snprintf(response, sizeof response, "0 %s\n", status);
    if (n < 0 || (size_t)n >= sizeof response) reply(fd, "4 ERR response too long\n");
    else reply(fd, response);
}

static void handle_fetch(int fd, const char *id)
{
    if (!valid_id_argument(fd, id)) return;
    pthread_mutex_lock(&table_lock);
    Job *job = find_job(&jobs, id);
    size_t output_len = job ? job->output_len : 0;
    int finished = job_finished(job);
    pthread_mutex_unlock(&table_lock);
    if (job == NULL) {
        reply_id_message(fd, 2, id, "UNKNOWN");
        return;
    }
    /* CANCELLED is terminal and may have captured output, including zero bytes. */
    if (!finished) {
        reply_id_message(fd, 1, id, "NOT FINISHED");
        return;
    }
    char path[128];
    snprintf(path, sizeof path, "out/%s", id);
    int file = open(path, O_RDONLY | O_NONBLOCK | O_CLOEXEC);
    struct stat info;
    if (file == -1) goto unavailable;
    if (fstat(file, &info) == -1) goto unavailable_close;
    if (!S_ISREG(info.st_mode) || info.st_size < 0 ||
        (uintmax_t)info.st_size != output_len) {
        errno = EIO;
        goto unavailable_close;
    }
    char header[80];
    snprintf(header, sizeof header, "0 OUTPUT %zu\n", output_len);
    if (reply(fd, header) == -1) {
        perror("server: sending FETCH header");
        close(file);
        return;
    }
    char chunk[4096];
    size_t remaining = output_len;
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

static void handle_cancel(int fd, const char *id)
{
    if (!valid_id_argument(fd, id)) return;
    /* RUN must be sent before CANCEL for a freshly reserved job. */
    pthread_mutex_lock(&dispatch_lock);
    pthread_mutex_lock(&table_lock);
    Job *job = find_job(&jobs, id);
    if (job == NULL || job_finished(job)) {
        int code = job ? 1 : 2;
        pthread_mutex_unlock(&table_lock);
        pthread_mutex_unlock(&dispatch_lock);
        reply_id_message(fd, code, id, job ? "ALREADY FINISHED" : "UNKNOWN");
        return;
    }
    if (job->state == JOB_STATE_QUEUED) {
        int completed = finish_cancelled_locked(job);
        pthread_mutex_unlock(&table_lock);
        pthread_mutex_unlock(&dispatch_lock);
        if (completed == 0) reply_id_message(fd, 0, id, "CANCELLED");
        else { perror("server: cancelling queued job"); reply(fd, "4 ERR cannot cancel\n"); }
        dispatch_pending();
        return;
    }
    int worker_id = job->worker_id;
    Worker *worker = scheduler_find_worker(&scheduler, worker_id);
    int socket_fd = worker ? fcntl(worker->socket_fd, F_DUPFD_CLOEXEC, 0) : -1;
    if (socket_fd == -1) {
        pthread_mutex_unlock(&table_lock);
        pthread_mutex_unlock(&dispatch_lock);
        reply(fd, "4 ERR worker unavailable\n");
        return;
    }
    job->cancel_requested = 1;
    pthread_mutex_unlock(&table_lock);
    char message[80];
    int length = snprintf(message, sizeof message, "CANCEL %s\n", id);
    pthread_mutex_lock(&worker->send_lock);
    int sent = send_all(socket_fd, message, (size_t)length);
    pthread_mutex_unlock(&worker->send_lock);
    close(socket_fd);
    if (sent == -1) {
        pthread_mutex_lock(&table_lock);
        lose_worker(worker_id);
        int cancelled = job->state == JOB_STATE_CANCELLED;
        pthread_mutex_unlock(&table_lock);
        pthread_mutex_unlock(&dispatch_lock);
        if (cancelled) reply_id_message(fd, 0, id, "CANCELLED");
        else reply(fd, "4 ERR cannot cancel\n");
    } else {
        pthread_mutex_unlock(&dispatch_lock);
        reply_id_message(fd, 0, id, "CANCELLED");
    }
    dispatch_pending();
}

/* The detached connection thread owns fd, including a worker's RESULT loop. */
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
        struct timeval send_timeout = { .tv_sec = 1 };
        if (setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &send_timeout, sizeof send_timeout) == -1)
            return 0;
        pthread_mutex_lock(&table_lock);
        Worker *worker = scheduler_add_worker(&scheduler, fd, (int)k);
        int id = worker ? worker->id : -1;
        pthread_mutex_unlock(&table_lock);
        if (worker == NULL) {
            reply(fd, "4 ERR too many workers\n");
            return 0;
        }
        printf("server: worker connected, K=%ld\n", k);
        dispatch_pending();
        while (receive_result(fd, id) == 0) {}
        pthread_mutex_lock(&table_lock);
        lose_worker(id);
        pthread_mutex_unlock(&table_lock);
        dispatch_pending();
        return 0;
    }
    if (strcmp(line, "SUBMIT") == 0) handle_submit(fd, rest);
    else if (strcmp(line, "STATUS") == 0) handle_status(fd, rest);
    else if (strcmp(line, "FETCH") == 0) handle_fetch(fd, rest);
    else if (strcmp(line, "CANCEL") == 0) handle_cancel(fd, rest);
    else reply(fd, "4 ERR unknown command\n");
    return 0;
}

static void release_connection(Connection *connection)
{
    pthread_mutex_lock(&table_lock);
    Connection **link = &connections;
    while (*link != connection) link = &(*link)->next;
    *link = connection->next;
    close(connection->fd);
    free(connection);
    connection_count--;
    pthread_cond_broadcast(&connections_changed);
    pthread_mutex_unlock(&table_lock);
}

static void *connection_thread(void *argument)
{
    Connection *connection = argument;
    handle_connection(connection->fd);
    release_connection(connection);
    return NULL;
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
    if (scheduler_init(&scheduler) == -1) {
        perror("server: scheduler_init");
        return EXIT_FAILURE;
    }
    int server_fd = -1, attributes_ready = 0, started = 0;
    int exit_code = EXIT_FAILURE;
    pthread_attr_t attributes;
    if (pipe2(signal_pipe, O_CLOEXEC | O_NONBLOCK) == -1) goto cleanup;
    struct sigaction action = { .sa_handler = termination_signal };
    sigemptyset(&action.sa_mask);
    /* No SA_RESTART: the wakeup pipe also handles signals delivered to another thread. */
    if (sigaction(SIGTERM, &action, NULL) == -1 || sigaction(SIGINT, &action, NULL) == -1)
        goto cleanup;
    if (pthread_attr_init(&attributes) != 0) goto cleanup;
    attributes_ready = 1;
    if (pthread_attr_setdetachstate(&attributes, PTHREAD_CREATE_DETACHED) != 0) goto cleanup;
    server_fd = socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC | SOCK_NONBLOCK, 0);
    if (server_fd == -1) { perror("socket"); goto cleanup; }
    int opt = 1;
    if (setsockopt(server_fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof opt) == -1) {
        perror("setsockopt"); goto cleanup;
    }
    struct sockaddr_in addr = {0};
    addr.sin_family = AF_INET;
    addr.sin_port = htons((unsigned short)port);
    addr.sin_addr.s_addr = htonl(INADDR_ANY);
    if (bind(server_fd, (struct sockaddr *)&addr, sizeof addr) == -1 ||
        listen(server_fd, SOMAXCONN) == -1) {
        perror("server: bind/listen"); goto cleanup;
    }
    started = 1;
    printf("server: listening on port %ld\n", port);
    exit_code = EXIT_SUCCESS;
    while (!stop_requested) {
        struct pollfd descriptors[2] = {
            { .fd = server_fd, .events = POLLIN },
            { .fd = signal_pipe[0], .events = POLLIN }
        };
        if (poll(descriptors, 2, -1) == -1) {
            if (errno == EINTR) continue;
            perror("server: poll"); exit_code = EXIT_FAILURE; break;
        }
        if (stop_requested || descriptors[1].revents) break;
        if (!(descriptors[0].revents & POLLIN)) continue;
        int client_fd = accept4(server_fd, NULL, NULL, SOCK_CLOEXEC);
        if (client_fd == -1) {
            if (errno == EINTR || errno == ECONNABORTED || errno == EAGAIN) continue;
            perror("accept");
            (void)poll(NULL, 0, 50);
            continue;
        }
        Connection *connection = malloc(sizeof *connection);
        if (!connection) { close(client_fd); continue; }
        connection->fd = client_fd;
        pthread_mutex_lock(&table_lock);
        connection->next = connections;
        connections = connection;
        connection_count++;
        pthread_mutex_unlock(&table_lock);
        pthread_t thread;
        int error = pthread_create(&thread, &attributes, connection_thread, connection);
        if (error) {
            fprintf(stderr, "server: pthread_create: %s\n", strerror(error));
            release_connection(connection);
        }
    }
cleanup:
    stop_requested = 1;
    if (started) printf("server: shutting down\n");
    if (server_fd != -1) close(server_fd);
    pthread_mutex_lock(&table_lock);
    for (Connection *connection = connections; connection; connection = connection->next)
        shutdown(connection->fd, SHUT_RDWR);
    while (connection_count > 0) pthread_cond_wait(&connections_changed, &table_lock);
    pthread_mutex_unlock(&table_lock);
    if (attributes_ready) pthread_attr_destroy(&attributes);
    scheduler_destroy(&scheduler);
    jobs_destroy(&jobs);
    if (signal_pipe[0] != -1) close(signal_pipe[0]);
    if (signal_pipe[1] != -1) close(signal_pipe[1]);
    return exit_code;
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
#define _GNU_SOURCE
#include <stdio.h>
#include <stdlib.h>
#include <limits.h>
#include "net_utils.h"
#include <unistd.h>
#include <string.h>
#include "runner.h"
#include <pthread.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <signal.h>
#include <poll.h>
#include <fcntl.h>
#include <errno.h>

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

typedef struct Task {
    char id[64];
    char command[MAX_COMMAND + 1];
    long timeout;
    int executing;
    RunnerControl control;
    struct Task *next;
} Task;

static pthread_mutex_t tasks_lock = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t tasks_changed = PTHREAD_COND_INITIALIZER;
static pthread_mutex_t send_lock = PTHREAD_MUTEX_INITIALIZER;
static pthread_attr_t task_attributes;
static Task *tasks;
static int running_jobs, task_count, capacity, stopping;
static int server_fd = -1;
static volatile sig_atomic_t stop_requested;
static int signal_pipe[2] = { -1, -1 };

static void termination_signal(int signal_number)
{
    (void)signal_number;
    int saved = errno;
    stop_requested = 1;
    if (signal_pipe[1] != -1) {
        char byte = 1;
        (void)write(signal_pipe[1], &byte, 1);
    }
    errno = saved;
}

/* A signal must interrupt even a peer stalled in the middle of a header. */
static ssize_t read_server_line(char *line, size_t size)
{
    size_t used = 0;
    while (used < size - 1) {
        if (stop_requested) return -2;
        struct pollfd descriptors[2] = {
            { .fd = server_fd, .events = POLLIN },
            { .fd = signal_pipe[0], .events = POLLIN }
        };
        int ready = poll(descriptors, 2, -1);
        if (ready == -1) { if (errno == EINTR) continue; return -1; }
        if (stop_requested || descriptors[1].revents) return -2;
        char byte;
        ssize_t n = recv(server_fd, &byte, 1, MSG_DONTWAIT);
        if (n == -1 && (errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK)) continue;
        if (n == -1) return -1;
        if (n == 0) {
            if (used == 0) return 0;
            errno = ECONNRESET;
            return -1;
        }
        line[used++] = byte;
        if (byte == '\n') { line[used] = '\0'; return (ssize_t)used; }
    }
    errno = EMSGSIZE;
    return -1;
}

/* Covers the whole frame: no other thread can interleave header/body bytes. */
static int send_result(const char *id, const struct job_result *result)
{
    const char *kind = protocol_kind(result->kind);
    size_t length = result->output_len;
    if (kind == NULL || length > JOB_OUTPUT_MAX) return -1;
    int number = (result->kind == JOB_DONE || result->kind == JOB_KILLED_SIGNAL)
                 ? result->num : 0;
    char header[256];
    int n = snprintf(header, sizeof header, "RESULT %s %s %d %zu\n",
                     id, kind, number, length);
    if (n < 0 || (size_t)n >= sizeof header) return -1;
    pthread_mutex_lock(&send_lock);
    int sent = send_all(server_fd, header, (size_t)n);
    if (sent == 0 && length > 0) sent = send_all(server_fd, result->output, length);
    pthread_mutex_unlock(&send_lock);
    if (sent == -1) shutdown(server_fd, SHUT_RDWR);
    return sent;
}

static void *execute_task(void *argument)
{
    Task *task = argument;
    struct job_result result = run_job_controlled(task->command, task->timeout, &task->control);
    pthread_mutex_lock(&tasks_lock);
    task->executing = 0;
    running_jobs--; /* Free capacity before the server can receive RESULT. */
    pthread_mutex_unlock(&tasks_lock);
    if (send_result(task->id, &result) == -1) perror("worker: sending RESULT");
    pthread_mutex_lock(&tasks_lock);
    Task **link = &tasks;
    while (*link != task) link = &(*link)->next;
    *link = task->next;
    runner_control_destroy(&task->control);
    free(task);
    task_count--;
    pthread_cond_broadcast(&tasks_changed);
    pthread_mutex_unlock(&tasks_lock);
    return NULL;
}

static void start_task(const char *id, long timeout, const char *command)
{
    Task *task = calloc(1, sizeof *task);
    if (task == NULL) {
        struct job_result result = { .kind = JOB_ERROR };
        send_result(id, &result);
        return;
    }
    if (runner_control_init(&task->control) == -1) {
        free(task);
        struct job_result result = { .kind = JOB_ERROR };
        send_result(id, &result);
        return;
    }
    memcpy(task->id, id, strlen(id) + 1);
    memcpy(task->command, command, strlen(command) + 1);
    task->timeout = timeout;
    task->executing = 1;
    pthread_mutex_lock(&tasks_lock);
    int duplicate = 0;
    for (Task *current = tasks; current; current = current->next)
        if (current->executing && strcmp(current->id, id) == 0) duplicate = 1;
    if (stopping || running_jobs >= capacity || duplicate) {
        pthread_mutex_unlock(&tasks_lock);
        fprintf(stderr, "worker: rejecting duplicate or excess RUN\n");
        runner_control_destroy(&task->control);
        free(task);
        return;
    }
    task->next = tasks;
    tasks = task;
    running_jobs++;
    task_count++;
    pthread_t thread;
    int error = pthread_create(&thread, &task_attributes, execute_task, task);
    if (error != 0) {
        tasks = task->next;
        running_jobs--;
        task_count--;
        pthread_mutex_unlock(&tasks_lock);
        runner_control_destroy(&task->control);
        free(task);
        fprintf(stderr, "worker: pthread_create: %s\n", strerror(error));
        struct job_result result = { .kind = JOB_ERROR };
        send_result(id, &result);
        return;
    }
    pthread_mutex_unlock(&tasks_lock);
}

int main(int argc, char *argv[])
{
    setvbuf(stdout, NULL, _IOLBF, 0);
    int exit_code = EXIT_FAILURE, attributes_ready = 0;
    if (pipe2(signal_pipe, O_CLOEXEC | O_NONBLOCK) == -1) return EXIT_FAILURE;
    struct sigaction action = { .sa_handler = termination_signal };
    sigemptyset(&action.sa_mask);
    if (sigaction(SIGTERM, &action, NULL) == -1 || sigaction(SIGINT, &action, NULL) == -1)
        goto cleanup;
    long port, k = 1;
    if ((argc != 3 && argc != 4) || parse_long(argv[2], &port) == -1 ||
        port < 1 || port > 65535 ||
        (argc == 4 && (parse_long(argv[3], &k) == -1 || k < 1 || k > MAX_WORKER_K))) {
        fprintf(stderr, "Usage: %s <host> <port> [K]\n", argv[0]);
        goto cleanup;
    }
    capacity = (int)k;
    if (pthread_attr_init(&task_attributes) != 0) goto cleanup;
    attributes_ready = 1;
    if (pthread_attr_setdetachstate(&task_attributes, PTHREAD_CREATE_DETACHED) != 0)
        goto cleanup;
    server_fd = connect_to(argv[1], (int)port);
    if (server_fd == -1) {
        perror("worker: connect");
        goto cleanup;
    }
    struct timeval timeout = { .tv_sec = 1 };
    if (setsockopt(server_fd, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof timeout) == -1) {
        goto cleanup;
    }
    char hello[64];
    int length = snprintf(hello, sizeof hello, "WORKER %d\n", capacity);
    if (length < 0 || (size_t)length >= sizeof hello ||
        send_all(server_fd, hello, (size_t)length) == -1) {
        perror("worker: hello");
        goto cleanup;
    }
    printf("worker: connected to %s:%ld, K=%d\n", argv[1], port, capacity);
    exit_code = EXIT_SUCCESS;
    char line[PROTOCOL_LINE_SIZE];
    for (;;) {
        ssize_t n = read_server_line(line, sizeof line);
        if (n <= 0) {
            if (n == -2) printf("worker: shutting down\n");
            else if (n == -1) { perror("worker: read_line"); exit_code = EXIT_FAILURE; }
            else printf("worker: server closed the connection\n");
            break;
        }
        if (memchr(line, '\0', (size_t)n) != NULL) {
            fprintf(stderr, "worker: malformed line\n");
            continue;
        }
        line[--n] = '\0';
        if (n > 0 && line[n - 1] == '\r') line[--n] = '\0';
        char *rest = strchr(line, ' ');
        if (rest) *rest++ = '\0';
        if (strcmp(line, "CANCEL") == 0) {
            pthread_mutex_lock(&tasks_lock);
            for (Task *task = tasks; task; task = task->next)
                if (rest && task->executing && strcmp(task->id, rest) == 0)
                    runner_request_stop(&task->control, RUN_STOP_CANCEL);
            pthread_mutex_unlock(&tasks_lock);
            continue;
        }
        if (strcmp(line, "RUN") != 0) continue;
        char *id, *command;
        long job_timeout;
        if (parse_run(rest, &id, &job_timeout, &command) == -1) {
            fprintf(stderr, "worker: malformed RUN line\n");
            continue;
        }
        start_task(id, job_timeout, command);
    }
    pthread_mutex_lock(&tasks_lock);
    stopping = 1;
    for (Task *task = tasks; task; task = task->next)
        if (task->executing) runner_request_stop(&task->control, RUN_STOP_SIGNAL);
    while (task_count > 0) pthread_cond_wait(&tasks_changed, &tasks_lock);
    pthread_mutex_unlock(&tasks_lock);
cleanup:
    if (server_fd != -1) close(server_fd);
    if (attributes_ready) pthread_attr_destroy(&task_attributes);
    close(signal_pipe[0]);
    close(signal_pipe[1]);
    return exit_code;
}
```



scheduler.c:
```
#include "scheduler.h"
#include <errno.h>
#include <limits.h>
#include <string.h>

int scheduler_init(Scheduler *scheduler)
{
    memset(scheduler, 0, sizeof *scheduler);
    for (int i = 0; i < MAX_WORKERS; i++) {
        scheduler->workers[i].socket_fd = -1;
        int error = pthread_mutex_init(&scheduler->workers[i].send_lock, NULL);
        if (error != 0) {
            while (i > 0) pthread_mutex_destroy(&scheduler->workers[--i].send_lock);
            errno = error;
            return -1;
        }
    }
    return 0;
}

void scheduler_destroy(Scheduler *scheduler)
{
    for (int i = 0; i < MAX_WORKERS; i++)
        pthread_mutex_destroy(&scheduler->workers[i].send_lock);
}

Worker *scheduler_find_worker(Scheduler *scheduler, int id)
{
    for (int i = 0; i < MAX_WORKERS; i++)
        if (scheduler->workers[i].connected && scheduler->workers[i].id == id)
            return &scheduler->workers[i];
    return NULL;
}

Worker *scheduler_add_worker(Scheduler *scheduler, int fd, int capacity)
{
    if (fd < 0 || capacity < 1 || capacity > MAX_WORKER_K) {
        errno = EINVAL;
        return NULL;
    }
    if (scheduler->last_worker_id == INT_MAX) {
        errno = EOVERFLOW;
        return NULL;
    }
    for (int i = 0; i < MAX_WORKERS; i++) {
        Worker *worker = &scheduler->workers[i];
        if (worker->connected) continue;
        worker->id = ++scheduler->last_worker_id;
        worker->socket_fd = fd;
        worker->capacity = capacity;
        worker->running_jobs = 0;
        worker->connected = 1;
        return worker;
    }
    errno = ENOSPC;
    return NULL;
}

void scheduler_remove_worker(Scheduler *scheduler, int id)
{
    Worker *worker = scheduler_find_worker(scheduler, id);
    if (worker == NULL) return;
    worker->connected = 0;
    worker->socket_fd = -1;
    worker->running_jobs = 0;
}

Job *scheduler_next_job(const Jobs *jobs)
{
    Job *next = NULL;
    for (size_t i = 0; i < jobs->count; i++) {
        Job *job = jobs->items[i];
        if (job->state == JOB_STATE_QUEUED &&
            (next == NULL || job->sequence < next->sequence)) next = job;
    }
    return next;
}

Worker *scheduler_next_worker(Scheduler *scheduler)
{
    Worker *next = NULL;
    for (int i = 0; i < MAX_WORKERS; i++) {
        Worker *worker = &scheduler->workers[i];
        if (!worker->connected || worker->running_jobs >= worker->capacity) continue;
        if (next == NULL || worker->running_jobs < next->running_jobs ||
            (worker->running_jobs == next->running_jobs && worker->id < next->id))
            next = worker;
    }
    return next;
}

int scheduler_reserve(Scheduler *scheduler, Jobs *jobs, Job **job, Worker **worker)
{
    *job = scheduler_next_job(jobs);
    *worker = scheduler_next_worker(scheduler);
    if (*job == NULL || *worker == NULL || !(*job)->ready_to_run) return 0;
    (*worker)->running_jobs++;
    JobStateData assignment = { .worker_id = (*worker)->id };
    if (set_state(*job, JOB_STATE_RUNNING, &assignment) == -1) {
        (*worker)->running_jobs--;
        return -1;
    }
    return 1;
}

void scheduler_release(Scheduler *scheduler, int worker_id)
{
    Worker *worker = scheduler_find_worker(scheduler, worker_id);
    if (worker && worker->running_jobs > 0) worker->running_jobs--;
}
```



scheduler.h:
```
#ifndef SCHEDULER_H
#define SCHEDULER_H

#include <pthread.h>
#include "jobs.h"

#define MAX_WORKERS 32

typedef struct {
    int id, socket_fd, capacity, running_jobs, connected;
    pthread_mutex_t send_lock;
} Worker;

typedef struct {
    Worker workers[MAX_WORKERS];
    int last_worker_id;
} Scheduler;

/* Init/destroy before/after all connection threads. Every other call requires
 * the server's table_lock. send_lock covers socket writes, outside table_lock.
 * Entries never move; IDs never repeat even when a disconnected slot is reused.
 */
int scheduler_init(Scheduler *scheduler);
void scheduler_destroy(Scheduler *scheduler);
Worker *scheduler_add_worker(Scheduler *scheduler, int fd, int capacity);
Worker *scheduler_find_worker(Scheduler *scheduler, int id);
void scheduler_remove_worker(Scheduler *scheduler, int id);
Job *scheduler_next_job(const Jobs *jobs);
Worker *scheduler_next_worker(Scheduler *scheduler);
/* 1: slot reserved and job RUNNING; 0: no pair; -1: transition failed. */
int scheduler_reserve(Scheduler *scheduler, Jobs *jobs, Job **job, Worker **worker);
void scheduler_release(Scheduler *scheduler, int worker_id);

#endif
```
