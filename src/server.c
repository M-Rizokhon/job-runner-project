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
#include <stdatomic.h>
#include "net_utils.h"
#include "jobs.h"
#include "scheduler.h"
#include "persistence.h"
#include "journal.h"
#include "resources.h"
#include <sys/time.h>
#include <time.h>

typedef struct Connection {
    int fd;
    struct Connection *next;
} Connection;

static Connection *connections;
static size_t connection_count;
static pthread_cond_t connections_changed = PTHREAD_COND_INITIALIZER;
/* Set by the signal handler, read by other threads: must be a lock-free atomic. */
static atomic_int stop_requested;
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
/* Used with table_lock. Rung whenever a RUNNING job may have stopped. */
static pthread_cond_t job_stopped = PTHREAD_COND_INITIALIZER;
#define CANCEL_WAIT_SECONDS 5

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
    pthread_cond_broadcast(&job_stopped);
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
        pthread_cond_broadcast(&job_stopped);
    }
    pthread_mutex_unlock(&table_lock);
    if (temporary[0]) unlink(temporary);
    if (status[0]) {
        flockfile(stdout);
        printf("job %s finished: %s\n", snapshot.id, strchr(status, ' ') + 1);
        fwrite(output, 1, (size_t)body_length, stdout);
        /* Only the human log gets a separator; saved/FETCH bytes stay exact. */
        if (body_length > 0 && output[body_length - 1] != '\n') putchar('\n');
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
    printf("server: job %s accepted\n", job_id);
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
    pthread_mutex_lock(&table_lock);
    if (sent == -1) lose_worker(worker_id);
    /* Never sleep holding dispatch_lock: other clients must still be served. */
    pthread_mutex_unlock(&dispatch_lock);

    /* Answer only after the job has really stopped, so that a STATUS sent right
     * after this reply cannot still say RUNNING. cond_wait gives table_lock back
     * while it sleeps. The time limit protects us from a worker that hangs.
     */
    struct timespec limit;
    clock_gettime(CLOCK_REALTIME, &limit);
    limit.tv_sec += CANCEL_WAIT_SECONDS;
    int wait_error = 0;
    while (job->state == JOB_STATE_RUNNING && job->cancel_requested && wait_error == 0)
        wait_error = pthread_cond_timedwait(&job_stopped, &table_lock, &limit);
    int cancelled = job->state == JOB_STATE_CANCELLED;
    pthread_mutex_unlock(&table_lock);

    if (cancelled) reply_id_message(fd, 0, id, "CANCELLED");
    else reply(fd, "4 ERR cancel not confirmed\n");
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
    /* Log outside table_lock so a slow log sink does not hold up table readers. */
    printf("server: client connected, fd=%d\n", connection->fd);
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
    if (resources_init_server() == -1) {
        perror("server: resources");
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
    if (persistence_open(&jobs) == -1) { perror("server: jobs.log"); goto cleanup; }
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
    persistence_close();
    jobs_destroy(&jobs);
    if (signal_pipe[0] != -1) close(signal_pipe[0]);
    if (signal_pipe[1] != -1) close(signal_pipe[1]);
    return exit_code;
}
