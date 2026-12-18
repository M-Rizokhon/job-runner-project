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
#include "net_utils.h"
#include "jobs.h"

#define MAX_WORKERS 32

typedef struct {
    int id, socket_fd, capacity, running_jobs, connected;
    pthread_mutex_t send_lock;
} Worker;

static Jobs jobs;
static Worker workers[MAX_WORKERS];
static int next_worker_id;
/* Protects jobs, all worker fields except send_lock, and dispatch reservations.
 * Never hold this mutex across recv/read_line/read_exact or a FETCH file read.
 * Job objects and immutable request fields remain alive until server shutdown.
 */
static pthread_mutex_t table_lock = PTHREAD_MUTEX_INITIALIZER;

static int reply(int fd, const char *text)
{
    return send_all(fd, text, strlen(text));
}

/* Caller holds table_lock. */
static Worker *find_worker(int id)
{
    for (int i = 0; i < MAX_WORKERS; i++)
        if (workers[i].connected && workers[i].id == id) return &workers[i];
    return NULL;
}

/* Caller holds table_lock; the connection thread alone closes its original fd. */
static void lose_worker(int id)
{
    Worker *worker = find_worker(id);
    if (worker == NULL) return;
    shutdown(worker->socket_fd, SHUT_RDWR);
    worker->connected = 0;
    worker->socket_fd = -1;
    worker->running_jobs = 0;
    for (size_t i = 0; i < jobs.count; i++) {
        Job *job = jobs.items[i];
        if (job->state == JOB_STATE_RUNNING && job->worker_id == id) {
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
    pthread_mutex_unlock(&table_lock);
    if (!matches) goto bad_result;

    unsigned char output[JOB_OUTPUT_MAX];
    if (body_length > 0 && read_exact(fd, output, (size_t)body_length) != body_length)
        return -1;
    char temporary[128] = "";
    int saved_output = state != JOB_STATE_QUEUED &&
        prepare_output(job, output, (size_t)body_length, temporary) == 0;
    if (state != JOB_STATE_QUEUED && !saved_output) perror("server: saving output");

    char status[128] = "";
    pthread_mutex_lock(&table_lock);
    Worker *worker = find_worker(worker_id);
    if (worker && job->state == JOB_STATE_RUNNING && job->worker_id == worker_id) {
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
        if (worker->running_jobs > 0) worker->running_jobs--;
    }
    pthread_mutex_unlock(&table_lock);
    if (temporary[0]) unlink(temporary);
    if (status[0]) {
        flockfile(stdout);
        printf("job %s finished: %s\n", job->id, strchr(status, ' ') + 1);
        fwrite(output, 1, (size_t)body_length, stdout);
        fflush(stdout);
        funlockfile(stdout);
    }
    return 0;
bad_result:
    fprintf(stderr, "server: malformed RESULT from worker %d\n", worker_id);
    return -1;
}

/* Milestone 1: reserve one slot per worker; FIFO scheduling follows next. */
static void dispatch_job(Job *job)
{
    pthread_mutex_lock(&table_lock);
    Worker *worker = NULL;
    for (int i = 0; i < MAX_WORKERS; i++)
        if (workers[i].connected && workers[i].running_jobs == 0) {
            worker = &workers[i];
            break;
        }
    if (worker == NULL || job->state != JOB_STATE_QUEUED) {
        pthread_mutex_unlock(&table_lock);
        printf("server: job %s queued: no worker connected\n", job->id);
        return;
    }
    int id = worker->id;
    int fd = fcntl(worker->socket_fd, F_DUPFD_CLOEXEC, 0);
    JobStateData assignment = { .worker_id = id };
    if (fd == -1 || set_state(job, JOB_STATE_RUNNING, &assignment) == -1) {
        if (fd != -1) close(fd);
        pthread_mutex_unlock(&table_lock);
        return;
    }
    worker->running_jobs++;
    pthread_mutex_unlock(&table_lock);
    char message[PROTOCOL_LINE_SIZE];
    int length = snprintf(message, sizeof message, "RUN %s %ld %s\n",
                          job->id, job->timeout, job->command);
    pthread_mutex_lock(&worker->send_lock);
    int sent = length > 0 && (size_t)length < sizeof message &&
               send_all(fd, message, (size_t)length) == 0;
    pthread_mutex_unlock(&worker->send_lock);
    close(fd);
    if (!sent) {
        pthread_mutex_lock(&table_lock);
        lose_worker(id);
        pthread_mutex_unlock(&table_lock);
    } else printf("server: job %s dispatched, worker=%d\n", job->id, id);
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
    pthread_mutex_lock(&table_lock);
    Job *job = create_job(&jobs, command, timeout, (int)priority);
    pthread_mutex_unlock(&table_lock);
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
        reply_id_message(fd, 1, job->id, "NOT FINISHED");
        return;
    }
    char path[128];
    snprintf(path, sizeof path, "out/%s", job->id);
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
        pthread_mutex_lock(&table_lock);
        Worker *worker = NULL;
        for (int i = 0; i < MAX_WORKERS; i++)
            if (!workers[i].connected) { worker = &workers[i]; break; }
        if (worker == NULL || next_worker_id == INT_MAX) {
            pthread_mutex_unlock(&table_lock);
            reply(fd, "4 ERR too many workers\n");
            return 0;
        }
        int id = ++next_worker_id;
        worker->id = id;
        worker->socket_fd = fd;
        worker->capacity = (int)k;
        worker->running_jobs = 0;
        worker->connected = 1;
        pthread_mutex_unlock(&table_lock);
        printf("server: worker connected, K=%ld\n", k);
        while (receive_result(fd, id) == 0) {}
        pthread_mutex_lock(&table_lock);
        lose_worker(id);
        pthread_mutex_unlock(&table_lock);
        return 0;
    }
    if (strcmp(line, "SUBMIT") == 0) handle_submit(fd, rest);
    else if (strcmp(line, "STATUS") == 0) handle_status(fd, rest);
    else if (strcmp(line, "FETCH") == 0) handle_fetch(fd, rest);
    else if (strcmp(line, "CANCEL") == 0) reply(fd, "4 ERR not implemented\n");
    else reply(fd, "4 ERR unknown command\n");
    return 0;
}

static void *connection_thread(void *argument)
{
    int fd = *(int *)argument;
    free(argument);
    handle_connection(fd);
    close(fd);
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
    for (int i = 0; i < MAX_WORKERS; i++)
        if (pthread_mutex_init(&workers[i].send_lock, NULL) != 0) return EXIT_FAILURE;
    int server_fd = socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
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
        int client_fd = accept4(server_fd, NULL, NULL, SOCK_CLOEXEC);
        if (client_fd == -1) {
            if (errno == EINTR || errno == ECONNABORTED) continue;
            perror("accept");
            sleep(1);
            continue;
        }
        int *argument = malloc(sizeof *argument);
        if (argument == NULL) { close(client_fd); continue; }
        *argument = client_fd;
        pthread_t thread;
        int error = pthread_create(&thread, NULL, connection_thread, argument);
        if (error != 0) {
            fprintf(stderr, "server: pthread_create: %s\n", strerror(error));
            free(argument);
            close(client_fd);
        } else pthread_detach(thread);
    }
}
