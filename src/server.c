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
