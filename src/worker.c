#define _GNU_SOURCE
#include <stdio.h>
#include <stdlib.h>
#include <limits.h>
#include "net_utils.h"
#include <unistd.h>
#include <string.h>
#include "runner.h"
#include "resources.h"
#include <pthread.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <signal.h>
#include <stdatomic.h>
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
/* Set by the signal handler, read by other threads: must be a lock-free atomic. */
static atomic_int stop_requested;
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
    if (resources_init_worker() == -1) { perror("worker: resources"); return EXIT_FAILURE; }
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
