#include <stdio.h>
#include <stdlib.h>
#include <unistd.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <string.h>
#include <errno.h>
#include <limits.h>
#include "net_utils.h"
#include "job.h"
#include "scheduler/scheduler.h"
#include <poll.h>
#include <signal.h>



#define SERVER_LINE_SIZE 4096
#define MAX_JOBS 128

static struct scheduler_worker workers[MAX_WORKERS];

enum server_job_state {
    STATE_NEW,
    STATE_QUEUED,
    STATE_RUNNING,
    STATE_DONE,
    STATE_TIMEOUT,
    STATE_SIGNAL,
    STATE_CANCELLED,
    STATE_ERROR
};

struct server_job {
    char id[64];
    int worker_index;
    time_t arrival_time;
    long timeout;
    int priority;
    char command[SERVER_LINE_SIZE];
    enum server_job_state state;
    char status[64];
    int result_num;
    char output[JOB_OUTPUT_MAX];
    size_t output_len;
};

static struct server_job jobs[MAX_JOBS];
static size_t job_count = 0;

// All explicit changes to a job's state go through this function. 
static void set_state(struct server_job *job, enum server_job_state state)
{
    /* Phase 2 can add journal recording here. */
    job->state = state;

    const char *text = "NEW";

    switch (state) {
    case STATE_NEW:
        text = "NEW";
        break;
    case STATE_QUEUED:
        text = "QUEUED";
        break;
    case STATE_RUNNING:
        text = "RUNNING";
        break;
    case STATE_DONE:
        snprintf(job->status, sizeof job->status,
                 "DONE %d", job->result_num);
        return;
    case STATE_TIMEOUT:
        text = "KILLED TIMEOUT";
        break;
    case STATE_SIGNAL:
        snprintf(job->status, sizeof job->status,
                 "KILLED SIGNAL %d", job->result_num);
        return;
    case STATE_CANCELLED:
        text = "CANCELLED";
        break;
    case STATE_ERROR:
        text = "ERROR";
        break;
    }

    snprintf(job->status, sizeof job->status, "%s", text);
}

static void disconnect_worker(int index)
{
    int fd = workers[index].socket_fd;
    close(fd);
    scheduler_remove_worker(workers, MAX_WORKERS, fd);
    for (size_t i = 0; i < job_count; i++) {
        if (jobs[i].state == STATE_RUNNING && jobs[i].worker_index == index) {
            jobs[i].worker_index = -1;
            jobs[i].output_len = 0;
            jobs[i].result_num = 0;
            set_state(&jobs[i], STATE_QUEUED);
        }
    }
}

static void receive_result(int index)
{
    int worker_fd = workers[index].socket_fd;
    struct server_job *job = NULL;
    char header[SERVER_LINE_SIZE];
    ssize_t n = read_line(worker_fd, header, sizeof header);

    if (n == 0) {
        fprintf(stderr, "server: worker closed before RESULT\n");
        goto lost_worker;
    }

    if (n == -1) {
        perror("server: reading RESULT header");
        goto lost_worker;
    }

    if (memchr(header, '\0', (size_t)n) != NULL) {
        goto bad_result;
    }

    header[--n] = '\0';
    if (n > 0 && header[n - 1] == '\r') {
        header[--n] = '\0';
    }

    /* Require exactly RESULT <id> <kind> <num> <len>. */
    char *fields[5];
    char *cursor = header;

    for (int i = 0; i < 5; i++) {
        fields[i] = cursor;
        char *space = strchr(cursor, ' ');

        if (i < 4) {
            if (space == NULL) {
                goto bad_result;
            }
            *space = '\0';
            cursor = space + 1;
        } else if (space != NULL) {
            goto bad_result;
        }

        if (fields[i][0] == '\0') {
            goto bad_result;
        }
    }

    for (size_t i = 0; i < job_count; i++) {
        if (jobs[i].state == STATE_RUNNING && jobs[i].worker_index == index &&
            strcmp(fields[1], jobs[i].id) == 0) {
            job = &jobs[i];
            break;
        }
    }
    if (strcmp(fields[0], "RESULT") != 0 || job == NULL) {
        goto bad_result;
    }

    long num;
    long body_length;

    if (strspn(fields[3], "0123456789") != strlen(fields[3]) ||
        strspn(fields[4], "0123456789") != strlen(fields[4]) ||
        parse_long(fields[3], &num) != 0 || num < 0 || num > INT_MAX ||
        parse_long(fields[4], &body_length) != 0 ||
        body_length < 0 || body_length > JOB_OUTPUT_MAX) {
        goto bad_result;
    }

    enum server_job_state final_state;

    if (strcmp(fields[2], "DONE") == 0 && num <= 255) {
        final_state = STATE_DONE;
    } else if (strcmp(fields[2], "TIMEOUT") == 0 && num == 0) {
        final_state = STATE_TIMEOUT;
    } else if (strcmp(fields[2], "SIGNAL") == 0 && num > 0) {
        final_state = STATE_SIGNAL;
    } else if (strcmp(fields[2], "CANCELLED") == 0 && num == 0) {
        final_state = STATE_CANCELLED;
    } else if (strcmp(fields[2], "ERROR") == 0 && num == 0) {
        final_state = STATE_ERROR;
    } else {
        goto bad_result;
    }

    /* Validate length before reading into the fixed-size job buffer. */
    size_t length = (size_t)body_length;

    if (length > 0) {
        ssize_t received = read_exact(worker_fd, job->output, length);

        if (received == -1) {
            perror("server: reading RESULT body");
            goto lost_worker;
        }
        if (received != (ssize_t)length) {
            fprintf(stderr, "server: worker closed during RESULT body\n");
            goto lost_worker;
        }
    }

    /* Publish the result only after the complete body has arrived. */
    job->result_num = (int)num;
    job->output_len = length;
    set_state(job, final_state);
    job->worker_index = -1;
    scheduler_job_finished(&workers[index]);

    printf("job %s finished: %s\n", job->id, job->status);
    fwrite(job->output, 1, job->output_len, stdout);
    fflush(stdout);
    return;

bad_result:
    fprintf(stderr, "server: malformed RESULT\n");
lost_worker:
    disconnect_worker(index);
}

static void dispatch_pending(void)
{
    for (;;) {
        int w = scheduler_pick_worker(workers, MAX_WORKERS);
        if (w < 0) return;
        struct scheduler_job pending[MAX_JOBS];
        for (size_t i = 0; i < job_count; i++) {
            pending[i].queued = jobs[i].state == STATE_QUEUED;
            pending[i].priority = jobs[i].priority;
            pending[i].arrival_time = jobs[i].arrival_time;
        }
        int j = scheduler_pick_fifo(pending, job_count);
        if (j < 0) return;
        struct server_job *job = &jobs[j];
        char message[SERVER_LINE_SIZE];
        int length = snprintf(message, sizeof message, "RUN %s %ld %s\n",
                              job->id, job->timeout, job->command);
        if (length < 0 || (size_t)length >= sizeof message) {
            set_state(job, STATE_ERROR);
            continue;
        }
        if (send_all(workers[w].socket_fd, message, (size_t)length) == -1) {
            disconnect_worker(w);
            continue;
        }
        scheduler_job_started(&workers[w]);
        job->worker_index = w;
        set_state(job, STATE_RUNNING);
        printf("server: job %s dispatched to worker %d\n", job->id, w);
    }
}

static int reply(int fd, const char* s) {
    return send_all(fd, s, strlen(s));
}



/* Always returns 0: main should close the submitting client's socket. */
static int handle_submit(int fd, char *rest)
{
    if (rest == NULL) {
        reply(fd, "4 ERR bad SUBMIT\n");
        return 0;
    }

    /* Split "<timeout> <priority> <command...>". */
    char *priority_text = strchr(rest, ' ');

    if (priority_text == NULL) {
        reply(fd, "4 ERR bad SUBMIT\n");
        return 0;
    }

    *priority_text = '\0';
    priority_text++;

    char *command = strchr(priority_text, ' ');

    if (command == NULL) {
        reply(fd, "4 ERR bad SUBMIT\n");
        return 0;
    }

    *command = '\0';
    command++;

    long timeout;
    long priority;

    if (parse_long(rest, &timeout) != 0 || timeout < 1 ||
        parse_long(priority_text, &priority) != 0 ||
        priority < 0 || priority > 9 ||
        command[0] == '\0') {
        reply(fd, "4 ERR bad SUBMIT\n");
        return 0;
    }

    if (job_count >= MAX_JOBS) {
        reply(fd, "4 ERR job table full\n");
        return 0;
    }

    struct server_job *job = &jobs[job_count];

    int length = snprintf(job->id, sizeof job->id,
                          "T%ld-%zu",
                          (long)TEAM_NUMBER, job_count + 1);

    if (length < 0 || (size_t)length >= sizeof job->id) {
        reply(fd, "4 ERR cannot generate job ID\n");
        return 0;
    }

    job->worker_index = -1;
    job->arrival_time = time(NULL);
    job->timeout = timeout;
    job->priority = (int)priority;

    /*
     * command is part of handle_connection's 4096-byte line buffer,
     * so it fits in this equally sized destination.
     */
    strcpy(job->command, command);

    set_state(job, STATE_QUEUED);
    job_count++;

    /*
     * Reply first. The ID contains at most 63 characters,
     * so this response fits in 80 bytes.
     */
    char response[80];
    snprintf(response, sizeof response, "0 %s\n", job->id);

    if (reply(fd, response) == -1) {
        perror("server: replying to submitter");
    }

    /*
     * The job has already been accepted. Dispatch it even if the client
     * disconnected before receiving its acknowledgment.
     */
    /* Main loop dispatches queued jobs. */

    return 0;
}


// returns:
//  1: fd was saved as the worker connection; main must leave it open
//  0: fd was not saved; main must close it
static int handle_connection(int fd) {
    char line[4096];
    ssize_t n = read_line(fd, line, sizeof line);

    if (n == 0) {
        printf("server: connection closed without data\n");
        return 0;
    }

    if (n < 0) {
        if (errno == EMSGSIZE) {
            reply(fd, "4 ERR line too long\n");
        } else {
            fprintf(stderr, "server: read_line: %s\n", strerror(errno));
        }
        return 0;
    }

    // strip the trailinf \n and \r 
    while (n > 0 && (line[n - 1] == '\n' || line[n - 1] == '\r'))
        line[--n] = '\0';
    
    // split into first word and the rest
    char* rest = strchr(line, ' ');
    if (rest != NULL) {
        *rest = '\0';    // line is now just the first word
        rest++; 
    }

    if (strcmp(line, "WORKER") == 0) {
        long k;

        if (rest == NULL || parse_long(rest, &k) != 0 ||
            k < 1 || k > MAX_WORKER_K) {
            reply(fd, "4 ERR bad K\n");
            return 0;
        }

        if (scheduler_add_worker(workers, MAX_WORKERS, fd, (int)k) < 0) {
            reply(fd, "4 ERR worker table full\n");
            return 0;
        }
        printf("server: worker connected, K=%ld\n", k);

        return 1;
    } else if (strcmp(line, "SUBMIT") == 0) {
        return handle_submit(fd, rest);
    } else if (strcmp(line, "STATUS") == 0 ||
               strcmp(line, "CANCEL") == 0 ||
               strcmp(line, "FETCH") == 0) {
        printf("server: a client sent %s\n", line);
    } else {
        reply(fd, "4 ERR unknown command\n");
    }


    return 0;
}









int main(int argc, char* argv[]) {
    // force line buffered stdout
    setvbuf(stdout, NULL, _IOLBF, 0);

    // extract the port number
    if (argc != 2) {
        fprintf(stderr, "Usage: %s <port>\n", argv[0]);
        return EXIT_FAILURE;
    }


    // parse the port number
    long v;
    if (parse_long(argv[1], &v) != 0 || v < 1 || v > 65535) {
        fprintf(stderr, "invalid port\n");
        return EXIT_FAILURE;
    }

    int port = (int)v;

    // create a socket
    int server_fd = socket(AF_INET, SOCK_STREAM, 0);
    if (server_fd == -1) {
        perror("socket");
        return EXIT_FAILURE;
    }

    // allow convenient server restart
    // (no dead servers occupying ports)
    int opt = 1;
    if (setsockopt(server_fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt)) == -1) {
        perror("setsockopt");
        close(server_fd);
        return EXIT_FAILURE;
    }

    // configure address
    struct sockaddr_in addr = {0};

    addr.sin_family = AF_INET;
    addr.sin_port = htons(port);
    addr.sin_addr.s_addr = htonl(INADDR_ANY);


    // bind socket
    if (bind(server_fd, (struct sockaddr*)&addr, sizeof(addr)) == -1) {
        perror("bind");
        close(server_fd);
        return EXIT_FAILURE;
    }


    // listen for connections
    if (listen(server_fd, SOMAXCONN) == -1) {
        perror("listen");
        close(server_fd);
        exit(EXIT_FAILURE);
    }

    printf("server: listening on port %d\n", port);

    signal(SIGPIPE, SIG_IGN);
    scheduler_init_workers(workers, MAX_WORKERS);
    while (1) {
        dispatch_pending();
        struct pollfd fds[MAX_WORKERS + 1];
        fds[0] = (struct pollfd){.fd = server_fd, .events = POLLIN};
        for (int i = 0; i < MAX_WORKERS; i++) {
            fds[i + 1] = (struct pollfd){
                .fd = workers[i].connected ? workers[i].socket_fd : -1,
                .events = POLLIN
            };
        }
        if (poll(fds, MAX_WORKERS + 1, -1) < 0) {
            if (errno == EINTR) continue;
            perror("poll");
            break;
        }
        for (int i = 0; i < MAX_WORKERS; i++) {
            if (fds[i + 1].revents & POLLIN)
                receive_result(i);
            else if (fds[i + 1].revents & (POLLHUP | POLLERR | POLLNVAL))
                disconnect_worker(i);
        }
        if (fds[0].revents & POLLIN) {
            int fd = accept(server_fd, NULL, NULL);
            if (fd >= 0 && !handle_connection(fd)) close(fd);
        }
    }

    close(server_fd);
    return EXIT_FAILURE;

}









