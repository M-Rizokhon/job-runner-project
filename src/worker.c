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





