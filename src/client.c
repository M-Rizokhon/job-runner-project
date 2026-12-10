#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <sys/socket.h>
#include <arpa/inet.h>
#include "net_utils.h"

#define LINE_BUFFER_SIZE 4096

static int usage(const char* program) {
    fprintf(stderr,
            "Usage: %s <host> <port> submit \"<command>\" "
            "<timeout> [priority]\n",
            program);
    return EXIT_FAILURE;
}

static int read_reply(int fd)
{
    char line[LINE_BUFFER_SIZE];
    ssize_t n = read_line(fd, line, sizeof line);

    if (n == 0) {
        fprintf(stderr, "client: server closed before replying\n");
        return EXIT_FAILURE;
    }

    if (n == -1) {
        perror("client: read_line");
        return EXIT_FAILURE;
    }

    /* Reject embedded NUL bytes before treating the reply as a string. */
    if (memchr(line, '\0', (size_t)n) != NULL) {
        fprintf(stderr, "client: malformed reply\n");
        return EXIT_FAILURE;
    }

    /* Remove the trailing newline and optional carriage return. */
    line[--n] = '\0';

    if (n > 0 && line[n - 1] == '\r') {
        line[--n] = '\0';
    }

    /* Split "0 T12-1" into "0" and "T12-1". */
    char *rest = strchr(line, ' ');

    if (rest == NULL) {
        fprintf(stderr, "client: malformed reply\n");
        return EXIT_FAILURE;
    }

    *rest = '\0';
    rest++;

    long code;

    /*
     * Require a nonempty decimal status and a nonempty message.
     * Process exit codes must fit in the range 0..255.
     */
    if (line[0] == '\0' ||
        strspn(line, "0123456789") != strlen(line) ||
        parse_long(line, &code) != 0 ||
        code < 0 || code > 255 ||
        rest[0] == '\0') {
        fprintf(stderr, "client: malformed reply\n");
        return EXIT_FAILURE;
    }

    puts(rest);
    return (int)code;
}


int main(int argc, char *argv[])
{
    if (argc < 4) {
        return usage(argv[0]);
    }

    const char *host = argv[1];
    const char *action = argv[3];

    long port_value;

    if (parse_long(argv[2], &port_value) != 0 ||
        port_value < 1 || port_value > 65535) {
        return usage(argv[0]);
    }

    int port = (int)port_value;

    char request[LINE_BUFFER_SIZE];
    int length;

    if (strcmp(action, "submit") == 0) {
        if (argc != 6 && argc != 7) {
            return usage(argv[0]);
        }

        const char *command = argv[4];
        long timeout;
        long priority = 0;

        if (parse_long(argv[5], &timeout) != 0 || timeout < 1) {
            return usage(argv[0]);
        }

        if (argc == 7 &&
            (parse_long(argv[6], &priority) != 0 ||
             priority < 0 || priority > 9)) {
            return usage(argv[0]);
        }

        if (strchr(command, '\n') != NULL) {
            fprintf(stderr, "client: command must not contain a newline\n");
            return EXIT_FAILURE;
        }

        length = snprintf(request, sizeof request,
                          "SUBMIT %ld %ld %s\n",
                          timeout, priority, command);
    } else {
        /* Add separate status, cancel, and fetch branches here later. */
        return usage(argv[0]);
    }

    /*
     * snprintf returns the length it wanted to write, excluding '\0'.
     * A result >= sizeof request means the message was truncated.
     */
    if (length < 0 || (size_t)length >= sizeof request) {
        fprintf(stderr, "client: request line too long\n");
        return EXIT_FAILURE;
    }

    int fd = connect_to(host, port);

    if (fd == -1) {
        fprintf(stderr, "client: cannot connect to %s:%d\n", host, port);
        return 3;
    }

    if (send_all(fd, request, (size_t)length) == -1) {
        perror("client: send_all");
        close(fd);
        return EXIT_FAILURE;
    }

    int result = read_reply(fd);

    close(fd);
    return result;
}