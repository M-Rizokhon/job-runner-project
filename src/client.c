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
