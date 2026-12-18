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
