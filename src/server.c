#include <stdio.h>
#include <stdlib.h>
#include <unistd.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <string.h>
#include <errno.h>
#include "net_utils.h"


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



static int reply(int fd, const char* s) {
    return send_all(fd, s, strlen(s));
}

static void handle_connection(int fd) {
    char line[4096];
    ssize_t n = read_line(fd, line, sizeof line);

    if (n == 0) {
        printf("server: connection closed without data\n");
        return;
    }

    if (n < 0) {
        if (errno == EMSGSIZE) {
            reply(fd, "4 ERR line too long\n");
        } else {
            fprintf(stderr, "server: read_line: %s\n", strerror(errno));
        }
        return;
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
        printf("server: a worker connected\n");
    } else if (strcmp(line, "SUBMIT") == 0 || strcmp(line, "STATUS") == 0 ||
               strcmp(line, "CANCEL") == 0 || strcmp(line, "FETCH") == 0) {
        printf("server: a client sent %s\n", line);
    } else {
        reply(fd, "4 ERR unknown command\n");
    }
}









int main(int argc, char* argv[]) {
    // force line buffered stdout
    setvbuf(stdout, NULL, _IOLBF, 0);

    // extract the port number
    if (argc < 2) {
        fprintf(stderr, "Usage: %s <port>\n", argv[0]);
        exit(EXIT_FAILURE);
    }


    // parse the port number
    long v;
    if (parse_long(argv[1], &v) != 0 || v < 1 || v > 65535) {
        fprintf(stderr, "invalid port\n");
        return 1;
    }

    int port = v;


    // create a socket
    int server_fd = socket(AF_INET, SOCK_STREAM, 0);
    if (server_fd == -1) {
        perror("socket");
        exit(EXIT_FAILURE);
    }

    // allow convenient server restart
    // (no dead servers occupying ports)
    int opt = 1;
    if (setsockopt(server_fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt)) < 0) {
        perror("setsockopt");
        close(server_fd);
        exit(EXIT_FAILURE);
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
        exit(EXIT_FAILURE);
    }


    // listen for connections
    if (listen(server_fd, SOMAXCONN) == -1) {
        perror("listen");
        close(server_fd);
        exit(EXIT_FAILURE);
    }

    printf("server: listening on port %d\n", port);

    // the first simple version: queue
    while (1) {
        // accept a client
        int client_fd = accept(server_fd, NULL, NULL);
        if (client_fd == -1) {
            if (errno == EINTR || errno == ECONNABORTED)
                continue;                    // harmless, just try again
            perror("accept");
            sleep(1);                        // e.g. EMFILE: don't spin at full speed
            continue;
        }   
        
        handle_connection(client_fd);
        close(client_fd);
    }

    close(server_fd);
    

    return 0;
}









