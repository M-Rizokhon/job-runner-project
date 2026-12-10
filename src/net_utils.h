#ifndef NET_UTILS_H
#define NET_UTILS_H

#include <stddef.h>
#include <sys/types.h>

int send_all(int fd, const void* buf, size_t len);
ssize_t read_exact(int fd, void* buf, size_t n);
ssize_t read_line(int fd, char* buf, size_t maxlen);
int connect_to(const char* host, int port);
int parse_long(const char* s, long* out);
#define MAX_WORKER_K 1024
#define TEAM_NUMBER 5

#endif



