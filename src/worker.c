#include <unistd.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/wait.h>
#include <errno.h>
#include "job.h"



struct job_result run_job(const char* command) {
    struct job_result res;
    res.num = 0;   // 0 by default
    res.kind = JOB_ERROR;
    res.output_len = 0;

    int fds[2];
    if (pipe(fds) == -1) {
        perror("pipe");
        return res;
    }

    pid_t pid = fork();

    if (pid < 0) {
        perror("fork");
        close(fds[0]);
        close(fds[1]);
        return res;
    } else if (pid == 0) {
        if (dup2(fds[1], STDOUT_FILENO) == -1 || dup2(fds[1], STDERR_FILENO) == -1) {
            perror("dup2");
            _exit(127);
        }
        close(fds[0]);
        close(fds[1]);   
        execl("/bin/sh", "sh", "-c", command, (char*)NULL);

        perror("execl");
        _exit(127);
    } else {
        close(fds[1]);
        char chunk[4096];
        
        for (;;) {
            ssize_t n = read(fds[0], chunk, sizeof chunk);

            if (n > 0) {
                size_t room = sizeof res.output - res.output_len;
                size_t take = (size_t)n < room ? (size_t)n : room;
                memcpy(res.output + res.output_len, chunk, take);
                res.output_len += take;
            } else if (n == 0) {
                break;
            } else if (errno == EINTR) {
                continue;
            } else {
                perror("read");
                break;
            }
        }

        close(fds[0]);




        int status;
        pid_t r;
        do {
            r = waitpid(pid, &status, 0);
        } while (r < 0 && errno == EINTR);


        if (r < 0) {
            res.kind = JOB_ERROR;
        } else if (WIFEXITED(status)) {
            res.kind = JOB_DONE;
            res.num = WEXITSTATUS(status);
        } else if (WIFSIGNALED(status)) {
            res.kind = JOB_KILLED_SIGNAL;
            res.num = WTERMSIG(status);
        }
    }

    return res;

}


void result_to_string(const struct job_result* res, char* buf, size_t size) {
    switch(res->kind) {
    case JOB_DONE:
        snprintf(buf, size, "DONE %d", res->num);
        return;
    
    case JOB_KILLED_TIMEOUT:
        snprintf(buf, size, "KILLED TIMEOUT");
        return;
    
    case JOB_KILLED_SIGNAL:
        snprintf(buf, size, "KILLED SIGNAL %d", res->num);
        return;
    
    case JOB_CANCELLED:
        snprintf(buf, size, "CANCELLED");
        return;
    
    case JOB_ERROR:
        snprintf(buf, size, "ERROR");
        return;
    }

    snprintf(buf, size, "ERROR");
}



int main(int argc, char* argv[]) {  
    if (argc <= 1) return 0;

    const char* command = argv[1];
    struct job_result res = run_job(command);

    fwrite(res.output, 1, res.output_len, stdout);

    char buf[100];
    result_to_string(&res, buf, sizeof buf);
    printf("%s\n", buf);
    

    return 0;
}






