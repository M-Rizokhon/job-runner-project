#define _GNU_SOURCE
#include <unistd.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/wait.h>
#include <errno.h>
#include <fcntl.h>
#include <signal.h>
#include <poll.h>
#include <time.h>
#include <sys/prctl.h>
#include "runner.h"

extern char **environ;

int runner_control_init(RunnerControl *control)
{
    control->pid = 0;
    control->reason = RUN_STOP_NONE;
    int error = pthread_mutex_init(&control->lock, NULL);
    if (error) { errno = error; return -1; }
    return 0;
}

void runner_control_destroy(RunnerControl *control)
{
    pthread_mutex_destroy(&control->lock);
}

void runner_request_stop(RunnerControl *control, RunnerStop reason)
{
    pthread_mutex_lock(&control->lock);
    if (control->reason == RUN_STOP_NONE) control->reason = reason;
    if (control->pid > 0) (void)kill(-control->pid, SIGKILL);
    pthread_mutex_unlock(&control->lock);
}

static double monotonic_time(void)
{
    struct timespec value;
    if (clock_gettime(CLOCK_MONOTONIC, &value) == -1) return -1;
    return (double)value.tv_sec + (double)value.tv_nsec / 1000000000.0;
}

/* The sole fork site. The child uses only async-signal-safe operations before exec. */
struct job_result run_job_controlled(const char *command, long timeout,
                                     RunnerControl *provided)
{
    struct job_result result = { .kind = JOB_ERROR };
    RunnerControl local;
    RunnerControl *control = provided ? provided : &local;
    if (!provided && runner_control_init(control) == -1) return result;
    /* Adopt orphaned members of our job groups so killed shells leave no zombies. */
    if (prctl(PR_SET_CHILD_SUBREAPER, 1) == -1) goto finished;
    int fds[2];
    if (pipe2(fds, O_CLOEXEC) == -1) goto finished;
    int flags = fcntl(fds[0], F_GETFL);
    if (flags == -1 || fcntl(fds[0], F_SETFL, flags | O_NONBLOCK) == -1) {
        close(fds[0]); close(fds[1]); goto finished;
    }
    double started = monotonic_time();
    if (started < 0) { close(fds[0]); close(fds[1]); goto finished; }
    pid_t parent = getpid();
    pid_t pid = fork();
    if (pid == -1) { close(fds[0]); close(fds[1]); goto finished; }
    if (pid == 0) {
        if (setpgid(0, 0) == -1 || prctl(PR_SET_PDEATHSIG, SIGKILL) == -1 ||
            getppid() != parent) _exit(127);
        sigset_t empty;
        sigemptyset(&empty);
        (void)sigprocmask(SIG_SETMASK, &empty, NULL);
        if (dup2(fds[1], STDOUT_FILENO) == -1 || dup2(fds[1], STDERR_FILENO) == -1) {
            static const char message[] = "runner: dup2 failed\n";
            (void)write(STDERR_FILENO, message, sizeof message - 1);
            _exit(127);
        }
        close(fds[0]); close(fds[1]);
        char *const arguments[] = { "sh", "-c", (char *)command, NULL };
        execve("/bin/sh", arguments, environ);
        static const char message[] = "runner: exec failed\n";
        (void)write(STDERR_FILENO, message, sizeof message - 1);
        _exit(127);
    }
    (void)setpgid(pid, pid);
    close(fds[1]);
    pthread_mutex_lock(&control->lock);
    control->pid = pid;
    if (control->reason != RUN_STOP_NONE) (void)kill(-pid, SIGKILL);
    pthread_mutex_unlock(&control->lock);

    int eof = 0, exited = 0, io_error = 0;
    double stop_started = -1;
    while (!eof || !exited) {
        double now = monotonic_time();
        if (now < 0) {
            io_error = 1;
            runner_request_stop(control, RUN_STOP_ERROR);
        } else if (timeout > 0 && now - started >= (double)timeout) {
            runner_request_stop(control, RUN_STOP_TIMEOUT);
        }
        pthread_mutex_lock(&control->lock);
        RunnerStop reason = control->reason;
        pthread_mutex_unlock(&control->lock);
        if (reason != RUN_STOP_NONE && stop_started < 0) stop_started = now;

        /* Bound each drain pass so a continuously-writing job cannot hide its deadline. */
        for (int reads = 0; !eof && reads < 32; reads++) {
            char chunk[4096];
            ssize_t n = read(fds[0], chunk, sizeof chunk);
            if (n > 0) {
                size_t room = sizeof result.output - result.output_len;
                size_t take = (size_t)n < room ? (size_t)n : room;
                memcpy(result.output + result.output_len, chunk, take);
                result.output_len += take;
            } else if (n == 0) eof = 1;
            else if (errno == EINTR) continue;
            else if (errno == EAGAIN || errno == EWOULDBLOCK) break;
            else {
                io_error = 1;
                eof = 1;
                runner_request_stop(control, RUN_STOP_ERROR);
            }
        }
        siginfo_t info = {0};
        /* WNOWAIT keeps the PID reserved until the group/output is finished. */
        if (waitid(P_PID, (id_t)pid, &info, WEXITED | WNOHANG | WNOWAIT) == 0)
            exited = info.si_pid == pid;
        else if (errno != EINTR) { io_error = 1; exited = 1; }
        if (eof && exited) break;
        /* Escaped descendants must not keep a killed job's pipe open forever. */
        if (reason != RUN_STOP_NONE && stop_started >= 0 && now - stop_started >= 0.5)
            eof = 1;
        struct pollfd descriptor = { .fd = eof ? -1 : fds[0], .events = POLLIN };
        if (poll(&descriptor, 1, 25) == -1 && errno != EINTR) {
            io_error = 1;
            runner_request_stop(control, RUN_STOP_ERROR);
        }
    }
    close(fds[0]);
    int status;
    pthread_mutex_lock(&control->lock);
    /* The leader is still waitable: its PID cannot be reused while we clean its group. */
    if (exited && !io_error) (void)kill(-pid, SIGKILL);
    pid_t waited;
    do { waited = waitpid(pid, &status, 0); } while (waited == -1 && errno == EINTR);
    control->pid = 0; /* Clear atomically with reap: cancellation cannot hit a reused PID. */
    RunnerStop reason = control->reason;
    pthread_mutex_unlock(&control->lock);
    double reap_deadline = monotonic_time() + 0.5;
    for (;;) {
        int descendant_status;
        pid_t descendant = waitpid(-pid, &descendant_status, WNOHANG);
        if (descendant > 0 || (descendant == -1 && errno == EINTR)) continue;
        if (descendant == -1 || monotonic_time() >= reap_deadline) break;
        (void)poll(NULL, 0, 5);
    }
    if (reason == RUN_STOP_TIMEOUT) result.kind = JOB_KILLED_TIMEOUT;
    else if (reason == RUN_STOP_CANCEL) result.kind = JOB_CANCELLED;
    else if (reason == RUN_STOP_SIGNAL) { result.kind = JOB_KILLED_SIGNAL; result.num = SIGKILL; }
    else if (reason == RUN_STOP_ERROR || waited == -1 || io_error) result.kind = JOB_ERROR;
    else if (WIFEXITED(status)) { result.kind = JOB_DONE; result.num = WEXITSTATUS(status); }
    else if (WIFSIGNALED(status)) { result.kind = JOB_KILLED_SIGNAL; result.num = WTERMSIG(status); }
finished:
    if (!provided) runner_control_destroy(control);
    return result;
}

struct job_result run_job(const char *command)
{
    return run_job_controlled(command, 0, NULL);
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

