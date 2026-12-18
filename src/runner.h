#ifndef RUNNER_H
#define RUNNER_H

#include <stddef.h>
#include <pthread.h>
#include <sys/types.h>

#include "config.h"

enum job_kind { JOB_DONE, JOB_KILLED_TIMEOUT, JOB_KILLED_SIGNAL, JOB_CANCELLED, JOB_ERROR };

struct job_result {
    enum job_kind kind;
    int num;                        // exit code (DONE) or signal number (KILLED_SIGNAL), else 0
    char output[JOB_OUTPUT_MAX];    // captured stdout+stderr, NOT null-terminated
    size_t output_len;              // number of valid bytes in output
};

struct job_result run_job(const char *command);
typedef enum {
    RUN_STOP_NONE, RUN_STOP_TIMEOUT, RUN_STOP_CANCEL, RUN_STOP_SIGNAL, RUN_STOP_ERROR
} RunnerStop;

typedef struct {
    pthread_mutex_t lock;
    pid_t pid;
    RunnerStop reason;
} RunnerControl;

int runner_control_init(RunnerControl *control);
void runner_control_destroy(RunnerControl *control);
/* Records the reason before killing the process group; safe before fork too. */
void runner_request_stop(RunnerControl *control, RunnerStop reason);
struct job_result run_job_controlled(const char *command, long timeout,
                                     RunnerControl *control);
void result_to_string(const struct job_result *res, char *buf, size_t size);

#endif
