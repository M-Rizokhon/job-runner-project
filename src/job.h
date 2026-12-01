#ifndef JOB_H
#define JOB_H

#include <stddef.h>

#define JOB_OUTPUT_MAX 65536

enum job_kind { JOB_DONE, JOB_KILLED_TIMEOUT, JOB_KILLED_SIGNAL, JOB_CANCELLED, JOB_ERROR };

struct job_result {
    enum job_kind kind;
    int num;                        // exit code (DONE) or signal number (KILLED_SIGNAL), else 0
    char output[JOB_OUTPUT_MAX];    // captured stdout+stderr, NOT null-terminated
    size_t output_len;              // number of valid bytes in output
};

struct job_result run_job(const char *command);
void result_to_string(const struct job_result *res, char *buf, size_t size);

#endif