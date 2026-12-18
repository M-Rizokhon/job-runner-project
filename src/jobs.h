#ifndef JOBS_H
#define JOBS_H

#include <stddef.h>
#include <stdint.h>
#include <time.h>
#include "config.h"

typedef enum {
    JOB_STATE_QUEUED = 1,
    JOB_STATE_RUNNING,
    JOB_STATE_DONE,
    JOB_STATE_KILLED,
    JOB_STATE_CANCELLED
} JobState;

typedef enum { KILL_NONE, KILL_TIMEOUT, KILL_SIGNAL } KillReason;

typedef struct {
    char id[64];
    uint64_t sequence;
    char command[MAX_COMMAND + 1];
    long timeout;
    int priority;
    JobState state;
    KillReason reason;
    int number;
    int worker_id;              /* -1 unless assigned to a worker. */
    int cancel_requested;       /* Protected by the server's table_lock. */
    int ready_to_run;           /* SUBMIT acknowledgment attempted before dispatch. */
    time_t submitted, started, finished;
    size_t output_len;          /* Bytes live in out/<id>, not in this record. */
} Job;

typedef struct {
    Job **items;                /* Each Job has a stable, separate allocation. */
    size_t count, capacity;
    uint64_t last_id;
} Jobs;

typedef struct {
    KillReason reason;
    int number;
    int worker_id;
    size_t output_len;
} JobStateData;

/* No internal locking. Concurrent callers must hold their table mutex for all
 * table/record access, including status/serialization; set_state copies Job.
 * Init/destroy run before/after connection threads, respectively.
 */
void jobs_init(Jobs *jobs);
void jobs_destroy(Jobs *jobs);
/* Recovery must restore the largest issued sequence before accepting submits. */
int jobs_restore_counter(Jobs *jobs, uint64_t last_issued);
Job *create_job(Jobs *jobs, const char *command, long timeout, int priority);
Job *find_job(const Jobs *jobs, const char *id);
int job_finished(const Job *job);
/* NULL data means no reason, number 0, no worker, and zero output bytes. */
int set_state(Job *job, JobState state, const JobStateData *data);
/* These return characters written (excluding NUL), or -1 with errno set. */
int status_text(const Job *job, char *buf, size_t size);
/* Journal record text excludes the newline; journal_append owns that delimiter. */
int serialize_job(const Job *job, char *buf, size_t size);
int serialize_state(const Job *job, char *buf, size_t size);

#endif
