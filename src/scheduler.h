#ifndef SCHEDULER_H
#define SCHEDULER_H

#include <pthread.h>
#include "jobs.h"

#define MAX_WORKERS 32

typedef struct {
    int id;
    int socket_fd;
    int capacity;
    int running_jobs;
    int connected;
    pthread_mutex_t send_lock;
} Worker;

typedef struct {
    Worker workers[MAX_WORKERS];
    int last_worker_id;
} Scheduler;

/* Init/destroy before/after all connection threads.
 * Every other call requires the server's table_lock.
 * send_lock covers socket writes, outside table_lock.
 * Entries never move; IDs never repeat.
 */

int scheduler_init(Scheduler *scheduler);

void scheduler_destroy(Scheduler *scheduler);

Worker *scheduler_add_worker(Scheduler *scheduler,
                             int fd, int capacity);

Worker *scheduler_find_worker(Scheduler *scheduler,
                              int id);

void scheduler_remove_worker(Scheduler *scheduler,
                             int id);

Job *scheduler_next_job(const Jobs *jobs);

/* Deterministic job selection for testing. */
Job *scheduler_next_job_at(const Jobs *jobs, time_t now);

Worker *scheduler_next_worker(Scheduler *scheduler);

/* 1: slot reserved and job RUNNING.
 * 0: no eligible pair.
 * -1: transition failed.
 */
int scheduler_reserve(Scheduler *scheduler,
                      Jobs *jobs,
                      Job **job,
                      Worker **worker);

void scheduler_release(Scheduler *scheduler,
                       int worker_id);

#endif
