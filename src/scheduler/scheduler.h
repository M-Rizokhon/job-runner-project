#ifndef SCHEDULER_H
#define SCHEDULER_H

#include <stddef.h>
#include <time.h>

#define MAX_WORKERS 32

struct scheduler_job {
    int queued;
    int priority;
    time_t arrival_time;
};

struct scheduler_worker {
    int socket_fd;
    int capacity;
    int running_jobs;
    int connected;
};

/* Job selection */
int scheduler_pick_fifo(
    const struct scheduler_job jobs[],
    size_t count
);

/* Worker management */
void scheduler_init_workers(
    struct scheduler_worker workers[],
    size_t count
);

int scheduler_add_worker(
    struct scheduler_worker workers[],
    size_t count,
    int socket_fd,
    int capacity
);

int scheduler_remove_worker(
    struct scheduler_worker workers[],
    size_t count,
    int socket_fd
);

int scheduler_free_slots(int capacity, int running);

int scheduler_pick_worker(
    const struct scheduler_worker workers[],
    size_t count
);

int scheduler_job_started(struct scheduler_worker *worker);

int scheduler_job_finished(struct scheduler_worker *worker);

#endif
