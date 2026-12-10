#include "scheduler.h"

/* Phase 6.1: FIFO job selection */

int scheduler_pick_fifo(
    const struct scheduler_job jobs[],
    size_t count
)
{
    int best = -1;

    for (size_t i = 0; i < count; i++) {
        if (!jobs[i].queued)
            continue;

        if (best == -1 ||
            jobs[i].arrival_time < jobs[best].arrival_time) {
            best = (int)i;
        }
    }

    return best;
}


/* Phase 6.2: Worker table */

void scheduler_init_workers(
    struct scheduler_worker workers[],
    size_t count
)
{
    for (size_t i = 0; i < count; i++) {
        workers[i].socket_fd = -1;
        workers[i].capacity = 0;
        workers[i].running_jobs = 0;
        workers[i].connected = 0;
    }
}


int scheduler_add_worker(
    struct scheduler_worker workers[],
    size_t count,
    int socket_fd,
    int capacity
)
{
    if (capacity < 1 || socket_fd < 0)
        return -1;

    /* Reject duplicate connections */
    for (size_t i = 0; i < count; i++) {
        if (workers[i].connected &&
            workers[i].socket_fd == socket_fd) {
            return -1;
        }
    }

    for (size_t i = 0; i < count; i++) {
        if (!workers[i].connected) {
            workers[i].socket_fd = socket_fd;
            workers[i].capacity = capacity;
            workers[i].running_jobs = 0;
            workers[i].connected = 1;

            return (int)i;
        }
    }

    return -1;
}


int scheduler_remove_worker(
    struct scheduler_worker workers[],
    size_t count,
    int socket_fd
)
{
    for (size_t i = 0; i < count; i++) {
        if (workers[i].connected &&
            workers[i].socket_fd == socket_fd) {

            workers[i].socket_fd = -1;
            workers[i].capacity = 0;
            workers[i].running_jobs = 0;
            workers[i].connected = 0;

            return (int)i;
        }
    }

    return -1;
}


int scheduler_free_slots(int capacity, int running)
{
    return capacity > running
        ? capacity - running : 0;
}


/* Phase 6.3: Multiple workers */

int scheduler_pick_worker(
    const struct scheduler_worker workers[],
    size_t count
)
{
    for (size_t i = 0; i < count; i++) {
        if (!workers[i].connected)
            continue;

        if (scheduler_free_slots(
                workers[i].capacity,
                workers[i].running_jobs) > 0) {

            return (int)i;
        }
    }

    return -1;
}


int scheduler_job_started(struct scheduler_worker *worker)
{
    if (!worker->connected)
        return -1;

    if (worker->running_jobs >= worker->capacity)
        return -1;

    worker->running_jobs++;

    return 0;
}


int scheduler_job_finished(struct scheduler_worker *worker)
{
    if (!worker->connected || worker->running_jobs <= 0)
        return -1;

    worker->running_jobs--;

    return 0;
}
