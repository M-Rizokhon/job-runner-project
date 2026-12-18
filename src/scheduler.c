#include "scheduler.h"
#include <errno.h>
#include <limits.h>
#include <string.h>
#include <time.h>

#define AGING_INTERVAL 5

int scheduler_init(Scheduler *scheduler)
{
    memset(scheduler, 0, sizeof *scheduler);

    for (int i = 0; i < MAX_WORKERS; i++) {
        scheduler->workers[i].socket_fd = -1;

        int error = pthread_mutex_init(
            &scheduler->workers[i].send_lock, NULL);

        if (error != 0) {
            while (i > 0)
                pthread_mutex_destroy(
                    &scheduler->workers[--i].send_lock);

            errno = error;
            return -1;
        }
    }

    return 0;
}

void scheduler_destroy(Scheduler *scheduler)
{
    for (int i = 0; i < MAX_WORKERS; i++)
        pthread_mutex_destroy(
            &scheduler->workers[i].send_lock);
}

Worker *scheduler_find_worker(Scheduler *scheduler, int id)
{
    for (int i = 0; i < MAX_WORKERS; i++) {
        if (scheduler->workers[i].connected &&
            scheduler->workers[i].id == id)
            return &scheduler->workers[i];
    }

    return NULL;
}

Worker *scheduler_add_worker(Scheduler *scheduler,
                             int fd, int capacity)
{
    if (fd < 0 || capacity < 1 ||
        capacity > MAX_WORKER_K) {
        errno = EINVAL;
        return NULL;
    }

    if (scheduler->last_worker_id == INT_MAX) {
        errno = EOVERFLOW;
        return NULL;
    }

    for (int i = 0; i < MAX_WORKERS; i++) {
        Worker *worker = &scheduler->workers[i];

        if (worker->connected)
            continue;

        worker->id = ++scheduler->last_worker_id;
        worker->socket_fd = fd;
        worker->capacity = capacity;
        worker->running_jobs = 0;
        worker->connected = 1;

        return worker;
    }

    errno = ENOSPC;
    return NULL;
}

void scheduler_remove_worker(Scheduler *scheduler, int id)
{
    Worker *worker = scheduler_find_worker(scheduler, id);

    if (worker == NULL)
        return;

    worker->connected = 0;
    worker->socket_fd = -1;
    worker->running_jobs = 0;
}

/* Phase 9: Priority Scheduling with Aging.
 * Only accumulated QUEUED time contributes to aging.
 */
static double effective_priority(const Job *job, time_t now)
{
    double waiting = job_waiting_seconds(job, now);

    long aging_bonus = (long)(waiting / AGING_INTERVAL);

    return job->priority + aging_bonus;
}

Job *scheduler_next_job(const Jobs *jobs)
{
    return scheduler_next_job_at(jobs, time(NULL));
}

/* Explicit timestamp enables tests without sleeping. */
Job *scheduler_next_job_at(const Jobs *jobs, time_t now)
{
    Job *next = NULL;
    double best_priority = 0;

    if (now == (time_t)-1)
        return NULL;

    for (size_t i = 0; i < jobs->count; i++) {
        Job *job = jobs->items[i];

        /* Ignore jobs that are not eligible for dispatch. */
        if (job->state != JOB_STATE_QUEUED ||
            !job->ready_to_run)
            continue;

        double priority = effective_priority(job, now);

        /* Higher effective priority wins.
         * Equal effective priorities use FIFO.
         */
        if (next == NULL ||
            priority > best_priority ||
            (priority == best_priority &&
             job->sequence < next->sequence)) {

            next = job;
            best_priority = priority;
        }
    }

    return next;
}

Worker *scheduler_next_worker(Scheduler *scheduler)
{
    Worker *next = NULL;

    for (int i = 0; i < MAX_WORKERS; i++) {
        Worker *worker = &scheduler->workers[i];

        if (!worker->connected ||
            worker->running_jobs >= worker->capacity)
            continue;

        if (next == NULL ||
            worker->running_jobs < next->running_jobs ||
            (worker->running_jobs == next->running_jobs &&
             worker->id < next->id)) {

            next = worker;
        }
    }

    return next;
}

int scheduler_reserve(Scheduler *scheduler,
                      Jobs *jobs,
                      Job **job,
                      Worker **worker)
{
    *job = scheduler_next_job(jobs);
    *worker = scheduler_next_worker(scheduler);

    if (*job == NULL || *worker == NULL)
        return 0;

    (*worker)->running_jobs++;

    JobStateData assignment = {
        .worker_id = (*worker)->id
    };

    if (set_state(*job, JOB_STATE_RUNNING,
                  &assignment) == -1) {

        (*worker)->running_jobs--;
        return -1;
    }

    return 1;
}

void scheduler_release(Scheduler *scheduler, int worker_id)
{
    Worker *worker = scheduler_find_worker(
        scheduler, worker_id);

    if (worker && worker->running_jobs > 0)
        worker->running_jobs--;
}
