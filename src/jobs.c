#include "jobs.h"
#include <errno.h>
#include <inttypes.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

_Static_assert(MAX_COMMAND + 256 < PROTOCOL_LINE_SIZE,
               "commands must fit RUN and submission journal lines");

int (*jobs_save_change)(const Job *old, const Job *next);

void jobs_init(Jobs *jobs)
{
    *jobs = (Jobs){0};
}

void jobs_destroy(Jobs *jobs)
{
    for (size_t i = 0; i < jobs->count; i++)
        free(jobs->items[i]);

    free(jobs->items);
    jobs_init(jobs);
}

int jobs_restore_counter(Jobs *jobs, uint64_t last_issued)
{
    if (jobs == NULL || last_issued < jobs->last_id) {
        errno = EINVAL;
        return -1;
    }

    jobs->last_id = last_issued;
    return 0;
}

int job_finished(const Job *job)
{
    return job != NULL &&
        (job->state == JOB_STATE_DONE ||
         job->state == JOB_STATE_KILLED ||
         job->state == JOB_STATE_CANCELLED);
}

/* Phase 9: Calculate accumulated QUEUED time. */
double job_waiting_seconds(const Job *job, time_t now)
{
    double waiting = job->queued_seconds;

    if (job->state == JOB_STATE_QUEUED) {
        double elapsed = difftime(now, job->queued_since);

        if (elapsed > 0)
            waiting += elapsed;
    }

    return waiting;
}

int set_state(Job *job, JobState state,
              const JobStateData *data)
{
    return set_state_at(job, state, data, time(NULL));
}

/* Controlled timestamp allows deterministic testing. */
int set_state_at(Job *job, JobState state,
                 const JobStateData *data, time_t now)
{
    JobStateData value = { .worker_id = -1 };

    if (data != NULL)
        value = *data;

    if (job == NULL) {
        errno = EINVAL;
        return -1;
    }

    if (job_finished(job)) {
        errno = EALREADY;
        return -1;
    }

    int initial = job->state == 0;

    int legal = (initial && state == JOB_STATE_QUEUED) ||
        (job->state == JOB_STATE_QUEUED &&
         (state == JOB_STATE_RUNNING ||
          state == JOB_STATE_CANCELLED)) ||
        (job->state == JOB_STATE_RUNNING &&
         (state == JOB_STATE_QUEUED ||
          state == JOB_STATE_DONE ||
          state == JOB_STATE_KILLED ||
          state == JOB_STATE_CANCELLED));

    if (!legal ||
        value.output_len > JOB_OUTPUT_MAX ||
        (state != JOB_STATE_RUNNING &&
         value.worker_id != -1) ||
        (state == JOB_STATE_RUNNING &&
         value.worker_id < 0) ||
        ((state == JOB_STATE_QUEUED ||
          state == JOB_STATE_RUNNING) &&
         value.output_len != 0)) {

        errno = EINVAL;
        return -1;
    }

    int valid_result;

    if (state == JOB_STATE_KILLED) {
        valid_result =
            (value.reason == KILL_TIMEOUT &&
             value.number == 0) ||
            (value.reason == KILL_SIGNAL &&
             value.number > 0);
    } else {
        valid_result = value.reason == KILL_NONE &&
            (state == JOB_STATE_DONE ?
             value.number >= 0 && value.number <= 255 :
             value.number == 0);
    }

    if (!valid_result) {
        errno = EINVAL;
        return -1;
    }

    if (now == (time_t)-1) {
        errno = EIO;
        return -1;
    }

    Job next = *job;

    /* Phase 9: Accumulate only time spent QUEUED.
     * Time spent RUNNING does not contribute to aging.
     */
    if (initial) {
        next.queued_seconds = 0;
    } else if (job->state == JOB_STATE_QUEUED) {
        next.queued_seconds =
            job_waiting_seconds(job, now);
    }

    /* Resume aging when entering QUEUED. */
    if (state == JOB_STATE_QUEUED)
        next.queued_since = now;
    else
        next.queued_since = 0;

    next.state = state;
    next.reason = value.reason;
    next.number = value.number;
    next.worker_id = value.worker_id;
    next.output_len = value.output_len;

    if (state != JOB_STATE_RUNNING)
        next.cancel_requested = 0;

    if (initial)
        next.submitted = now;

    if (state == JOB_STATE_RUNNING)
        next.started = now;

    if (state == JOB_STATE_QUEUED)
        next.started = 0;

    next.finished =
        (state == JOB_STATE_DONE ||
         state == JOB_STATE_KILLED ||
         state == JOB_STATE_CANCELLED) ? now : 0;

    /* Part 2: serialize next and append successfully
     * before committing it.
     * Initial creation needs its SUBMIT record first;
     * replay must not append.
     */

    if (jobs_save_change != NULL && jobs_save_change(job, &next) == -1)
        return -1;

    *job = next;
    return 0;
}

Job *create_job(Jobs *jobs, const char *command,
                long timeout, int priority)
{
    if (jobs == NULL ||
        command == NULL ||
        command[0] == '\0' ||
        timeout < 1 ||
        priority < 0 ||
        priority > 9 ||
        strchr(command, '\n') != NULL ||
        strchr(command, '\r') != NULL) {

        errno = EINVAL;
        return NULL;
    }

    size_t length = strlen(command);

    if (length > MAX_COMMAND) {
        errno = EMSGSIZE;
        return NULL;
    }

    if (jobs->last_id == UINT64_MAX) {
        errno = EOVERFLOW;
        return NULL;
    }

    if (jobs->count == jobs->capacity) {
        if (jobs->capacity > SIZE_MAX / 2) {
            errno = EOVERFLOW;
            return NULL;
        }

        size_t capacity =
            jobs->capacity ? jobs->capacity * 2 : 16;

        if (capacity > SIZE_MAX / sizeof *jobs->items) {
            errno = EOVERFLOW;
            return NULL;
        }

        Job **items = realloc(
            jobs->items, capacity * sizeof *items);

        if (items == NULL)
            return NULL;

        jobs->items = items;
        jobs->capacity = capacity;
    }

    Job *job = calloc(1, sizeof *job);

    if (job == NULL)
        return NULL;

    job->sequence = jobs->last_id + 1;

    int n = snprintf(
        job->id,
        sizeof job->id,
        "T%d-%" PRIu64,
        TEAM_NUMBER,
        job->sequence);

    if (n < 0 || (size_t)n >= sizeof job->id) {
        free(job);
        errno = EOVERFLOW;
        return NULL;
    }

    memcpy(job->command, command, length + 1);

    job->timeout = timeout;
    job->priority = priority;
    job->ready_to_run = 1;

    if (set_state(job, JOB_STATE_QUEUED, NULL) == -1) {
        free(job);
        return NULL;
    }

    jobs->items[jobs->count++] = job;
    jobs->last_id = job->sequence;

    return job;
}

Job *find_job(const Jobs *jobs, const char *id)
{
    if (jobs == NULL || id == NULL)
        return NULL;

    char prefix[32];

    int n = snprintf(
        prefix, sizeof prefix, "T%d-", TEAM_NUMBER);

    if (n < 0 ||
        (size_t)n >= sizeof prefix ||
        strncmp(id, prefix, (size_t)n) != 0)
        return NULL;

    const unsigned char *p =
        (const unsigned char *)id + n;

    if (*p < '1' || *p > '9')
        return NULL;

    uint64_t sequence = 0;

    for (; *p != '\0'; p++) {
        if (*p < '0' || *p > '9')
            return NULL;

        unsigned digit = *p - '0';

        if (sequence > (UINT64_MAX - digit) / 10)
            return NULL;

        sequence = sequence * 10 + digit;
    }

    if (sequence > jobs->last_id)
        return NULL;

    for (size_t i = 0; i < jobs->count; i++) {
        if (jobs->items[i]->sequence == sequence)
            return jobs->items[i];
    }

    return NULL;
}

static int checked_length(int n, size_t size)
{
    if (n < 0 ||
        (size_t)n >= size ||
        n >= PROTOCOL_LINE_SIZE) {

        errno = EMSGSIZE;
        return -1;
    }

    return n;
}

static const char *state_name(JobState state)
{
    switch (state) {
    case JOB_STATE_QUEUED:
        return "QUEUED";

    case JOB_STATE_RUNNING:
        return "RUNNING";

    case JOB_STATE_DONE:
        return "DONE";

    case JOB_STATE_KILLED:
        return "KILLED";

    case JOB_STATE_CANCELLED:
        return "CANCELLED";
    }

    return NULL;
}

int status_text(const Job *job, char *buf, size_t size)
{
    if (job == NULL ||
        buf == NULL ||
        size == 0 ||
        state_name(job->state) == NULL) {

        errno = EINVAL;
        return -1;
    }

    int n;

    if (job->state == JOB_STATE_DONE) {
        n = snprintf(
            buf, size, "%s DONE %d",
            job->id, job->number);

    } else if (job->state == JOB_STATE_KILLED &&
               job->reason == KILL_SIGNAL) {

        n = snprintf(
            buf, size, "%s KILLED SIGNAL %d",
            job->id, job->number);

    } else if (job->state == JOB_STATE_KILLED &&
               job->reason == KILL_TIMEOUT) {

        n = snprintf(
            buf, size, "%s KILLED TIMEOUT",
            job->id);

    } else if (job->state == JOB_STATE_KILLED) {
        errno = EINVAL;
        return -1;

    } else {
        n = snprintf(
            buf, size, "%s %s",
            job->id, state_name(job->state));
    }

    return checked_length(n, size);
}

/* Submission record without newline:
 * command is the last, unsplit field.
 */
int serialize_job(const Job *job, char *buf, size_t size)
{
    if (job == NULL ||
        buf == NULL ||
        size == 0 ||
        strlen(job->command) > MAX_COMMAND ||
        strchr(job->command, '\n') != NULL ||
        strchr(job->command, '\r') != NULL) {

        errno = EINVAL;
        return -1;
    }

    return checked_length(
        snprintf(
            buf, size,
            "SUBMIT %s %ld %d %s",
            job->id,
            job->timeout,
            job->priority,
            job->command),
        size);
}

int serialize_state(const Job *job, char *buf, size_t size)
{
    if (job == NULL ||
        buf == NULL ||
        size == 0 ||
        state_name(job->state) == NULL) {

        errno = EINVAL;
        return -1;
    }

    const char *reason =
        job->reason == KILL_TIMEOUT ? "TIMEOUT" :
        job->reason == KILL_SIGNAL ? "SIGNAL" :
        "NONE";

    return checked_length(
        snprintf(
            buf, size,
            "STATE %s %s %s %d %d %zu "
            "%" PRIdMAX " %" PRIdMAX " %" PRIdMAX,
            job->id,
            state_name(job->state),
            reason,
            job->number,
            job->worker_id,
            job->output_len,
            (intmax_t)job->submitted,
            (intmax_t)job->started,
            (intmax_t)job->finished),
        size);
}
