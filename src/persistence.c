#define _GNU_SOURCE
#include "persistence.h"
#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/file.h>
#include <unistd.h>

static int log_fd = -1;

/* Adds one line to the end of jobs.log and waits until it is on the disk.
 * If writing fails, the half-written line is removed. */
static int append_record(const char *record)
{
    char line[PROTOCOL_LINE_SIZE + 1];
    int length = snprintf(line, sizeof line, "%s\n", record);
    off_t end = lseek(log_fd, 0, SEEK_END);
    if (end == -1) return -1;

    errno = EIO;
    if (write(log_fd, line, (size_t)length) == length && fsync(log_fd) == 0)
        return 0;

    int saved = errno;
    if (ftruncate(log_fd, end) == -1) perror("server: repairing jobs.log");
    errno = saved;
    return -1;
}

/* Called by set_state before a job changes: a new job writes SUBMIT,
 * any other change writes STATE. On -1 the job is not changed. */
static int save_change(const Job *old, const Job *next)
{
    char record[PROTOCOL_LINE_SIZE];
    int is_new = old->state == 0;
    int length = is_new ? serialize_job(next, record, sizeof record)
                        : serialize_state(next, record, sizeof record);
    return length == -1 ? -1 : append_record(record);
}

/* Reads a SUBMIT line and creates the job again.
 * The order is the same, so the job gets the same ID. */
static int replay_submit(Jobs *jobs, const char *line)
{
    char id[64];
    long timeout;
    int priority, used;
    if (sscanf(line, "SUBMIT %63s %ld %d%n", id, &timeout, &priority, &used) != 3 ||
        line[used] != ' ')
        return -1;

    Job *job = create_job(jobs, line + used + 1, timeout, priority);
    return job != NULL && strcmp(job->id, id) == 0 ? 0 : -1;
}

/* Reads a STATE line and puts the job into that state again. */
static int replay_state(Jobs *jobs, const char *line)
{
    static const char *names[] = {
        [JOB_STATE_QUEUED] = "QUEUED", [JOB_STATE_RUNNING] = "RUNNING",
        [JOB_STATE_DONE] = "DONE", [JOB_STATE_KILLED] = "KILLED",
        [JOB_STATE_CANCELLED] = "CANCELLED"
    };
    char id[64], name[16], reason[16];
    long submitted, started, finished;
    JobStateData data = {0};
    if (sscanf(line, "STATE %63s %15s %15s %d %d %zu %ld %ld %ld", id, name, reason,
               &data.number, &data.worker_id, &data.output_len,
               &submitted, &started, &finished) != 9)
        return -1;

    if (strcmp(reason, "TIMEOUT") == 0) data.reason = KILL_TIMEOUT;
    if (strcmp(reason, "SIGNAL") == 0) data.reason = KILL_SIGNAL;
    int state = JOB_STATE_CANCELLED;
    while (state > 0 && strcmp(names[state], name) != 0) state--;

    Job *job = find_job(jobs, id);
    if (job == NULL || set_state(job, (JobState)state, &data) == -1) return -1;
    job->submitted = submitted;
    job->started = started;
    job->finished = finished;
    return 0;
}

/* Reads jobs.log from the top and rebuilds the job table.
 * A last line without a newline was cut by the crash, so it is dropped. */
static int replay_log(Jobs *jobs)
{
    FILE *file = fopen("jobs.log", "r");
    if (file == NULL) return -1;

    char *line = NULL;
    size_t size = 0;
    ssize_t length;
    off_t good = 0;
    int result = 0;
    while (result == 0 && (length = getline(&line, &size, file)) > 0) {
        if (line[length - 1] != '\n') break;
        line[length - 1] = '\0';
        result = strncmp(line, "SUBMIT ", 7) == 0 ? replay_submit(jobs, line)
                                                  : replay_state(jobs, line);
        if (result == -1) {
            fprintf(stderr, "server: bad line in jobs.log: %s\n", line);
            errno = EINVAL;
        }
        good += length;
    }
    if (ferror(file)) result = -1;
    free(line);
    fclose(file);
    return result == -1 ? -1 : ftruncate(log_fd, good);
}

/* Locks jobs.log, restores the jobs and turns saving on.
 * Jobs that were RUNNING go back to QUEUED and run again. */
int persistence_open(Jobs *jobs)
{
    log_fd = open("jobs.log", O_RDWR | O_CREAT | O_APPEND | O_CLOEXEC, 0644);
    if (log_fd == -1) return -1;
    if (flock(log_fd, LOCK_EX | LOCK_NB) == -1) return -1;

    if (replay_log(jobs) == -1) return -1;
    jobs_save_change = save_change;

    for (size_t i = 0; i < jobs->count; i++)
        if (jobs->items[i]->state == JOB_STATE_RUNNING &&
            set_state(jobs->items[i], JOB_STATE_QUEUED, NULL) == -1)
            return -1;

    if (jobs->count > 0) printf("server: recovered %zu jobs from jobs.log\n", jobs->count);
    return 0;
}
