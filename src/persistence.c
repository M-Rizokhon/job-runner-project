#define _GNU_SOURCE
#include "persistence.h"
#include "journal.h"
#include "net_utils.h"
#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <limits.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/file.h>
#include <unistd.h>

static int log_fd = -1;
static int lock_fd = -1;
/* Accessed at startup/shutdown, or under the server's table_lock. */
static int log_failed;

static int sync_log(void)
{
    int result;
    do { result = fsync(log_fd); } while (result == -1 && errno == EINTR);
    return result;
}

static int rollback_record(off_t end)
{
    int result;
    do { result = ftruncate(log_fd, end); } while (result == -1 && errno == EINTR);
    return result == -1 ? -1 : sync_log();
}

static int open_journal(void)
{
    for (;;) {
        errno = 0;
        int fd = journal_open("jobs.log");
        int error = errno;
        /* The unchanged header can return an fd after its backward read or
         * seek failed. Never append behind a tail that wasn't fully checked. */
        if (fd != -1 && error == 0) return fd;
        if (fd != -1) close(fd);
        if (error == EINTR) continue;
        errno = error ? error : EIO;
        return -1;
    }
}

/* Keep the supplied header unchanged. A failed append may have written a
 * prefix (or a whole unsynced line), so repair AND sync before retrying.
 * If repair cannot be proved durable, reject every later change until restart. */
static int append_record(const char *record)
{
    if (log_failed || log_fd == -1) { errno = EIO; return -1; }
    size_t length = strlen(record);
    if (length == 0 || length >= JOURNAL_LINE || strchr(record, '\n')) {
        errno = EINVAL;
        return -1;
    }
    off_t end = lseek(log_fd, 0, SEEK_END);
    if (end == -1) return -1;

    int short_retries = 0;
    for (;;) {
        /* The header does not set errno for a short write. Clear it so that
         * case can be distinguished from an actual write/fsync error. */
        errno = 0;
        if (journal_append(log_fd, record) == 0) return 0;
        int error = errno;
        if (rollback_record(end) == -1) {
            log_failed = 1;
            perror("server: repairing jobs.log; further changes disabled until restart");
            errno = error ? error : EIO;
            return -1;
        }
        if (error == EINTR || (error == 0 && short_retries++ == 0)) continue;
        errno = error ? error : EIO;
        return -1;
    }
}

void persistence_close(void)
{
    int saved = errno;
    jobs_save_change = NULL;
    if (log_fd != -1) close(log_fd);
    if (lock_fd != -1) close(lock_fd);
    log_fd = lock_fd = -1;
    log_failed = 0;
    errno = saved;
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

/* Replay returns 1 for applied, 0 for an unrecognized/invalid record, and -1
 * for a real resource failure. Validate before touching the live table. */
static char *field(char **rest)
{
    char *value = strsep(rest, " ");
    return value && value[0] ? value : NULL;
}

static int number(const char *text, long minimum, long maximum, long *value)
{
    return text && parse_long(text, value) == 0 &&
           *value >= minimum && *value <= maximum;
}

static int sequence_number(const char *id, uint64_t *sequence)
{
    char prefix[32];
    int length = snprintf(prefix, sizeof prefix, "T%d-", TEAM_NUMBER);
    if (!id || length < 0 || (size_t)length >= sizeof prefix ||
        strncmp(id, prefix, (size_t)length) != 0) return 0;
    const char *digits = id + length;
    if (*digits < '1' || *digits > '9' ||
        strspn(digits, "0123456789") != strlen(digits)) return 0;
    errno = 0;
    char *end;
    uintmax_t parsed = strtoumax(digits, &end, 10);
    if (errno == ERANGE || *end || parsed > UINT64_MAX) return 0;
    *sequence = (uint64_t)parsed;
    return 1;
}

static int replay_submit(Jobs *jobs, char *rest)
{
    char *id = field(&rest), *timeout_text = field(&rest);
    char *priority_text = field(&rest);
    uint64_t sequence;
    long timeout, priority;
    if (!sequence_number(id, &sequence) || sequence <= jobs->last_id ||
        !number(timeout_text, 1, LONG_MAX, &timeout) ||
        !number(priority_text, 0, 9, &priority) || !rest || !rest[0] ||
        strlen(rest) > MAX_COMMAND || strpbrk(rest, "\r\n")) return 0;

    /* Restore the explicit ID, including gaps. Allocation errors abort startup;
     * malformed input never reaches either counter restoration or create_job. */
    if (jobs_restore_counter(jobs, sequence - 1) == -1) return -1;
    return create_job(jobs, rest, timeout, (int)priority) ? 1 : -1;
}

/* Reads a STATE line and puts the job into that state again. */
static int replay_state(Jobs *jobs, char *rest)
{
    static const char *names[] = {
        [JOB_STATE_QUEUED] = "QUEUED", [JOB_STATE_RUNNING] = "RUNNING",
        [JOB_STATE_DONE] = "DONE", [JOB_STATE_KILLED] = "KILLED",
        [JOB_STATE_CANCELLED] = "CANCELLED"
    };
    char *parts[9];
    for (size_t i = 0; i < 9; i++) {
        parts[i] = field(&rest);
        if (!parts[i]) return 0;
    }
    if (rest) return 0; /* Reject extra fields, including trailing whitespace. */
    long values[6];
    if (!number(parts[3], 0, INT_MAX, &values[0]) ||
        !number(parts[4], -1, INT_MAX, &values[1]) ||
        !number(parts[5], 0, JOB_OUTPUT_MAX, &values[2])) return 0;
    for (size_t i = 3; i < 6; i++)
        if (!number(parts[i + 3], 0, LONG_MAX, &values[i]) ||
            (intmax_t)(time_t)values[i] != (intmax_t)values[i]) return 0;

    JobStateData data = { .number = (int)values[0], .worker_id = (int)values[1],
                          .output_len = (size_t)values[2] };
    if (strcmp(parts[2], "TIMEOUT") == 0) data.reason = KILL_TIMEOUT;
    else if (strcmp(parts[2], "SIGNAL") == 0) data.reason = KILL_SIGNAL;
    else if (strcmp(parts[2], "NONE") != 0) return 0;
    int state = JOB_STATE_CANCELLED;
    while (state > 0 && strcmp(names[state], parts[1]) != 0) state--;
    if (state == 0) return 0;

    Job *job = find_job(jobs, parts[0]);
    if (!job) return 0;
    Job candidate = *job;
    time_t now = time(NULL);
    if (set_state_at(&candidate, (JobState)state, &data, now) == -1)
        return errno == EINVAL || errno == EALREADY ? 0 : -1;
    if (set_state_at(job, (JobState)state, &data, now) == -1) return -1;
    job->submitted = (time_t)values[3];
    job->started = (time_t)values[4];
    job->finished = (time_t)values[5];
    return 1;
}

/* Reads jobs.log from the top and rebuilds the job table.
 * A last line without a newline was cut by the crash, so it is dropped. */
static int replay_log(Jobs *jobs)
{
    int fd = journal_read_open("jobs.log");
    if (fd == -1) return errno == ENOENT ? 0 : -1;
    if (fcntl(fd, F_SETFD, FD_CLOEXEC) == -1) {
        int saved = errno;
        journal_read_close(fd);
        errno = saved;
        return -1;
    }
    char line[JOURNAL_LINE];
    int result = 0;
    for (;;) {
        off_t start = lseek(fd, 0, SEEK_CUR);
        if (start == -1) { result = -1; break; }
        errno = 0;
        int next = journal_next(fd, line, sizeof line);
        if (next == 0) {
            if (errno == EINTR) {
                if (lseek(fd, start, SEEK_SET) != -1) continue;
            }
            if (errno) result = -1;
            break;
        }
        off_t end = lseek(fd, 0, SEEK_CUR);
        if (end == -1) { result = -1; break; }
        off_t length = end - start;
        int applied = 0;
        /* journal_next truncates long lines; don't apply a truncated prefix or
         * a record with an embedded NUL as though it were a complete record. */
        if (length > 0 && length <= JOURNAL_LINE &&
            strlen(line) == (size_t)length - 1) {
            if (strncmp(line, "SUBMIT ", 7) == 0) applied = replay_submit(jobs, line + 7);
            else if (strncmp(line, "STATE ", 6) == 0) applied = replay_state(jobs, line + 6);
        }
        if (applied == -1) { result = -1; break; }
        if (applied == 0) fprintf(stderr, "server: skipping unrecognized journal record\n");
    }
    int saved = errno;
    journal_read_close(fd);
    errno = saved;
    return result;
}

/* Locks jobs.log, restores the jobs and turns saving on.
 * Jobs that were RUNNING go back to QUEUED and run again. */
int persistence_open(Jobs *jobs)
{
    if (lock_fd != -1 || log_fd != -1) { errno = EALREADY; return -1; }
    /* Lock before journal_open can trim a torn tail. Keep this guard fd open:
     * flock locks an open-file description, not every fd for the same path. */
    lock_fd = open("jobs.log", O_RDWR | O_CREAT | O_APPEND | O_CLOEXEC, 0644);
    if (lock_fd == -1) return -1;
    if (flock(lock_fd, LOCK_EX | LOCK_NB) == -1) goto failed;
    log_fd = open_journal();
    if (log_fd == -1 || fcntl(log_fd, F_SETFD, FD_CLOEXEC) == -1 ||
        sync_log() == -1) goto failed;

    if (replay_log(jobs) == -1) goto failed;
    jobs_save_change = save_change;

    for (size_t i = 0; i < jobs->count; i++)
        if (jobs->items[i]->state == JOB_STATE_RUNNING &&
            set_state(jobs->items[i], JOB_STATE_QUEUED, NULL) == -1)
            goto failed;

    if (jobs->count > 0) printf("server: recovered %zu jobs from jobs.log\n", jobs->count);
    return 0;
failed:
    persistence_close();
    return -1;
}
