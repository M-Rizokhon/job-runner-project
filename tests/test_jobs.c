#include "jobs.h"
#include <assert.h>
#include <errno.h>
#include <inttypes.h>
#include <limits.h>
#include <stdio.h>
#include <string.h>

static void show(const Job *job, const char *status)
{
    char actual[128], expected[128];
    assert(status_text(job, actual, sizeof actual) > 0);
    snprintf(expected, sizeof expected, "%s %s", job->id, status);
    assert(strcmp(actual, expected) == 0);
    puts(actual);
}

int main(void)
{
    Jobs jobs;
    jobs_init(&jobs);
    Job *first = create_job(&jobs, "printf 'hello world'", 10, 3);
    assert(first != NULL);
    char id[64];
    snprintf(id, sizeof id, "T%d-1", TEAM_NUMBER);
    assert(strcmp(first->id, id) == 0);
    assert(first->submitted > 0 && first->started == 0 && first->finished == 0);
    assert(first->worker_id == -1);
    show(first, "QUEUED");

    /* Grow repeatedly while keeping the original pointer. */
    for (int i = 0; i < 300; i++) assert(create_job(&jobs, "true", 1, 0));
    assert(find_job(&jobs, first->id) == first);
    assert(find_job(&jobs, NULL) == NULL);
    const char *bad[] = {"", "garbage", "T12-", "T12-99999999999999999999",
                         "../out", "T13-1"};
    for (size_t i = 0; i < sizeof bad / sizeof *bad; i++)
        assert(find_job(&jobs, bad[i]) == NULL);
    snprintf(id, sizeof id, "T%d-01", TEAM_NUMBER);
    assert(find_job(&jobs, id) == NULL);
    snprintf(id, sizeof id, "T%d-99999999999999999999", TEAM_NUMBER);
    assert(find_job(&jobs, id) == NULL);
    snprintf(id, sizeof id, "T%d-", TEAM_NUMBER);
    assert(find_job(&jobs, id) == NULL);
    snprintf(id, sizeof id, "T%d-1", TEAM_NUMBER + 1);
    assert(find_job(&jobs, id) == NULL);

    JobStateData running = { .worker_id = 7 };
    JobStateData done = { .worker_id = -1, .number = 7, .output_len = 5 };
    Job before = *first;
    assert(set_state(first, JOB_STATE_DONE, &done) == -1);
    assert(memcmp(first, &before, sizeof before) == 0);
    assert(set_state(first, JOB_STATE_RUNNING, &running) == 0);
    assert(first->worker_id == 7 && first->started >= first->submitted);
    show(first, "RUNNING");
    assert(set_state(first, JOB_STATE_QUEUED, NULL) == 0);
    assert(first->worker_id == -1 && first->started == 0);
    assert(set_state(first, JOB_STATE_RUNNING, &running) == 0);
    assert(set_state(first, JOB_STATE_DONE, &done) == 0);
    assert(first->output_len == 5 && first->finished >= first->started);
    show(first, "DONE 7");
    before = *first;
    assert(set_state(first, JOB_STATE_QUEUED, NULL) == -1 && errno == EALREADY);
    assert(memcmp(first, &before, sizeof before) == 0);

    Job *timeout = jobs.items[1];
    JobStateData killed = { .worker_id = -1, .reason = KILL_TIMEOUT };
    assert(set_state(timeout, JOB_STATE_RUNNING, &running) == 0);
    assert(set_state(timeout, JOB_STATE_KILLED, &killed) == 0);
    show(timeout, "KILLED TIMEOUT");
    assert(set_state(timeout, JOB_STATE_DONE, &done) == -1);

    Job *signal = jobs.items[2];
    killed.reason = KILL_SIGNAL;
    killed.number = 9;
    assert(set_state(signal, JOB_STATE_RUNNING, &running) == 0);
    assert(set_state(signal, JOB_STATE_KILLED, &killed) == 0);
    show(signal, "KILLED SIGNAL 9");

    Job *cancelled = jobs.items[3];
    assert(set_state(cancelled, JOB_STATE_CANCELLED, NULL) == 0);
    assert(job_finished(cancelled));
    show(cancelled, "CANCELLED");
    assert(set_state(cancelled, JOB_STATE_RUNNING, &running) == -1);

    Job *invalid = jobs.items[4];
    assert(set_state(invalid, JOB_STATE_RUNNING, &running) == 0);
    before = *invalid;
    killed.number = 0;
    assert(set_state(invalid, JOB_STATE_KILLED, &killed) == -1);
    assert(memcmp(invalid, &before, sizeof before) == 0);

    char command[MAX_COMMAND + 2];
    memset(command, 'x', MAX_COMMAND);
    command[MAX_COMMAND] = '\0';
    Job *maximum = create_job(&jobs, command, 1, 9);
    assert(maximum);
    command[MAX_COMMAND] = 'x';
    command[MAX_COMMAND + 1] = '\0';
    assert(create_job(&jobs, command, 1, 0) == NULL && errno == EMSGSIZE);
    assert(create_job(&jobs, "echo\nhello", 1, 0) == NULL);
    assert(create_job(&jobs, "echo\rhello", 1, 0) == NULL);
    assert(create_job(&jobs, "", 1, 0) == NULL);
    assert(create_job(&jobs, "true", 0, 0) == NULL);
    assert(create_job(&jobs, "true", 1, 10) == NULL);

    char line[PROTOCOL_LINE_SIZE];
    int length = serialize_job(maximum, line, sizeof line);
    assert(length > MAX_COMMAND && length < PROTOCOL_LINE_SIZE);
    assert((size_t)length == strlen(line) && strchr(line, '\n') == NULL);
    assert(serialize_job(first, line, sizeof line) > 0);
    assert(strstr(line, "10 3 printf 'hello world'"));
    assert(strchr(line, '\n') == NULL);
    length = serialize_state(signal, line, sizeof line);
    assert(length > 0 && (size_t)length == strlen(line));
    assert(strchr(line, '\n') == NULL);
    assert(strstr(line, " KILLED SIGNAL 9 -1 0 "));
    puts(line);
    assert(status_text(first, line, 2) == -1);
    assert(serialize_job(first, line, 2) == -1);

    assert(jobs_restore_counter(&jobs, 1000) == 0);
    assert(jobs_restore_counter(&jobs, 999) == -1);
    Job *restored = create_job(&jobs, "true", 1, 0);
    assert(restored && restored->sequence == 1001);
    assert(find_job(&jobs, restored->id) == restored);
    snprintf(id, sizeof id, "T%d-999", TEAM_NUMBER);
    assert(find_job(&jobs, id) == NULL);
    assert(jobs_restore_counter(&jobs, UINT64_MAX) == 0);
    assert(create_job(&jobs, "true", 1, 0) == NULL && errno == EOVERFLOW);
    jobs_destroy(&jobs);

    /* Largest ID/timeout and maximum command still fit both wire formats. */
    jobs_init(&jobs);
    assert(jobs_restore_counter(&jobs, UINT64_MAX - 1) == 0);
    command[MAX_COMMAND] = '\0';
    maximum = create_job(&jobs, command, LONG_MAX, 9);
    assert(maximum && find_job(&jobs, maximum->id) == maximum);
    assert(serialize_job(maximum, line, sizeof line) > 0);
    length = snprintf(line, sizeof line, "RUN %s %ld %s\n",
                      maximum->id, maximum->timeout, maximum->command);
    assert(length > 0 && length < PROTOCOL_LINE_SIZE);
    jobs_destroy(&jobs);
    puts("jobs tests passed");
    return 0;
}
