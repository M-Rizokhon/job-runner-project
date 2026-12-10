#include "scheduler.h"
#include <assert.h>
#include <stdio.h>

int main(void)
{
    /* Test FIFO */

    struct scheduler_job jobs[] = {
        {1, 2, 100},
        {1, 8, 110},
        {1, 5, 120}
    };

    assert(scheduler_pick_fifo(jobs, 3) == 0);

    jobs[0].queued = 0;
    assert(scheduler_pick_fifo(jobs, 3) == 1);

    jobs[1].queued = 0;
    assert(scheduler_pick_fifo(jobs, 3) == 2);

    jobs[2].queued = 0;
    assert(scheduler_pick_fifo(jobs, 3) == -1);

    printf("FIFO: PASSED\n");


    /* Test worker registration */

    struct scheduler_worker workers[MAX_WORKERS];

    scheduler_init_workers(workers, MAX_WORKERS);

    assert(scheduler_pick_worker(
        workers, MAX_WORKERS) == -1);

    int w1 = scheduler_add_worker(
        workers, MAX_WORKERS, 10, 1);

    int w2 = scheduler_add_worker(
        workers, MAX_WORKERS, 11, 2);

    assert(w1 == 0);
    assert(w2 == 1);

    printf("Worker registration: PASSED\n");


    /* Test K=1 */

    assert(scheduler_job_started(&workers[w1]) == 0);

    assert(scheduler_free_slots(
        workers[w1].capacity,
        workers[w1].running_jobs) == 0);

    assert(scheduler_job_started(&workers[w1]) == -1);

    printf("Capacity K=1: PASSED\n");


    /* Test multiple workers */

    assert(scheduler_pick_worker(
        workers, MAX_WORKERS) == w2);

    printf("Multiple workers: PASSED\n");


    /* Test K=2 */

    assert(scheduler_job_started(&workers[w2]) == 0);
    assert(scheduler_job_started(&workers[w2]) == 0);
    assert(scheduler_job_started(&workers[w2]) == -1);

    printf("Capacity K=2: PASSED\n");


    /* Test all workers busy */

    assert(scheduler_pick_worker(
        workers, MAX_WORKERS) == -1);

    printf("All workers busy: PASSED\n");


    /* Test slot release */

    assert(scheduler_job_finished(&workers[w1]) == 0);

    assert(scheduler_pick_worker(
        workers, MAX_WORKERS) == w1);

    printf("Slot release: PASSED\n");


    /* Test worker disconnection */

    assert(scheduler_remove_worker(
        workers, MAX_WORKERS, 10) == w1);

    assert(scheduler_pick_worker(
        workers, MAX_WORKERS) == -1);

    printf("Worker disconnection: PASSED\n");

    printf("\nALL PHASE 6 UNIT TESTS PASSED\n");

    return 0;
}
