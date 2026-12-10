CC = gcc
CFLAGS = -Wall -Wextra

.PHONY: all test clean

all: server client worker

server: src/server.c src/net_utils.c src/scheduler/scheduler.c
	$(CC) $(CFLAGS) $^ -o $@

client: src/client.c src/net_utils.c
	$(CC) $(CFLAGS) $^ -o $@

worker: src/worker.c src/job.c src/net_utils.c
	$(CC) $(CFLAGS) $^ -o $@

test_scheduler: src/scheduler/scheduler.c src/scheduler/test_scheduler.c
	$(CC) $(CFLAGS) $^ -o $@

test: test_scheduler
	./test_scheduler

clean:
	rm -f server client worker test_scheduler
