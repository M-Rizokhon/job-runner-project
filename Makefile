CC ?= cc
CFLAGS ?= -std=c11 -Wall -Wextra -Wpedantic

.PHONY: all test clean
all: server worker client

server: src/server.c src/jobs.c src/jobs.h src/net_utils.c src/net_utils.h src/config.h
	$(CC) $(CPPFLAGS) $(CFLAGS) src/server.c src/jobs.c src/net_utils.c $(LDFLAGS) $(LDLIBS) -o $@

worker: src/worker.c src/runner.c src/runner.h src/net_utils.c src/net_utils.h src/config.h
	$(CC) $(CPPFLAGS) $(CFLAGS) src/worker.c src/runner.c src/net_utils.c $(LDFLAGS) $(LDLIBS) -o $@

client: src/client.c src/net_utils.c src/net_utils.h src/config.h
	$(CC) $(CPPFLAGS) $(CFLAGS) src/client.c src/net_utils.c $(LDFLAGS) $(LDLIBS) -o $@

test_job: src/test_job.c src/runner.c src/runner.h src/config.h
	$(CC) $(CPPFLAGS) $(CFLAGS) src/test_job.c src/runner.c $(LDFLAGS) $(LDLIBS) -o $@

test_jobs: tests/test_jobs.c src/jobs.c src/jobs.h src/config.h
	$(CC) $(CPPFLAGS) $(CFLAGS) -Isrc tests/test_jobs.c src/jobs.c $(LDFLAGS) $(LDLIBS) -o $@

test: all test_jobs
	./test_jobs
	python3 -B -m unittest discover -s tests -v

clean:
	$(RM) server worker client test_job test_jobs
