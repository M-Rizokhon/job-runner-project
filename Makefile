# Compiler settings
CC           ?= cc
CFLAGS       ?= -std=c11 -Wall -Wextra -Wpedantic
THREAD_FLAGS  = -pthread

.PHONY: all test clean

# Default build
all: server worker client

# Main programs
server: src/server.c src/scheduler.c src/scheduler.h \
        src/jobs.c src/jobs.h src/net_utils.c src/net_utils.h \
        src/config.h src/persistence.c src/persistence.h \
        src/journal.h src/resources.c src/resources.h
  $(CC) $(CPPFLAGS) $(CFLAGS) $(THREAD_FLAGS) \
    src/server.c src/scheduler.c src/jobs.c \
    src/persistence.c src/resources.c src/net_utils.c \
    $(LDFLAGS) $(LDLIBS) -o $@

worker: src/worker.c src/runner.c src/runner.h \
        src/net_utils.c src/net_utils.h src/config.h \
        src/resources.c src/resources.h
  $(CC) $(CPPFLAGS) $(CFLAGS) $(THREAD_FLAGS) \
    src/worker.c src/runner.c src/resources.c src/net_utils.c \
    $(LDFLAGS) $(LDLIBS) -o $@

client: src/client.c src/net_utils.c src/net_utils.h src/config.h
  $(CC) $(CPPFLAGS) $(CFLAGS) $(THREAD_FLAGS) \
    src/client.c src/net_utils.c \
    $(LDFLAGS) $(LDLIBS) -o $@

# Standalone test programs
test_job: src/test_job.c src/runner.c src/runner.h src/config.h
  $(CC) $(CPPFLAGS) $(CFLAGS) $(THREAD_FLAGS) \
    src/test_job.c src/runner.c \
    $(LDFLAGS) $(LDLIBS) -o $@

test_jobs: tests/test_jobs.c src/jobs.c src/jobs.h \
           src/scheduler.c src/scheduler.h src/config.h
  $(CC) $(CPPFLAGS) $(CFLAGS) $(THREAD_FLAGS) -Isrc \
    tests/test_jobs.c src/jobs.c src/scheduler.c \
    $(LDFLAGS) $(LDLIBS) -o $@

# Verification and cleanup
test: all test_jobs
  ./test_jobs
  python3 -B -m unittest discover -s tests -v

clean:
  $(RM) server worker client test_job test_jobs
