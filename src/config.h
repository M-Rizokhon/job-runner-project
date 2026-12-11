#ifndef CONFIG_H
#define CONFIG_H

#ifndef TEAM_NUMBER
#define TEAM_NUMBER 5
#endif

#define PROTOCOL_LINE_SIZE 4096
/* Maximum command bytes, excluding the terminating NUL. */
#define MAX_COMMAND 2048
#define JOB_OUTPUT_MAX 65536
#define MAX_WORKER_K 1024

#endif
