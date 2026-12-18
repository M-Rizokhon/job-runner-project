#include "resources.h"
#include <signal.h>
#include <stdio.h>

/* Ignores SIGPIPE, so writing to a closed pipe does not kill the server. */
int resources_init_server(void)
{
    return signal(SIGPIPE, SIG_IGN) == SIG_ERR ? -1 : 0;
}

/* Makes /dev/null the worker's stdin, so jobs cannot read its keyboard input. */
int resources_init_worker(void)
{
    return freopen("/dev/null", "r", stdin) == NULL ? -1 : 0;
}
