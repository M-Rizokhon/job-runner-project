#ifndef PERSISTENCE_H
#define PERSISTENCE_H

#include "jobs.h"

int persistence_open(Jobs *jobs);
/* Call only after the server's connection threads have finished. */
void persistence_close(void);

#endif
