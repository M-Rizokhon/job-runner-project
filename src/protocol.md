Worker -> Server
  WORKER <K>\n
  RESULT <id> <kind> <num> <n>\n  followed by exactly <n> bytes of output

Server -> Worker
  RUN <id> <timeout> <command...>\n
  CANCEL <id>\n

RESULT <id> <kind> <num> <len>\n
followed by exactly <len> bytes of output, with no added delimiter.

<kind>:
  DONE       <num> is the command's exit status.
  TIMEOUT    <num> is 0.
  SIGNAL     <num> is the terminating signal number.
  CANCELLED  <num> is 0.
  ERROR      <num> is 0; the worker encountered an internal execution error.