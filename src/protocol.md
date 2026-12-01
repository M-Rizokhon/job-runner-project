Worker -> Server
  WORKER <K>\n
  RESULT <id> <kind> <num> <n>\n  followed by exactly <n> bytes of output

Server -> Worker
  RUN <id> <timeout> <command...>\n
  CANCEL <id>\n