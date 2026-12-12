#include "runner.h"
#include <stdio.h>


int main(int argc, char* argv[]) {  
    if (argc <= 1) return 0;

    const char* command = argv[1];
    struct job_result res = run_job(command);

    fwrite(res.output, 1, res.output_len, stdout);

    char buf[100];
    result_to_string(&res, buf, sizeof buf);
    printf("%s\n", buf);
    

    return 0;
}






