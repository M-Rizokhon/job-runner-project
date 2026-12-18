/* Linked into the test server only, using --wrap. Never part of production. */
#define _GNU_SOURCE
#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <string.h>
#include <unistd.h>

ssize_t __real_write(int fd, const void *buffer, size_t length);
ssize_t __real_read(int fd, void *buffer, size_t length);
int __real_ftruncate(int fd, off_t length);
int __real_fsync(int fd);

static int write_failure, truncate_failure, sync_failure, repair_sync_failure;
static int reads_until_failure, read_failure_errno;

static int is_journal(int fd)
{
    char path[64], target[4096];
    snprintf(path, sizeof path, "/proc/self/fd/%d", fd);
    ssize_t length = readlink(path, target, sizeof target - 1);
    if (length < 9) return 0;
    target[length] = '\0';
    return strcmp(target + length - 9, "/jobs.log") == 0;
}

ssize_t __wrap_write(int fd, const void *buffer, size_t length)
{
    int saved = errno;
    if (!is_journal(fd)) return __real_write(fd, buffer, length);
    if (write_failure) {
        write_failure = 0;
        errno = EIO;
        return -1;
    }
    int marker = open(".journal-fault", O_RDONLY | O_CLOEXEC);
    if (marker != -1) {
        char mode[64] = "";
        ssize_t count = read(marker, mode, sizeof mode - 1);
        close(marker);
        unlink(".journal-fault");
        if (count > 0) {
            if (strcmp(mode, "eintr") == 0) {
                errno = EINTR;
                return -1;
            }
            if (strcmp(mode, "sync-error") == 0) sync_failure = 1;
            if (strcmp(mode, "repair-error") == 0 ||
                strcmp(mode, "repair-sync-error") == 0) {
                write_failure = 1;
                truncate_failure = strcmp(mode, "repair-error") == 0;
                repair_sync_failure = !truncate_failure;
                errno = saved;
                return __real_write(fd, buffer, length < 8 ? length : 8);
            }
            if (strcmp(mode, "short-write") == 0) {
                errno = saved;
                return __real_write(fd, buffer, length < 8 ? length : 8);
            }
        }
    }
    errno = saved;
    return __real_write(fd, buffer, length);
}

int __wrap_ftruncate(int fd, off_t length)
{
    if (is_journal(fd)) {
        write_failure = 0;
        if (truncate_failure) {
            truncate_failure = 0;
            errno = EIO;
            return -1;
        }
        if (repair_sync_failure) {
            repair_sync_failure = 0;
            sync_failure = 1;
        }
    }
    return __real_ftruncate(fd, length);
}

int __wrap_fsync(int fd)
{
    if (is_journal(fd) && sync_failure) {
        sync_failure = 0;
        errno = EIO;
        return -1;
    }
    return __real_fsync(fd);
}

ssize_t __wrap_read(int fd, void *buffer, size_t length)
{
    int saved = errno;
    if (is_journal(fd)) {
        int reader = (fcntl(fd, F_GETFL) & O_ACCMODE) == O_RDONLY;
        const char *name = reader ? ".journal-read-fault" : ".journal-open-fault";
        int marker = open(name, O_RDONLY | O_CLOEXEC);
        if (marker != -1) {
            char mode[32] = "";
            (void)__real_read(marker, mode, sizeof mode - 1);
            close(marker);
            unlink(name);
            reads_until_failure = reader ? 3 : 1;
            read_failure_errno = strcmp(mode, "eintr") == 0 ? EINTR : EIO;
        }
        if (reads_until_failure > 0 && --reads_until_failure == 0) {
            errno = read_failure_errno;
            return -1;
        }
    }
    errno = saved;
    return __real_read(fd, buffer, length);
}
