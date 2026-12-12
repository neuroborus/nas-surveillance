/* Local fixture hook. It runs inside the supervised media process. */
#define _GNU_SOURCE
#include <errno.h>
#include <fcntl.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/resource.h>
#include <sys/stat.h>
#include <sys/syscall.h>
#include <unistd.h>

static void checkpoint(ssize_t written, size_t requested) {
    char record[128];
    int length = snprintf(record, sizeof(record), "%ld %zd %zu\n",
                          (long)getpid(), written, requested);
    int fd = open(getenv("DESCRIPTOR_CHECKPOINT"), O_WRONLY | O_CREAT | O_EXCL, 0600);
    if (fd < 0 || syscall(SYS_write, fd, record, (size_t)length) != length) {
        _exit(125);
    }
    close(fd);
}

ssize_t write(int fd, const void *buf, size_t count) {
    const char *target = getenv("DESCRIPTOR_WRITE_TARGET");
    struct stat input, output;
    int matches_target = target && fstat(fd, &input) == 0 &&
                         stat(target, &output) == 0 && input.st_ino == output.st_ino &&
                         input.st_dev == output.st_dev;
    const char *mode = matches_target ? getenv("DESCRIPTOR_PAUSE") : "";
    int inherited = strcmp(mode, "inherited-short") == 0;
    if (inherited) {
        struct rlimit limit;
        // Reach the inherited ceiling even though the fixture video is small.
        if (getrlimit(RLIMIT_FSIZE, &limit) != 0 || limit.rlim_cur != 512 * 1024 ||
            lseek(fd, (off_t)limit.rlim_cur - 16, SEEK_SET) < 0) {
            _exit(125);
        }
    }
    ssize_t written = syscall(SYS_write, fd, buf, count);
    int saved_errno = errno;
    if (written > 0 && matches_target) {
        if (inherited || strcmp(mode, "short") == 0 || strcmp(mode, "signal") == 0) {
            if ((size_t)written >= count) {
                _exit(125);
            }
            if (inherited || strcmp(mode, "short") == 0) {
                checkpoint(written, count);
                _exit(1);
            }
            struct rlimit core;
            if (getrlimit(RLIMIT_CORE, &core) != 0 || core.rlim_cur != 0 || core.rlim_max != 0) {
                _exit(125);
            }
            checkpoint(written, count);
            signal(SIGXFSZ, SIG_DFL);
            syscall(SYS_write, fd, buf, 1);
            _exit(0);
        }
        checkpoint(written, count);
        raise(SIGSTOP);
    }
    errno = saved_errno;
    return written;
}

__attribute__((destructor)) static void stop_after_report(void) {
    if (getenv("DESCRIPTOR_REPORT")) {
        struct stat report;
        if (fflush(stdout) != 0 || fstat(STDOUT_FILENO, &report) != 0 ||
            report.st_size <= 0) {
            _exit(125);
        }
        checkpoint(report.st_size, (size_t)report.st_size);
        raise(SIGSTOP);
    }
}
