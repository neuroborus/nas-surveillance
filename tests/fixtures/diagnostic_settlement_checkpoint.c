#define _GNU_SOURCE
#include <dlfcn.h>
#include <fcntl.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

static void checkpoint(const char *variable) {
    const char *path = getenv(variable);
    if (!path)
        return;
    int fd = open(path, O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC, 0600);
    if (fd < 0)
        return;
    close(fd);
    raise(SIGSTOP);
}

ssize_t pread64(int fd, void *buffer, size_t count, off64_t offset) {
    ssize_t (*read_at)(int, void *, size_t, off64_t) = dlsym(RTLD_NEXT, "pread64");
    if (offset == 0) {
        char descriptor[64], path[4096];
        snprintf(descriptor, sizeof(descriptor), "/proc/self/fd/%d", fd);
        ssize_t size = readlink(descriptor, path, sizeof(path) - 1);
        const char suffix[] = "/original.mp4";
        if (size >= (ssize_t)sizeof(suffix) - 1
            && memcmp(path + size - sizeof(suffix) + 1, suffix, sizeof(suffix) - 1) == 0)
            checkpoint("DIAGNOSTIC_BEFORE_RECEIPTS");
    }
    return read_at(fd, buffer, count, offset);
}

int unlinkat(int directory, const char *name, int flags) {
    int (*remove_at)(int, const char *, int) = dlsym(RTLD_NEXT, "unlinkat");
    if (strcmp(name, "surveillance.db") == 0)
        checkpoint("DIAGNOSTIC_BEFORE_DB_REMOVAL");
    return remove_at(directory, name, flags);
}
