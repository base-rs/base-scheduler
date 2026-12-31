// sysc.so: LD_PRELOAD counter of the calls a scheduler parks and wakes through. At exit it appends one line to
// $SYSC_OUT, if it counted any: "$SYSC_TAG futex_wait=N futex_wake=N futex_other=N epoll_wait=N (blocking) epoll_poll=N (timeout 0) write=N read=N sched_yield=N".
// Diagnostic only: it adds an atomic increment and a dlsym-resolved indirect call to each counted call.
#define _GNU_SOURCE
#include <dlfcn.h>
#include <linux/futex.h>
#include <stdarg.h>
#include <stdatomic.h>
#include <stdio.h>
#include <stdlib.h>
#include <sys/epoll.h>
#include <sys/syscall.h>
#include <unistd.h>

static atomic_long futex_wait, futex_wake, futex_other, epoll_waits, epoll_polls, writes, reads, yields;

long syscall(long number, ...) {
	static long (*real)(long, ...);
	if (!real) real = dlsym(RTLD_NEXT, "syscall");
	va_list arguments;
	va_start(arguments, number);
	long a = va_arg(arguments, long), b = va_arg(arguments, long), c = va_arg(arguments, long);
	long d = va_arg(arguments, long), e = va_arg(arguments, long), f = va_arg(arguments, long);
	va_end(arguments);
	if (number == SYS_futex) {
		int op = (int)b & FUTEX_CMD_MASK;
		if (op == FUTEX_WAIT || op == FUTEX_WAIT_BITSET) atomic_fetch_add(&futex_wait, 1);
		else if (op == FUTEX_WAKE || op == FUTEX_WAKE_BITSET) atomic_fetch_add(&futex_wake, 1);
		else atomic_fetch_add(&futex_other, 1);
	}
	return real(number, a, b, c, d, e, f);
}

int epoll_wait(int fd, struct epoll_event *events, int count, int timeout) {
	static int (*real)(int, struct epoll_event *, int, int);
	if (!real) real = dlsym(RTLD_NEXT, "epoll_wait");
	atomic_fetch_add(timeout == 0 ? &epoll_polls : &epoll_waits, 1);
	return real(fd, events, count, timeout);
}

int epoll_pwait(int fd, struct epoll_event *events, int count, int timeout, const __sigset_t *mask) {
	static int (*real)(int, struct epoll_event *, int, int, const __sigset_t *);
	if (!real) real = dlsym(RTLD_NEXT, "epoll_pwait");
	atomic_fetch_add(timeout == 0 ? &epoll_polls : &epoll_waits, 1);
	return real(fd, events, count, timeout, mask);
}

int epoll_pwait2(int fd, struct epoll_event *events, int count, const struct timespec *timeout, const __sigset_t *mask) {
	static int (*real)(int, struct epoll_event *, int, const struct timespec *, const __sigset_t *);
	if (!real) real = dlsym(RTLD_NEXT, "epoll_pwait2");
	atomic_fetch_add(timeout && !timeout->tv_sec && !timeout->tv_nsec ? &epoll_polls : &epoll_waits, 1);
	return real(fd, events, count, timeout, mask);
}

ssize_t write(int fd, const void *buffer, size_t count) {
	static ssize_t (*real)(int, const void *, size_t);
	if (!real) real = dlsym(RTLD_NEXT, "write");
	atomic_fetch_add(&writes, 1);
	return real(fd, buffer, count);
}

ssize_t read(int fd, void *buffer, size_t count) {
	static ssize_t (*real)(int, void *, size_t);
	if (!real) real = dlsym(RTLD_NEXT, "read");
	atomic_fetch_add(&reads, 1);
	return real(fd, buffer, count);
}

int sched_yield(void) {
	static int (*real)(void);
	if (!real) real = dlsym(RTLD_NEXT, "sched_yield");
	atomic_fetch_add(&yields, 1);
	return real();
}

__attribute__((destructor)) static void report(void) {
	const char *path = getenv("SYSC_OUT"), *tag = getenv("SYSC_TAG");
	if (!path) return;
	if (!(futex_wait | futex_wake | futex_other | epoll_waits | epoll_polls | writes | reads | yields)) return;
	FILE *out = fopen(path, "a");
	if (!out) return;
	fprintf(out, "%s futex_wait=%ld futex_wake=%ld futex_other=%ld epoll_wait=%ld epoll_poll=%ld write=%ld read=%ld sched_yield=%ld\n",
		tag ? tag : "-", futex_wait, futex_wake, futex_other, epoll_waits, epoll_polls, writes, reads, yields);
	fclose(out);
}
