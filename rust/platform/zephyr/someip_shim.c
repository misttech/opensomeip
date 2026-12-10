// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// The C shim between opensomeip-platform's `zephyr` backend and Zephyr.
//
// Rust does not depend on Zephyr's headers or on generated bindings. This file exports
// `cpp_someip_`-prefixed functions that take and return plain scalars and pointers to
// bytes. Each is argument marshalling plus one Zephyr call, the counterpart of an inline
// wrapper in include/platform/zephyr/thread_impl.h or net_impl.h. Kernel objects live
// here, because their sizes depend on the kernel's configuration.

#include <errno.h>
#include <string.h>

#include <zephyr/kernel.h>
#include <zephyr/net/socket.h>
#include <zephyr/sys/printk.h>

#ifndef CONFIG_SOMEIP_THREAD_STACK_SIZE
#define CONFIG_SOMEIP_THREAD_STACK_SIZE 4096
#endif

/* ---------- Memory ---------------------------------------------------------- */

void *cpp_someip_alloc(size_t align, size_t size)
{
	return k_aligned_alloc(MAX(align, sizeof(void *)), size);
}

void cpp_someip_free(void *ptr)
{
	k_free(ptr);
}

/* ---------- Mutex and condition variable ------------------------------------ */

void *cpp_someip_mutex_new(void)
{
	struct k_mutex *mutex = k_malloc(sizeof(*mutex));

	if (mutex != NULL) {
		k_mutex_init(mutex);
	}
	return mutex;
}

void cpp_someip_mutex_lock(void *mutex)
{
	(void)k_mutex_lock(mutex, K_FOREVER);
}

void cpp_someip_mutex_unlock(void *mutex)
{
	(void)k_mutex_unlock(mutex);
}

bool cpp_someip_mutex_try_lock(void *mutex)
{
	return k_mutex_lock(mutex, K_NO_WAIT) == 0;
}

void *cpp_someip_condvar_new(void)
{
	struct k_condvar *condvar = k_malloc(sizeof(*condvar));

	if (condvar != NULL) {
		k_condvar_init(condvar);
	}
	return condvar;
}

void cpp_someip_condvar_signal(void *condvar)
{
	(void)k_condvar_signal(condvar);
}

void cpp_someip_condvar_broadcast(void *condvar)
{
	(void)k_condvar_broadcast(condvar);
}

void cpp_someip_condvar_wait(void *condvar, void *mutex)
{
	(void)k_condvar_wait(condvar, mutex, K_FOREVER);
}

/* ---------- Threads --------------------------------------------------------- */

// A thread with its stack, as the C++ Thread object holds them.
struct someip_thread {
	struct k_thread thread;
	K_KERNEL_STACK_MEMBER(stack, CONFIG_SOMEIP_THREAD_STACK_SIZE);
};

static void someip_thread_trampoline(void *entry, void *arg, void *unused)
{
	ARG_UNUSED(unused);
	((void (*)(void *))entry)(arg);
}

// Starts a thread that calls `entry(arg)`, or returns NULL if there is no memory for it.
void *cpp_someip_thread_create(void (*entry)(void *), void *arg)
{
	struct someip_thread *self =
		k_aligned_alloc(__alignof__(struct someip_thread), sizeof(*self));

	if (self == NULL) {
		return NULL;
	}
	memset(&self->thread, 0, sizeof(self->thread));
	k_thread_create(&self->thread, self->stack, K_KERNEL_STACK_SIZEOF(self->stack),
			someip_thread_trampoline, (void *)entry, arg, NULL, K_PRIO_PREEMPT(7), 0,
			K_NO_WAIT);
	return self;
}

// Waits for the thread to end and frees it.
void cpp_someip_thread_join(void *thread)
{
	struct someip_thread *self = thread;

	(void)k_thread_join(&self->thread, K_FOREVER);
	k_free(self);
}

// Ends the thread where it is and frees it.
void cpp_someip_thread_abort(void *thread)
{
	struct someip_thread *self = thread;

	k_thread_abort(&self->thread);
	k_free(self);
}

bool cpp_someip_thread_is_current(void *thread)
{
	struct someip_thread *self = thread;

	return k_current_get() == &self->thread;
}

uintptr_t cpp_someip_current_thread(void)
{
	return (uintptr_t)k_current_get();
}

void cpp_someip_msleep(int32_t milliseconds)
{
	(void)k_msleep(milliseconds);
}

/* ---------- Time and console ------------------------------------------------ */

uint64_t cpp_someip_uptime_ns(void)
{
	return k_ticks_to_ns_floor64(k_uptime_ticks());
}

void cpp_someip_console_write(const uint8_t *bytes, size_t len)
{
	/* One call for the whole slice: printk("%c") per byte set up a format state per byte. */
	k_str_out((char *)bytes, len);
}

/* ---------- Sockets --------------------------------------------------------- */

// Addresses cross as an IPv4 address in network byte order and a port in host order.

static void to_sockaddr(struct sockaddr_in *out, uint32_t addr, uint16_t port)
{
	memset(out, 0, sizeof(*out));
	out->sin_family = AF_INET;
	out->sin_addr.s_addr = addr;
	out->sin_port = htons(port);
}

static void from_sockaddr(const struct sockaddr_in *in, uint32_t *addr, uint16_t *port)
{
	*addr = in->sin_addr.s_addr;
	*port = ntohs(in->sin_port);
}

int cpp_someip_socket(bool tcp)
{
	return tcp ? zsock_socket(AF_INET, SOCK_STREAM, IPPROTO_TCP)
		   : zsock_socket(AF_INET, SOCK_DGRAM, IPPROTO_UDP);
}

int cpp_someip_close(int fd)
{
	return zsock_close(fd);
}

int cpp_someip_shutdown(int fd)
{
	return zsock_shutdown(fd, ZSOCK_SHUT_RDWR);
}

int cpp_someip_set_nonblocking(int fd, bool nonblocking)
{
	int flags = zsock_fcntl(fd, ZVFS_F_GETFL, 0);

	if (flags < 0) {
		return -1;
	}
	if (nonblocking) {
		flags |= ZVFS_O_NONBLOCK;
	} else {
		flags &= ~ZVFS_O_NONBLOCK;
	}
	return zsock_fcntl(fd, ZVFS_F_SETFL, flags);
}

int cpp_someip_bind(int fd, uint32_t addr, uint16_t port)
{
	struct sockaddr_in sa;

	to_sockaddr(&sa, addr, port);
	return zsock_bind(fd, (struct sockaddr *)&sa, sizeof(sa));
}

int cpp_someip_listen(int fd, int backlog)
{
	return zsock_listen(fd, backlog);
}

int cpp_someip_connect(int fd, uint32_t addr, uint16_t port)
{
	struct sockaddr_in sa;

	to_sockaddr(&sa, addr, port);
	return zsock_connect(fd, (struct sockaddr *)&sa, sizeof(sa));
}

int cpp_someip_accept(int fd, uint32_t *addr, uint16_t *port)
{
	struct sockaddr_in sa = {0};
	socklen_t len = sizeof(sa);
	int accepted = zsock_accept(fd, (struct sockaddr *)&sa, &len);

	from_sockaddr(&sa, addr, port);
	return accepted;
}

int cpp_someip_getsockname(int fd, uint32_t *addr, uint16_t *port)
{
	struct sockaddr_in sa = {0};
	socklen_t len = sizeof(sa);
	int rc = zsock_getsockname(fd, (struct sockaddr *)&sa, &len);

	from_sockaddr(&sa, addr, port);
	return rc;
}

// A set of sockets crosses as a mask with bit `fd` set, so a socket above 63 cannot be
// waited for. The masks are left holding the sockets that are ready.
int cpp_someip_select(int nfds, uint64_t *readfds, uint64_t *writefds, int64_t timeout_us)
{
	zsock_fd_set sets[2];
	uint64_t *masks[2] = {readfds, writefds};
	struct zsock_timeval tv = {
		.tv_sec = timeout_us / 1000000,
		.tv_usec = timeout_us % 1000000,
	};
	int rc;

	for (int i = 0; i < 2; i++) {
		ZSOCK_FD_ZERO(&sets[i]);
		for (int fd = 0; masks[i] != NULL && fd < 64; fd++) {
			if ((*masks[i] >> fd) & 1U) {
				ZSOCK_FD_SET(fd, &sets[i]);
			}
		}
	}
	rc = zsock_select(nfds, readfds != NULL ? &sets[0] : NULL,
			  writefds != NULL ? &sets[1] : NULL, NULL, &tv);
	for (int i = 0; i < 2; i++) {
		if (masks[i] == NULL) {
			continue;
		}
		*masks[i] = 0;
		for (int fd = 0; rc > 0 && fd < 64 && fd < nfds; fd++) {
			if (ZSOCK_FD_ISSET(fd, &sets[i])) {
				*masks[i] |= (uint64_t)1 << fd;
			}
		}
	}
	return rc;
}

// The option numbers of opensomeip_platform::net, which are Linux's, as Zephyr's.
// Returns false for an option Zephyr has no counterpart of.
static bool map_option(int level, int optname, int *zlevel, int *zoptname)
{
	if (level == 1) { /* SOL_SOCKET */
		*zlevel = SOL_SOCKET;
		switch (optname) {
		case 2: *zoptname = SO_REUSEADDR; return true;
		case 4: *zoptname = SO_ERROR; return true;
		case 6: *zoptname = SO_BROADCAST; return true;
		case 7: *zoptname = SO_SNDBUF; return true;
		case 8: *zoptname = SO_RCVBUF; return true;
		case 9: *zoptname = SO_KEEPALIVE; return true;
		case 13: *zoptname = SO_LINGER; return true;
		case 15: *zoptname = SO_REUSEPORT; return true;
		case 20: *zoptname = SO_RCVTIMEO; return true;
		case 21: *zoptname = SO_SNDTIMEO; return true;
		default: return false;
		}
	}
	if (level == 0) { /* IPPROTO_IP */
		*zlevel = IPPROTO_IP;
		switch (optname) {
		case 32: *zoptname = IP_MULTICAST_IF; return true;
		case 33: *zoptname = IP_MULTICAST_TTL; return true;
		case 34: *zoptname = IP_MULTICAST_LOOP; return true;
		case 35: *zoptname = IP_ADD_MEMBERSHIP; return true;
		case 36: *zoptname = IP_DROP_MEMBERSHIP; return true;
		default: return false;
		}
	}
	if (level == 6) { /* IPPROTO_TCP */
		*zlevel = IPPROTO_TCP;
		switch (optname) {
		case 1: *zoptname = TCP_NODELAY; return true;
		case 4: *zoptname = TCP_KEEPIDLE; return true;
		case 5: *zoptname = TCP_KEEPINTVL; return true;
		case 6: *zoptname = TCP_KEEPCNT; return true;
		default: return false;
		}
	}
	return false;
}

static int set_option(int fd, int level, int optname, const void *value, socklen_t len)
{
	int zlevel;
	int zoptname;

	if (!map_option(level, optname, &zlevel, &zoptname)) {
		errno = ENOPROTOOPT;
		return -1;
	}
	return zsock_setsockopt(fd, zlevel, zoptname, value, len);
}

int cpp_someip_setsockopt_int(int fd, int level, int optname, int value)
{
	return set_option(fd, level, optname, &value, sizeof(value));
}

int cpp_someip_setsockopt_byte(int fd, int level, int optname, uint8_t value)
{
	return set_option(fd, level, optname, &value, sizeof(value));
}

int cpp_someip_setsockopt_addr(int fd, int level, int optname, uint32_t addr)
{
	struct in_addr value = {.s_addr = addr};

	return set_option(fd, level, optname, &value, sizeof(value));
}

int cpp_someip_setsockopt_linger(int fd, bool on, int seconds)
{
	// POSIX's struct linger, which Zephyr declares only with CONFIG_POSIX_API.
	struct {
		int l_onoff;
		int l_linger;
	} value = {.l_onoff = on ? 1 : 0, .l_linger = seconds};

	return zsock_setsockopt(fd, SOL_SOCKET, SO_LINGER, &value, sizeof(value));
}

int cpp_someip_setsockopt_timeout(int fd, int optname, int timeout_ms)
{
	struct zsock_timeval value = {
		.tv_sec = timeout_ms / 1000,
		.tv_usec = (timeout_ms % 1000) * 1000,
	};

	return set_option(fd, 1, optname, &value, sizeof(value));
}

int cpp_someip_getsockopt_int(int fd, int level, int optname, int *value)
{
	int zlevel;
	int zoptname;
	socklen_t len = sizeof(*value);

	if (!map_option(level, optname, &zlevel, &zoptname)) {
		errno = ENOPROTOOPT;
		return -1;
	}
	return zsock_getsockopt(fd, zlevel, zoptname, value, &len);
}

int cpp_someip_membership(int fd, bool add, uint32_t group, uint32_t interface)
{
	struct ip_mreq value = {
		.imr_multiaddr = {.s_addr = group},
		.imr_interface = {.s_addr = interface},
	};

	return zsock_setsockopt(fd, IPPROTO_IP, add ? IP_ADD_MEMBERSHIP : IP_DROP_MEMBERSHIP,
				&value, sizeof(value));
}

ssize_t cpp_someip_sendto(int fd, const uint8_t *data, size_t len, uint32_t addr, uint16_t port)
{
	struct sockaddr_in sa;

	to_sockaddr(&sa, addr, port);
	return zsock_sendto(fd, data, len, 0, (struct sockaddr *)&sa, sizeof(sa));
}

ssize_t cpp_someip_recvfrom(int fd, uint8_t *buf, size_t len, uint32_t *addr, uint16_t *port)
{
	struct sockaddr_in sa = {0};
	socklen_t sa_len = sizeof(sa);
	ssize_t received = zsock_recvfrom(fd, buf, len, 0, (struct sockaddr *)&sa, &sa_len);

	from_sockaddr(&sa, addr, port);
	return received;
}

ssize_t cpp_someip_send(int fd, const uint8_t *data, size_t len, int flags)
{
	return zsock_send(fd, data, len, flags);
}

ssize_t cpp_someip_recv(int fd, uint8_t *buf, size_t len, int flags)
{
	return zsock_recv(fd, buf, len, flags);
}

// The calling thread's errno, with the codes opensomeip_platform::net names given
// Linux's numbers. Any other code is returned above 10000, so it equals none of them.
int cpp_someip_errno(void)
{
	switch (errno) {
	case EINTR: return 4;
	case EBADF: return 9;
	case EAGAIN: return 11;
#if EWOULDBLOCK != EAGAIN
	case EWOULDBLOCK: return 11;
#endif
	case ETIMEDOUT: return 110;
	case EINPROGRESS: return 115;
	default: return 10000 + errno;
	}
}
