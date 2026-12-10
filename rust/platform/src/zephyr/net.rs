// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0
//
// Ported from include/platform/zephyr/net_impl.h, Copyright (c) 2025 Vinicius Tadeu
// Zein.

//! Zephyr networking backend, ported from `platform/zephyr/net_impl.h`.
//!
//! The socket calls go through the C shim, which builds Zephyr's structures. Option
//! numbers and error codes have the values of the host backend here, and the shim turns
//! them into Zephyr's. Every `unsafe` block is a call into the shim with pointers to live
//! local values of the sizes passed.

use core::ffi::c_int;

use crate::net::SockAddrIn;

/// A socket: Zephyr's descriptor.
pub type Socket = c_int;

/// The value of a socket that is not one.
pub const SOMEIP_INVALID_SOCKET: Socket = -1;

/// Socket-level options.
pub const SOL_SOCKET: c_int = 1;
#[allow(missing_docs)]
pub const SO_REUSEADDR: c_int = 2;
#[allow(missing_docs)]
pub const SO_ERROR: c_int = 4;
#[allow(missing_docs)]
pub const SO_BROADCAST: c_int = 6;
#[allow(missing_docs)]
pub const SO_SNDBUF: c_int = 7;
#[allow(missing_docs)]
pub const SO_RCVBUF: c_int = 8;
#[allow(missing_docs)]
pub const SO_KEEPALIVE: c_int = 9;
#[allow(missing_docs)]
pub const SO_LINGER: c_int = 13;
#[allow(missing_docs)]
pub const SO_REUSEPORT: c_int = 15;
#[allow(missing_docs)]
pub const SO_RCVTIMEO: c_int = 20;
#[allow(missing_docs)]
pub const SO_SNDTIMEO: c_int = 21;
/// IP-level options.
pub const IPPROTO_IP: c_int = 0;
/// TCP-level options.
pub const IPPROTO_TCP: c_int = 6;
#[allow(missing_docs)]
pub const TCP_NODELAY: c_int = 1;
#[allow(missing_docs)]
pub const TCP_KEEPIDLE: c_int = 4;
#[allow(missing_docs)]
pub const TCP_KEEPINTVL: c_int = 5;
#[allow(missing_docs)]
pub const TCP_KEEPCNT: c_int = 6;
/// Whether the keep-alive timing options exist.
pub const TCP_KEEPALIVE_OPTIONS: bool = true;
#[allow(missing_docs)]
pub const IP_MULTICAST_IF: c_int = 32;
#[allow(missing_docs)]
pub const IP_MULTICAST_TTL: c_int = 33;
#[allow(missing_docs)]
pub const IP_MULTICAST_LOOP: c_int = 34;

#[allow(missing_docs)]
pub const SOMEIP_EINTR: c_int = 4;
#[allow(missing_docs)]
pub const SOMEIP_EBADF: c_int = 9;
#[allow(missing_docs)]
pub const SOMEIP_EAGAIN: c_int = 11;
#[allow(missing_docs)]
pub const SOMEIP_EWOULDBLOCK: c_int = 11;
#[allow(missing_docs)]
pub const SOMEIP_ETIMEDOUT: c_int = 110;
#[allow(missing_docs)]
pub const SOMEIP_EINPROGRESS: c_int = 115;

unsafe extern "C" {
    fn cpp_someip_socket(tcp: bool) -> c_int;
    fn cpp_someip_close(fd: c_int) -> c_int;
    fn cpp_someip_shutdown(fd: c_int) -> c_int;
    fn cpp_someip_set_nonblocking(fd: c_int, nonblocking: bool) -> c_int;
    fn cpp_someip_bind(fd: c_int, addr: u32, port: u16) -> c_int;
    fn cpp_someip_listen(fd: c_int, backlog: c_int) -> c_int;
    fn cpp_someip_connect(fd: c_int, addr: u32, port: u16) -> c_int;
    fn cpp_someip_accept(fd: c_int, addr: *mut u32, port: *mut u16) -> c_int;
    fn cpp_someip_getsockname(fd: c_int, addr: *mut u32, port: *mut u16) -> c_int;
    fn cpp_someip_select(
        nfds: c_int,
        readfds: *mut u64,
        writefds: *mut u64,
        timeout_us: i64,
    ) -> c_int;
    fn cpp_someip_setsockopt_int(fd: c_int, level: c_int, optname: c_int, value: c_int) -> c_int;
    fn cpp_someip_setsockopt_byte(fd: c_int, level: c_int, optname: c_int, value: u8) -> c_int;
    fn cpp_someip_setsockopt_addr(fd: c_int, level: c_int, optname: c_int, addr: u32) -> c_int;
    fn cpp_someip_setsockopt_linger(fd: c_int, on: bool, seconds: c_int) -> c_int;
    fn cpp_someip_setsockopt_timeout(fd: c_int, optname: c_int, timeout_ms: c_int) -> c_int;
    fn cpp_someip_getsockopt_int(
        fd: c_int,
        level: c_int,
        optname: c_int,
        value: *mut c_int,
    ) -> c_int;
    fn cpp_someip_membership(fd: c_int, add: bool, group: u32, interface: u32) -> c_int;
    fn cpp_someip_sendto(fd: c_int, data: *const u8, len: usize, addr: u32, port: u16) -> isize;
    fn cpp_someip_recvfrom(
        fd: c_int,
        buf: *mut u8,
        len: usize,
        addr: *mut u32,
        port: *mut u16,
    ) -> isize;
    fn cpp_someip_send(fd: c_int, data: *const u8, len: usize, flags: c_int) -> isize;
    fn cpp_someip_recv(fd: c_int, buf: *mut u8, len: usize, flags: c_int) -> isize;
    fn cpp_someip_errno() -> c_int;
}

/* ---------- Socket lifecycle ----------------------------------------------- */

/// A UDP socket over IPv4, or [`SOMEIP_INVALID_SOCKET`].
pub fn udp_socket() -> Socket {
    // SAFETY: plain scalar call.
    unsafe { cpp_someip_socket(false) }
}

/// A TCP socket over IPv4, or [`SOMEIP_INVALID_SOCKET`].
pub fn tcp_socket() -> Socket {
    // SAFETY: plain scalar call.
    unsafe { cpp_someip_socket(true) }
}

#[allow(missing_docs)]
pub fn close_socket(fd: Socket) -> c_int {
    // SAFETY: plain scalar call.
    unsafe { cpp_someip_close(fd) }
}

#[allow(missing_docs)]
pub fn shutdown_socket(fd: Socket) -> c_int {
    // SAFETY: plain scalar call.
    unsafe { cpp_someip_shutdown(fd) }
}

#[allow(missing_docs)]
pub fn set_nonblocking(fd: Socket) -> c_int {
    // SAFETY: plain scalar call.
    unsafe { cpp_someip_set_nonblocking(fd, true) }
}

#[allow(missing_docs)]
pub fn set_blocking(fd: Socket) -> c_int {
    // SAFETY: plain scalar call.
    unsafe { cpp_someip_set_nonblocking(fd, false) }
}

/* ---------- Socket creation & connection ----------------------------------- */

#[allow(missing_docs)]
pub fn bind_socket(fd: Socket, addr: &SockAddrIn) -> c_int {
    // SAFETY: plain scalar call.
    unsafe { cpp_someip_bind(fd, addr.addr, addr.port) }
}

#[allow(missing_docs)]
pub fn listen_socket(fd: Socket, backlog: c_int) -> c_int {
    // SAFETY: plain scalar call.
    unsafe { cpp_someip_listen(fd, backlog) }
}

#[allow(missing_docs)]
pub fn connect_socket(fd: Socket, addr: &SockAddrIn) -> c_int {
    // SAFETY: plain scalar call.
    unsafe { cpp_someip_connect(fd, addr.addr, addr.port) }
}

/// Accepts a connection: its socket, or [`SOMEIP_INVALID_SOCKET`], and its peer.
pub fn accept_socket(fd: Socket) -> (Socket, SockAddrIn) {
    let mut peer = SockAddrIn::default();
    // SAFETY: the pointers are to live locals.
    let accepted = unsafe { cpp_someip_accept(fd, &mut peer.addr, &mut peer.port) };
    (accepted, peer)
}

/// The address a socket is bound to.
pub fn get_sock_name(fd: Socket) -> Option<SockAddrIn> {
    let mut name = SockAddrIn::default();
    // SAFETY: the pointers are to live locals.
    let rc = unsafe { cpp_someip_getsockname(fd, &mut name.addr, &mut name.port) };
    (rc == 0).then_some(name)
}

/* ---------- I/O multiplexing ----------------------------------------------- */

/// A set of sockets for [`select`]. It holds descriptors below 64, which is more than
/// a Zephyr application has.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct FdSet {
    bits: u64,
}

impl FdSet {
    /// A set of no sockets: `FD_ZERO`.
    pub const fn new() -> Self {
        Self { bits: 0 }
    }

    /// Adds a socket: `FD_SET`. A descriptor the set has no room for is not added.
    pub fn set(&mut self, fd: Socket) {
        if (0..64).contains(&fd) {
            self.bits |= 1 << fd;
        }
    }

    /// Whether a socket is in the set: `FD_ISSET`.
    pub fn is_set(&self, fd: Socket) -> bool {
        (0..64).contains(&fd) && self.bits & (1 << fd) != 0
    }
}

/// Waits until a socket of `readfds` can be read or one of `writefds` written, or for
/// `timeout`: the number of sockets ready, zero on a timeout, or a negative value. The
/// sets are left holding the sockets that are ready.
pub fn select(
    nfds: c_int,
    readfds: Option<&mut FdSet>,
    writefds: Option<&mut FdSet>,
    timeout: core::time::Duration,
) -> c_int {
    let pointer = |set: Option<&mut FdSet>| {
        set.map_or(core::ptr::null_mut(), |set| core::ptr::from_mut(&mut set.bits))
    };
    let timeout_us = i64::try_from(timeout.as_micros()).unwrap_or(i64::MAX);
    // SAFETY: each mask is null or a live u64.
    unsafe { cpp_someip_select(nfds, pointer(readfds), pointer(writefds), timeout_us) }
}

/* ---------- Address conversion --------------------------------------------- */

/// The address dotted text names, in network byte order, or `INADDR_NONE` if it names
/// none. Zephyr lacks `inet_addr`; as the C++ does, this takes what `inet_pton` takes.
pub fn inet_addr(text: &[u8]) -> u32 {
    crate::net::inet_pton(text).unwrap_or(crate::net::INADDR_NONE)
}

/* ---------- Socket options ------------------------------------------------- */

/// Sets a socket option that takes an `int`.
pub fn setsockopt_int(fd: Socket, level: c_int, optname: c_int, value: c_int) -> c_int {
    // SAFETY: plain scalar call.
    unsafe { cpp_someip_setsockopt_int(fd, level, optname, value) }
}

/// Sets a socket option that takes one byte.
pub fn setsockopt_byte(fd: Socket, level: c_int, optname: c_int, value: u8) -> c_int {
    // SAFETY: plain scalar call.
    unsafe { cpp_someip_setsockopt_byte(fd, level, optname, value) }
}

/// Sets a socket option that takes an IPv4 address in network byte order.
pub fn setsockopt_addr(fd: Socket, level: c_int, optname: c_int, addr: u32) -> c_int {
    // SAFETY: plain scalar call.
    unsafe { cpp_someip_setsockopt_addr(fd, level, optname, addr) }
}

/// Sets `SO_LINGER`.
pub fn setsockopt_linger(fd: Socket, on: bool, seconds: c_int) -> c_int {
    // SAFETY: plain scalar call.
    unsafe { cpp_someip_setsockopt_linger(fd, on, seconds) }
}

/// Reads a socket option that gives an `int`.
pub fn getsockopt_int(fd: Socket, level: c_int, optname: c_int) -> Option<c_int> {
    let mut value: c_int = 0;
    // SAFETY: the pointer is to a live local.
    let rc = unsafe { cpp_someip_getsockopt_int(fd, level, optname, &mut value) };
    (rc == 0).then_some(value)
}

/// Joins a multicast group on an interface, both IPv4 addresses in network byte order.
pub fn add_membership(fd: Socket, group: u32, interface: u32) -> c_int {
    // SAFETY: plain scalar call.
    unsafe { cpp_someip_membership(fd, true, group, interface) }
}

/// Leaves a multicast group.
pub fn drop_membership(fd: Socket, group: u32, interface: u32) -> c_int {
    // SAFETY: plain scalar call.
    unsafe { cpp_someip_membership(fd, false, group, interface) }
}

/* ---------- Data transfer -------------------------------------------------- */

/// Sends a datagram: the bytes sent, or a negative value.
pub fn send_to(fd: Socket, data: &[u8], dest: &SockAddrIn) -> isize {
    // SAFETY: `data` is live for its length.
    unsafe { cpp_someip_sendto(fd, data.as_ptr(), data.len(), dest.addr, dest.port) }
}

/// Enable ancillary destination-address reporting on a UDP socket. Zephyr has none, so
/// this fails, as in the C++.
pub fn enable_recv_dest(_fd: Socket) -> c_int {
    -1
}

/// What [`recv_from_with_dest`] received.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Received {
    /// The bytes received, or a negative value.
    pub size: isize,
    /// Who sent the datagram.
    pub source: SockAddrIn,
    /// The IPv4 address the datagram was sent to. Zephyr does not report it.
    pub destination: Option<u32>,
}

/// recvfrom. The destination of the datagram is not reported.
pub fn recv_from_with_dest(fd: Socket, buf: &mut [u8]) -> Received {
    let mut source = SockAddrIn::default();
    // SAFETY: `buf` is live for its length, and the pointers are to live locals.
    let size = unsafe {
        cpp_someip_recvfrom(fd, buf.as_mut_ptr(), buf.len(), &mut source.addr, &mut source.port)
    };
    Received { size, source, destination: None }
}

/// Sends on a connected socket: the bytes sent, or a negative value.
pub fn send_bytes(fd: Socket, data: &[u8], flags: c_int) -> isize {
    // SAFETY: `data` is live for its length.
    unsafe { cpp_someip_send(fd, data.as_ptr(), data.len(), flags) }
}

/// Receives on a connected socket: the bytes received, zero at the end of the stream, or
/// a negative value.
pub fn recv_bytes(fd: Socket, buf: &mut [u8], flags: c_int) -> isize {
    // SAFETY: `buf` is live for its length.
    unsafe { cpp_someip_recv(fd, buf.as_mut_ptr(), buf.len(), flags) }
}

/* ---------- Timeout helper ------------------------------------------------- */

/// Sets `SO_RCVTIMEO` or `SO_SNDTIMEO`.
pub fn set_socket_timeout(fd: Socket, optname: c_int, timeout_ms: c_int) -> c_int {
    // SAFETY: plain scalar call.
    unsafe { cpp_someip_setsockopt_timeout(fd, optname, timeout_ms) }
}

/* ---------- Error reporting ------------------------------------------------ */

/// The calling thread's last socket error, as one of the `SOMEIP_E*` codes or a value
/// that equals none of them.
pub fn socket_errno() -> c_int {
    // SAFETY: the shim function takes nothing.
    unsafe { cpp_someip_errno() }
}
