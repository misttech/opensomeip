// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0
//
// Ported from include/platform/posix/net_impl.h, Copyright (c) 2025 Vinicius Tadeu Zein.

//! POSIX/Host networking backend, ported from `platform/posix/net_impl.h`.
//!
//! The declarations and constants below are those of Linux and its C library, written
//! out by hand: the port takes no crate for them. Every `unsafe` block is a call to one
//! of these C functions with pointers to live local values of the sizes passed.

use core::ffi::{c_char, c_int, c_void};
use core::mem::size_of;

use crate::net::SockAddrIn;

#[cfg(not(target_os = "linux"))]
compile_error!("the host backend's socket declarations are for Linux");

/// A socket: the C++ `someip_socket_t`.
pub type Socket = c_int;

/// No socket.
pub const SOMEIP_INVALID_SOCKET: Socket = -1;

const AF_INET: c_int = 2;
const SOCK_STREAM: c_int = 1;
const SOCK_DGRAM: c_int = 2;
const SHUT_RDWR: c_int = 2;
const F_GETFL: c_int = 3;
const F_SETFL: c_int = 4;
const O_NONBLOCK: c_int = 0o4000;
const IP_PKTINFO: c_int = 8;
const IP_ADD_MEMBERSHIP: c_int = 35;
const IP_DROP_MEMBERSHIP: c_int = 36;

/// Socket-level options: the C `SOL_SOCKET`.
pub const SOL_SOCKET: c_int = 1;
/// The C `SO_REUSEADDR`.
pub const SO_REUSEADDR: c_int = 2;
/// The C `SO_ERROR`.
pub const SO_ERROR: c_int = 4;
/// The C `SO_BROADCAST`.
pub const SO_BROADCAST: c_int = 6;
/// The C `SO_SNDBUF`.
pub const SO_SNDBUF: c_int = 7;
/// The C `SO_RCVBUF`.
pub const SO_RCVBUF: c_int = 8;
/// The C `SO_KEEPALIVE`.
pub const SO_KEEPALIVE: c_int = 9;
/// The C `SO_LINGER`.
pub const SO_LINGER: c_int = 13;
/// The C `SO_REUSEPORT`.
pub const SO_REUSEPORT: c_int = 15;
/// The C `SO_RCVTIMEO`.
pub const SO_RCVTIMEO: c_int = 20;
/// The C `SO_SNDTIMEO`.
pub const SO_SNDTIMEO: c_int = 21;
/// IP-level options: the C `IPPROTO_IP`.
pub const IPPROTO_IP: c_int = 0;
/// TCP-level options: the C `IPPROTO_TCP`.
pub const IPPROTO_TCP: c_int = 6;
/// The C `TCP_NODELAY`.
pub const TCP_NODELAY: c_int = 1;
/// The C `TCP_KEEPIDLE`.
pub const TCP_KEEPIDLE: c_int = 4;
/// The C `TCP_KEEPINTVL`.
pub const TCP_KEEPINTVL: c_int = 5;
/// The C `TCP_KEEPCNT`.
pub const TCP_KEEPCNT: c_int = 6;
/// Whether sockets take the TCP keep-alive options. The C++ leaves them out on embedded
/// Zephyr and on lwIP.
pub const TCP_KEEPALIVE_OPTIONS: bool = true;
/// The C `IP_MULTICAST_IF`.
pub const IP_MULTICAST_IF: c_int = 32;
/// The C `IP_MULTICAST_TTL`.
pub const IP_MULTICAST_TTL: c_int = 33;
/// The C `IP_MULTICAST_LOOP`.
pub const IP_MULTICAST_LOOP: c_int = 34;

/// The C `EINTR`.
pub const SOMEIP_EINTR: c_int = 4;
/// The C `EBADF`.
pub const SOMEIP_EBADF: c_int = 9;
/// The C `EAGAIN`.
pub const SOMEIP_EAGAIN: c_int = 11;
/// The C `EWOULDBLOCK`, which is `EAGAIN` on Linux.
pub const SOMEIP_EWOULDBLOCK: c_int = 11;
/// The C `ETIMEDOUT`.
pub const SOMEIP_ETIMEDOUT: c_int = 110;
/// The C `EINPROGRESS`.
pub const SOMEIP_EINPROGRESS: c_int = 115;

/// The C `struct sockaddr_in`.
#[repr(C)]
#[derive(Clone, Copy, Default)]
struct CSockAddrIn {
    sin_family: u16,
    sin_port: u16,
    sin_addr: u32,
    sin_zero: [u8; 8],
}

const SOCKADDR_IN_LEN: u32 = size_of::<CSockAddrIn>() as u32;

impl From<&SockAddrIn> for CSockAddrIn {
    fn from(addr: &SockAddrIn) -> Self {
        Self {
            sin_family: AF_INET as u16,
            sin_port: addr.port.to_be(),
            sin_addr: addr.addr,
            sin_zero: [0; 8],
        }
    }
}

impl From<CSockAddrIn> for SockAddrIn {
    fn from(addr: CSockAddrIn) -> Self {
        Self { addr: addr.sin_addr, port: u16::from_be(addr.sin_port) }
    }
}

/// The C `struct ip_mreq`.
#[repr(C)]
struct IpMreq {
    imr_multiaddr: u32,
    imr_interface: u32,
}

/// The C `struct timeval` of a 64-bit Linux.
#[repr(C)]
struct Timeval {
    tv_sec: i64,
    tv_usec: i64,
}

/// The C `struct iovec`.
#[repr(C)]
struct Iovec {
    iov_base: *mut c_void,
    iov_len: usize,
}

/// The C `struct msghdr` of a 64-bit Linux.
#[repr(C)]
struct Msghdr {
    msg_name: *mut c_void,
    msg_namelen: u32,
    msg_iov: *mut Iovec,
    msg_iovlen: usize,
    msg_control: *mut c_void,
    msg_controllen: usize,
    msg_flags: c_int,
}

/// The C `struct cmsghdr` of a 64-bit Linux.
#[repr(C)]
#[derive(Clone, Copy)]
struct Cmsghdr {
    cmsg_len: usize,
    cmsg_level: c_int,
    cmsg_type: c_int,
}

/// The C `struct in_pktinfo`.
#[repr(C)]
#[derive(Clone, Copy)]
struct InPktinfo {
    ipi_ifindex: c_int,
    ipi_spec_dst: u32,
    ipi_addr: u32,
}

#[cfg(not(target_pointer_width = "64"))]
compile_error!("the host backend's socket structures are those of a 64-bit Linux");

unsafe extern "C" {
    fn socket(domain: c_int, kind: c_int, protocol: c_int) -> c_int;
    fn close(fd: c_int) -> c_int;
    fn shutdown(fd: c_int, how: c_int) -> c_int;
    fn fcntl(fd: c_int, cmd: c_int, ...) -> c_int;
    fn bind(fd: c_int, addr: *const CSockAddrIn, addrlen: u32) -> c_int;
    fn listen(fd: c_int, backlog: c_int) -> c_int;
    fn connect(fd: c_int, addr: *const CSockAddrIn, addrlen: u32) -> c_int;
    fn accept(fd: c_int, addr: *mut CSockAddrIn, addrlen: *mut u32) -> c_int;
    fn getsockname(fd: c_int, addr: *mut CSockAddrIn, addrlen: *mut u32) -> c_int;
    fn setsockopt(
        fd: c_int,
        level: c_int,
        optname: c_int,
        optval: *const c_void,
        optlen: u32,
    ) -> c_int;
    fn getsockopt(
        fd: c_int,
        level: c_int,
        optname: c_int,
        optval: *mut c_void,
        optlen: *mut u32,
    ) -> c_int;
    fn sendto(
        fd: c_int,
        buf: *const c_void,
        len: usize,
        flags: c_int,
        dest: *const CSockAddrIn,
        addrlen: u32,
    ) -> isize;
    fn recvmsg(fd: c_int, msg: *mut Msghdr, flags: c_int) -> isize;
    fn send(fd: c_int, buf: *const c_void, len: usize, flags: c_int) -> isize;
    fn recv(fd: c_int, buf: *mut c_void, len: usize, flags: c_int) -> isize;
    #[link_name = "select"]
    fn c_select(
        nfds: c_int,
        readfds: *mut FdSet,
        writefds: *mut FdSet,
        exceptfds: *mut FdSet,
        timeout: *mut Timeval,
    ) -> c_int;
    #[link_name = "inet_addr"]
    fn c_inet_addr(cp: *const c_char) -> u32;
}

/* ---------- Socket lifecycle ----------------------------------------------- */

/// A new UDP socket over IPv4, or `SOMEIP_INVALID_SOCKET`.
pub fn udp_socket() -> Socket {
    // SAFETY: socket() takes no pointers.
    unsafe { socket(AF_INET, SOCK_DGRAM, 0) }
}

/// A new TCP socket over IPv4, or `SOMEIP_INVALID_SOCKET`.
pub fn tcp_socket() -> Socket {
    // SAFETY: socket() takes no pointers.
    unsafe { socket(AF_INET, SOCK_STREAM, 0) }
}

/// Closes a socket. Implements REQ_PLATFORM_POSIX_003, REQ_PAL_NET_CLOSE.
pub fn close_socket(fd: Socket) -> c_int {
    // SAFETY: close() takes no pointers; a descriptor that is not open is refused.
    unsafe { close(fd) }
}

/// Ends both directions of a socket. Implements REQ_PAL_NET_SHUTDOWN.
pub fn shutdown_socket(fd: Socket) -> c_int {
    // SAFETY: shutdown() takes no pointers.
    unsafe { shutdown(fd, SHUT_RDWR) }
}

fn set_nonblock_flag(fd: Socket, on: bool) -> c_int {
    // SAFETY: fcntl(F_GETFL) takes no further argument and no pointers.
    let flags = unsafe { fcntl(fd, F_GETFL, 0) };
    if flags < 0 {
        return -1;
    }
    let flags = if on { flags | O_NONBLOCK } else { flags & !O_NONBLOCK };
    // SAFETY: fcntl(F_SETFL) takes an int.
    unsafe { fcntl(fd, F_SETFL, flags) }
}

/// Makes a socket's calls return at once. Implements REQ_PAL_NET_NONBLOCK,
/// REQ_PAL_NET_MODE_E01.
pub fn set_nonblocking(fd: Socket) -> c_int {
    set_nonblock_flag(fd, true)
}

/// Makes a socket's calls wait. Implements REQ_PAL_NET_BLOCK, REQ_PAL_NET_MODE_E01.
pub fn set_blocking(fd: Socket) -> c_int {
    set_nonblock_flag(fd, false)
}

/* ---------- Socket creation & connection ----------------------------------- */

/// Binds a socket to a local address.
pub fn bind_socket(fd: Socket, addr: &SockAddrIn) -> c_int {
    let addr = CSockAddrIn::from(addr);
    // SAFETY: `addr` is a live sockaddr_in of the length passed.
    unsafe { bind(fd, &addr, SOCKADDR_IN_LEN) }
}

/// Starts accepting connections on a socket.
pub fn listen_socket(fd: Socket, backlog: c_int) -> c_int {
    // SAFETY: listen() takes no pointers.
    unsafe { listen(fd, backlog) }
}

/// Connects a socket to a peer.
pub fn connect_socket(fd: Socket, addr: &SockAddrIn) -> c_int {
    let addr = CSockAddrIn::from(addr);
    // SAFETY: `addr` is a live sockaddr_in of the length passed.
    unsafe { connect(fd, &addr, SOCKADDR_IN_LEN) }
}

/// Accepts a connection: the new socket, or `SOMEIP_INVALID_SOCKET`, and the peer.
pub fn accept_socket(fd: Socket) -> (Socket, SockAddrIn) {
    let mut addr = CSockAddrIn::default();
    let mut len = SOCKADDR_IN_LEN;
    // SAFETY: `addr` and `len` are live, and `len` holds the size of `addr`.
    let accepted = unsafe { accept(fd, &mut addr, &mut len) };
    (accepted, addr.into())
}

/// The local address a socket is bound to.
pub fn get_sock_name(fd: Socket) -> Option<SockAddrIn> {
    let mut addr = CSockAddrIn::default();
    let mut len = SOCKADDR_IN_LEN;
    // SAFETY: `addr` and `len` are live, and `len` holds the size of `addr`.
    let result = unsafe { getsockname(fd, &mut addr, &mut len) };
    (result == 0).then(|| addr.into())
}

/* ---------- I/O multiplexing ----------------------------------------------- */

/// How many descriptors a set holds: the C `FD_SETSIZE`.
const FD_SETSIZE: usize = 1024;

/// A set of sockets for [`select`]: the C `fd_set`.
#[repr(C)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct FdSet {
    bits: [u64; FD_SETSIZE / 64],
}

impl FdSet {
    /// A set of no sockets: `FD_ZERO`.
    pub const fn new() -> Self {
        Self { bits: [0; FD_SETSIZE / 64] }
    }

    /// The word and bit of a socket, if the set has room for it.
    fn place(fd: Socket) -> Option<(usize, u64)> {
        let fd = usize::try_from(fd).ok().filter(|fd| *fd < FD_SETSIZE)?;
        Some((fd / 64, 1 << (fd % 64)))
    }

    /// Adds a socket: `FD_SET`. A descriptor the set has no room for, which C leaves
    /// undefined, is not added.
    pub fn set(&mut self, fd: Socket) {
        if let Some((word, bit)) = Self::place(fd) {
            self.bits[word] |= bit;
        }
    }

    /// Whether a socket is in the set: `FD_ISSET`.
    pub fn is_set(&self, fd: Socket) -> bool {
        Self::place(fd).is_some_and(|(word, bit)| self.bits[word] & bit != 0)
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
    let mut tv =
        Timeval { tv_sec: timeout.as_secs() as i64, tv_usec: i64::from(timeout.subsec_micros()) };
    let pointer = |set: Option<&mut FdSet>| set.map_or(core::ptr::null_mut(), core::ptr::from_mut);
    // SAFETY: each set is null or a live fd_set, and `tv` is a live timeval.
    unsafe { c_select(nfds, pointer(readfds), pointer(writefds), core::ptr::null_mut(), &mut tv) }
}

/* ---------- Address conversion --------------------------------------------- */

/// The address dotted text names, in network byte order, or [`INADDR_NONE`] if it names
/// none: the C `inet_addr`, with the forms it accepts.
///
/// [`INADDR_NONE`]: crate::net::INADDR_NONE
pub fn inet_addr(text: &[u8]) -> u32 {
    // The C function reads up to a NUL. An address is at most 15 bytes; text that does
    // not fit, or that holds a NUL, names no address.
    let mut terminated = [0_u8; 64];
    if text.len() >= terminated.len() || text.contains(&0) {
        return crate::net::INADDR_NONE;
    }
    terminated[..text.len()].copy_from_slice(text);
    // SAFETY: `terminated` is live and ends in a NUL.
    unsafe { c_inet_addr(terminated.as_ptr().cast()) }
}

/* ---------- Socket options ------------------------------------------------- */

fn set_option<T>(fd: Socket, level: c_int, optname: c_int, value: &T) -> c_int {
    // SAFETY: `value` is a live value of the size passed.
    unsafe {
        setsockopt(fd, level, optname, core::ptr::from_ref(value).cast(), size_of::<T>() as u32)
    }
}

/// Sets a socket option that takes an `int`.
pub fn setsockopt_int(fd: Socket, level: c_int, optname: c_int, value: c_int) -> c_int {
    set_option(fd, level, optname, &value)
}

/// Sets a socket option that takes one byte.
pub fn setsockopt_byte(fd: Socket, level: c_int, optname: c_int, value: u8) -> c_int {
    set_option(fd, level, optname, &value)
}

/// Sets a socket option that takes an IPv4 address in network byte order.
pub fn setsockopt_addr(fd: Socket, level: c_int, optname: c_int, addr: u32) -> c_int {
    set_option(fd, level, optname, &addr)
}

/// Sets how a socket closes: `SO_LINGER`. With `on` and zero `seconds`, closing resets
/// the connection.
pub fn setsockopt_linger(fd: Socket, on: bool, seconds: c_int) -> c_int {
    /// The C `struct linger`.
    #[repr(C)]
    struct Linger {
        l_onoff: c_int,
        l_linger: c_int,
    }
    set_option(fd, SOL_SOCKET, SO_LINGER, &Linger { l_onoff: c_int::from(on), l_linger: seconds })
}

/// Reads a socket option that gives an `int`.
pub fn getsockopt_int(fd: Socket, level: c_int, optname: c_int) -> Option<c_int> {
    let mut value: c_int = 0;
    let mut len = size_of::<c_int>() as u32;
    // SAFETY: `value` and `len` are live, and `len` holds the size of `value`.
    let result =
        unsafe { getsockopt(fd, level, optname, core::ptr::from_mut(&mut value).cast(), &mut len) };
    (result == 0).then_some(value)
}

/// Joins a multicast group on an interface: `IP_ADD_MEMBERSHIP`. Both addresses are in
/// network byte order.
pub fn add_membership(fd: Socket, group: u32, interface: u32) -> c_int {
    let mreq = IpMreq { imr_multiaddr: group, imr_interface: interface };
    set_option(fd, IPPROTO_IP, IP_ADD_MEMBERSHIP, &mreq)
}

/// Leaves a multicast group on an interface: `IP_DROP_MEMBERSHIP`.
pub fn drop_membership(fd: Socket, group: u32, interface: u32) -> c_int {
    let mreq = IpMreq { imr_multiaddr: group, imr_interface: interface };
    set_option(fd, IPPROTO_IP, IP_DROP_MEMBERSHIP, &mreq)
}

/* ---------- Data transfer -------------------------------------------------- */

/// Sends a datagram: the bytes sent, or a negative value.
pub fn send_to(fd: Socket, data: &[u8], dest: &SockAddrIn) -> isize {
    let dest = CSockAddrIn::from(dest);
    // SAFETY: `data` is live for its length, and `dest` is a live sockaddr_in of the
    // length passed.
    unsafe { sendto(fd, data.as_ptr().cast(), data.len(), 0, &dest, SOCKADDR_IN_LEN) }
}

/// Enable ancillary destination-address reporting on a UDP socket.
///
/// Uses `IP_PKTINFO`. Returns 0 on success.
pub fn enable_recv_dest(fd: Socket) -> c_int {
    setsockopt_int(fd, IPPROTO_IP, IP_PKTINFO, 1)
}

/// What [`recv_from_with_dest`] received.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Received {
    /// The bytes received, or a negative value.
    pub size: isize,
    /// Who sent the datagram.
    pub source: SockAddrIn,
    /// The IPv4 address the datagram was sent to, in network byte order, when the
    /// system reports it.
    pub destination: Option<u32>,
}

/// recvfrom that also reports the IPv4 destination of the datagram.
pub fn recv_from_with_dest(fd: Socket, buf: &mut [u8]) -> Received {
    /// Room for the control messages, aligned as a `cmsghdr`.
    #[repr(C)]
    struct Control {
        _align: [Cmsghdr; 0],
        bytes: [u8; 256],
    }

    let mut src = CSockAddrIn::default();
    let mut iov = Iovec { iov_base: buf.as_mut_ptr().cast(), iov_len: buf.len() };
    let mut control = Control { _align: [], bytes: [0; 256] };
    let mut msg = Msghdr {
        msg_name: core::ptr::from_mut(&mut src).cast(),
        msg_namelen: SOCKADDR_IN_LEN,
        msg_iov: &mut iov,
        msg_iovlen: 1,
        msg_control: control.bytes.as_mut_ptr().cast(),
        msg_controllen: control.bytes.len(),
        msg_flags: 0,
    };

    // SAFETY: every pointer in `msg` is to a live local of the length beside it, and
    // `buf` is live for `iov_len` bytes.
    let size = unsafe { recvmsg(fd, &mut msg, 0) };
    if size < 0 {
        return Received { size, ..Received::default() };
    }

    // Walk the control messages the kernel wrote: CMSG_FIRSTHDR and CMSG_NXTHDR.
    let header_len = size_of::<Cmsghdr>();
    let written = msg.msg_controllen.min(control.bytes.len());
    let mut destination = None;
    let mut at = 0;
    while at + header_len <= written {
        // SAFETY: the range read is inside `control.bytes`, which is aligned for a
        // `Cmsghdr`, and `at` stays a multiple of its alignment.
        let header = unsafe { control.bytes.as_ptr().add(at).cast::<Cmsghdr>().read() };
        if header.cmsg_len < header_len || at + header.cmsg_len > written {
            break;
        }
        if header.cmsg_level == IPPROTO_IP
            && header.cmsg_type == IP_PKTINFO
            && header.cmsg_len >= header_len + size_of::<InPktinfo>()
        {
            // SAFETY: the kernel wrote an in_pktinfo after this header, inside
            // `control.bytes`, as the length check above confirms.
            let info = unsafe {
                control.bytes.as_ptr().add(at + header_len).cast::<InPktinfo>().read_unaligned()
            };
            destination = Some(info.ipi_addr);
            break;
        }
        at += header.cmsg_len.next_multiple_of(size_of::<usize>());
    }

    Received { size, source: src.into(), destination }
}

/// Sends on a connected socket: the bytes sent, or a negative value.
pub fn send_bytes(fd: Socket, data: &[u8], flags: c_int) -> isize {
    // SAFETY: `data` is live for its length.
    unsafe { send(fd, data.as_ptr().cast(), data.len(), flags) }
}

/// Receives on a connected socket: the bytes received, zero at the end of the stream,
/// or a negative value.
pub fn recv_bytes(fd: Socket, buf: &mut [u8], flags: c_int) -> isize {
    // SAFETY: `buf` is live and writable for its length.
    unsafe { recv(fd, buf.as_mut_ptr().cast(), buf.len(), flags) }
}

/* ---------- Timeout helper ------------------------------------------------- */

/// Sets how long a socket's receives (`SO_RCVTIMEO`) or sends (`SO_SNDTIMEO`) wait.
pub fn set_socket_timeout(fd: Socket, optname: c_int, timeout_ms: c_int) -> c_int {
    let tv = Timeval {
        tv_sec: i64::from(timeout_ms / 1000),
        tv_usec: i64::from(timeout_ms % 1000) * 1000,
    };
    set_option(fd, SOL_SOCKET, optname, &tv)
}

/* ---------- Error reporting ------------------------------------------------ */

/// Why the calling thread's last socket call failed: the C `errno`.
pub fn socket_errno() -> c_int {
    std::io::Error::last_os_error().raw_os_error().unwrap_or(0)
}

// tests/test_platform_threading.cpp, section 13 (NetTest), and what it leaves out: a
// datagram sent and received with its source and destination.
#[cfg(test)]
mod tests {
    use super::*;
    use crate::net::{INADDR_NONE, inet_ntop};

    /// TC_PAL_NET_001: REQ_PAL_NET_MODE_E01.
    #[test]
    fn non_blocking_invalid_fd() {
        assert_eq!(set_nonblocking(-1), -1, "Invalid fd should return -1");
    }

    /// TC_PAL_NET_002: REQ_PAL_NET_CLOSE, REQ_PAL_NET_NONBLOCK, REQ_PLATFORM_POSIX_003.
    #[test]
    fn socket_lifecycle() {
        let fd = udp_socket();
        assert!(fd >= 0, "Socket creation should succeed");
        assert_eq!(set_nonblocking(fd), 0);
        assert_eq!(set_blocking(fd), 0);
        assert_eq!(close_socket(fd), 0);
    }

    #[test]
    fn select_reports_a_listening_socket_with_a_connection_waiting() {
        let loopback = inet_addr(b"127.0.0.1");
        let listener = tcp_socket();
        assert!(listener >= 0);
        assert_eq!(bind_socket(listener, &SockAddrIn { addr: loopback, port: 0 }), 0);
        assert_eq!(listen_socket(listener, 1), 0);
        let at = get_sock_name(listener).expect("the listener is bound");

        let mut read_fds = FdSet::new();
        read_fds.set(listener);
        assert!(read_fds.is_set(listener));
        assert!(!read_fds.is_set(-1));
        let wait = core::time::Duration::from_millis(20);
        assert_eq!(select(listener + 1, Some(&mut read_fds), None, wait), 0);
        assert!(!read_fds.is_set(listener), "a timeout leaves the set empty");

        let client = tcp_socket();
        assert_eq!(connect_socket(client, &at), 0);
        read_fds.set(listener);
        let wait = core::time::Duration::from_millis(2000);
        assert_eq!(select(listener + 1, Some(&mut read_fds), None, wait), 1);
        assert!(read_fds.is_set(listener));

        let (accepted, peer) = accept_socket(listener);
        assert!(accepted >= 0);
        assert_eq!(Some(peer), get_sock_name(client));
        assert_eq!(send_bytes(client, b"ping", 0), 4);
        let mut buf = [0_u8; 8];
        assert_eq!(recv_bytes(accepted, &mut buf, 0), 4);
        assert_eq!(&buf[..4], b"ping");
        assert_eq!(getsockopt_int(accepted, SOL_SOCKET, SO_ERROR), Some(0));

        for fd in [accepted, client, listener] {
            assert_eq!(close_socket(fd), 0);
        }
    }

    #[test]
    fn addresses_convert_as_the_c_library_does() {
        let loopback = inet_addr(b"127.0.0.1");
        assert_eq!(loopback.to_ne_bytes(), [127, 0, 0, 1]);
        assert_eq!(inet_ntop(loopback), b"127.0.0.1");
        assert_eq!(inet_ntop(inet_addr(b"239.255.255.251")), b"239.255.255.251");
        assert_eq!(inet_addr(b"not an address"), INADDR_NONE);
        assert_eq!(inet_addr(b""), INADDR_NONE);
        assert_eq!(inet_addr(b"1.2.3.4\0junk"), INADDR_NONE);
    }

    #[test]
    fn a_datagram_arrives_with_its_source_and_destination() {
        let loopback = inet_addr(b"127.0.0.1");
        let receiver = udp_socket();
        let sender = udp_socket();
        assert!(receiver >= 0 && sender >= 0);
        assert_eq!(setsockopt_int(receiver, SOL_SOCKET, SO_REUSEADDR, 1), 0);
        assert_eq!(enable_recv_dest(receiver), 0);
        assert_eq!(bind_socket(receiver, &SockAddrIn { addr: loopback, port: 0 }), 0);
        assert_eq!(bind_socket(sender, &SockAddrIn { addr: loopback, port: 0 }), 0);
        let to = get_sock_name(receiver).expect("the receiver is bound");
        let from = get_sock_name(sender).expect("the sender is bound");
        assert_ne!(to.port, 0);
        assert_eq!(set_socket_timeout(receiver, SO_RCVTIMEO, 2000), 0);

        assert_eq!(send_to(sender, b"hello", &to), 5);
        let mut buf = [0_u8; 16];
        let received = recv_from_with_dest(receiver, &mut buf);
        assert_eq!(received.size, 5);
        assert_eq!(&buf[..5], b"hello");
        assert_eq!(received.source, from);
        assert_eq!(received.destination, Some(loopback));

        assert_eq!(set_socket_timeout(receiver, SO_RCVTIMEO, 20), 0);
        assert!(recv_from_with_dest(receiver, &mut buf).size < 0);
        assert_eq!(socket_errno(), SOMEIP_EAGAIN);

        assert_eq!(close_socket(sender), 0);
        assert_eq!(close_socket(receiver), 0);
    }
}
