// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0
//
// Ported from include/transport/tcp_transport.h and src/transport/tcp_transport.cpp,
// Copyright (c) 2025 Vinicius Tadeu Zein.

//! The TCP transport, ported from `transport/tcp_transport.h` and
//! `src/transport/tcp_transport.cpp`.

use alloc::collections::VecDeque;
use alloc::sync::Arc;
use alloc::vec::Vec;
use core::sync::atomic::{AtomicBool, Ordering};
use core::time::Duration;

use opensomeip_common::Result;
use opensomeip_e2e::{E2EReceiveStatus, E2EReceiveTable, receive_if_e2e_protected};
use opensomeip_platform::buffer_pool::ByteBuffer;
use opensomeip_platform::net::{self, FdSet, SOMEIP_INVALID_SOCKET, SockAddrIn, Socket};
use opensomeip_platform::thread::{Locked, Mutex, Thread, this_thread};
use opensomeip_platform::time::{Instant, steady_now};
use opensomeip_someip::{Message, MessageId, MessagePtr, RequestId};

use crate::endpoint::{Endpoint, TransportProtocol};
use crate::message_rejection::{
    MessageRejectionInfo, MessageRejectionStage, fill_rejection_ids,
    fill_rejection_ids_from_message,
};
use crate::transport::{ITransport, ITransportListenerPtr};

/// Compile-time upper bound on concurrently served TCP connections.
///
/// The connection table has this many slots, so this bound also caps
/// `TcpTransportConfig::max_connections`. The C++ lets a build override it with `-D`.
pub const SOMEIP_MAX_TCP_CONNECTIONS: usize = 10;

/// The same, by its C++ constant's name.
pub const MAX_TCP_CONNECTIONS: usize = SOMEIP_MAX_TCP_CONNECTIONS;

// A zero-capacity table cannot serve anyone.
const _: () = assert!(MAX_TCP_CONNECTIONS > 0, "SOMEIP_MAX_TCP_CONNECTIONS must be at least 1");

/// TCP Connection State.
#[allow(clippy::upper_case_acronyms)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[repr(u8)]
pub enum TcpConnectionState {
    /// No connection.
    #[default]
    DISCONNECTED,
    /// A connection is being made.
    CONNECTING,
    /// Connected.
    CONNECTED,
    /// The connection is being closed.
    DISCONNECTING,
}

/// Outcome of one TCP stream parse attempt.
///
/// Distinguishes "need more bytes" from a consumed control frame and a rejected
/// complete message so receive_loop can keep reading.
#[allow(non_camel_case_types, clippy::upper_case_acronyms)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum TcpParseOutcome {
    /// Incomplete header or payload; leave bytes in the buffer.
    NEED_MORE,
    /// Magic Cookie consumed; not an application message.
    CONTROL_FRAME,
    /// Complete frame failed framing or deserialize.
    REJECTED,
    /// Application message extracted into the out-parameter.
    MESSAGE,
}

/// TCP Connection Information.
#[derive(Clone, Debug)]
pub struct TcpConnection {
    /// The connection's socket.
    pub socket_fd: Socket,
    /// The peer.
    pub remote_endpoint: Endpoint,
    /// The connection's state.
    pub state: TcpConnectionState,
    /// When bytes were last sent or received.
    pub last_activity: Instant,
    /// When a Magic Cookie was last sent.
    pub last_magic_cookie: Instant,
    /// The bytes received and not yet parsed.
    pub receive_buffer: ByteBuffer,
    /// How many bytes of a refused frame are still to be dropped as they arrive.
    pub framing_skip_remaining: usize,
}

impl Default for TcpConnection {
    fn default() -> Self {
        let now = steady_now();
        Self {
            socket_fd: SOMEIP_INVALID_SOCKET,
            remote_endpoint: Endpoint::unresolved(),
            state: TcpConnectionState::DISCONNECTED,
            last_activity: now,
            last_magic_cookie: now,
            receive_buffer: ByteBuffer::new(),
            framing_skip_remaining: 0,
        }
    }
}

impl TcpConnection {
    /// Whether the connection is established.
    pub fn is_connected(&self) -> bool {
        self.state == TcpConnectionState::CONNECTED
    }

    /// Marks the connection as used now.
    pub fn update_activity(&mut self) {
        self.last_activity = steady_now();
    }
}

/// TCP Transport Configuration.
#[derive(Clone, Debug)]
pub struct TcpTransportConfig {
    /// Connection timeout.
    pub connection_timeout: Duration,
    /// Receive timeout.
    pub receive_timeout: Duration,
    /// Send timeout.
    pub send_timeout: Duration,
    /// Default accepts a Length of MAX_MESSAGE_SIZE (8 + 65535). A larger value
    /// accepts a larger frame; the parser does not keep a second cap.
    pub max_receive_buffer: usize,
    /// Concurrent connections (clamped).
    pub max_connections: usize,
    /// TCP keep-alive.
    pub keep_alive: bool,
    /// Keep-alive interval.
    pub keep_alive_interval: Duration,
    /// Periodic Magic Cookie insertion.
    pub magic_cookie_enabled: bool,
    /// 10s per SOME/IP spec.
    pub magic_cookie_interval: Duration,
    /// Filled before the transport is constructed. Receive only reads it. Default
    /// layout only (Offset 64, 12-byte header).
    pub e2e_receive: E2EReceiveTable,
}

impl Default for TcpTransportConfig {
    fn default() -> Self {
        Self {
            connection_timeout: Duration::from_millis(5000),
            receive_timeout: Duration::from_millis(100),
            send_timeout: Duration::from_millis(1000),
            max_receive_buffer: 65543,
            max_connections: 10,
            keep_alive: true,
            keep_alive_interval: Duration::from_millis(30000),
            magic_cookie_enabled: true,
            magic_cookie_interval: Duration::from_millis(10000),
            e2e_receive: E2EReceiveTable::new(),
        }
    }
}

#[allow(clippy::upper_case_acronyms)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum SlotState {
    /// Unused and available for a new peer.
    #[default]
    FREE,
    /// Serving a peer.
    ACTIVE,
    /// Being torn down; no new I/O may start on it.
    CLOSING,
}

/// One peer connection.
///
/// Slots live in a fixed array and are never moved or erased, only recycled through
/// FREE, so a slot's index stays valid once the table lock is released. The lock
/// serialising a slot's socket I/O is `Inner::io_mutexes` at the same index.
#[derive(Clone, Debug, Default)]
struct ConnectionSlot {
    conn: TcpConnection,
    state: SlotState,
    /// Bumped every time the slot returns to FREE, so it names one session rather than
    /// one slot. A thread that captured the slot while it was serving peer A and then
    /// had to release the table lock compares this on its way back in; a mismatch means
    /// the slot was recycled meanwhile, which neither the peer endpoint nor the
    /// descriptor number can reveal on their own since both may be reissued.
    generation: u32,
}

/// What the table lock guards: the slot table, the mode and both socket descriptors.
struct Table {
    slots: [ConnectionSlot; MAX_TCP_CONNECTIONS],
    server_mode: bool,
    /// Socket created by initialize(). Ownership moves to `listen_socket_fd` on
    /// enable_server_mode(), or into a slot on a successful connect().
    bound_socket_fd: Socket,
    listen_socket_fd: Socket,
}

impl Table {
    fn find_active_peer(&self, peer: &Endpoint) -> Option<usize> {
        self.slots.iter().position(|slot| {
            slot.state == SlotState::ACTIVE
                && slot.conn.is_connected()
                && same_peer(&slot.conn.remote_endpoint, peer)
        })
    }

    fn find_active_socket(&self, socket_fd: Socket) -> Option<usize> {
        if socket_fd == SOMEIP_INVALID_SOCKET {
            return None;
        }
        self.slots
            .iter()
            .position(|slot| slot.state == SlotState::ACTIVE && slot.conn.socket_fd == socket_fd)
    }

    fn allocate_slot(&self, max_connections: usize) -> Option<usize> {
        if self.active_count() >= max_connections {
            return None;
        }
        self.slots.iter().position(|slot| slot.state == SlotState::FREE)
    }

    fn active_count(&self) -> usize {
        self.slots.iter().filter(|slot| slot.state == SlotState::ACTIVE).count()
    }

    /// Reserve an ACTIVE slot for teardown.
    ///
    /// Moving ACTIVE -> CLOSING inside the same critical section that found the slot is
    /// what makes teardown safe to finish with the table released: `allocate_slot` only
    /// takes FREE slots and the `find_active_*` helpers skip CLOSING ones, so no other
    /// thread can hand the slot to a new peer or claim it for a second close. The
    /// claiming thread is therefore the only one that will close this descriptor and
    /// the only one that reports the loss. Pair every claim with `finish_close()`.
    fn claim_close(&mut self, index: usize) {
        self.slots[index].state = SlotState::CLOSING;
        self.slots[index].conn.state = TcpConnectionState::DISCONNECTING;
    }

    /// Puts a new connection in a slot.
    fn open(&mut self, index: usize, socket_fd: Socket, remote_endpoint: Endpoint) {
        let slot = &mut self.slots[index];
        slot.conn.socket_fd = socket_fd;
        slot.conn.remote_endpoint = remote_endpoint;
        slot.conn.state = TcpConnectionState::CONNECTED;
        slot.conn.receive_buffer.clear();
        slot.conn.framing_skip_remaining = 0;
        slot.conn.update_activity();
        slot.conn.last_magic_cookie = steady_now();
        slot.state = SlotState::ACTIVE;
    }
}

/// Peers are identified by address, port, and protocol. get_local_endpoint() reports
/// TransportProtocol::TCP after bind, matching accept() and connect().
fn same_peer(lhs: &Endpoint, rhs: &Endpoint) -> bool {
    lhs == rhs
}

fn read_be32_at(buffer: &[u8], offset: usize) -> u32 {
    u32::from_be_bytes([buffer[offset], buffer[offset + 1], buffer[offset + 2], buffer[offset + 3]])
}

/// A message holding the IDs of a frame's header, as far as the header goes.
fn populate_ids_from_header(buffer: &[u8]) -> Option<MessagePtr> {
    let mut message = Message::new();
    if buffer.len() >= 4 {
        message.set_message_id(MessageId::from_uint32(read_be32_at(buffer, 0)));
    }
    if buffer.len() >= 12 {
        message.set_request_id(RequestId::from_uint32(read_be32_at(buffer, 8)));
    }
    Some(Arc::new(message))
}

// Coverage builds sample get_connection_state() slowly enough to miss a handshake the
// network rejects in a few milliseconds. Unit tests stretch the CONNECTING window.
// Other builds omit this so nothing can stall connect.
#[cfg(test)]
static TEST_OUTBOUND_CONNECT_HOLD_MS: core::sync::atomic::AtomicU32 =
    core::sync::atomic::AtomicU32::new(0);

/// Not part of the API. The handshake test calls this so get_connection_state() can
/// observe CONNECTING when the peer rejects quickly.
#[cfg(test)]
pub(crate) fn set_test_outbound_connect_hold_ms(ms: u32) {
    TEST_OUTBOUND_CONNECT_HOLD_MS.store(ms, Ordering::Relaxed);
}

/// What the transport's threads and its users share.
struct Inner {
    config: TcpTransportConfig,
    local_endpoint: Locked<Endpoint>,
    listener: Locked<Option<ITransportListenerPtr>>,
    running: AtomicBool,
    /// Set for the duration of an outbound connect() handshake so
    /// get_connection_state() can report CONNECTING (REQ_TRANSPORT_003a).
    outbound_connecting: AtomicBool,
    message_queue: Locked<VecDeque<(MessagePtr, Endpoint)>>,
    /// Guards the slot table, the mode and both socket descriptors.
    ///
    /// No blocking socket call is ever made while this is held, so one slow or
    /// unresponsive peer cannot stall accepts or traffic for the others. Peer I/O is
    /// serialised by the slot's `io_mutexes` entry instead.
    ///
    /// Lock order is io mutex then table, never the reverse: a thread releases the
    /// table before waiting on a slot's io mutex, then re-takes the table to
    /// re-validate the slot. Listener callbacks are invoked with both released, so a
    /// listener may re-enter the transport.
    table: Locked<Table>,
    /// Held across a peer's blocking socket calls. Never acquired while the table is
    /// held.
    io_mutexes: [Mutex; MAX_TCP_CONNECTIONS],
}

/// TCP Transport Implementation.
///
/// Provides reliable, connection-oriented transport for SOME/IP messages using TCP
/// sockets. Supports both client and server modes.
pub struct TcpTransport {
    inner: Arc<Inner>,
    receive_thread: Locked<Thread>,
    connection_thread: Locked<Thread>,
}

impl Default for TcpTransport {
    fn default() -> Self {
        Self::new(&TcpTransportConfig::default())
    }
}

impl TcpTransport {
    /// The size of the SOME/IP header.
    pub const SOMEIP_HEADER_SIZE: usize = 16;
    /// Default Length ceiling. parse_next_message accepts a larger Length when
    /// max_receive_buffer is raised above 8 + MAX_MESSAGE_SIZE.
    pub const MAX_MESSAGE_SIZE: usize = 65535;

    /// Constructor.
    ///
    /// Implements REQ_TRANSPORT_002a, REQ_TRANSPORT_002b, REQ_TRANSPORT_003a,
    /// REQ_TRANSPORT_003b, REQ_TRANSPORT_005. Satisfies feat_req_someip_850,
    /// feat_req_someip_851.
    pub fn new(config: &TcpTransportConfig) -> Self {
        Self {
            inner: Arc::new(Inner {
                config: config.clone(),
                local_endpoint: Locked::new(Endpoint::unresolved()),
                listener: Locked::new(None),
                running: AtomicBool::new(false),
                outbound_connecting: AtomicBool::new(false),
                message_queue: Locked::new(VecDeque::new()),
                table: Locked::new(Table {
                    slots: core::array::from_fn(|_| ConnectionSlot::default()),
                    server_mode: false,
                    bound_socket_fd: SOMEIP_INVALID_SOCKET,
                    listen_socket_fd: SOMEIP_INVALID_SOCKET,
                }),
                io_mutexes: [const { Mutex::new() }; MAX_TCP_CONNECTIONS],
            }),
            receive_thread: Locked::new(Thread::new()),
            connection_thread: Locked::new(Thread::new()),
        }
    }

    /// Initialize the transport: bind to `local_endpoint`.
    #[must_use]
    pub fn initialize(&self, local_endpoint: &Endpoint) -> Result {
        let inner = &self.inner;
        // Create TCP-specific endpoint
        let endpoint = Endpoint::with_protocol(
            local_endpoint.get_address(),
            local_endpoint.get_port(),
            TransportProtocol::TCP,
        );
        *inner.local_endpoint.lock() = endpoint.clone();

        // Create socket
        let bound_socket_fd = net::tcp_socket();
        inner.table.lock().bound_socket_fd = bound_socket_fd;
        if bound_socket_fd == SOMEIP_INVALID_SOCKET {
            return Result::NETWORK_ERROR;
        }
        // Set socket options (listening socket should be non-blocking)
        let result = inner.setup_socket_options(bound_socket_fd, false);
        if result != Result::SUCCESS {
            return result;
        }

        // Bind socket
        let addr =
            SockAddrIn { addr: net::inet_addr(endpoint.get_address()), port: endpoint.get_port() };
        if net::bind_socket(bound_socket_fd, &addr) < 0 {
            return Result::NETWORK_ERROR;
        }

        // Update local endpoint with the actual bound port (useful when port was 0)
        if let Some(bound_addr) = net::get_sock_name(bound_socket_fd) {
            inner.local_endpoint.lock().set_port(bound_addr.port);
        }

        Result::SUCCESS
    }

    /// Receive a message with sender endpoint (non-blocking, polling mode).
    ///
    /// Like `receive_message()`, this only returns messages when no listener is
    /// installed. Use this variant when a multi-peer TCP server needs the originating
    /// endpoint for reply addressing without a full listener.
    ///
    /// Returns the received message and its sender, or `None` if no message is
    /// available.
    pub fn receive_message_with_sender(&self) -> Option<(MessagePtr, Endpoint)> {
        self.inner.message_queue.lock().pop_front()
    }

    /// Get current connection state.
    ///
    /// A server may serve several peers at once, so this collapses the whole table to
    /// one value: CONNECTED if any peer is connected, otherwise CONNECTING while an
    /// outbound connect() handshake is in progress, otherwise DISCONNECTING if any peer
    /// is being torn down, otherwise DISCONNECTED. Use `connection_count()` or
    /// `is_peer_connected()` to inspect individual peers.
    ///
    /// Implements REQ_TRANSPORT_003a.
    pub fn get_connection_state(&self) -> TcpConnectionState {
        let connecting = self.inner.outbound_connecting.load(Ordering::Acquire);
        let table = self.inner.table.lock();
        let mut closing = false;
        for slot in &table.slots {
            if slot.state == SlotState::ACTIVE && slot.conn.is_connected() {
                return TcpConnectionState::CONNECTED; // One usable peer is enough.
            }
            closing = closing || slot.state == SlotState::CLOSING;
        }
        if connecting {
            return TcpConnectionState::CONNECTING;
        }
        if closing { TcpConnectionState::DISCONNECTING } else { TcpConnectionState::DISCONNECTED }
    }

    /// Number of peers currently connected (0..max_connections()). Thread-safe.
    pub fn connection_count(&self) -> usize {
        self.inner.table.lock().active_count()
    }

    /// Effective concurrent connection limit: `TcpTransportConfig::max_connections`
    /// clamped to `SOMEIP_MAX_TCP_CONNECTIONS`. Thread-safe.
    pub fn max_connections(&self) -> usize {
        self.inner.max_connections()
    }

    /// Check whether a specific peer is connected, matched on address and port.
    /// Thread-safe.
    pub fn is_peer_connected(&self, peer: &Endpoint) -> bool {
        self.inner.table.lock().find_active_peer(peer).is_some()
    }

    /// Close the connection to one peer, leaving others untouched.
    ///
    /// Reports `ITransportListener::on_connection_lost()` for the closed peer. Returns
    /// `SUCCESS` if the peer was connected and is now closed, `NOT_CONNECTED`
    /// otherwise. Thread-safe. Safe to call from a listener callback.
    ///
    /// Implements REQ_TRANSPORT_003b, REQ_TRANSPORT_018.
    pub fn disconnect_peer(&self, peer: &Endpoint) -> Result {
        if self.inner.close_peer_and_notify(peer) { Result::SUCCESS } else { Result::NOT_CONNECTED }
    }

    /// Enable server mode (listen for incoming connections), with at most `backlog`
    /// pending connections. The C++ default is 5.
    pub fn enable_server_mode(&self, backlog: i32) -> Result {
        let mut table = self.inner.table.lock();

        if table.bound_socket_fd == SOMEIP_INVALID_SOCKET {
            return Result::NOT_INITIALIZED;
        }

        if net::listen_socket(table.bound_socket_fd, backlog) < 0 {
            return Result::NETWORK_ERROR;
        }

        // Ownership moves to the listen socket, which is never part of the slot table
        // and is closed only by stop().
        table.listen_socket_fd = table.bound_socket_fd;
        table.bound_socket_fd = SOMEIP_INVALID_SOCKET;
        table.server_mode = true;
        Result::SUCCESS
    }

    /// Parse one complete SOME/IP message from a byte buffer.
    ///
    /// Consumes exactly the bytes of one message if successful; leaves incomplete
    /// trailing bytes in the buffer for subsequent calls. Returns true if a complete
    /// message was extracted into `message`.
    pub fn parse_message_from_buffer(
        &self,
        buffer: &mut ByteBuffer,
        message: &mut Option<MessagePtr>,
    ) -> bool {
        let mut unused = Result::SUCCESS;
        let mut unused_stage = MessageRejectionStage::DESERIALIZE;
        let mut unused_skip = 0;
        self.parse_next_message(buffer, message, &mut unused, &mut unused_stage, &mut unused_skip)
            == TcpParseOutcome::MESSAGE
    }

    /// Parse the next TCP framing unit.
    ///
    /// `message` holds the parsed message when the outcome is MESSAGE, and may hold
    /// partial header fields when the outcome is REJECTED. `rejection` and `stage` say
    /// why and where when the outcome is REJECTED. `framing_skip` is the connection's
    /// count of bytes still to drop.
    ///
    /// Implements REQ_TRANSPORT_026.
    pub fn parse_next_message(
        &self,
        buffer: &mut ByteBuffer,
        message: &mut Option<MessagePtr>,
        rejection: &mut Result,
        stage: &mut MessageRejectionStage,
        framing_skip: &mut usize,
    ) -> TcpParseOutcome {
        self.inner.parse_next_message(buffer, message, rejection, stage, framing_skip)
    }

    /// Whether the sixteen bytes at `offset` are a Magic Cookie, a client's or a
    /// server's.
    ///
    /// Implements REQ_TRANSPORT_020, REQ_TRANSPORT_025.
    pub fn is_magic_cookie(data: &[u8], offset: usize) -> bool {
        let Some(end) = offset.checked_add(Self::SOMEIP_HEADER_SIZE) else {
            return false;
        };
        let Some(d) = data.get(offset..end) else {
            return false;
        };

        // Common fields: Service 0xFFFF, Length 8, Client 0xDEAD, Session 0xBEEF,
        // Proto 1, Iface 1, RetCode 0.
        // Method ID and Message Type must correlate:
        //   Client cookie: Method 0x0000, MsgType 0x01 (REQUEST)
        //   Server cookie: Method 0x8000, MsgType 0x02 (NOTIFICATION)
        let common = d[0] == 0xFF
            && d[1] == 0xFF
            && d[3] == 0x00
            && d[4..8] == [0x00, 0x00, 0x00, 0x08]
            && d[8..12] == [0xDE, 0xAD, 0xBE, 0xEF]
            && d[12] == 0x01
            && d[13] == 0x01
            && d[15] == 0x00;
        if !common {
            return false;
        }

        let is_client = d[2] == 0x00 && d[14] == 0x01;
        let is_server = d[2] == 0x80 && d[14] == 0x02;
        is_client || is_server
    }

    /// The Magic Cookie a client sends.
    pub fn make_magic_cookie_client() -> ByteBuffer {
        alloc::vec![
            0xFF, 0xFF, 0x00, 0x00, // Service 0xFFFF, Method 0x0000
            0x00, 0x00, 0x00, 0x08, // Length 8
            0xDE, 0xAD, 0xBE, 0xEF, // Client 0xDEAD, Session 0xBEEF
            0x01, 0x01, 0x01, 0x00, // Proto 1, Iface 1, MsgType 0x01, RetCode 0x00
        ]
    }

    /// The Magic Cookie a server sends.
    pub fn make_magic_cookie_server() -> ByteBuffer {
        alloc::vec![
            0xFF, 0xFF, 0x80, 0x00, // Service 0xFFFF, Method 0x8000
            0x00, 0x00, 0x00, 0x08, // Length 8
            0xDE, 0xAD, 0xBE, 0xEF, // Client 0xDEAD, Session 0xBEEF
            0x01, 0x01, 0x02, 0x00, // Proto 1, Iface 1, MsgType 0x02, RetCode 0x00
        ]
    }
}

impl Drop for TcpTransport {
    fn drop(&mut self) {
        let _ = self.stop();
        // stop() returns early when the transport was never started, so anything opened
        // by initialize()/connect()/enable_server_mode() is released here.
        let _previous = self.inner.listener.lock().take();
        self.inner.disconnect_internal();
        self.inner.close_listen_and_bound_sockets();
    }
}

impl ITransport for TcpTransport {
    /// Send a message to one connected peer.
    ///
    /// The message is sent on the connection whose remote endpoint matches `endpoint`
    /// (address, port, and TCP protocol). A server therefore addresses each of its
    /// peers individually; a client names the endpoint it connected to.
    ///
    /// Returns `SUCCESS` on transmission, `INVALID_ENDPOINT` if `endpoint` is
    /// malformed, `NOT_CONNECTED` if no connection matches it, `TIMEOUT` if the peer
    /// accepted nothing within `TcpTransportConfig::send_timeout` (the message did not
    /// go out and may be retried), `CONNECTION_LOST` if that deadline passed with the
    /// message only partly written, in which case the peer has been closed because its
    /// stream can no longer be framed, `NETWORK_ERROR` on a socket failure.
    /// Thread-safe.
    fn send_message(&self, message: &Message, endpoint: &Endpoint) -> Result {
        let inner = &self.inner;
        if !endpoint.is_valid() {
            return Result::INVALID_ENDPOINT;
        }

        // Serialize message
        let data = message.serialize();

        // I/O rights on the peer's slot keep its descriptor alive for the duration of
        // the send without holding the slot table, so a peer that is slow to drain does
        // not stall traffic to any other peer.
        let Some((slot, socket_fd)) = inner.acquire_io_peer(endpoint) else {
            return Result::NOT_CONNECTED;
        };

        let result = inner.send_data(socket_fd, &data);
        if result == Result::SUCCESS {
            inner.table.lock().slots[slot].conn.update_activity();
        }
        inner.release_io(slot);

        if result == Result::CONNECTION_LOST {
            // Part of the message reached the peer before the send budget ran out, so
            // its stream no longer starts on a message boundary and nothing the peer
            // receives afterwards can be framed. Closing is the only recovery.
            inner.close_peer_and_notify(endpoint);
        }
        result
    }

    fn receive_message(&self) -> Option<MessagePtr> {
        self.receive_message_with_sender().map(|(message, _)| message)
    }

    fn connect(&self, endpoint: &Endpoint) -> Result {
        // The mode guard has to run before the already-connected short-circuit: any
        // accepted peer puts a slot in ACTIVE, so a server that has served one client
        // would otherwise report SUCCESS here instead of refusing to act as a client.
        let server_mode = self.inner.table.lock().server_mode;
        if server_mode {
            return Result::INVALID_STATE; // Server mode doesn't connect
        }

        if self.is_peer_connected(endpoint) {
            return Result::SUCCESS; // Already connected to this peer
        }

        self.inner.connect_internal(endpoint)
    }

    /// Close every connection this transport holds.
    ///
    /// In server mode that is all accepted peers, not a single connection; use
    /// `disconnect_peer()` to close one peer and leave the rest serving.
    /// `ITransportListener::on_connection_lost()` is reported for each peer closed.
    /// Returns `SUCCESS`, including when nothing was connected.
    fn disconnect(&self) -> Result {
        if !self.is_connected() {
            return Result::SUCCESS; // Already disconnected
        }

        self.inner.disconnect_internal();
        Result::SUCCESS
    }

    fn is_connected(&self) -> bool {
        let table = self.inner.table.lock();
        table.slots.iter().any(|slot| slot.state == SlotState::ACTIVE && slot.conn.is_connected())
    }

    fn get_local_endpoint(&self) -> Endpoint {
        self.inner.local_endpoint.lock().clone()
    }

    fn set_listener(&self, listener: Option<ITransportListenerPtr>) {
        // The listener replaced is let go once the lock is released: dropping it may run
        // code that comes back to the transport.
        let _previous = core::mem::replace(&mut *self.inner.listener.lock(), listener);
    }

    fn start(&self) -> Result {
        if self.inner.running.load(Ordering::Acquire) {
            return Result::SUCCESS;
        }

        self.inner.running.store(true, Ordering::Release);

        // Start receive thread
        let inner = Arc::clone(&self.inner);
        *self.receive_thread.lock() = Thread::spawn(move || inner.receive_loop());

        // Start connection monitor thread
        let inner = Arc::clone(&self.inner);
        *self.connection_thread.lock() = Thread::spawn(move || inner.connection_monitor_loop());

        Result::SUCCESS
    }

    /// Implements REQ_TRANSPORT_019.
    fn stop(&self) -> Result {
        if !self.inner.running.load(Ordering::Acquire) {
            return Result::SUCCESS;
        }

        self.inner.running.store(false, Ordering::Release);
        let _previous = self.inner.listener.lock().take();

        // Close connections
        self.inner.disconnect_internal();
        self.inner.close_listen_and_bound_sockets();

        // Wait for threads to finish
        self.receive_thread.lock().join();
        self.connection_thread.lock().join();

        Result::SUCCESS
    }

    fn is_running(&self) -> bool {
        self.inner.running.load(Ordering::Acquire)
    }
}

impl Inner {
    fn running(&self) -> bool {
        self.running.load(Ordering::Acquire)
    }

    fn listener(&self) -> Option<ITransportListenerPtr> {
        self.listener.lock().clone()
    }

    // Must stay lock-free: the table's allocate_slot is given this with the table held.
    fn max_connections(&self) -> usize {
        let configured =
            if self.config.max_connections == 0 { 1 } else { self.config.max_connections };
        configured.min(MAX_TCP_CONNECTIONS)
    }

    /// Take exclusive I/O rights on a peer's slot.
    ///
    /// Waits on the slot's io mutex with the table released, then re-validates that the
    /// slot still holds the same session, since it may have been closed and recycled
    /// meanwhile. On success the slot's io mutex is held by the caller and must be
    /// released with `release_io()`; the descriptor returned cannot be closed while
    /// those rights are held.
    ///
    /// Returns the slot and its descriptor, or `None` if that session is over.
    fn acquire_io_peer(&self, peer: &Endpoint) -> Option<(usize, Socket)> {
        self.acquire_io(|table| table.find_active_peer(peer))
    }

    /// As above, identifying the slot by descriptor rather than by peer.
    fn acquire_io_socket(&self, socket_fd: Socket) -> Option<usize> {
        self.acquire_io(|table| table.find_active_socket(socket_fd)).map(|(slot, _)| slot)
    }

    fn acquire_io(&self, find: impl FnOnce(&Table) -> Option<usize>) -> Option<(usize, Socket)> {
        let (slot, generation) = {
            let table = self.table.lock();
            let slot = find(&table)?;
            (slot, table.slots[slot].generation)
        };
        // Waited on with the table released, so a slow peer blocks only other traffic
        // to itself rather than the whole table.
        self.io_mutexes[slot].lock();
        let table = self.table.lock();
        // The generation settles this on its own. Re-checking the endpoint would not:
        // the same peer may have dropped and reconnected into this slot while we
        // waited, which is a different socket and a different stream position. Nor
        // would the descriptor: the OS is free to reissue the same number to the next
        // peer accepted into this slot. ACTIVE implies the connection is established,
        // since the only transition out of that also moves the slot to CLOSING.
        if table.slots[slot].generation != generation
            || table.slots[slot].state != SlotState::ACTIVE
        {
            self.io_mutexes[slot].unlock();
            return None;
        }
        Some((slot, table.slots[slot].conn.socket_fd))
    }

    fn release_io(&self, slot: usize) {
        self.io_mutexes[slot].unlock();
    }

    /// Complete a teardown reserved by `Table::claim_close`, returning the slot to FREE
    /// under a new generation. Must NOT hold the table.
    fn finish_close(&self, slot: usize) {
        let fd = self.table.lock().slots[slot].conn.socket_fd;
        // Waits out any I/O already in flight on this peer, without holding the table.
        // The descriptor stays valid for that thread until it finishes, and send_data()
        // is bounded by send_timeout, so a peer that has stopped reading delays this by
        // that budget rather than blocking it for good.
        self.io_mutexes[slot].lock();
        if fd != SOMEIP_INVALID_SOCKET {
            net::shutdown_socket(fd);
            net::close_socket(fd);
        }
        {
            let mut table = self.table.lock();
            let slot = &mut table.slots[slot];
            slot.conn.socket_fd = SOMEIP_INVALID_SOCKET;
            slot.conn.state = TcpConnectionState::DISCONNECTED;
            slot.conn.receive_buffer.clear();
            // The skip counter drains one stream. Leaving it set drops the next
            // peer's frames when this slot is reused.
            slot.conn.framing_skip_remaining = 0;
            // Retires every handle taken on the session that just ended, before the
            // slot can be handed to a new peer.
            slot.generation = slot.generation.wrapping_add(1);
            slot.state = SlotState::FREE;
        }
        self.io_mutexes[slot].unlock();
    }

    /// Claim, close and report the peer a slot search finds. Returns false if it finds
    /// none.
    fn close_and_notify(&self, find: impl FnOnce(&Table) -> Option<usize>) -> bool {
        let (slot, claimed) = {
            let mut table = self.table.lock();
            let Some(slot) = find(&table) else {
                return false;
            };
            let claimed = table.slots[slot].conn.remote_endpoint.clone();
            table.claim_close(slot);
            (slot, claimed)
        };
        self.finish_close(slot);
        self.notify_peer_lost(&claimed);
        true
    }

    /// Claim, close and report one peer. Returns false if it was not connected.
    fn close_peer_and_notify(&self, peer: &Endpoint) -> bool {
        self.close_and_notify(|table| table.find_active_peer(peer))
    }

    fn close_socket_and_notify(&self, socket_fd: Socket) {
        self.close_and_notify(|table| table.find_active_socket(socket_fd));
    }

    fn notify_peer_lost(&self, peer: &Endpoint) {
        if let Some(l) = self.listener() {
            l.on_connection_lost(peer);
        }
    }

    fn close_listen_and_bound_sockets(&self) {
        let (listen_fd, bound_fd) = {
            let mut table = self.table.lock();
            (
                core::mem::replace(&mut table.listen_socket_fd, SOMEIP_INVALID_SOCKET),
                core::mem::replace(&mut table.bound_socket_fd, SOMEIP_INVALID_SOCKET),
            )
        };
        // close() is a blocking syscall; do not hold the table across it.
        if listen_fd != SOMEIP_INVALID_SOCKET {
            net::close_socket(listen_fd);
        }
        if bound_fd != SOMEIP_INVALID_SOCKET {
            net::close_socket(bound_fd);
        }
    }

    /// Accept is private: receive_loop() always accepts, and a public caller would
    /// steal clients that never enter the slot table.
    fn accept_connection_with_peer(&self) -> Option<(Socket, Endpoint)> {
        // Snapshot the descriptor: stop() may invalidate the member concurrently.
        let listen_fd = {
            let table = self.table.lock();
            if !table.server_mode {
                return None;
            }
            table.listen_socket_fd
        };
        if listen_fd == SOMEIP_INVALID_SOCKET {
            return None;
        }

        let mut read_fds = FdSet::new();
        read_fds.set(listen_fd);
        // 100ms
        if net::select(listen_fd + 1, Some(&mut read_fds), None, Duration::from_millis(100)) <= 0 {
            return None;
        }

        let (client_fd, client_addr) = net::accept_socket(listen_fd);
        if client_fd == SOMEIP_INVALID_SOCKET {
            return None;
        }

        self.setup_socket_options(client_fd, true);

        let peer_endpoint = Endpoint::with_protocol(
            &net::inet_ntop(client_addr.addr),
            client_addr.port,
            TransportProtocol::TCP,
        );
        Some((client_fd, peer_endpoint))
    }

    /// Implements REQ_TRANSPORT_017.
    fn setup_socket_options(&self, socket_fd: Socket, blocking: bool) -> Result {
        let mode =
            if blocking { net::set_blocking(socket_fd) } else { net::set_nonblocking(socket_fd) };
        if mode < 0 {
            return Result::NETWORK_ERROR;
        }

        // TCP keep-alive (not available on embedded Zephyr or lwIP targets)
        if net::TCP_KEEPALIVE_OPTIONS && self.config.keep_alive {
            let keep_alive = 1;
            let keep_alive_interval = (self.config.keep_alive_interval.as_millis() / 1000) as i32;
            net::setsockopt_int(socket_fd, net::SOL_SOCKET, net::SO_KEEPALIVE, keep_alive);
            net::setsockopt_int(
                socket_fd,
                net::IPPROTO_TCP,
                net::TCP_KEEPIDLE,
                keep_alive_interval,
            );
            net::setsockopt_int(
                socket_fd,
                net::IPPROTO_TCP,
                net::TCP_KEEPINTVL,
                keep_alive_interval,
            );
            net::setsockopt_int(socket_fd, net::IPPROTO_TCP, net::TCP_KEEPCNT, keep_alive);
        }

        // Send/receive timeouts
        let send_timeout_ms = self.config.send_timeout.as_millis() as i32;
        let receive_timeout_ms = self.config.receive_timeout.as_millis() as i32;
        net::set_socket_timeout(socket_fd, net::SO_SNDTIMEO, send_timeout_ms);
        net::set_socket_timeout(socket_fd, net::SO_RCVTIMEO, receive_timeout_ms);

        Result::SUCCESS
    }

    /// Implements REQ_TRANSPORT_002_E01, REQ_TRANSPORT_002_E02, REQ_TRANSPORT_002_E03,
    /// REQ_TRANSPORT_002_E04, REQ_TRANSPORT_016, REQ_TRANSPORT_016_E01,
    /// REQ_TRANSPORT_018.
    fn connect_internal(&self, endpoint: &Endpoint) -> Result {
        /// Clears the flag when the handshake ends, however it ends.
        struct OutboundConnectingGuard<'a>(&'a AtomicBool);
        impl Drop for OutboundConnectingGuard<'_> {
            fn drop(&mut self) {
                self.0.store(false, Ordering::Release);
            }
        }

        let socket_fd = self.table.lock().bound_socket_fd;
        if socket_fd == SOMEIP_INVALID_SOCKET {
            return Result::NOT_INITIALIZED;
        }

        self.outbound_connecting.store(true, Ordering::Release);
        let _connecting = OutboundConnectingGuard(&self.outbound_connecting);
        #[cfg(test)]
        {
            let hold_ms = TEST_OUTBOUND_CONNECT_HOLD_MS.load(Ordering::Relaxed);
            if hold_ms > 0 {
                this_thread::sleep_for(Duration::from_millis(u64::from(hold_ms)));
            }
        }

        let addr =
            SockAddrIn { addr: net::inet_addr(endpoint.get_address()), port: endpoint.get_port() };

        let mut connect_result = net::connect_socket(socket_fd, &addr);
        if connect_result != 0 && net::socket_errno() == net::SOMEIP_EINPROGRESS {
            // Connection in progress - wait for completion
            let mut write_fds = FdSet::new();
            write_fds.set(socket_fd);

            connect_result = -1;
            if net::select(
                socket_fd + 1,
                None,
                Some(&mut write_fds),
                self.config.connection_timeout,
            ) > 0
                && net::getsockopt_int(socket_fd, net::SOL_SOCKET, net::SO_ERROR) == Some(0)
            {
                connect_result = 0;
            }
        }

        // Closes the bound socket, which may have a pending error and cannot be reused.
        let fail = |result| {
            let mut table = self.table.lock();
            net::close_socket(table.bound_socket_fd);
            table.bound_socket_fd = SOMEIP_INVALID_SOCKET;
            result
        };

        if connect_result != 0 {
            return fail(Result::NETWORK_ERROR);
        }

        // initialize() made this descriptor non-blocking so that the connect above
        // could be bounded by connection_timeout. Now that it carries traffic, put it
        // back into blocking mode to match an accepted socket: send_data() leans on
        // SO_SNDTIMEO to pace each send(), and a non-blocking socket ignores that
        // option and turns the retry into a busy-spin.
        if self.setup_socket_options(socket_fd, true) != Result::SUCCESS {
            return fail(Result::NETWORK_ERROR);
        }

        {
            let mut table = self.table.lock();
            let Some(slot) = table.allocate_slot(self.max_connections()) else {
                net::close_socket(table.bound_socket_fd);
                table.bound_socket_fd = SOMEIP_INVALID_SOCKET;
                return Result::RESOURCE_EXHAUSTED;
            };
            let remote_endpoint = Endpoint::with_protocol(
                endpoint.get_address(),
                endpoint.get_port(),
                TransportProtocol::TCP,
            );
            table.open(slot, socket_fd, remote_endpoint);
            // Ownership now belongs to the slot.
            table.bound_socket_fd = SOMEIP_INVALID_SOCKET;
        }

        if let Some(l) = self.listener() {
            l.on_connection_established(endpoint);
        }

        Result::SUCCESS
    }

    fn disconnect_internal(&self) {
        let mut claimed: Vec<usize> = Vec::new();
        let mut lost: Vec<Endpoint> = Vec::new();
        {
            let mut table = self.table.lock();
            for index in 0..MAX_TCP_CONNECTIONS {
                if table.slots[index].state != SlotState::ACTIVE {
                    continue; // Free, or already claimed by another closer.
                }
                lost.push(table.slots[index].conn.remote_endpoint.clone());
                table.claim_close(index);
                claimed.push(index);
            }
        }
        // finish_close() takes the table itself and waits on each slot's io mutex, so
        // it must be called with the table released.
        for slot in claimed {
            self.finish_close(slot);
        }
        for peer in &lost {
            self.notify_peer_lost(peer);
        }
    }

    /// Implements REQ_TRANSPORT_024.
    fn deliver_or_enqueue(&self, message: MessagePtr, sender: &Endpoint) {
        match self.listener() {
            Some(l) => l.on_message_received(message, sender),
            None => self.message_queue.lock().push_back((message, sender.clone())),
        }
    }

    /// Implements REQ_TRANSPORT_026.
    fn notify_rejection(&self, info: &MessageRejectionInfo) {
        if let Some(l) = self.listener() {
            l.on_message_rejected(info);
        }
    }

    /// Accept one pending peer (server mode), if below the connection limit.
    ///
    /// Implements REQ_TRANSPORT_003a, REQ_TRANSPORT_003b, REQ_TRANSPORT_003_E01.
    fn accept_pending_peer(&self) {
        let Some((client_fd, peer_ep)) = self.accept_connection_with_peer() else {
            return;
        };

        // A client that pins its source port can reconnect from the same endpoint
        // before the old descriptor has been reaped, and receive_loop() services the
        // listen socket ahead of the peers. Retire the stale slot first: two ACTIVE
        // entries for one peer would make find_active_peer hand out the dead descriptor
        // and inflate connection_count().
        //
        // Claiming only pins the slot. It has to reach FREE before allocate_slot can
        // hand it back when the table is full, so the teardown completes here, with the
        // table released.
        self.close_peer_and_notify(&peer_ep);

        let accepted = {
            let mut table = self.table.lock();
            match table.allocate_slot(self.max_connections()) {
                Some(slot) => {
                    table.open(slot, client_fd, peer_ep.clone());
                    true
                }
                None => false,
            }
        };

        if !accepted {
            // At the connection limit: refuse this peer without disturbing the
            // established ones. Shutting down before closing makes the refusal
            // observable to the client instead of leaving it half-open.
            net::shutdown_socket(client_fd);
            net::close_socket(client_fd);
            return;
        }

        if let Some(l) = self.listener() {
            l.on_connection_established(&peer_ep);
        }
    }

    /// Read from one peer socket and dispatch every complete message on it.
    fn service_peer(&self, socket_fd: Socket) {
        let Some(slot) = self.acquire_io_socket(socket_fd) else {
            return;
        };

        // The recv() runs with only this peer's io mutex held, so a peer that dribbles
        // bytes cannot hold up the slot table. The bytes land in a local buffer and are
        // appended to the connection under the table lock afterwards.
        let room = {
            let table = self.table.lock();
            self.config
                .max_receive_buffer
                .saturating_sub(table.slots[slot].conn.receive_buffer.len())
        };

        let mut chunk = [0_u8; 4096];
        let (result, received) = receive_data(socket_fd, &mut chunk, room);

        if result == Result::SUCCESS && received > 0 {
            let mut table = self.table.lock();
            let conn = &mut table.slots[slot].conn;
            conn.receive_buffer.extend_from_slice(&chunk[..received]);
            conn.update_activity();
        }
        if result != Result::SUCCESS {
            self.table.lock().slots[slot].conn.receive_buffer.clear();
        }
        self.release_io(slot);

        if result != Result::SUCCESS {
            self.close_socket_and_notify(socket_fd);
            return;
        }

        // Deliver every complete message holding neither the table nor any I/O rights,
        // so a listener may call back into the transport. Rights are taken afresh per
        // message rather than kept across the callback: acquire_io() re-validates the
        // session, so a peer that disconnects or is recycled part-way through the drain
        // simply ends the loop instead of letting this thread read a buffer that now
        // belongs to someone else.
        while self.running() {
            let Some(peer_slot) = self.acquire_io_socket(socket_fd) else {
                break;
            };

            let mut message = None;
            let mut rejection = Result::SUCCESS;
            let mut stage = MessageRejectionStage::DESERIALIZE;
            let mut header_prefix = [0_u8; 12];
            let prefix_len;
            let outcome;
            let sender_ep;
            {
                let mut table = self.table.lock();
                let conn = &mut table.slots[peer_slot].conn;
                if conn.receive_buffer.is_empty() {
                    drop(table);
                    self.release_io(peer_slot);
                    break;
                }
                prefix_len = header_prefix.len().min(conn.receive_buffer.len());
                header_prefix[..prefix_len].copy_from_slice(&conn.receive_buffer[..prefix_len]);
                outcome = self.parse_next_message(
                    &mut conn.receive_buffer,
                    &mut message,
                    &mut rejection,
                    &mut stage,
                    &mut conn.framing_skip_remaining,
                );
                conn.update_activity();
                sender_ep = conn.remote_endpoint.clone();
            }
            self.release_io(peer_slot);

            match outcome {
                TcpParseOutcome::NEED_MORE => break,
                TcpParseOutcome::CONTROL_FRAME => {}
                TcpParseOutcome::REJECTED => {
                    let mut info = MessageRejectionInfo {
                        sender: sender_ep,
                        result: rejection,
                        stage,
                        ..Default::default()
                    };
                    match &message {
                        Some(message) => fill_rejection_ids_from_message(
                            &mut info,
                            message,
                            TcpTransport::SOMEIP_HEADER_SIZE,
                        ),
                        None => fill_rejection_ids(&mut info, &header_prefix[..prefix_len]),
                    }
                    self.notify_rejection(&info);
                }
                TcpParseOutcome::MESSAGE => {
                    if let Some(message) = message {
                        self.deliver_or_enqueue(message, &sender_ep);
                    }
                }
            }
        }
    }

    /// Implements REQ_TRANSPORT_003a, REQ_TRANSPORT_003b.
    fn receive_loop(&self) {
        while self.running() {
            let mut read_fds = FdSet::new();
            let mut max_fd = -1;
            // Copied out of the table so stop() cannot invalidate it between select()
            // and the check of the set.
            let mut listen_fd = SOMEIP_INVALID_SOCKET;

            // Snapshot the descriptors so select() runs without the table.
            {
                let table = self.table.lock();
                // Watched even at capacity. accept_pending_peer() then accepts and
                // immediately closes the surplus peer, so the client observes a prompt
                // refusal rather than completing a handshake into the kernel backlog
                // and waiting on a server that will never serve it.
                if table.listen_socket_fd != SOMEIP_INVALID_SOCKET {
                    listen_fd = table.listen_socket_fd;
                    read_fds.set(listen_fd);
                    max_fd = max_fd.max(listen_fd);
                }
                for slot in &table.slots {
                    if slot.state == SlotState::ACTIVE
                        && slot.conn.socket_fd != SOMEIP_INVALID_SOCKET
                    {
                        read_fds.set(slot.conn.socket_fd);
                        max_fd = max_fd.max(slot.conn.socket_fd);
                    }
                }
            }

            if max_fd < 0 {
                // Nothing to watch yet: no listener and no connections.
                this_thread::sleep_for(Duration::from_millis(10));
                continue;
            }

            // 100ms
            if net::select(max_fd + 1, Some(&mut read_fds), None, Duration::from_millis(100)) <= 0 {
                continue;
            }

            if listen_fd != SOMEIP_INVALID_SOCKET && read_fds.is_set(listen_fd) {
                self.accept_pending_peer();
            }

            // Collect readable peers first; service_peer() re-locks per peer.
            let readable: Vec<Socket> = {
                let table = self.table.lock();
                table
                    .slots
                    .iter()
                    .filter(|slot| {
                        slot.state == SlotState::ACTIVE
                            && slot.conn.socket_fd != SOMEIP_INVALID_SOCKET
                            && read_fds.is_set(slot.conn.socket_fd)
                    })
                    .map(|slot| slot.conn.socket_fd)
                    .collect()
            };

            for socket_fd in readable {
                if !self.running() {
                    break;
                }
                self.service_peer(socket_fd);
            }
        }
    }

    fn connection_monitor_loop(&self) {
        while self.running() {
            let mut timed_out: Vec<Endpoint> = Vec::new();
            let mut expired: Vec<usize> = Vec::new();
            {
                let mut table = self.table.lock();
                let now = steady_now();
                for index in 0..MAX_TCP_CONNECTIONS {
                    if table.slots[index].state != SlotState::ACTIVE {
                        continue;
                    }
                    let idle = now.duration_since(table.slots[index].conn.last_activity);
                    if idle.as_millis() > Duration::from_secs(5 * 60).as_millis() {
                        timed_out.push(table.slots[index].conn.remote_endpoint.clone());
                        table.claim_close(index);
                        expired.push(index);
                    }
                }
            }
            // finish_close() re-takes the table and waits on each slot's io mutex.
            for slot in expired {
                self.finish_close(slot);
            }
            for peer in &timed_out {
                self.notify_peer_lost(peer);
            }

            self.send_periodic_magic_cookie();

            for _ in 0..10 {
                if !self.running() {
                    break;
                }
                this_thread::sleep_for(Duration::from_millis(100));
            }
        }
    }

    /// Implements REQ_TRANSPORT_021.
    fn send_periodic_magic_cookie(&self) {
        if !self.config.magic_cookie_enabled {
            return;
        }

        let now = steady_now();

        // Pick the due peers under the table lock, then send with it released: cookies
        // go to every peer in turn, and one unresponsive peer must not hold the table
        // for the whole round.
        let (cookie, due): (ByteBuffer, Vec<Endpoint>) = {
            let table = self.table.lock();
            let cookie = if table.server_mode {
                TcpTransport::make_magic_cookie_server()
            } else {
                TcpTransport::make_magic_cookie_client()
            };
            let due = table
                .slots
                .iter()
                .filter(|slot| {
                    slot.state == SlotState::ACTIVE
                        && slot.conn.socket_fd != SOMEIP_INVALID_SOCKET
                        && now.duration_since(slot.conn.last_magic_cookie).as_millis()
                            >= self.config.magic_cookie_interval.as_millis()
                })
                .map(|slot| slot.conn.remote_endpoint.clone())
                .collect();
            (cookie, due)
        };

        for peer in &due {
            let Some((slot, socket_fd)) = self.acquire_io_peer(peer) else {
                continue; // Peer went away between selection and sending.
            };
            let result = self.send_data(socket_fd, &cookie);
            if result == Result::SUCCESS {
                self.table.lock().slots[slot].conn.last_magic_cookie = now;
            }
            self.release_io(slot);
            if result == Result::CONNECTION_LOST {
                // A half-written cookie leaves the peer unable to frame anything that
                // follows, exactly as for a half-written message.
                self.close_peer_and_notify(peer);
            }
        }
    }

    /// Implements REQ_TRANSPORT_002_E01, REQ_TRANSPORT_002_E02, REQ_TRANSPORT_002_E03,
    /// REQ_TRANSPORT_002_E04.
    fn send_data(&self, socket_fd: Socket, data: &[u8]) -> Result {
        let mut total_sent = 0;

        // SO_SNDTIMEO bounds one send(), but against a peer that never drains every one
        // of them times out, so the retry needs a budget of its own. Without it this
        // call keeps the connection's io mutex for good and finish_close() on that
        // peer, and therefore stop() and the destructor, never return.
        let deadline = steady_now() + self.config.send_timeout;

        while total_sent < data.len() {
            let sent = net::send_bytes(socket_fd, &data[total_sent..], 0);

            if sent < 0 {
                let err = net::socket_errno();
                if err == net::SOMEIP_EAGAIN
                    || err == net::SOMEIP_EWOULDBLOCK
                    || err == net::SOMEIP_EINTR
                {
                    if steady_now() < deadline {
                        // Paced by SO_SNDTIMEO rather than by this loop: every served
                        // descriptor is blocking, so a send that cannot make progress
                        // parks in the kernel for the timeout before it reports EAGAIN.
                        // Retrying here would burn a core on a non-blocking descriptor,
                        // which is why connect_internal() restores blocking mode before
                        // handing one over.
                        continue;
                    }
                    // Nothing was written, so the peer's stream still starts on a
                    // message boundary and the caller may simply try again. Once any
                    // byte has gone out the stream is desynchronised and the caller has
                    // to close the connection instead.
                    return if total_sent == 0 { Result::TIMEOUT } else { Result::CONNECTION_LOST };
                }
                return Result::NETWORK_ERROR;
            }

            if sent == 0 {
                return Result::NETWORK_ERROR; // Connection closed
            }

            total_sent += sent as usize;
        }

        Result::SUCCESS
    }

    /// Implements REQ_TRANSPORT_026.
    fn parse_next_message(
        &self,
        buffer: &mut ByteBuffer,
        message: &mut Option<MessagePtr>,
        rejection: &mut Result,
        stage: &mut MessageRejectionStage,
        framing_skip_remaining: &mut usize,
    ) -> TcpParseOutcome {
        const SOMEIP_HEADER_SIZE: usize = TcpTransport::SOMEIP_HEADER_SIZE;

        *rejection = Result::SUCCESS;
        *stage = MessageRejectionStage::TCP_FRAMING;
        *message = None;

        if *framing_skip_remaining > 0 {
            let drop = buffer.len().min(*framing_skip_remaining);
            if drop == 0 {
                return TcpParseOutcome::NEED_MORE;
            }
            buffer.drain(..drop);
            *framing_skip_remaining -= drop;
            if *framing_skip_remaining > 0 || buffer.is_empty() {
                return TcpParseOutcome::NEED_MORE;
            }
        }

        if buffer.len() > self.config.max_receive_buffer {
            buffer.clear();
            *rejection = Result::BUFFER_OVERFLOW;
            return TcpParseOutcome::REJECTED;
        }

        if buffer.len() < SOMEIP_HEADER_SIZE {
            return TcpParseOutcome::NEED_MORE;
        }

        if TcpTransport::is_magic_cookie(buffer, 0) {
            buffer.drain(..SOMEIP_HEADER_SIZE);
            return TcpParseOutcome::CONTROL_FRAME;
        }

        let length_from_client_id = read_be32_at(buffer, 4) as usize;

        // Length is 32 bits. Reject only values that cannot be a SOME/IP length or
        // that overflow usize when the 8-byte prefix is added. A Length that merely
        // exceeds the configured receive buffer is BUFFER_OVERFLOW below, including
        // values above the historical 65535 ceiling.
        let length_unrepresentable = length_from_client_id > usize::MAX - 8;
        if length_from_client_id < 8 || length_unrepresentable {
            *message = populate_ids_from_header(buffer);
            // Resynchronise on the next Magic Cookie, if the buffer holds one.
            let cookie = (1..)
                .take_while(|search_start| search_start + SOMEIP_HEADER_SIZE <= buffer.len())
                .find(|search_start| TcpTransport::is_magic_cookie(buffer, *search_start));
            buffer.drain(..cookie.unwrap_or(SOMEIP_HEADER_SIZE));
            *rejection = Result::MALFORMED_MESSAGE;
            return TcpParseOutcome::REJECTED;
        }

        let total_message_size = 8 + length_from_client_id;

        if total_message_size > self.config.max_receive_buffer {
            *message = populate_ids_from_header(buffer);
            let consume = buffer.len().min(total_message_size);
            buffer.drain(..consume);
            if total_message_size > consume {
                *framing_skip_remaining = total_message_size - consume;
            }
            *rejection = Result::BUFFER_OVERFLOW;
            return TcpParseOutcome::REJECTED;
        }

        if buffer.len() < total_message_size {
            return TcpParseOutcome::NEED_MORE;
        }

        let message_data: ByteBuffer = buffer.drain(..total_message_size).collect();

        let mut parsed = Message::new();
        let e2e_outcome =
            receive_if_e2e_protected(&self.config.e2e_receive, &message_data, &mut parsed);
        let outcome = if e2e_outcome.status == E2EReceiveStatus::REJECTED {
            *rejection = e2e_outcome.result;
            *stage = if e2e_outcome.integrity_failure {
                MessageRejectionStage::E2E_INTEGRITY
            } else {
                MessageRejectionStage::DESERIALIZE
            };
            TcpParseOutcome::REJECTED
        } else if e2e_outcome.status == E2EReceiveStatus::NOT_CONFIGURED
            && !parsed.deserialize(&message_data, false)
        {
            *rejection = Result::MALFORMED_MESSAGE;
            *stage = MessageRejectionStage::DESERIALIZE;
            TcpParseOutcome::REJECTED
        } else {
            TcpParseOutcome::MESSAGE
        };
        *message = Some(Arc::new(parsed));
        outcome
    }
}

/// Read once from a socket into a caller-owned buffer: the result, and how many bytes
/// were read.
///
/// Takes no lock, so the caller may hold a slot's io mutex across it without blocking
/// the slot table. Reads at most `max_chunk` bytes, which the caller derives from how
/// much room is left in the connection's buffer.
///
/// Implements REQ_TRANSPORT_002_E01, REQ_TRANSPORT_002_E02, REQ_TRANSPORT_002_E03,
/// REQ_TRANSPORT_002_E04.
fn receive_data(socket_fd: Socket, buffer: &mut [u8; 4096], max_chunk: usize) -> (Result, usize) {
    let max_chunk_size = buffer.len().min(max_chunk);
    if max_chunk_size == 0 {
        return (Result::BUFFER_OVERFLOW, 0); // Already at buffer limit
    }

    let bytes = net::recv_bytes(socket_fd, &mut buffer[..max_chunk_size], 0);

    if bytes < 0 {
        let err = net::socket_errno();
        if err == net::SOMEIP_EAGAIN || err == net::SOMEIP_EWOULDBLOCK || err == net::SOMEIP_EINTR {
            return (Result::SUCCESS, 0); // No data available or interrupted
        }
        return (Result::NETWORK_ERROR, 0);
    }

    if bytes == 0 {
        return (Result::NETWORK_ERROR, 0); // Connection closed
    }

    (Result::SUCCESS, bytes as usize)
}
