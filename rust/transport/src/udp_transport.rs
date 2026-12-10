// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0
//
// Ported from include/transport/udp_transport.h and src/transport/udp_transport.cpp,
// Copyright (c) 2025 Vinicius Tadeu Zein.

//! The UDP transport, ported from `transport/udp_transport.h` and
//! `src/transport/udp_transport.cpp`.

use alloc::collections::VecDeque;
use alloc::sync::Arc;
use core::sync::atomic::{AtomicBool, AtomicI32, Ordering};
use core::time::Duration;

use opensomeip_common::Result;
use opensomeip_e2e::{E2EReceiveStatus, E2EReceiveTable, receive_if_e2e_protected};
use opensomeip_platform::containers::String;
use opensomeip_platform::net::{self, INADDR_ANY, INADDR_NONE, SOMEIP_INVALID_SOCKET, SockAddrIn};
use opensomeip_platform::thread::{ConditionVariable, Locked, Thread, this_thread};
use opensomeip_someip::{Message, MessagePtr};
use opensomeip_tp::{DEFAULT_SINGLE_DATAGRAM_SIZE, TpConfig, TpManager, TpResult, TpSegmentVector};

use crate::endpoint::{Endpoint, TransportProtocol};
use crate::message_rejection::{
    MessageRejectionInfo, MessageRejectionStage, fill_rejection_ids,
    fill_rejection_ids_from_message,
};
use crate::multicast_transport::IMulticastTransport;
use crate::transport::{ITransport, ITransportListenerPtr};

/// UDP Transport Configuration.
///
/// Default values are aligned with SOME/IP specification recommendations.
#[derive(Clone, Debug)]
pub struct UdpTransportConfig {
    /// Use blocking I/O (recommended for efficiency).
    pub blocking: bool,
    /// Receive buffer size.
    pub receive_buffer_size: usize,
    /// Send buffer size.
    pub send_buffer_size: usize,
    /// Allow address reuse (SO_REUSEADDR).
    pub reuse_address: bool,
    /// Allow port reuse (SO_REUSEPORT) - for multicast.
    pub reuse_port: bool,
    /// Enable broadcast sending.
    pub enable_broadcast: bool,
    /// Outgoing multicast interface and group membership. Empty uses the default route.
    /// Applied when the socket starts, so a send does not require joining that group.
    pub multicast_interface: String,
    /// Multicast TTL (1 = local network only).
    pub multicast_ttl: i32,
    /// When non-zero, join_multicast_group records this errno and returns
    /// MULTICAST_ERROR without IP_ADD_MEMBERSHIP. Zero keeps the socket call. Test seam
    /// so join failure does not depend on a host interface address.
    pub injected_multicast_join_errno: i32,
    /// Serialized SOME/IP message budget (16-byte header + payload). The default fits a
    /// 1400-byte application payload. Set to 0 to leave
    /// `TpConfig::max_single_datagram_size` unchanged. When `enable_tp` is true,
    /// segmentation starts only when the serialized message exceeds this budget. 16-byte
    /// alignment applies to TP segments, not to a message that still fits in one
    /// datagram.
    pub max_message_size: usize,
    /// Whether a message too large for one datagram is segmented, and segments
    /// received are reassembled. On in the dynamic build, which this port follows.
    pub enable_tp: bool,
    /// How TP segments and reassembles.
    pub tp_config: TpConfig,
    /// Filled before the transport is constructed. Receive only reads it. Default
    /// layout only (Offset 64, 12-byte header).
    pub e2e_receive: E2EReceiveTable,
}

impl Default for UdpTransportConfig {
    fn default() -> Self {
        Self {
            blocking: true,
            receive_buffer_size: 65536,
            send_buffer_size: 65536,
            reuse_address: true,
            reuse_port: false,
            enable_broadcast: false,
            multicast_interface: String::new(),
            multicast_ttl: 1,
            injected_multicast_join_errno: 0,
            max_message_size: DEFAULT_SINGLE_DATAGRAM_SIZE as usize,
            enable_tp: true,
            tp_config: TpConfig::default(),
            e2e_receive: E2EReceiveTable::new(),
        }
    }
}

/// Diagnostic context for the most recent multicast membership failure.
///
/// REQ_TRANSPORT_011_E01 requires the group address and interface to be recorded when a
/// join fails. The project has no logging facility, so the context is exposed through
/// the API instead of written to a log.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct MulticastError {
    /// Multicast group the operation targeted.
    pub group_address: String,
    /// Configured interface; empty when INADDR_ANY.
    pub interface_address: String,
    /// Platform socket error captured at failure.
    pub system_error: i32,
}

/// Maximum UDP payload size.
const MAX_UDP_PAYLOAD: usize = 65507;

/// What the receive thread and the transport's users share.
struct Inner {
    local_endpoint: Locked<Endpoint>,
    config: UdpTransportConfig,
    socket_fd: AtomicI32,
    running: AtomicBool,
    listener: Locked<Option<ITransportListenerPtr>>,
    receive_queue: Locked<VecDeque<(MessagePtr, Endpoint)>>,
    queue_cv: ConditionVariable,
    /// The C++ `socket_mutex_`, with the state it guards besides the socket.
    socket: Locked<Option<MulticastError>>,
    tp_manager: Option<TpManager>,
}

/// UDP transport implementation.
///
/// This class provides UDP-based transport for SOME/IP messages. It supports both
/// unicast and multicast communication.
///
/// The transport can operate in blocking or non-blocking mode:
/// - Blocking mode (default): More efficient, eliminates busy loops
/// - Non-blocking mode: Allows integration with event loops/polling
pub struct UdpTransport {
    inner: Arc<Inner>,
    receive_thread: Locked<Thread>,
}

impl UdpTransport {
    /// Constructor: a transport that will bind to `local_endpoint`.
    ///
    /// Fails with `INVALID_ARGUMENT` for an endpoint that is not valid, where the C++
    /// throws `std::invalid_argument`.
    ///
    /// The C++ makes its TP manager when the transport first starts; it is made here,
    /// which nothing can tell apart.
    ///
    /// Implements REQ_TRANSPORT_001a, REQ_TRANSPORT_001b, REQ_TRANSPORT_001c,
    /// REQ_TRANSPORT_005, REQ_TRANSPORT_012. Satisfies feat_req_someip_800,
    /// feat_req_someip_801.
    pub fn new(
        local_endpoint: &Endpoint,
        config: &UdpTransportConfig,
    ) -> core::result::Result<Self, Result> {
        let mut config = config.clone();
        if config.enable_tp && config.max_message_size > 0 {
            config.tp_config.max_single_datagram_size =
                u32::try_from(config.max_message_size).unwrap_or(u32::MAX);
        }
        if config.enable_tp {
            // A fitting message is one datagram, so the receive buffer has to hold that
            // datagram. max_message_size 0 leaves the budget on
            // tp_config.max_single_datagram_size instead of shrinking the buffer to the
            // segment chunk.
            let single = config.tp_config.max_single_datagram_size as usize;
            let tp_datagram = 20 + config.tp_config.max_segment_size as usize;
            let min_rx = single.max(tp_datagram);
            if config.receive_buffer_size < min_rx {
                config.receive_buffer_size = min_rx;
            }
        }

        if !local_endpoint.is_valid() {
            return Err(Result::INVALID_ARGUMENT);
        }

        let tp_manager = config.enable_tp.then(|| TpManager::new(config.tp_config));
        Ok(Self {
            inner: Arc::new(Inner {
                local_endpoint: Locked::new(local_endpoint.clone()),
                config,
                socket_fd: AtomicI32::new(SOMEIP_INVALID_SOCKET),
                running: AtomicBool::new(false),
                listener: Locked::new(None),
                receive_queue: Locked::new(VecDeque::new()),
                queue_cv: ConditionVariable::new(),
                socket: Locked::new(None),
                tp_manager,
            }),
            receive_thread: Locked::new(Thread::new()),
        })
    }

    /// Receive a message with sender endpoint (non-blocking, polling mode).
    ///
    /// Like `receive_message()`, this only returns messages when no listener is
    /// installed. Use this variant when the caller needs the originating endpoint for
    /// reply addressing without requiring a full listener.
    ///
    /// Returns the received message and its sender, or `None` if no message is
    /// available.
    pub fn receive_message_with_sender(&self) -> Option<(MessagePtr, Endpoint)> {
        self.inner.receive_queue.lock().pop_front()
    }

    /// Context of the most recent failed membership operation, or `None` if the last
    /// membership operation succeeded.
    pub fn last_multicast_error(&self) -> Option<MulticastError> {
        self.inner.socket.lock().clone()
    }
}

impl Drop for UdpTransport {
    fn drop(&mut self) {
        let _ = self.stop();
    }
}

impl ITransport for UdpTransport {
    /// Send a SOME/IP message via UDP.
    ///
    /// Implements REQ_TRANSPORT_001a, REQ_TRANSPORT_001b, REQ_TRANSPORT_001c,
    /// REQ_TRANSPORT_001_E01, REQ_TRANSPORT_001_E02, REQ_TRANSPORT_001_E03,
    /// REQ_TRANSPORT_004a, REQ_TRANSPORT_004b, REQ_TRANSPORT_004c, REQ_TRANSPORT_004d,
    /// REQ_TP_090. Satisfies feat_req_someip_800, feat_req_someip_804.
    fn send_message(&self, message: &Message, endpoint: &Endpoint) -> Result {
        if !self.is_running() {
            return Result::NOT_CONNECTED;
        }

        if !endpoint.is_valid() {
            return Result::INVALID_ENDPOINT;
        }

        if let Some(tp_manager) = &self.inner.tp_manager
            && tp_manager.needs_segmentation(message)
        {
            return self.inner.send_tp_segments(tp_manager, message, endpoint);
        }

        let data = message.serialize();
        if data.len() > MAX_UDP_PAYLOAD {
            return Result::BUFFER_OVERFLOW;
        }

        self.inner.send_data(&data, endpoint)
    }

    fn receive_message(&self) -> Option<MessagePtr> {
        self.inner.receive_queue.lock().pop_front().map(|(message, _)| message)
    }

    /// Implements REQ_TRANSPORT_006_E01.
    fn connect(&self, endpoint: &Endpoint) -> Result {
        // UDP is connectionless, so this just validates the endpoint
        if !endpoint.is_valid() {
            return Result::INVALID_ENDPOINT;
        }

        // For multicast, join the group
        if endpoint.get_protocol() == TransportProtocol::MULTICAST_UDP {
            return self.inner.configure_multicast(endpoint);
        }

        Result::SUCCESS
    }

    fn disconnect(&self) -> Result {
        // UDP is connectionless, nothing to disconnect
        Result::SUCCESS
    }

    fn is_connected(&self) -> bool {
        self.is_running() && self.inner.fd() != SOMEIP_INVALID_SOCKET
    }

    fn get_local_endpoint(&self) -> Endpoint {
        self.inner.local_endpoint.lock().clone()
    }

    fn set_listener(&self, listener: Option<ITransportListenerPtr>) {
        // The listener replaced is let go once the lock is released: dropping it may run
        // code that comes back to the transport.
        let _previous = core::mem::replace(&mut *self.inner.listener.lock(), listener);
    }

    /// Implements REQ_TRANSPORT_020, REQ_TRANSPORT_021, REQ_TRANSPORT_022,
    /// REQ_TRANSPORT_023.
    fn start(&self) -> Result {
        if self.is_running() {
            return Result::SUCCESS;
        }

        let result = self.inner.create_socket();
        if result != Result::SUCCESS {
            return result;
        }

        let result = self.inner.bind_socket();
        if result != Result::SUCCESS {
            net::close_socket(self.inner.fd());
            self.inner.socket_fd.store(SOMEIP_INVALID_SOCKET, Ordering::Release);
            return result;
        }

        // Outgoing multicast uses the configured interface before any join.
        self.inner.apply_multicast_send_options();

        self.inner.running.store(true, Ordering::Release);
        let inner = Arc::clone(&self.inner);
        *self.receive_thread.lock() = Thread::spawn(move || inner.receive_loop());

        Result::SUCCESS
    }

    /// Implements REQ_TRANSPORT_025.
    fn stop(&self) -> Result {
        if !self.inner.running.load(Ordering::Acquire) {
            return Result::SUCCESS;
        }

        self.inner.running.store(false, Ordering::Release);
        let _previous = self.inner.listener.lock().take();

        // Close socket to wake up receive thread
        let fd = self.inner.socket_fd.swap(SOMEIP_INVALID_SOCKET, Ordering::AcqRel);
        if fd != SOMEIP_INVALID_SOCKET {
            net::shutdown_socket(fd);
            net::close_socket(fd);
        }

        // Wait for receive thread to finish
        self.receive_thread.lock().join();

        Result::SUCCESS
    }

    fn is_running(&self) -> bool {
        self.inner.running.load(Ordering::Acquire)
    }

    fn multicast_transport(&self) -> Option<&dyn IMulticastTransport> {
        Some(self)
    }
}

impl IMulticastTransport for UdpTransport {
    /// Join a multicast group.
    ///
    /// Returns `Result::SUCCESS` on success, `Result::MULTICAST_ERROR` when the
    /// membership operation fails. On failure the group and interface are retrievable
    /// via `last_multicast_error()`.
    ///
    /// Implements REQ_TRANSPORT_011, REQ_TRANSPORT_011_E01, REQ_TRANSPORT_011_E02.
    fn join_multicast_group(&self, multicast_address: &[u8]) -> Result {
        let inner = &self.inner;
        let mut last_multicast_error = inner.socket.lock();
        let fd = inner.fd();

        if fd == SOMEIP_INVALID_SOCKET {
            return Result::NOT_CONNECTED;
        }

        if !is_multicast_address(multicast_address) {
            return Result::INVALID_ENDPOINT;
        }

        if inner.config.injected_multicast_join_errno != 0 {
            *last_multicast_error = Some(MulticastError {
                group_address: multicast_address.to_vec(),
                interface_address: inner.config.multicast_interface.clone(),
                system_error: inner.config.injected_multicast_join_errno,
            });
            return Result::MULTICAST_ERROR;
        }

        if net::add_membership(fd, net::inet_addr(multicast_address), inner.interface_addr()) < 0 {
            *last_multicast_error = Some(inner.multicast_error(multicast_address));
            return Result::MULTICAST_ERROR;
        }

        *last_multicast_error = None;

        // Enable multicast loopback for local testing. Not critical, continue
        net::setsockopt_int(fd, net::IPPROTO_IP, net::IP_MULTICAST_LOOP, 1);

        // Set multicast TTL from config. Not critical, continue
        net::setsockopt_int(fd, net::IPPROTO_IP, net::IP_MULTICAST_TTL, inner.config.multicast_ttl);

        // Pin outgoing multicast to the configured interface. Not critical, continue
        if !inner.config.multicast_interface.is_empty() {
            let interface_addr = net::inet_addr(&inner.config.multicast_interface);
            net::setsockopt_addr(fd, net::IPPROTO_IP, net::IP_MULTICAST_IF, interface_addr);
        }

        Result::SUCCESS
    }

    /// Implements REQ_TRANSPORT_011_E01, REQ_TRANSPORT_011_E02.
    fn leave_multicast_group(&self, multicast_address: &[u8]) -> Result {
        let inner = &self.inner;
        let mut last_multicast_error = inner.socket.lock();
        let fd = inner.fd();

        if fd == SOMEIP_INVALID_SOCKET {
            return Result::NOT_CONNECTED;
        }

        if !is_multicast_address(multicast_address) {
            return Result::INVALID_ENDPOINT;
        }

        if net::drop_membership(fd, net::inet_addr(multicast_address), inner.interface_addr()) < 0 {
            *last_multicast_error = Some(inner.multicast_error(multicast_address));
            return Result::MULTICAST_ERROR;
        }

        *last_multicast_error = None;
        Result::SUCCESS
    }
}

impl Inner {
    fn fd(&self) -> net::Socket {
        self.socket_fd.load(Ordering::Acquire)
    }

    fn listener(&self) -> Option<ITransportListenerPtr> {
        self.listener.lock().clone()
    }

    /// The configured interface's address, or INADDR_ANY.
    fn interface_addr(&self) -> u32 {
        if self.config.multicast_interface.is_empty() {
            INADDR_ANY
        } else {
            net::inet_addr(&self.config.multicast_interface)
        }
    }

    /// What `record_multicast_error` records. The caller holds the socket lock.
    fn multicast_error(&self, multicast_address: &[u8]) -> MulticastError {
        MulticastError {
            group_address: multicast_address.to_vec(),
            interface_address: self.config.multicast_interface.clone(),
            system_error: net::socket_errno(),
        }
    }

    fn send_tp_segments(
        &self,
        tp_manager: &TpManager,
        message: &Message,
        endpoint: &Endpoint,
    ) -> Result {
        let mut segments = TpSegmentVector::new();
        match tp_manager.segment_and_serialize(message, &mut segments) {
            TpResult::SUCCESS => {}
            TpResult::MESSAGE_TOO_LARGE => return Result::BUFFER_OVERFLOW,
            TpResult::RESOURCE_EXHAUSTED => return Result::RESOURCE_EXHAUSTED,
            _ => return Result::INVALID_MESSAGE,
        }

        for segment in &segments {
            if segment.payload.is_empty() {
                continue;
            }
            let sent = self.send_data(&segment.payload, endpoint);
            if sent != Result::SUCCESS {
                return sent;
            }
        }
        Result::SUCCESS
    }

    fn create_socket(&self) -> Result {
        let _lock = self.socket.lock();
        let config = &self.config;

        let fd = net::udp_socket();
        if fd == SOMEIP_INVALID_SOCKET {
            return Result::NETWORK_ERROR;
        }
        let fail = || {
            net::close_socket(fd);
            Result::NETWORK_ERROR
        };

        // Set socket options
        if config.reuse_address
            && net::setsockopt_int(fd, net::SOL_SOCKET, net::SO_REUSEADDR, 1) < 0
        {
            return fail();
        }

        // SO_REUSEPORT allows multiple processes to bind to the same port. Required for
        // multicast SD when multiple applications share port 30490. Not critical - some
        // systems don't support SO_REUSEPORT
        if config.reuse_port {
            net::setsockopt_int(fd, net::SOL_SOCKET, net::SO_REUSEPORT, 1);
        }

        if config.enable_broadcast
            && net::setsockopt_int(fd, net::SOL_SOCKET, net::SO_BROADCAST, 1) < 0
        {
            return fail();
        }

        // Set buffer sizes (non-critical - may fail in restricted environments like
        // CI/containers); continue with the default buffer size
        net::setsockopt_int(fd, net::SOL_SOCKET, net::SO_RCVBUF, config.receive_buffer_size as i32);
        net::setsockopt_int(fd, net::SOL_SOCKET, net::SO_SNDBUF, config.send_buffer_size as i32);

        // Set blocking/non-blocking mode
        if !config.blocking {
            if net::set_nonblocking(fd) < 0 {
                return fail();
            }
        } else if config.enable_tp {
            let mut timeout_ms = 100;
            let reassembly_ms = config.tp_config.reassembly_timeout.as_millis();
            if reassembly_ms > 0 && reassembly_ms < 100 {
                timeout_ms = reassembly_ms as i32;
            }
            net::set_socket_timeout(fd, net::SO_RCVTIMEO, timeout_ms);
        }

        // Destination address for multicast vs unicast filtering (POSIX only).
        net::enable_recv_dest(fd);

        self.socket_fd.store(fd, Ordering::Release);
        Result::SUCCESS
    }

    fn apply_multicast_send_options(&self) {
        let _lock = self.socket.lock();
        let fd = self.fd();
        if fd == SOMEIP_INVALID_SOCKET {
            return;
        }
        // macOS accepts these options as unsigned char; Linux accepts int.
        let set_byte_option = |option, value: i32| {
            if net::setsockopt_int(fd, net::IPPROTO_IP, option, value) == 0 {
                return;
            }
            net::setsockopt_byte(fd, net::IPPROTO_IP, option, value as u8);
        };
        set_byte_option(net::IP_MULTICAST_LOOP, 1);
        set_byte_option(net::IP_MULTICAST_TTL, self.config.multicast_ttl);
        if !self.config.multicast_interface.is_empty() {
            let interface_addr = net::inet_addr(&self.config.multicast_interface);
            net::setsockopt_addr(fd, net::IPPROTO_IP, net::IP_MULTICAST_IF, interface_addr);
        }
    }

    /// Implements REQ_TRANSPORT_014, REQ_TRANSPORT_014_E01.
    fn bind_socket(&self) -> Result {
        let _lock = self.socket.lock();
        let fd = self.fd();
        let mut local_endpoint = self.local_endpoint.lock();

        if net::bind_socket(fd, &create_sockaddr(&local_endpoint)) < 0 {
            return Result::NETWORK_ERROR;
        }

        // Get the actual port assigned by the OS (important for port 0)
        if let Some(addr) = net::get_sock_name(fd) {
            *local_endpoint = sockaddr_to_endpoint(&addr);
        }

        Result::SUCCESS
    }

    /// Implements REQ_TRANSPORT_011, REQ_TRANSPORT_011_E01, REQ_TRANSPORT_011_E02.
    fn configure_multicast(&self, endpoint: &Endpoint) -> Result {
        if !is_multicast_address(endpoint.get_address()) {
            return Result::INVALID_ENDPOINT;
        }

        let mut last_multicast_error = self.socket.lock();
        let fd = self.fd();
        if fd == SOMEIP_INVALID_SOCKET {
            return Result::NOT_CONNECTED;
        }

        // Use configured interface or INADDR_ANY
        let group = net::inet_addr(endpoint.get_address());
        if net::add_membership(fd, group, self.interface_addr()) < 0 {
            *last_multicast_error = Some(self.multicast_error(endpoint.get_address()));
            return Result::MULTICAST_ERROR;
        }

        *last_multicast_error = None;
        Result::SUCCESS
    }

    /// Implements REQ_TRANSPORT_010, REQ_TP_091, REQ_TRANSPORT_026. Satisfies
    /// feat_req_someiptp_785.
    fn receive_loop(&self) {
        let mut buffer = alloc::vec![0_u8; self.config.receive_buffer_size];

        while self.running.load(Ordering::Acquire) {
            if let Some(tp_manager) = &self.tp_manager {
                tp_manager.process_timeouts();
            }

            let (result, bytes_received, sender, destination) = self.receive_data(&mut buffer);
            if let Some(tp_manager) = &self.tp_manager {
                tp_manager.process_timeouts();
            }

            if result == Result::SUCCESS && bytes_received > 0 {
                let data = &buffer[..bytes_received];
                if let Some(message) = self.accept_datagram(data, &sender) {
                    let message: MessagePtr = Arc::new(message);
                    match self.listener() {
                        Some(l) => {
                            l.on_message_received_with_destination(&message, &sender, &destination);
                        }
                        None => {
                            self.receive_queue.lock().push_back((message, sender));
                            self.queue_cv.notify_one();
                        }
                    }
                }
            } else if result == Result::NOT_CONNECTED {
                // Socket was closed, exit loop
                break;
            } else if result == Result::TIMEOUT {
                if !self.config.blocking {
                    this_thread::sleep_for(Duration::from_millis(10));
                }
            } else {
                // A datagram of no bytes also comes here, with SUCCESS, as in the C++.
                if let Some(l) = self.listener() {
                    l.on_error(result);
                }
                if !self.config.blocking {
                    this_thread::sleep_for(Duration::from_millis(10));
                }
            }
        }
    }

    /// The message a datagram carries, if it is to be delivered. A datagram that is
    /// refused is reported to the listener; a TP segment that does not complete a
    /// message is neither.
    fn accept_datagram(&self, data: &[u8], sender: &Endpoint) -> Option<Message> {
        let reject = |result, stage, fill: &dyn Fn(&mut MessageRejectionInfo)| {
            let mut info = MessageRejectionInfo {
                sender: sender.clone(),
                result,
                stage,
                ..Default::default()
            };
            fill(&mut info);
            self.notify_rejection(&info);
        };
        let e2e_stage = |integrity_failure| {
            if integrity_failure {
                MessageRejectionStage::E2E_INTEGRITY
            } else {
                MessageRejectionStage::DESERIALIZE
            }
        };

        let mut message = Message::new();
        let e2e_receive = &self.config.e2e_receive;

        let tp_manager = match &self.tp_manager {
            Some(tp_manager) if data.len() >= 15 && data[14] & 0x20 != 0 => Some(tp_manager),
            _ => None,
        };
        if let Some(tp_manager) = tp_manager {
            let sender_ipv4 = u32::from_be(net::inet_addr(sender.get_address()));
            let mut ingest_error = Result::SUCCESS;
            if tp_manager.ingest_datagram(
                data,
                &mut message,
                sender_ipv4,
                sender.get_port(),
                Some(&mut ingest_error),
            ) {
                // E2E is checked on the reassembled message, not on a segment.
                if e2e_receive.empty() {
                    return Some(message);
                }
                let wire = message.serialize();
                let e2e_outcome = receive_if_e2e_protected(e2e_receive, &wire, &mut message);
                if e2e_outcome.status == E2EReceiveStatus::REJECTED {
                    reject(e2e_outcome.result, e2e_stage(e2e_outcome.integrity_failure), &|info| {
                        fill_rejection_ids_from_message(info, &message, wire.len());
                    });
                    return None;
                }
                return Some(message);
            }
            if ingest_error != Result::SUCCESS {
                reject(ingest_error, MessageRejectionStage::TP_REASSEMBLY, &|info| {
                    fill_rejection_ids(info, data);
                });
            }
            // Incomplete reassembly is not a rejection; wait for more segments.
            return None;
        }

        let e2e_outcome = receive_if_e2e_protected(e2e_receive, data, &mut message);
        if e2e_outcome.status == E2EReceiveStatus::REJECTED {
            reject(e2e_outcome.result, e2e_stage(e2e_outcome.integrity_failure), &|info| {
                // try_deserialize can fail before it writes Message IDs.
                if e2e_outcome.integrity_failure {
                    fill_rejection_ids_from_message(info, &message, data.len());
                } else {
                    fill_rejection_ids(info, data);
                }
            });
            None
        } else if e2e_outcome.status == E2EReceiveStatus::ACCEPTED
            || message.deserialize(data, false)
        {
            Some(message)
        } else {
            reject(Result::MALFORMED_MESSAGE, MessageRejectionStage::DESERIALIZE, &|info| {
                fill_rejection_ids(info, data);
            });
            None
        }
    }

    /// Implements REQ_TRANSPORT_026.
    fn notify_rejection(&self, info: &MessageRejectionInfo) {
        if let Some(l) = self.listener() {
            l.on_message_rejected(info);
        }
    }

    /// Implements REQ_TRANSPORT_001_E01, REQ_TRANSPORT_001_E02, REQ_TRANSPORT_001_E03.
    fn send_data(&self, data: &[u8], endpoint: &Endpoint) -> Result {
        let _lock = self.socket.lock();
        let fd = self.fd();

        if fd == SOMEIP_INVALID_SOCKET {
            return Result::NOT_CONNECTED;
        }

        let dest_addr = create_sockaddr(endpoint);
        let mut sent = net::send_to(fd, data, &dest_addr);
        while sent < 0 && net::socket_errno() == net::SOMEIP_EINTR {
            sent = net::send_to(fd, data, &dest_addr);
        }

        if sent < 0 {
            return Result::NETWORK_ERROR;
        }

        if sent as usize != data.len() {
            return Result::BUFFER_OVERFLOW;
        }

        Result::SUCCESS
    }

    /// Waits for a datagram: the result, the bytes received, who sent them and where
    /// to. The destination is unresolved when the system does not report it.
    ///
    /// Implements REQ_TRANSPORT_010.
    fn receive_data(&self, data: &mut [u8]) -> (Result, usize, Endpoint, Endpoint) {
        let failed = |result| (result, 0, Endpoint::unresolved(), Endpoint::unresolved());

        let fd = self.fd();
        let mut received = net::recv_from_with_dest(fd, data);
        while received.size < 0 && net::socket_errno() == net::SOMEIP_EINTR {
            received = net::recv_from_with_dest(fd, data);
        }

        if received.size < 0 {
            let err = net::socket_errno();
            if err == net::SOMEIP_EBADF {
                return failed(Result::NOT_CONNECTED);
            }
            if err == net::SOMEIP_EAGAIN
                || err == net::SOMEIP_EWOULDBLOCK
                || err == net::SOMEIP_ETIMEDOUT
            {
                return failed(Result::TIMEOUT);
            }
            return failed(Result::NETWORK_ERROR);
        }

        let sender = sockaddr_to_endpoint(&received.source);
        let destination = match received.destination {
            Some(addr) => {
                let dest_ip = net::inet_ntop(addr);
                let protocol = if is_multicast_address(&dest_ip) {
                    TransportProtocol::MULTICAST_UDP
                } else {
                    TransportProtocol::UDP
                };
                Endpoint::with_protocol(&dest_ip, self.local_endpoint.lock().get_port(), protocol)
            }
            None => Endpoint::unresolved(),
        };
        (Result::SUCCESS, received.size as usize, sender, destination)
    }
}

fn create_sockaddr(endpoint: &Endpoint) -> SockAddrIn {
    SockAddrIn { addr: net::inet_addr(endpoint.get_address()), port: endpoint.get_port() }
}

fn sockaddr_to_endpoint(addr: &SockAddrIn) -> Endpoint {
    Endpoint::with_protocol(&net::inet_ntop(addr.addr), addr.port, TransportProtocol::UDP)
}

fn is_multicast_address(address: &[u8]) -> bool {
    let addr = net::inet_addr(address);
    if addr == INADDR_NONE {
        return false;
    }

    // Check if address is in multicast range (224.0.0.0 - 239.255.255.255)
    (0xE000_0000..=0xEFFF_FFFF).contains(&u32::from_be(addr))
}
