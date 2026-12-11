// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// tests/test_tcp_transport.cpp. Every case there has a counterpart here but
// DISABLED_MessageRoundTrip, which GoogleTest does not run: it sends to the server's
// endpoint as a UDP endpoint, which matches no TCP peer, so its send is NOT_CONNECTED in the
// C++ as it is here. The cases that open a socket of their own use std::net::TcpStream
// where it is enough, and opensomeip_platform::net where the socket is configured before
// it connects (SO_RCVBUF, SO_REUSEADDR, SO_LINGER, a fixed source port). One detail has no
// counterpart: std::clock(), so client_send_to_stalled_peer_waits_without_spinning reads
// the sending thread's CPU time from /proc/thread-self/stat, which also keeps the other
// tests' threads out of the measurement.
//
// The basic E2E profile's counters are one per process, and GoogleTest runs the cases one
// after another, so the two cases that protect a message hold E2E_TEST_LOCK, which the UDP
// cases share.

// A config or a binding is default-constructed and then assigned field by field, as the
// C++ does.
#![allow(clippy::field_reassign_with_default)]

extern crate std;

use alloc::collections::BTreeSet;
use alloc::sync::{Arc, Weak};
use core::sync::atomic::{AtomicBool, AtomicI32, AtomicUsize, Ordering};
use core::time::Duration;
use std::io::Write;
use std::net::TcpStream;
use std::sync::{Condvar, Mutex};
use std::thread;
use std::time::Instant;
use std::vec;
use std::vec::Vec;

use opensomeip_common::Result;
use opensomeip_e2e::{E2EConfig, E2EProtection, E2EReceiveBinding, E2EReceivePolicy};
use opensomeip_platform::net::{self, SOMEIP_INVALID_SOCKET, SockAddrIn, Socket};
use opensomeip_someip::{Message, MessageId, MessagePtr, MessageType, RequestId, ReturnCode};

use crate::tcp_transport::set_test_outbound_connect_hold_ms;
use crate::{
    Endpoint, ITransport, ITransportListener, MAX_TCP_CONNECTIONS, MessageRejectionInfo,
    MessageRejectionStage, TcpConnectionState, TcpParseOutcome, TcpTransport, TcpTransportConfig,
    TransportProtocol,
};

/// The C++ fixture `TcpTransportTest`: what its SetUp leaves in `config`.
///
/// TCP Transport unit tests: REQ_TRANSPORT_002a, REQ_TRANSPORT_002b, REQ_TRANSPORT_003a,
/// REQ_TRANSPORT_003b, REQ_TRANSPORT_004a, REQ_TRANSPORT_004b, REQ_TRANSPORT_004c,
/// REQ_TRANSPORT_004d, REQ_TRANSPORT_005, feat_req_someip_850, feat_req_someip_851,
/// REQ_TRANSPORT_016, REQ_TRANSPORT_017, REQ_TRANSPORT_018, REQ_TRANSPORT_019,
/// REQ_TRANSPORT_020, REQ_TRANSPORT_021, REQ_TRANSPORT_025, REQ_TRANSPORT_026,
/// REQ_TRANSPORT_002_E01, REQ_TRANSPORT_002_E02, REQ_TRANSPORT_002_E03,
/// REQ_TRANSPORT_002_E04, REQ_TRANSPORT_003_E01, REQ_TRANSPORT_016_E01.
fn config() -> TcpTransportConfig {
    let mut config = TcpTransportConfig::default();
    config.max_receive_buffer = 8192;
    config.connection_timeout = Duration::from_millis(2000);
    config.receive_timeout = Duration::from_millis(100);
    config.send_timeout = Duration::from_millis(1000);
    config
}

/// The C++ `Message(MessageId, RequestId, MessageType::REQUEST, ReturnCode::E_OK)`.
fn request(service_id: u16, method_id: u16, client_id: u16, session_id: u16) -> Message {
    Message::with_ids(
        MessageId::new(service_id, method_id),
        RequestId::new(client_id, session_id),
        MessageType::REQUEST,
        ReturnCode::E_OK,
    )
}

/// The C++ `while (!ready && steady_clock::now() < deadline) sleep_for(step)`.
fn poll_until(timeout: Duration, step: Duration, ready: impl Fn() -> bool) {
    let deadline = Instant::now() + timeout;
    while !ready() && Instant::now() < deadline {
        thread::sleep(step);
    }
}

/// The default timeout of the C++ listener's wait helpers.
const DEFAULT_WAIT: Duration = Duration::from_millis(1000);

/// The default timeout of the C++ listener's `wait_for_messages`.
const DEFAULT_MESSAGES_WAIT: Duration = Duration::from_millis(2000);

// No case reads lost_endpoint, established_endpoint or connection_established outside the
// wait helpers; they stay as the C++ listener has them.
#[allow(dead_code)]
struct ListenerState {
    received_messages: Vec<(MessagePtr, Endpoint)>,
    rejections: Vec<MessageRejectionInfo>,
    connection_lost: bool,
    connection_established: bool,
    lost_endpoints: Vec<Endpoint>,
    lost_endpoint: Endpoint,
    established_endpoint: Endpoint,
    last_error: Result,
}

/// The C++ `TestTcpListener`.
struct TestTcpListener {
    state: Mutex<ListenerState>,
    cv: Condvar,
}

impl ITransportListener for TestTcpListener {
    fn on_message_received(&self, message: MessagePtr, sender: &Endpoint) {
        self.state.lock().unwrap().received_messages.push((message, sender.clone()));
        self.cv.notify_one();
    }

    fn on_connection_lost(&self, endpoint: &Endpoint) {
        let mut state = self.state.lock().unwrap();
        state.connection_lost = true;
        state.lost_endpoint = endpoint.clone();
        state.lost_endpoints.push(endpoint.clone());
        self.cv.notify_one();
    }

    fn on_connection_established(&self, endpoint: &Endpoint) {
        let mut state = self.state.lock().unwrap();
        state.connection_established = true;
        state.established_endpoint = endpoint.clone();
        self.cv.notify_one();
    }

    fn on_error(&self, error: Result) {
        self.state.lock().unwrap().last_error = error;
        self.cv.notify_one();
    }

    fn on_message_rejected(&self, info: &MessageRejectionInfo) {
        self.state.lock().unwrap().rejections.push(info.clone());
        self.cv.notify_one();
    }
}

// No case calls get_connection_lost or get_connection_established; they stay as the C++
// listener has them.
#[allow(dead_code)]
impl TestTcpListener {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(ListenerState {
                received_messages: Vec::new(),
                rejections: Vec::new(),
                connection_lost: false,
                connection_established: false,
                lost_endpoints: Vec::new(),
                lost_endpoint: Endpoint::unresolved(),
                established_endpoint: Endpoint::unresolved(),
                last_error: Result::SUCCESS,
            }),
            cv: Condvar::new(),
        })
    }

    fn wait_until(&self, timeout: Duration, ready: impl Fn(&ListenerState) -> bool) -> bool {
        let state = self.state.lock().unwrap();
        let (state, _) = self.cv.wait_timeout_while(state, timeout, |s| !ready(s)).unwrap();
        ready(&state)
    }

    fn wait_for_message(&self, timeout: Duration) -> bool {
        self.wait_until(timeout, |s| !s.received_messages.is_empty())
    }

    fn wait_for_messages(&self, expected_count: usize, timeout: Duration) -> bool {
        self.wait_until(timeout, |s| s.received_messages.len() >= expected_count)
    }

    fn wait_for_connection_lost(&self, timeout: Duration) -> bool {
        self.wait_until(timeout, |s| s.connection_lost)
    }

    fn wait_for_connection_established(&self, timeout: Duration) -> bool {
        self.wait_until(timeout, |s| s.connection_established)
    }

    fn wait_for_rejection(&self, timeout: Duration) -> bool {
        self.wait_until(timeout, |s| !s.rejections.is_empty())
    }

    fn get_received_messages(&self) -> Vec<(MessagePtr, Endpoint)> {
        self.state.lock().unwrap().received_messages.clone()
    }

    fn clear_messages(&self) {
        self.state.lock().unwrap().received_messages.clear();
    }

    fn get_connection_lost(&self) -> bool {
        self.state.lock().unwrap().connection_lost
    }

    /// Every loss reported, in order, so tests can assert a peer is reported
    /// exactly once rather than merely at least once.
    fn get_lost_endpoints(&self) -> Vec<Endpoint> {
        self.state.lock().unwrap().lost_endpoints.clone()
    }

    fn get_connection_established(&self) -> bool {
        self.state.lock().unwrap().connection_established
    }

    fn get_last_error(&self) -> Result {
        self.state.lock().unwrap().last_error
    }

    fn get_rejections(&self) -> Vec<MessageRejectionInfo> {
        self.state.lock().unwrap().rejections.clone()
    }
}

/// The address of an endpoint, as the socket calls take it.
fn sock_addr(endpoint: &Endpoint) -> SockAddrIn {
    SockAddrIn { addr: net::inet_addr(endpoint.get_address()), port: endpoint.get_port() }
}

/// The local TCP endpoint of a socket this file opened on the loopback interface.
fn local_endpoint_of(fd: Socket) -> Endpoint {
    let local_addr = net::get_sock_name(fd);
    assert!(local_addr.is_some());
    Endpoint::with_protocol(b"127.0.0.1", local_addr.unwrap().port, TransportProtocol::TCP)
}

#[test]
fn initialization() {
    let transport = TcpTransport::new(&config());
    let local_endpoint = Endpoint::new(b"127.0.0.1", 0); // Auto-assign port

    let result = transport.initialize(&local_endpoint);
    assert_eq!(result, Result::SUCCESS);

    let returned_endpoint = transport.get_local_endpoint();
    assert_eq!(returned_endpoint.get_address(), local_endpoint.get_address());
    assert_ne!(returned_endpoint.get_port(), 0); // Should be assigned by OS

    assert!(!transport.is_connected());
    assert!(!transport.is_running());
}

#[test]
fn server_mode_setup() {
    let transport = TcpTransport::new(&config());
    let local_endpoint = Endpoint::new(b"127.0.0.1", 30501);

    let result = transport.initialize(&local_endpoint);
    assert_eq!(result, Result::SUCCESS);

    let result = transport.enable_server_mode(5);
    assert_eq!(result, Result::SUCCESS);

    let result = transport.start();
    assert_eq!(result, Result::SUCCESS);
    assert!(transport.is_running());

    // Clean up
    let _ = transport.stop();
}

#[test]
fn client_connection_timeout() {
    let transport = TcpTransport::new(&config());
    let local_endpoint = Endpoint::new(b"127.0.0.1", 0);

    let result = transport.initialize(&local_endpoint);
    assert_eq!(result, Result::SUCCESS);

    let result = transport.start();
    assert_eq!(result, Result::SUCCESS);

    // Try to connect to non-existent server
    let remote_endpoint = Endpoint::new(b"127.0.0.1", 30502);
    let result = transport.connect(&remote_endpoint);

    // Should fail with timeout or connection refused
    assert_ne!(result, Result::SUCCESS);
    assert!(!transport.is_connected());

    let _ = transport.stop();
}

#[test]
fn message_serialization() {
    // Test that TCP transport properly handles message serialization
    let mut original_message = request(0x1234, 0x5678, 0xABCD, 0x0001);
    let test_payload: Vec<u8> = vec![0x01, 0x02, 0x03, 0x04];
    original_message.set_payload(test_payload);

    // Serialize message
    let serialized = original_message.serialize();
    assert_eq!(serialized.len(), 20); // 16 byte header + 4 byte payload

    // Verify serialization contains correct data
    // Service ID and Method ID (big-endian)
    assert_eq!(serialized[0], 0x12);
    assert_eq!(serialized[1], 0x34);
    assert_eq!(serialized[2], 0x56);
    assert_eq!(serialized[3], 0x78);

    // Length field (big-endian) - payload size + 8
    let length_field =
        u32::from_be_bytes([serialized[4], serialized[5], serialized[6], serialized[7]]);
    assert_eq!(length_field, 12); // 8 (header) + 4 (payload) = 12

    // Client ID and Session ID (big-endian)
    let request_id_field =
        u32::from_be_bytes([serialized[8], serialized[9], serialized[10], serialized[11]]);
    assert_eq!(request_id_field, 0xABCD0001);

    // Protocol version, interface version, message type, return code
    assert_eq!(serialized[12], 0x01); // Protocol version
    assert_eq!(serialized[13], 0x01); // Interface version (SOMEIP_INTERFACE_VERSION)
    assert_eq!(serialized[14], 0x00); // Message type (REQUEST)
    assert_eq!(serialized[15], 0x00); // Return code (E_OK)

    // Payload
    assert_eq!(serialized[16], 0x01);
    assert_eq!(serialized[17], 0x02);
    assert_eq!(serialized[18], 0x03);
    assert_eq!(serialized[19], 0x04);

    // Test that we can create a new message and verify round-trip works
    let mut reconstructed_message = request(0x1234, 0x5678, 0xABCD, 0x0001);
    let payload: Vec<u8> = vec![serialized[16], serialized[17], serialized[18], serialized[19]];
    reconstructed_message.set_payload(payload);

    let re_serialized = reconstructed_message.serialize();

    // Should be identical
    assert_eq!(serialized, re_serialized);
}

#[test]
fn listener_callbacks() {
    let transport = TcpTransport::new(&config());
    let listener = TestTcpListener::new();

    transport.set_listener(Some(listener.clone()));

    let local_endpoint = Endpoint::new(b"127.0.0.1", 30503);
    let result = transport.initialize(&local_endpoint);
    assert_eq!(result, Result::SUCCESS);

    // Test error callback (via listener)
    listener.on_error(Result::NETWORK_ERROR);
    assert_eq!(listener.get_last_error(), Result::NETWORK_ERROR);
}

#[test]
fn configuration_validation() {
    let mut test_config = TcpTransportConfig::default();

    // Test default configuration
    assert!(test_config.max_receive_buffer > 0);
    assert!(test_config.connection_timeout > Duration::ZERO);
    assert!(test_config.receive_timeout > Duration::ZERO);
    assert!(test_config.send_timeout > Duration::ZERO);

    // Test custom configuration
    test_config.max_receive_buffer = 16384;
    test_config.connection_timeout = Duration::from_millis(5000);
    test_config.keep_alive = true;

    // Transport should accept the configuration: construction succeeded
    let _transport = TcpTransport::new(&test_config);
}

#[test]
fn connection_state_management() {
    let transport = TcpTransport::new(&config());

    // Initially not connected
    assert!(!transport.is_connected());
    assert_eq!(transport.get_connection_state(), TcpConnectionState::DISCONNECTED);

    let local_endpoint = Endpoint::new(b"127.0.0.1", 0);
    let result = transport.initialize(&local_endpoint);
    assert_eq!(result, Result::SUCCESS);

    let result = transport.start();
    assert_eq!(result, Result::SUCCESS);

    // Still not connected (no remote connection established)
    assert!(!transport.is_connected());
    assert_eq!(transport.get_connection_state(), TcpConnectionState::DISCONNECTED);

    let _ = transport.stop();
}

/// The C++ `ObserverGuard`: if the connector thread fails to start, or a check fails, the
/// observer is still stopped and joined.
struct ObserverGuard {
    stop: Arc<AtomicBool>,
    thread: Option<thread::JoinHandle<()>>,
}

impl Drop for ObserverGuard {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

/// TC_TCP_CONNECT_REPORTS_CONNECTING. Tests REQ_TRANSPORT_003a.
///
/// get_connection_state() reports CONNECTING during an outbound handshake.
#[test]
fn connect_reports_connecting_during_handshake() {
    let mut slow = TcpTransportConfig::default();
    slow.connection_timeout = Duration::from_millis(500);
    slow.receive_timeout = Duration::from_millis(50);
    slow.send_timeout = Duration::from_millis(50);
    slow.max_receive_buffer = 4096;

    let client = Arc::new(TcpTransport::new(&slow));
    assert_eq!(client.initialize(&Endpoint::new(b"127.0.0.1", 0)), Result::SUCCESS);

    // Sample before connect(). A peer that rejects immediately used to clear
    // CONNECTING before this thread reached the poll loop (coverage CI).
    let saw_connecting = Arc::new(AtomicBool::new(false));
    let stop = Arc::new(AtomicBool::new(false));
    let samples = Arc::new(AtomicI32::new(0));
    let observer = thread::spawn({
        let client = client.clone();
        let saw_connecting = saw_connecting.clone();
        let stop = stop.clone();
        let samples = samples.clone();
        move || {
            while !stop.load(Ordering::Acquire) {
                if client.get_connection_state() == TcpConnectionState::CONNECTING {
                    saw_connecting.store(true, Ordering::Release);
                    break;
                }
                samples.fetch_add(1, Ordering::Release);
            }
        }
    });
    let observer_guard = ObserverGuard { stop: stop.clone(), thread: Some(observer) };
    while samples.load(Ordering::Acquire) < 1 {
        thread::yield_now();
    }

    set_test_outbound_connect_hold_ms(100);
    let connector = thread::spawn({
        let client = client.clone();
        move || client.connect(&Endpoint::with_protocol(b"192.0.2.1", 9, TransportProtocol::TCP))
    });
    let connect_result = connector.join().unwrap();
    set_test_outbound_connect_hold_ms(0);
    // stop.store(true) and observer.join()
    drop(observer_guard);

    assert_ne!(connect_result, Result::SUCCESS);
    assert!(
        saw_connecting.load(Ordering::Acquire),
        "REQ_TRANSPORT_003a requires CONNECTING during handshake"
    );
    assert_eq!(client.get_connection_state(), TcpConnectionState::DISCONNECTED);
}

#[test]
fn endpoint_validation() {
    let transport = TcpTransport::new(&config());

    // Valid endpoint
    let valid_endpoint = Endpoint::new(b"127.0.0.1", 30504);
    let result = transport.initialize(&valid_endpoint);
    assert_eq!(result, Result::SUCCESS);

    let returned = transport.get_local_endpoint();
    assert_eq!(returned.get_address(), valid_endpoint.get_address());
    assert_eq!(returned.get_protocol(), TransportProtocol::TCP);

    let _ = transport.stop();
}

#[test]
fn transport_lifecycle() {
    let transport = TcpTransport::new(&config());
    let local_endpoint = Endpoint::new(b"127.0.0.1", 30505);

    // Initialize
    let result = transport.initialize(&local_endpoint);
    assert_eq!(result, Result::SUCCESS);
    assert!(!transport.is_running());

    // Start
    let result = transport.start();
    assert_eq!(result, Result::SUCCESS);
    assert!(transport.is_running());

    // Stop
    let result = transport.stop();
    assert_eq!(result, Result::SUCCESS);
    assert!(!transport.is_running());

    // Should be able to start again
    let result = transport.start();
    assert_eq!(result, Result::SUCCESS);
    assert!(transport.is_running());

    let _ = transport.stop();
}

#[test]
fn resource_cleanup() {
    // Test that resources are properly cleaned up
    {
        let transport = TcpTransport::new(&config());
        let local_endpoint = Endpoint::new(b"127.0.0.1", 30507);

        let result = transport.initialize(&local_endpoint);
        assert_eq!(result, Result::SUCCESS);

        let result = transport.start();
        assert_eq!(result, Result::SUCCESS);
    }
    // Transport should be destroyed and resources cleaned up

    // Test passes if no exceptions or resource leaks
}

#[test]
fn configuration_boundary_values() {
    // Test configuration with boundary values
    let mut boundary_config = TcpTransportConfig::default();

    // Minimum values
    boundary_config.max_receive_buffer = 1;
    boundary_config.connection_timeout = Duration::from_millis(1);
    boundary_config.receive_timeout = Duration::from_millis(1);
    boundary_config.send_timeout = Duration::from_millis(1);

    // Should handle boundary values gracefully
    let _transport = TcpTransport::new(&boundary_config);

    // Large values
    boundary_config.max_receive_buffer = 1024 * 1024; // 1MB
    boundary_config.connection_timeout = Duration::from_secs(300); // 5 minutes

    // Should handle large values
    let _transport2 = TcpTransport::new(&boundary_config);
}

/// TC_TCP_E01. Tests REQ_TRANSPORT_002_E01.
///
/// Test TCP connect to unreachable host.
#[test]
fn connect_unreachable() {
    let mut short_timeout = TcpTransportConfig::default();
    short_timeout.connection_timeout = Duration::from_millis(100);
    short_timeout.receive_timeout = Duration::from_millis(50);
    short_timeout.send_timeout = Duration::from_millis(50);
    short_timeout.max_receive_buffer = 4096;

    let client = TcpTransport::new(&short_timeout);
    let local_endpoint = Endpoint::new(b"127.0.0.1", 0);
    let init_result = client.initialize(&local_endpoint);
    assert_eq!(init_result, Result::SUCCESS);
    let start_result = client.start();
    assert_eq!(start_result, Result::SUCCESS);

    let connect_result = client.connect(&Endpoint::new(b"192.0.2.1", 9999));
    assert_ne!(connect_result, Result::SUCCESS, "Connection to unreachable host should fail");

    let _ = client.stop();
}

/// TC_TCP_E02. Tests REQ_TRANSPORT_002_E02.
///
/// Test TCP send on disconnected transport.
#[test]
fn send_on_disconnected() {
    let transport = TcpTransport::new(&config());
    let local_endpoint = Endpoint::new(b"127.0.0.1", 0);
    assert_eq!(transport.initialize(&local_endpoint), Result::SUCCESS);
    assert!(!transport.is_connected());

    let mut msg = Message::new();
    msg.set_service_id(0x1234);
    msg.set_method_id(0x0001);

    let dummy_endpoint = Endpoint::new(b"127.0.0.1", 30500);
    let result = transport.send_message(&msg, &dummy_endpoint);
    assert_ne!(
        result,
        Result::SUCCESS,
        "Send on initialized but disconnected transport should fail"
    );
}

/// TC_TCP_E03. Tests REQ_TRANSPORT_002_E03.
///
/// Test TCP with zero connection timeout.
#[test]
fn zero_connection_timeout() {
    let mut zero_timeout = TcpTransportConfig::default();
    zero_timeout.connection_timeout = Duration::from_millis(0);
    zero_timeout.receive_timeout = Duration::from_millis(50);
    zero_timeout.send_timeout = Duration::from_millis(50);
    zero_timeout.max_receive_buffer = 4096;

    let transport = TcpTransport::new(&zero_timeout);
    let local_endpoint = Endpoint::new(b"127.0.0.1", 0);
    let init_result = transport.initialize(&local_endpoint);
    assert_eq!(init_result, Result::SUCCESS);
    let start_result = transport.start();
    assert_eq!(start_result, Result::SUCCESS);

    let connect_result = transport.connect(&Endpoint::new(b"127.0.0.1", 12345));
    assert_ne!(connect_result, Result::SUCCESS, "Zero timeout should result in immediate failure");

    let _ = transport.stop();
}

/// TC_TCP_E04. Tests REQ_TRANSPORT_002_E04, REQ_TRANSPORT_003_E01.
///
/// Test TCP double disconnect.
#[test]
fn double_disconnect() {
    let config = config();
    // Set up a listening server so the client can establish a real connection.
    let server = TcpTransport::new(&config);
    let server_bind = Endpoint::new(b"127.0.0.1", 0);
    assert_eq!(server.initialize(&server_bind), Result::SUCCESS);
    assert_eq!(server.enable_server_mode(5), Result::SUCCESS);
    assert_eq!(server.start(), Result::SUCCESS);

    let server_ep = server.get_local_endpoint();

    let client = TcpTransport::new(&config);
    assert_eq!(client.initialize(&Endpoint::new(b"127.0.0.1", 0)), Result::SUCCESS);
    assert_eq!(client.start(), Result::SUCCESS);

    let conn = client.connect(&server_ep);
    assert_eq!(conn, Result::SUCCESS, "Localhost connect should succeed");
    assert!(client.is_connected());

    let _ = client.disconnect();
    assert!(!client.is_connected());

    // Second disconnect must be a safe no-op.
    let _ = client.disconnect();
    assert!(!client.is_connected());

    let _ = client.stop();
    let _ = server.stop();
}

/// TC_TCP_E05. Tests REQ_TRANSPORT_016_E01.
///
/// Test TCP framing with zero-length message.
#[test]
fn zero_length_message() {
    let mut msg = Message::new();
    msg.set_service_id(0x1234);
    msg.set_method_id(0x0001);

    let serialized = msg.serialize();
    assert!(!serialized.is_empty(), "Even empty payload has header");
    assert!(serialized.len() >= 16, "Minimum SOME/IP header is 16 bytes");
}

// ============================================================================
// TCP Persistent Buffer / Fragmented Frame Tests (Issue #255)
// ============================================================================

/// TC_TCP_PARSE_001. Tests REQ_TRANSPORT_024.
///
/// parse_message_from_buffer handles a complete single message.
#[test]
fn parse_single_complete_message() {
    let transport = TcpTransport::new(&config());

    let mut original = request(0x1234, 0x5678, 0xABCD, 0x0001);
    original.set_payload(vec![0x01, 0x02, 0x03, 0x04]);

    let mut buffer = original.serialize();
    let mut parsed: Option<MessagePtr> = None;
    assert!(transport.parse_message_from_buffer(&mut buffer, &mut parsed));
    assert!(parsed.is_some());
    let parsed = parsed.unwrap();
    assert_eq!(parsed.get_service_id(), 0x1234);
    assert_eq!(parsed.get_method_id(), 0x5678);
    assert_eq!(parsed.get_payload(), &vec![0x01, 0x02, 0x03, 0x04]);
    assert!(buffer.is_empty(), "Buffer should be consumed");
}

/// TC_TCP_PARSE_002. Tests REQ_TRANSPORT_024.
///
/// Incomplete message (only partial header) stays in buffer.
#[test]
fn parse_incomplete_header_stays_in_buffer() {
    let transport = TcpTransport::new(&config());

    let mut original = request(0x1234, 0x5678, 0xABCD, 0x0001);
    original.set_payload(vec![0x01, 0x02, 0x03]);

    let full = original.serialize();
    let mut buffer: Vec<u8> = full[..10].to_vec();

    let mut parsed: Option<MessagePtr> = None;
    assert!(!transport.parse_message_from_buffer(&mut buffer, &mut parsed));
    assert_eq!(buffer.len(), 10, "Incomplete bytes must be preserved");
}

/// TC_TCP_REJECT_001. Tests REQ_TRANSPORT_026.
///
/// parse_next_message distinguishes need-more, cookie, reject, and message.
#[test]
fn parse_next_message_distinguishes_outcomes() {
    let transport = TcpTransport::new(&config());

    let mut original = request(0x1234, 0x5678, 0xABCD, 0x0001);
    original.set_payload(vec![0x01, 0x02, 0x03, 0x04]);
    let full = original.serialize();

    let mut incomplete: Vec<u8> = full[..10].to_vec();
    let mut parsed: Option<MessagePtr> = None;
    let mut rejection = Result::SUCCESS;
    let mut stage = MessageRejectionStage::DESERIALIZE;
    let mut skip: usize = 0;
    assert_eq!(
        transport.parse_next_message(
            &mut incomplete,
            &mut parsed,
            &mut rejection,
            &mut stage,
            &mut skip
        ),
        TcpParseOutcome::NEED_MORE
    );

    let mut cookie = TcpTransport::make_magic_cookie_client();
    assert_eq!(
        transport.parse_next_message(
            &mut cookie,
            &mut parsed,
            &mut rejection,
            &mut stage,
            &mut skip
        ),
        TcpParseOutcome::CONTROL_FRAME
    );

    let mut bad = request(0x1234, 0x5678, 0xABCD, 0x0001);
    bad.set_protocol_version(0x99);
    let mut bad_buf = bad.serialize();
    assert_eq!(
        transport.parse_next_message(
            &mut bad_buf,
            &mut parsed,
            &mut rejection,
            &mut stage,
            &mut skip
        ),
        TcpParseOutcome::REJECTED
    );
    assert_eq!(rejection, Result::MALFORMED_MESSAGE);
    assert_eq!(stage, MessageRejectionStage::DESERIALIZE);
    assert!(parsed.is_some());
    assert_eq!(parsed.as_ref().unwrap().get_service_id(), 0x1234);

    let mut good = original.serialize();
    assert_eq!(
        transport.parse_next_message(&mut good, &mut parsed, &mut rejection, &mut stage, &mut skip),
        TcpParseOutcome::MESSAGE
    );
    assert!(parsed.is_some());
    assert_eq!(parsed.as_ref().unwrap().get_service_id(), 0x1234);
}

/// TC_TCP_REJECT_003. Tests REQ_TRANSPORT_026.
///
/// An invalid TCP length field consumes the 16-byte header (no busy-loop).
#[test]
fn invalid_length_consumes_header() {
    let transport = TcpTransport::new(&config());

    let mut buffer: Vec<u8> = vec![0; 16];
    buffer[0] = 0x12;
    buffer[1] = 0x34;
    buffer[2] = 0x56;
    buffer[3] = 0x78;
    buffer[8] = 0xAB;
    buffer[9] = 0xCD;
    buffer[10] = 0x00;
    buffer[11] = 0x01;

    let mut parsed: Option<MessagePtr> = None;
    let mut rejection = Result::SUCCESS;
    let mut stage = MessageRejectionStage::DESERIALIZE;
    let mut skip: usize = 0;
    assert_eq!(
        transport.parse_next_message(
            &mut buffer,
            &mut parsed,
            &mut rejection,
            &mut stage,
            &mut skip
        ),
        TcpParseOutcome::REJECTED
    );
    assert_eq!(rejection, Result::MALFORMED_MESSAGE);
    assert_eq!(stage, MessageRejectionStage::TCP_FRAMING);
    assert!(buffer.is_empty());
    assert!(parsed.is_some());
    assert_eq!(parsed.as_ref().unwrap().get_service_id(), 0x1234);
    assert_eq!(parsed.as_ref().unwrap().get_method_id(), 0x5678);
    assert_eq!(parsed.as_ref().unwrap().get_client_id(), 0xABCD);

    assert_eq!(
        transport.parse_next_message(
            &mut buffer,
            &mut parsed,
            &mut rejection,
            &mut stage,
            &mut skip
        ),
        TcpParseOutcome::NEED_MORE
    );
}

/// TC_TCP_REJECT_004. Tests REQ_TRANSPORT_026.
///
/// Invalid length resynchronizes only at a Magic Cookie, not a random Message ID.
#[test]
fn invalid_length_resyncs_at_magic_cookie() {
    let transport = TcpTransport::new(&config());

    let mut buffer: Vec<u8> = vec![0; 16];
    buffer[0] = 0x12;
    buffer[1] = 0x34;
    buffer[2] = 0x56;
    buffer[3] = 0x78;
    let cookie = TcpTransport::make_magic_cookie_client();
    buffer.extend_from_slice(&cookie);

    let mut parsed: Option<MessagePtr> = None;
    let mut rejection = Result::SUCCESS;
    let mut stage = MessageRejectionStage::DESERIALIZE;
    let mut skip: usize = 0;
    assert_eq!(
        transport.parse_next_message(
            &mut buffer,
            &mut parsed,
            &mut rejection,
            &mut stage,
            &mut skip
        ),
        TcpParseOutcome::REJECTED
    );
    assert_eq!(buffer.len(), cookie.len());
    assert_eq!(
        transport.parse_next_message(
            &mut buffer,
            &mut parsed,
            &mut rejection,
            &mut stage,
            &mut skip
        ),
        TcpParseOutcome::CONTROL_FRAME
    );
    assert!(buffer.is_empty());
}

/// TC_TCP_REJECT_005. Tests REQ_TRANSPORT_026.
///
/// Declared frame larger than max_receive_buffer is BUFFER_OVERFLOW once.
#[test]
fn oversized_declared_length_reports_buffer_overflow() {
    let mut config = config();
    config.max_receive_buffer = 32;
    let transport = TcpTransport::new(&config);

    let mut buffer: Vec<u8> = vec![0; 16];
    buffer[0] = 0x12;
    buffer[1] = 0x34;
    buffer[2] = 0x56;
    buffer[3] = 0x78;
    buffer[7] = 100; // length 100 (>= 8, <= MAX); total 108 > 32
    buffer[8] = 0xAB;
    buffer[9] = 0xCD;
    buffer[10] = 0x00;
    buffer[11] = 0x01;

    let mut parsed: Option<MessagePtr> = None;
    let mut rejection = Result::SUCCESS;
    let mut stage = MessageRejectionStage::DESERIALIZE;
    let mut skip: usize = 0;
    assert_eq!(
        transport.parse_next_message(
            &mut buffer,
            &mut parsed,
            &mut rejection,
            &mut stage,
            &mut skip
        ),
        TcpParseOutcome::REJECTED
    );
    assert_eq!(rejection, Result::BUFFER_OVERFLOW);
    assert_eq!(stage, MessageRejectionStage::TCP_FRAMING);
    assert!(buffer.is_empty());

    let mut rest: Vec<u8> = vec![0xAA; 40];
    assert_eq!(
        transport.parse_next_message(&mut rest, &mut parsed, &mut rejection, &mut stage, &mut skip),
        TcpParseOutcome::NEED_MORE
    );
    assert!(rest.is_empty());
}

/// TC_TCP_REJECT_005b. Tests REQ_TRANSPORT_026.
///
/// Oversized-frame draining ends with the connection that received the header.
#[test]
fn oversized_frame_skip_does_not_survive_reconnect() {
    let mut config = config();
    config.max_receive_buffer = 32;
    config.max_connections = 1;
    let server = TcpTransport::new(&config);
    assert_eq!(server.initialize(&Endpoint::new(b"127.0.0.1", 0)), Result::SUCCESS);
    assert_eq!(server.enable_server_mode(5), Result::SUCCESS);
    let server_listener = TestTcpListener::new();
    server.set_listener(Some(server_listener.clone()));
    assert_eq!(server.start(), Result::SUCCESS);
    let server_ep = server.get_local_endpoint();

    let address = core::str::from_utf8(server_ep.get_address());
    assert!(address.is_ok());
    let stream = TcpStream::connect((address.unwrap(), server_ep.get_port()));
    assert!(stream.is_ok());
    let mut stream = stream.unwrap();
    assert!(server_listener.wait_for_connection_established(DEFAULT_WAIT));

    // Length 100 is representable and larger than max_receive_buffer, so the 16 bytes
    // on the wire start a drain that must not outlive this socket.
    let header: [u8; 16] = [
        0x12, 0x34, 0x56, 0x78, 0x00, 0x00, 0x00, 100, 0xAB, 0xCD, 0x00, 0x01, 0x01, 0x01, 0x00,
        0x00,
    ];
    assert_eq!(stream.write(&header).ok(), Some(header.len()));
    assert!(server_listener.wait_for_rejection(DEFAULT_WAIT));
    assert_eq!(server_listener.get_rejections().len(), 1);
    assert_eq!(server_listener.get_rejections()[0].result, Result::BUFFER_OVERFLOW);

    drop(stream);
    assert!(server_listener.wait_for_connection_lost(DEFAULT_WAIT));
    poll_until(Duration::from_secs(2), Duration::from_millis(10), || {
        server.connection_count() == 0
    });
    assert_eq!(server.connection_count(), 0);

    let client = TcpTransport::new(&config);
    assert_eq!(client.initialize(&Endpoint::new(b"127.0.0.1", 0)), Result::SUCCESS);
    assert_eq!(client.start(), Result::SUCCESS);
    assert_eq!(client.connect(&server_ep), Result::SUCCESS);
    poll_until(Duration::from_secs(2), Duration::from_millis(10), || {
        server.connection_count() == 1
    });
    assert_eq!(server.connection_count(), 1);

    let mut followup = request(0x1234, 0x0001, 0x0001, 0x0001);
    followup.set_payload(vec![0x42]);
    assert_eq!(client.send_message(&followup, &server_ep), Result::SUCCESS);
    assert!(server_listener.wait_for_message(DEFAULT_WAIT));
    let messages = server_listener.get_received_messages();
    assert_eq!(messages.len(), 1);
    assert_eq!(messages[0].0.get_payload().len(), 1);
    assert_eq!(messages[0].0.get_payload()[0], 0x42);

    let _ = client.disconnect();
    let _ = client.stop();
    let _ = server.stop();
}

/// TC_TCP_REJECT_002. Tests REQ_TRANSPORT_026.
///
/// A complete malformed TCP frame notifies once; an incomplete frame does not.
#[test]
fn complete_malformed_frame_notifies_rejection() {
    let config = config();
    let server = TcpTransport::new(&config);
    let server_bind = Endpoint::new(b"127.0.0.1", 0);
    assert_eq!(server.initialize(&server_bind), Result::SUCCESS);
    assert_eq!(server.enable_server_mode(5), Result::SUCCESS);

    let server_listener = TestTcpListener::new();
    server.set_listener(Some(server_listener.clone()));
    assert_eq!(server.start(), Result::SUCCESS);
    let server_ep = server.get_local_endpoint();

    let client = TcpTransport::new(&config);
    assert_eq!(client.initialize(&Endpoint::new(b"127.0.0.1", 0)), Result::SUCCESS);
    assert_eq!(client.start(), Result::SUCCESS);
    assert_eq!(client.connect(&server_ep), Result::SUCCESS);
    assert!(server_listener.wait_for_connection_established(DEFAULT_WAIT));

    let mut bad = request(0x1234, 0x5678, 0xABCD, 0x0001);
    bad.set_protocol_version(0x99);
    assert_eq!(client.send_message(&bad, &server_ep), Result::SUCCESS);

    assert!(server_listener.wait_for_rejection(DEFAULT_WAIT));
    assert!(!server_listener.wait_for_message(Duration::from_millis(150)));
    let rejections = server_listener.get_rejections();
    assert_eq!(rejections.len(), 1);
    assert_eq!(rejections[0].result, Result::MALFORMED_MESSAGE);
    assert!(rejections[0].has_message_id);
    assert_eq!(rejections[0].message_id.service_id, 0x1234);

    let _ = client.disconnect();
    let _ = client.stop();
    let _ = server.stop();
}

/// TC_TCP_REJECT_002b. Tests REQ_TRANSPORT_026.
///
/// An incomplete TCP header notifies neither rejection nor message.
#[test]
fn incomplete_header_does_not_notify_rejection() {
    let server = TcpTransport::new(&config());
    let server_bind = Endpoint::new(b"127.0.0.1", 0);
    assert_eq!(server.initialize(&server_bind), Result::SUCCESS);
    assert_eq!(server.enable_server_mode(5), Result::SUCCESS);

    let server_listener = TestTcpListener::new();
    server.set_listener(Some(server_listener.clone()));
    assert_eq!(server.start(), Result::SUCCESS);
    let server_ep = server.get_local_endpoint();

    let address = core::str::from_utf8(server_ep.get_address());
    assert!(address.is_ok());
    let stream = TcpStream::connect((address.unwrap(), server_ep.get_port()));
    assert!(stream.is_ok());
    let mut stream = stream.unwrap();
    assert!(server_listener.wait_for_connection_established(DEFAULT_WAIT));

    let partial: [u8; 8] = [0x12, 0x34, 0x56, 0x78, 0x00, 0x00, 0x00, 0x10];
    assert_eq!(stream.write(&partial).ok(), Some(partial.len()));

    assert!(!server_listener.wait_for_rejection(Duration::from_millis(150)));
    assert!(!server_listener.wait_for_message(Duration::from_millis(150)));
    assert!(server_listener.get_rejections().is_empty());
    assert!(server_listener.get_received_messages().is_empty());

    drop(stream);
    let _ = server.stop();
}

/// TC_TCP_PARSE_003. Tests REQ_TRANSPORT_024.
///
/// Multiple complete messages in one buffer are parseable sequentially.
#[test]
fn parse_multiple_messages_in_buffer() {
    let transport = TcpTransport::new(&config());

    let mut msg1 = request(0x1111, 0x2222, 0x0001, 0x0001);
    msg1.set_payload(vec![0xAA]);

    let mut msg2 = request(0x3333, 0x4444, 0x0002, 0x0001);
    msg2.set_payload(vec![0xBB, 0xCC]);

    let mut buffer: Vec<u8> = Vec::new();
    let s1 = msg1.serialize();
    let s2 = msg2.serialize();
    buffer.extend_from_slice(&s1);
    buffer.extend_from_slice(&s2);

    let mut parsed1: Option<MessagePtr> = None;
    assert!(transport.parse_message_from_buffer(&mut buffer, &mut parsed1));
    assert!(parsed1.is_some());
    assert_eq!(parsed1.unwrap().get_service_id(), 0x1111);

    let mut parsed2: Option<MessagePtr> = None;
    assert!(transport.parse_message_from_buffer(&mut buffer, &mut parsed2));
    assert!(parsed2.is_some());
    let parsed2 = parsed2.unwrap();
    assert_eq!(parsed2.get_service_id(), 0x3333);
    assert_eq!(parsed2.get_payload(), &vec![0xBB, 0xCC]);

    assert!(buffer.is_empty());
}

/// TC_TCP_PARSE_004. Tests REQ_TRANSPORT_024.
///
/// Complete message + incomplete tail: first parses, tail preserved.
#[test]
fn parse_complete_message_plus_incomplete_tail() {
    let transport = TcpTransport::new(&config());

    let mut msg1 = request(0x1111, 0x2222, 0x0001, 0x0001);
    msg1.set_payload(vec![0xAA]);

    let mut msg2 = request(0x3333, 0x4444, 0x0002, 0x0001);
    msg2.set_payload(vec![0xBB, 0xCC]);

    let s1 = msg1.serialize();
    let s2 = msg2.serialize();

    let mut buffer: Vec<u8> = Vec::new();
    buffer.extend_from_slice(&s1);
    buffer.extend_from_slice(&s2[..8]);

    let mut parsed: Option<MessagePtr> = None;
    assert!(transport.parse_message_from_buffer(&mut buffer, &mut parsed));
    assert_eq!(parsed.unwrap().get_service_id(), 0x1111);

    assert_eq!(buffer.len(), 8, "Incomplete tail of second message must remain");

    let mut parsed2: Option<MessagePtr> = None;
    assert!(!transport.parse_message_from_buffer(&mut buffer, &mut parsed2));
    assert_eq!(buffer.len(), 8, "Tail still preserved after failed parse");
}

/// TC_TCP_PARSE_005. Tests REQ_TRANSPORT_024.
///
/// Simulated chunked arrival: feed a frame in 2+ chunks.
#[test]
fn chunked_arrival_reassembly() {
    let transport = TcpTransport::new(&config());

    let mut original = request(0xAAAA, 0xBBBB, 0xCCCC, 0x0001);
    original.set_payload(vec![0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08]);

    let full = original.serialize();
    assert_eq!(full.len(), 24);

    let mut persistent_buffer: Vec<u8> = Vec::new();
    let mut parsed: Option<MessagePtr> = None;

    persistent_buffer.extend_from_slice(&full[..5]);
    assert!(!transport.parse_message_from_buffer(&mut persistent_buffer, &mut parsed));
    assert_eq!(persistent_buffer.len(), 5);

    persistent_buffer.extend_from_slice(&full[5..16]);
    assert!(!transport.parse_message_from_buffer(&mut persistent_buffer, &mut parsed));
    assert_eq!(persistent_buffer.len(), 16);

    persistent_buffer.extend_from_slice(&full[16..]);
    assert!(transport.parse_message_from_buffer(&mut persistent_buffer, &mut parsed));
    assert!(parsed.is_some());
    let parsed = parsed.unwrap();
    assert_eq!(parsed.get_service_id(), 0xAAAA);
    assert_eq!(parsed.get_payload().len(), 8);
    assert!(persistent_buffer.is_empty());
}

// ============================================================================
// Magic Cookie Tests (Issue #257)
// ============================================================================

/// TC_TCP_MAGIC_001. Tests REQ_TRANSPORT_020, REQ_TRANSPORT_025.
///
/// Client Magic Cookie has correct wire format.
#[test]
fn magic_cookie_client_format() {
    let cookie = TcpTransport::make_magic_cookie_client();
    assert_eq!(cookie.len(), 16);
    // Service ID = 0xFFFF
    assert_eq!(cookie[0], 0xFF);
    assert_eq!(cookie[1], 0xFF);
    // Method ID = 0x0000 (client→server)
    assert_eq!(cookie[2], 0x00);
    assert_eq!(cookie[3], 0x00);
    // Length = 0x00000008
    assert_eq!(cookie[4], 0x00);
    assert_eq!(cookie[7], 0x08);
    // Client ID = 0xDEAD
    assert_eq!(cookie[8], 0xDE);
    assert_eq!(cookie[9], 0xAD);
    // Session ID = 0xBEEF (feat_req_someip_609)
    assert_eq!(cookie[10], 0xBE);
    assert_eq!(cookie[11], 0xEF);
    // Protocol Version = 0x01, Interface Version = 0x01
    assert_eq!(cookie[12], 0x01);
    assert_eq!(cookie[13], 0x01);
    // Message Type = 0x01 (REQUEST_NO_RETURN, client->server)
    assert_eq!(cookie[14], 0x01);
    // Return Code = 0x00
    assert_eq!(cookie[15], 0x00);
}

/// TC_TCP_MAGIC_002. Tests REQ_TRANSPORT_020, REQ_TRANSPORT_025.
///
/// Server Magic Cookie has Method ID 0x8000.
#[test]
fn magic_cookie_server_format() {
    let cookie = TcpTransport::make_magic_cookie_server();
    assert_eq!(cookie.len(), 16);
    // Method ID = 0x8000 (server->client)
    assert_eq!(cookie[2], 0x80);
    assert_eq!(cookie[3], 0x00);
    // Session ID = 0xBEEF
    assert_eq!(cookie[10], 0xBE);
    assert_eq!(cookie[11], 0xEF);
    // Message Type = 0x02 (NOTIFICATION, server->client)
    assert_eq!(cookie[14], 0x02);
    // Return Code = 0x00
    assert_eq!(cookie[15], 0x00);
}

/// TC_TCP_MAGIC_003. Tests REQ_TRANSPORT_020.
///
/// is_magic_cookie detects client and server cookies.
#[test]
fn is_magic_cookie_detection() {
    let client_cookie = TcpTransport::make_magic_cookie_client();
    let server_cookie = TcpTransport::make_magic_cookie_server();
    assert!(TcpTransport::is_magic_cookie(&client_cookie, 0));
    assert!(TcpTransport::is_magic_cookie(&server_cookie, 0));

    let not_cookie: Vec<u8> = vec![0x00; 16];
    assert!(!TcpTransport::is_magic_cookie(&not_cookie, 0));
}

/// TC_TCP_MAGIC_CORRELATION. Tests feat_req_someip_609.
///
/// Method ID and Message Type must correlate: client 0x0000/0x01, server 0x8000/0x02.
/// Crossed combinations are NOT valid cookies.
#[test]
fn magic_cookie_method_type_correlation() {
    // Client cookie with wrong message type (0x02 instead of 0x01)
    let mut bad_client = TcpTransport::make_magic_cookie_client();
    bad_client[14] = 0x02;
    assert!(
        !TcpTransport::is_magic_cookie(&bad_client, 0),
        "Client method 0x0000 + type 0x02 must NOT be a valid cookie"
    );

    // Server cookie with wrong message type (0x01 instead of 0x02)
    let mut bad_server = TcpTransport::make_magic_cookie_server();
    bad_server[14] = 0x01;
    assert!(
        !TcpTransport::is_magic_cookie(&bad_server, 0),
        "Server method 0x8000 + type 0x01 must NOT be a valid cookie"
    );

    // Correct cookies still match
    assert!(TcpTransport::is_magic_cookie(&TcpTransport::make_magic_cookie_client(), 0));
    assert!(TcpTransport::is_magic_cookie(&TcpTransport::make_magic_cookie_server(), 0));
}

/// TC_TCP_MAGIC_004. Tests REQ_TRANSPORT_020.
///
/// Magic Cookie in stream is silently consumed by parser.
#[test]
fn magic_cookie_consumed_by_parser() {
    let transport = TcpTransport::new(&config());
    let cookie = TcpTransport::make_magic_cookie_client();

    let mut msg = request(0x1234, 0x5678, 0xABCD, 0x0001);
    msg.set_payload(vec![0x01, 0x02]);
    let msg_bytes = msg.serialize();

    let mut buffer: Vec<u8> = Vec::new();
    buffer.extend_from_slice(&cookie);
    buffer.extend_from_slice(&msg_bytes);

    let mut parsed: Option<MessagePtr> = None;
    assert!(
        !transport.parse_message_from_buffer(&mut buffer, &mut parsed),
        "First call should consume the magic cookie"
    );
    assert_eq!(buffer.len(), msg_bytes.len());

    assert!(transport.parse_message_from_buffer(&mut buffer, &mut parsed));
    assert!(parsed.is_some());
    assert_eq!(parsed.unwrap().get_service_id(), 0x1234);
}

/// TC_TCP_MAGIC_005. Tests REQ_TRANSPORT_021.
///
/// magic_cookie_enabled config controls periodic insertion.
#[test]
fn magic_cookie_config_controls() {
    let mut mc_config = TcpTransportConfig::default();
    mc_config.magic_cookie_enabled = true;
    mc_config.magic_cookie_interval = Duration::from_millis(10000);
    assert!(mc_config.magic_cookie_enabled);
    assert_eq!(mc_config.magic_cookie_interval.as_millis(), 10000);

    mc_config.magic_cookie_enabled = false;
    assert!(!mc_config.magic_cookie_enabled);
}

/// TC_TCP_MAGIC_006. Tests REQ_TRANSPORT_021.
///
/// Multiple magic cookies in a stream are all consumed.
#[test]
fn multiple_magic_cookies_consumed() {
    let transport = TcpTransport::new(&config());
    let cookie_c = TcpTransport::make_magic_cookie_client();
    let cookie_s = TcpTransport::make_magic_cookie_server();

    let mut msg = request(0xAAAA, 0xBBBB, 0xCCCC, 0x0001);
    msg.set_payload(vec![0xDD]);
    let msg_bytes = msg.serialize();

    let mut buffer: Vec<u8> = Vec::new();
    buffer.extend_from_slice(&cookie_c);
    buffer.extend_from_slice(&cookie_s);
    buffer.extend_from_slice(&msg_bytes);

    let mut parsed: Option<MessagePtr> = None;
    assert!(!transport.parse_message_from_buffer(&mut buffer, &mut parsed));
    assert!(!transport.parse_message_from_buffer(&mut buffer, &mut parsed));
    assert!(transport.parse_message_from_buffer(&mut buffer, &mut parsed));
    assert!(parsed.is_some());
    assert_eq!(parsed.unwrap().get_service_id(), 0xAAAA);
    assert!(buffer.is_empty());
}

// ============================================================================
// Listener / Polling Mutual Exclusion Tests (Issue #269)
// ============================================================================

/// TC_TCP_LISTENER_QUEUE_RETENTION.
///
/// Listener-only mode must not retain messages in message_queue_ (issue #269).
///
/// When set_listener() is used, messages dispatched via on_message_received must
/// not also be enqueued. This mirrors the UDP-side test
/// ListenerOnlyDoesNotRetainQueueMessages.
#[test]
fn listener_only_does_not_retain_queue_messages() {
    let config = config();
    let server = TcpTransport::new(&config);
    let server_bind = Endpoint::new(b"127.0.0.1", 0);
    assert_eq!(server.initialize(&server_bind), Result::SUCCESS);
    assert_eq!(server.enable_server_mode(5), Result::SUCCESS);

    let server_listener = TestTcpListener::new();
    server.set_listener(Some(server_listener.clone()));

    assert_eq!(server.start(), Result::SUCCESS);
    let server_ep = server.get_local_endpoint();

    let client = TcpTransport::new(&config);
    assert_eq!(client.initialize(&Endpoint::new(b"127.0.0.1", 0)), Result::SUCCESS);
    assert_eq!(client.start(), Result::SUCCESS);

    assert_eq!(client.connect(&server_ep), Result::SUCCESS);
    assert!(server_listener.wait_for_connection_established(DEFAULT_WAIT));

    const NUM_MESSAGES: usize = 3;
    for i in 0..NUM_MESSAGES {
        let mut msg = Message::new();
        msg.set_service_id(0x1234);
        msg.set_method_id(0x5678);
        msg.set_client_id(0x9ABC);
        msg.set_session_id((i + 1) as u16);
        msg.set_protocol_version(1);
        msg.set_interface_version(1);
        msg.set_message_type(MessageType::REQUEST);
        msg.set_return_code(ReturnCode::E_OK);

        let payload: Vec<u8> = vec![i as u8];
        msg.set_payload(payload);

        assert_eq!(client.send_message(&msg, &server_ep), Result::SUCCESS);
    }

    assert!(
        server_listener.wait_for_messages(NUM_MESSAGES, DEFAULT_MESSAGES_WAIT),
        "Listener should have received all messages"
    );

    let queued = server.receive_message();
    assert!(queued.is_none(), "message_queue_ must be empty in listener-only mode (issue #269)");

    let _ = client.disconnect();
    let _ = client.stop();
    let _ = server.stop();
}

/// TC_TCP_MODE_SWITCH.
///
/// Messages route correctly across no-listener → listener → cleared-listener transitions.
#[test]
fn mode_switch_polling_to_listener_and_back() {
    let config = config();
    let server = TcpTransport::new(&config);
    let server_bind = Endpoint::new(b"127.0.0.1", 0);
    assert_eq!(server.initialize(&server_bind), Result::SUCCESS);
    assert_eq!(server.enable_server_mode(5), Result::SUCCESS);

    // Use a temporary listener to detect connection establishment
    let setup_listener = TestTcpListener::new();
    server.set_listener(Some(setup_listener.clone()));
    assert_eq!(server.start(), Result::SUCCESS);
    let server_ep = server.get_local_endpoint();

    let client = TcpTransport::new(&config);
    assert_eq!(client.initialize(&Endpoint::new(b"127.0.0.1", 0)), Result::SUCCESS);
    assert_eq!(client.start(), Result::SUCCESS);
    assert_eq!(client.connect(&server_ep), Result::SUCCESS);

    assert!(
        setup_listener.wait_for_connection_established(DEFAULT_WAIT),
        "Server must accept the connection"
    );

    // Remove the setup listener — start in polling mode for phase 1
    server.set_listener(None);

    let send_msg = |service_id: u16, session_id: u16| {
        let mut msg = Message::new();
        msg.set_service_id(service_id);
        msg.set_method_id(0x0001);
        msg.set_client_id(0x0001);
        msg.set_session_id(session_id);
        msg.set_protocol_version(1);
        msg.set_interface_version(1);
        msg.set_message_type(MessageType::REQUEST);
        msg.set_return_code(ReturnCode::E_OK);

        assert_eq!(client.send_message(&msg, &server_ep), Result::SUCCESS);
    };

    // --- Phase 1: polling mode (no listener) ---
    send_msg(0x1111, 0x0001);

    let mut polled: Option<(MessagePtr, Endpoint)> = None;
    let deadline1 = Instant::now() + Duration::from_millis(2000);
    while Instant::now() < deadline1 {
        polled = server.receive_message_with_sender();
        if polled.is_some() {
            break;
        }
        thread::sleep(Duration::from_millis(10));
    }
    let (polled, polled_sender) = polled.expect("Phase 1: polling must receive the message");
    assert_eq!(polled.get_service_id(), 0x1111);
    assert_eq!(polled_sender, client.get_local_endpoint());

    // --- Phase 2: install listener → messages go to listener only ---
    let server_listener = TestTcpListener::new();
    server.set_listener(Some(server_listener.clone()));

    send_msg(0x2222, 0x0002);

    assert!(
        server_listener.wait_for_messages(1, DEFAULT_MESSAGES_WAIT),
        "Phase 2: listener must receive the message"
    );
    {
        let msgs = server_listener.get_received_messages();
        assert_eq!(msgs[0].0.get_service_id(), 0x2222);
    }

    let stale = server.receive_message();
    assert!(stale.is_none(), "Phase 2: queue must be empty for new listener traffic");

    // --- Phase 3: clear listener → messages enqueue again ---
    server.set_listener(None);

    send_msg(0x3333, 0x0003);

    let mut polled3: Option<MessagePtr> = None;
    let deadline3 = Instant::now() + Duration::from_millis(2000);
    while Instant::now() < deadline3 {
        polled3 = server.receive_message();
        if polled3.is_some() {
            break;
        }
        thread::sleep(Duration::from_millis(10));
    }
    let polled3 = polled3.expect("Phase 3: polling must resume after listener cleared");
    assert_eq!(polled3.get_service_id(), 0x3333);

    let _ = client.disconnect();
    let _ = client.stop();
    let _ = server.stop();
}

/// The C++ `DisconnectOnReceiveListener`. It holds the transport weakly, where the C++
/// holds a reference: the transport holds its listener, and the two would otherwise keep
/// each other alive.
struct DisconnectOnReceiveListener {
    transport: Weak<TcpTransport>,
    callback_fired: Arc<AtomicBool>,
    disconnect_completed: Arc<AtomicBool>,
}

impl ITransportListener for DisconnectOnReceiveListener {
    fn on_message_received(&self, _message: MessagePtr, _sender: &Endpoint) {
        self.callback_fired.store(true, Ordering::Release);
        if let Some(transport) = self.transport.upgrade() {
            let _ = transport.disconnect();
        }
        self.disconnect_completed.store(true, Ordering::Release);
    }

    fn on_connection_lost(&self, _endpoint: &Endpoint) {}

    fn on_connection_established(&self, _endpoint: &Endpoint) {}

    fn on_error(&self, _error: Result) {}
}

/// TC_TCP_LISTENER_DISCONNECT_NO_DEADLOCK.
///
/// Listener calling disconnect() must not deadlock (connection_mutex_ lock scope fix).
///
/// Before the fix, on_message_received was called with connection_mutex_ held.
/// A listener that called disconnect() would re-enter disconnect_internal() which
/// also locks connection_mutex_, causing a deadlock. The lock-scope fix releases
/// connection_mutex_ before invoking the listener.
///
/// Note: calling stop() from the listener callback is inherently unsafe because
/// stop() joins the receive thread (self-join). Only disconnect() is tested here.
#[test]
fn listener_calling_disconnect_does_not_deadlock() {
    let config = config();
    let server = Arc::new(TcpTransport::new(&config));
    let server_bind = Endpoint::new(b"127.0.0.1", 0);
    assert_eq!(server.initialize(&server_bind), Result::SUCCESS);
    assert_eq!(server.enable_server_mode(5), Result::SUCCESS);

    let callback_fired = Arc::new(AtomicBool::new(false));
    let disconnect_completed = Arc::new(AtomicBool::new(false));

    // Use a temporary listener for connection establishment
    let setup_listener = TestTcpListener::new();
    server.set_listener(Some(setup_listener.clone()));
    assert_eq!(server.start(), Result::SUCCESS);

    let server_ep = server.get_local_endpoint();

    let client = TcpTransport::new(&config);
    assert_eq!(client.initialize(&Endpoint::new(b"127.0.0.1", 0)), Result::SUCCESS);
    assert_eq!(client.start(), Result::SUCCESS);
    assert_eq!(client.connect(&server_ep), Result::SUCCESS);

    assert!(
        setup_listener.wait_for_connection_established(DEFAULT_WAIT),
        "Server must accept the connection"
    );

    // Now install the real listener that will call disconnect()
    let disconnector = Arc::new(DisconnectOnReceiveListener {
        transport: Arc::downgrade(&server),
        callback_fired: callback_fired.clone(),
        disconnect_completed: disconnect_completed.clone(),
    });
    server.set_listener(Some(disconnector));

    let mut msg = Message::new();
    msg.set_service_id(0xDEAD);
    msg.set_method_id(0x0001);
    msg.set_client_id(0x0001);
    msg.set_session_id(0x0001);
    msg.set_protocol_version(1);
    msg.set_interface_version(1);
    msg.set_message_type(MessageType::REQUEST);
    msg.set_return_code(ReturnCode::E_OK);

    assert_eq!(client.send_message(&msg, &server_ep), Result::SUCCESS);

    poll_until(Duration::from_secs(5), Duration::from_millis(50), || {
        disconnect_completed.load(Ordering::Acquire)
    });

    assert!(callback_fired.load(Ordering::SeqCst), "Listener callback should have fired");
    assert!(
        disconnect_completed.load(Ordering::SeqCst),
        "disconnect() from listener must complete without deadlock"
    );

    let _ = client.disconnect();
    let _ = client.stop();
    let _ = server.stop();
}

// ============================================================================
// Multi-connection server (issue #319)
// ============================================================================

/// Build a REQUEST carrying a single-byte payload used to identify the sender.
fn make_tagged_message(tag: u8) -> Message {
    let mut msg = Message::new();
    msg.set_service_id(0x1234);
    msg.set_method_id(0x5678);
    msg.set_client_id(0x1000 + u16::from(tag));
    msg.set_session_id(u16::from(tag) + 1);
    msg.set_protocol_version(1);
    msg.set_interface_version(1);
    msg.set_message_type(MessageType::REQUEST);
    msg.set_return_code(ReturnCode::E_OK);

    let payload: Vec<u8> = vec![tag];
    msg.set_payload(payload);
    msg
}

/// A started client transport already connected to server_ep.
struct ConnectedClient {
    transport: TcpTransport,
    listener: Arc<TestTcpListener>,
    local: Endpoint,
}

impl ConnectedClient {
    /// The C++ default construction followed by the two `make_unique` calls: a transport
    /// and a listener, not yet introduced to each other.
    fn new(config: &TcpTransportConfig) -> Self {
        Self {
            transport: TcpTransport::new(config),
            listener: TestTcpListener::new(),
            local: Endpoint::unresolved(),
        }
    }
}

/// TC_TCP_SERVER_MODE_CONNECT. Tests REQ_TRANSPORT_003b.
///
/// A server refuses connect() even while it holds an accepted peer.
///
/// is_connected() reports true as soon as any slot is ACTIVE. A server that has
/// accepted a client therefore satisfied the "already connected" short-circuit
/// and returned SUCCESS before the mode guard was ever reached.
#[test]
fn server_mode_connect_rejected_while_peer_connected() {
    let config = config();
    let server = TcpTransport::new(&config);
    assert_eq!(server.initialize(&Endpoint::new(b"127.0.0.1", 0)), Result::SUCCESS);
    assert_eq!(server.enable_server_mode(5), Result::SUCCESS);

    let server_listener = TestTcpListener::new();
    server.set_listener(Some(server_listener.clone()));
    assert_eq!(server.start(), Result::SUCCESS);

    let server_ep = server.get_local_endpoint();
    let unrelated_ep = Endpoint::new(b"127.0.0.1", 30599);

    // With no peer yet, is_connected() is false and only the mode guard applies.
    assert_eq!(
        server.connect(&unrelated_ep),
        Result::INVALID_STATE,
        "an idle server must refuse to act as a client"
    );

    let client = TcpTransport::new(&config);
    let client_listener = TestTcpListener::new();
    assert_eq!(client.initialize(&Endpoint::new(b"127.0.0.1", 0)), Result::SUCCESS);
    client.set_listener(Some(client_listener.clone()));
    assert_eq!(client.start(), Result::SUCCESS);
    assert_eq!(client.connect(&server_ep), Result::SUCCESS);

    poll_until(Duration::from_secs(5), Duration::from_millis(20), || {
        server.connection_count() != 0
    });
    assert_eq!(server.connection_count(), 1, "server must have accepted the client");
    assert!(server.is_connected(), "an accepted peer makes is_connected() true");

    // The short-circuit is now live, so this is the ordering the fix guarantees.
    assert_eq!(
        server.connect(&unrelated_ep),
        Result::INVALID_STATE,
        "a serving server must still refuse to act as a client"
    );

    let _ = client.stop();
    let _ = server.stop();
}

/// TC_TCP_MULTI_CLIENT. Tests REQ_TRANSPORT_003b.
///
/// A TCP server serves several clients at the same time (issue #319).
///
/// Before the fix the server stored a single TcpConnection and closed every
/// surplus accepted socket, so only the first client was ever served.
#[test]
fn server_accepts_multiple_concurrent_clients() {
    const NUM_CLIENTS: usize = 4;

    let config = config();
    let server = TcpTransport::new(&config);
    assert_eq!(server.initialize(&Endpoint::new(b"127.0.0.1", 0)), Result::SUCCESS);
    assert_eq!(server.enable_server_mode(5), Result::SUCCESS);

    let server_listener = TestTcpListener::new();
    server.set_listener(Some(server_listener.clone()));
    assert_eq!(server.start(), Result::SUCCESS);

    let server_ep = server.get_local_endpoint();

    let mut clients: Vec<ConnectedClient> = Vec::new();
    for i in 0..NUM_CLIENTS {
        let mut client = ConnectedClient::new(&config);
        assert_eq!(client.transport.initialize(&Endpoint::new(b"127.0.0.1", 0)), Result::SUCCESS);
        client.transport.set_listener(Some(client.listener.clone()));
        assert_eq!(client.transport.start(), Result::SUCCESS);
        assert_eq!(
            client.transport.connect(&server_ep),
            Result::SUCCESS,
            "client {i} must connect"
        );
        client.local = client.transport.get_local_endpoint();
        clients.push(client);
    }

    // Every client must still be connected; none may have been dropped.
    for (i, client) in clients.iter().enumerate() {
        assert!(client.transport.is_connected(), "client {i} must remain connected");
    }

    poll_until(Duration::from_secs(5), Duration::from_millis(20), || {
        server.connection_count() >= NUM_CLIENTS
    });
    assert_eq!(
        server.connection_count(),
        NUM_CLIENTS,
        "server must hold one connection per client"
    );

    // Each client sends a distinct tag; the server must receive all of them.
    for (i, client) in clients.iter().enumerate() {
        assert_eq!(
            client.transport.send_message(&make_tagged_message(i as u8), &server_ep),
            Result::SUCCESS
        );
    }

    assert!(
        server_listener.wait_for_messages(NUM_CLIENTS, Duration::from_millis(5000)),
        "server must receive a message from every client"
    );

    let mut received_tags: BTreeSet<u8> = BTreeSet::new();
    let mut sender_ports: BTreeSet<u16> = BTreeSet::new();
    for (message, sender) in &server_listener.get_received_messages() {
        assert_eq!(message.get_payload().len(), 1);
        received_tags.insert(message.get_payload()[0]);
        sender_ports.insert(sender.get_port());
    }

    assert_eq!(received_tags.len(), NUM_CLIENTS, "every client's payload must arrive");
    assert_eq!(
        sender_ports.len(),
        NUM_CLIENTS,
        "each message must be attributed to a distinct peer"
    );

    for client in &clients {
        let _ = client.transport.disconnect();
        let _ = client.transport.stop();
    }
    let _ = server.stop();
}

/// TC_TCP_MULTI_CLIENT_ROUTING. Tests REQ_TRANSPORT_003b, REQ_TRANSPORT_002a.
///
/// send_message() delivers to the peer named by its endpoint argument.
///
/// Before the fix the endpoint parameter was ignored and every send went to the
/// single stored socket.
#[test]
fn server_routes_each_response_to_its_own_peer() {
    const NUM_CLIENTS: usize = 3;

    let config = config();
    let server = TcpTransport::new(&config);
    assert_eq!(server.initialize(&Endpoint::new(b"127.0.0.1", 0)), Result::SUCCESS);
    assert_eq!(server.enable_server_mode(5), Result::SUCCESS);

    let server_listener = TestTcpListener::new();
    server.set_listener(Some(server_listener.clone()));
    assert_eq!(server.start(), Result::SUCCESS);

    let server_ep = server.get_local_endpoint();

    let mut clients: Vec<ConnectedClient> = Vec::new();
    for _ in 0..NUM_CLIENTS {
        let client = ConnectedClient::new(&config);
        assert_eq!(client.transport.initialize(&Endpoint::new(b"127.0.0.1", 0)), Result::SUCCESS);
        client.transport.set_listener(Some(client.listener.clone()));
        assert_eq!(client.transport.start(), Result::SUCCESS);
        assert_eq!(client.transport.connect(&server_ep), Result::SUCCESS);
        clients.push(client);
    }

    // Each client announces itself so the server learns its peer endpoint.
    for (i, client) in clients.iter().enumerate() {
        assert_eq!(
            client.transport.send_message(&make_tagged_message(i as u8), &server_ep),
            Result::SUCCESS
        );
    }
    assert!(server_listener.wait_for_messages(NUM_CLIENTS, Duration::from_millis(5000)));

    // Echo each tag back to the peer it came from.
    for (message, sender) in &server_listener.get_received_messages() {
        assert_eq!(message.get_payload().len(), 1);
        assert!(server.is_peer_connected(sender));
        assert_eq!(
            server.send_message(&make_tagged_message(message.get_payload()[0]), sender),
            Result::SUCCESS
        );
    }

    // Each client must receive exactly its own tag back.
    for (i, client) in clients.iter().enumerate() {
        assert!(
            client.listener.wait_for_message(Duration::from_millis(5000)),
            "client {i} must receive its echo"
        );

        let echoes = client.listener.get_received_messages();
        assert_eq!(echoes.len(), 1, "client {i} must receive only its own echo");
        assert_eq!(echoes[0].0.get_payload().len(), 1);
        assert_eq!(
            echoes[0].0.get_payload()[0],
            i as u8,
            "client {i} received another peer's message"
        );
    }

    for client in &clients {
        let _ = client.transport.disconnect();
        let _ = client.transport.stop();
    }
    let _ = server.stop();
}

/// TC_TCP_E01_LIMIT. Tests REQ_TRANSPORT_003_E01.
///
/// Connections beyond max_connections are refused, established ones survive.
///
/// Mirrors the verification REQ_TRANSPORT_003_E01 states: five admitted peers,
/// a sixth that must be rejected, and a rejection the sixth peer can observe.
#[test]
fn connection_limit_refuses_surplus_clients_only() {
    let mut limited = config();
    limited.max_connections = 5;

    let server = TcpTransport::new(&limited);
    assert_eq!(server.initialize(&Endpoint::new(b"127.0.0.1", 0)), Result::SUCCESS);
    assert_eq!(server.enable_server_mode(5), Result::SUCCESS);

    let server_listener = TestTcpListener::new();
    server.set_listener(Some(server_listener.clone()));
    assert_eq!(server.start(), Result::SUCCESS);

    assert_eq!(server.max_connections(), 5);

    let server_ep = server.get_local_endpoint();

    let mut clients: Vec<ConnectedClient> = Vec::new();
    for _ in 0..limited.max_connections {
        let client = ConnectedClient::new(&limited);
        assert_eq!(client.transport.initialize(&Endpoint::new(b"127.0.0.1", 0)), Result::SUCCESS);
        client.transport.set_listener(Some(client.listener.clone()));
        assert_eq!(client.transport.start(), Result::SUCCESS);
        assert_eq!(client.transport.connect(&server_ep), Result::SUCCESS);
        clients.push(client);
    }

    poll_until(Duration::from_secs(5), Duration::from_millis(20), || {
        server.connection_count() >= limited.max_connections
    });
    assert_eq!(server.connection_count(), limited.max_connections);

    // One client beyond the limit. The server accepts it only to close it again,
    // so the refusal reaches the client instead of leaving it parked in the
    // kernel backlog believing it is being served.
    let surplus = ConnectedClient::new(&limited);
    assert_eq!(surplus.transport.initialize(&Endpoint::new(b"127.0.0.1", 0)), Result::SUCCESS);
    surplus.transport.set_listener(Some(surplus.listener.clone()));
    assert_eq!(surplus.transport.start(), Result::SUCCESS);
    // The handshake itself succeeds: the kernel completes it from the listen
    // backlog before the server ever looks at the connection limit. The refusal
    // is therefore visible as a loss straight afterwards, not as a failed
    // connect(), which is what REQ_TRANSPORT_003_E01 asks to be observable.
    assert_eq!(surplus.transport.connect(&server_ep), Result::SUCCESS);

    assert!(
        surplus.listener.wait_for_connection_lost(Duration::from_secs(5)),
        "surplus client must be told it was refused"
    );

    assert_eq!(
        server.connection_count(),
        limited.max_connections,
        "server must not exceed max_connections"
    );

    // The clients admitted first must be unaffected by the refusal.
    for (i, client) in clients.iter().enumerate() {
        assert_eq!(
            client.transport.send_message(&make_tagged_message(i as u8), &server_ep),
            Result::SUCCESS,
            "admitted client {i} must still be served"
        );
    }
    assert!(server_listener.wait_for_messages(clients.len(), Duration::from_millis(5000)));

    let _ = surplus.transport.disconnect();
    let _ = surplus.transport.stop();
    for client in &clients {
        let _ = client.transport.disconnect();
        let _ = client.transport.stop();
    }
    let _ = server.stop();
}

/// TC_TCP_STALLED_PEER_ISOLATION. Tests REQ_TRANSPORT_003b.
///
/// A peer that never drains its socket does not stall the other peers.
///
/// Socket I/O is serialised per connection rather than across the whole table,
/// so a send blocked on one unresponsive peer must not hold up queries or
/// traffic for anybody else. Guards against regressing to a single transport
/// wide lock held across blocking socket calls.
#[test]
fn stalled_peer_does_not_block_other_peers() {
    let mut slow = config();
    slow.send_timeout = Duration::from_millis(5000);
    slow.magic_cookie_enabled = false;

    let server = Arc::new(TcpTransport::new(&slow));
    assert_eq!(server.initialize(&Endpoint::new(b"127.0.0.1", 0)), Result::SUCCESS);
    assert_eq!(server.enable_server_mode(5), Result::SUCCESS);

    let server_listener = TestTcpListener::new();
    server.set_listener(Some(server_listener.clone()));
    assert_eq!(server.start(), Result::SUCCESS);

    let server_ep = server.get_local_endpoint();

    // Declared ahead of the transport so it is still alive when that transport
    // is torn down at the end of the test.
    let stalled_listener = TestTcpListener::new();

    // Connects but never starts, so nothing drains its socket and the server's
    // sends to it block once the kernel buffers fill.
    let stalled = TcpTransport::new(&slow);
    assert_eq!(stalled.initialize(&Endpoint::new(b"127.0.0.1", 0)), Result::SUCCESS);
    assert_eq!(stalled.connect(&server_ep), Result::SUCCESS);
    let stalled_ep = stalled.get_local_endpoint();

    let healthy = ConnectedClient::new(&slow);
    assert_eq!(healthy.transport.initialize(&Endpoint::new(b"127.0.0.1", 0)), Result::SUCCESS);
    healthy.transport.set_listener(Some(healthy.listener.clone()));
    assert_eq!(healthy.transport.start(), Result::SUCCESS);
    assert_eq!(healthy.transport.connect(&server_ep), Result::SUCCESS);

    poll_until(Duration::from_secs(5), Duration::from_millis(20), || {
        server.connection_count() >= 2
    });
    assert_eq!(server.connection_count(), 2);

    // Keep sending to the stalled peer until the socket backs up and blocks.
    let keep_sending = Arc::new(AtomicBool::new(true));
    let sends_completed = Arc::new(AtomicUsize::new(0));
    let flooder = thread::spawn({
        let server = server.clone();
        let keep_sending = keep_sending.clone();
        let sends_completed = sends_completed.clone();
        let stalled_ep = stalled_ep.clone();
        move || {
            // Sized to stay inside the static build's medium buffer tier. The large
            // tier has only a handful of slots, and flooding it would exhaust the
            // pool rather than exercise the socket back-pressure this test is about.
            let payload: Vec<u8> = vec![0xCD; 1024];
            let mut big = make_tagged_message(0xAB);
            big.set_payload_from(&payload);
            while keep_sending.load(Ordering::SeqCst) {
                if server.send_message(&big, &stalled_ep) != Result::SUCCESS {
                    break;
                }
                sends_completed.fetch_add(1, Ordering::SeqCst);
            }
        }
    });

    // Give the flooder time to fill the socket and block inside send().
    thread::sleep(Duration::from_millis(750));

    // A send that merely started is not evidence of anything; the point of this
    // test is a send that is stuck. Two samples that agree show the flooder has
    // stopped making progress, so the probes below really do run against a
    // connection whose I/O is blocked.
    let progress_before = sends_completed.load(Ordering::SeqCst);
    thread::sleep(Duration::from_millis(200));
    assert_eq!(
        sends_completed.load(Ordering::SeqCst),
        progress_before,
        "flooder is still making progress, so nothing is blocked to isolate"
    );
    assert!(progress_before > 0, "flooder never got a message out at all");

    let probe_start = Instant::now();
    let count = server.connection_count();
    let healthy_ep = healthy.transport.get_local_endpoint();
    let healthy_up = server.is_peer_connected(&healthy_ep);
    let probe_ms = probe_start.elapsed().as_millis();

    assert_eq!(count, 2);
    assert!(healthy_up);
    assert!(
        probe_ms < 1000,
        "connection table queries waited {probe_ms}ms behind a send blocked on an unresponsive \
         peer"
    );

    healthy.listener.clear_messages();
    let send_start = Instant::now();
    assert_eq!(
        server.send_message(&make_tagged_message(0x11), &healthy_ep),
        Result::SUCCESS,
        "a blocked peer must not stall sends to a healthy one"
    );
    let send_ms = send_start.elapsed().as_millis();
    assert!(
        send_ms < 1000,
        "send to the healthy peer waited {send_ms}ms behind a send blocked on an unresponsive peer"
    );
    assert!(
        healthy.listener.wait_for_messages(1, Duration::from_millis(2000)),
        "the healthy peer must actually receive traffic while the other is stalled"
    );

    // Let the stalled peer start draining so the in-flight send can complete.
    // Closing it here instead would complete that send with EPIPE, and the send
    // path passes no MSG_NOSIGNAL, so the whole test process would take a
    // SIGPIPE. Nothing about this test needs the peer to vanish mid-send.
    keep_sending.store(false, Ordering::SeqCst);
    stalled.set_listener(Some(stalled_listener.clone()));
    assert_eq!(stalled.start(), Result::SUCCESS);
    let _ = flooder.join();

    let _ = stalled.disconnect();
    let _ = stalled.stop();

    let _ = healthy.transport.disconnect();
    let _ = healthy.transport.stop();
    let _ = server.stop();
}

/// TC_TCP_PEER_ISOLATION. Tests REQ_TRANSPORT_003b, REQ_TRANSPORT_003_E01.
///
/// One peer disconnecting leaves the other peers serviceable.
#[test]
fn one_peer_disconnecting_leaves_others_connected() {
    const NUM_CLIENTS: usize = 3;

    let config = config();
    let server = TcpTransport::new(&config);
    assert_eq!(server.initialize(&Endpoint::new(b"127.0.0.1", 0)), Result::SUCCESS);
    assert_eq!(server.enable_server_mode(5), Result::SUCCESS);

    let server_listener = TestTcpListener::new();
    server.set_listener(Some(server_listener.clone()));
    assert_eq!(server.start(), Result::SUCCESS);

    let server_ep = server.get_local_endpoint();

    let mut clients: Vec<ConnectedClient> = Vec::new();
    for _ in 0..NUM_CLIENTS {
        let client = ConnectedClient::new(&config);
        assert_eq!(client.transport.initialize(&Endpoint::new(b"127.0.0.1", 0)), Result::SUCCESS);
        client.transport.set_listener(Some(client.listener.clone()));
        assert_eq!(client.transport.start(), Result::SUCCESS);
        assert_eq!(client.transport.connect(&server_ep), Result::SUCCESS);
        clients.push(client);
    }

    poll_until(Duration::from_secs(5), Duration::from_millis(20), || {
        server.connection_count() >= NUM_CLIENTS
    });
    assert_eq!(server.connection_count(), NUM_CLIENTS);

    // Drop the middle client.
    let _ = clients[1].transport.disconnect();
    let _ = clients[1].transport.stop();

    poll_until(Duration::from_secs(5), Duration::from_millis(20), || {
        server.connection_count() < NUM_CLIENTS
    });
    assert_eq!(
        server.connection_count(),
        NUM_CLIENTS - 1,
        "only the departing peer may be removed"
    );

    server_listener.clear_messages();

    // The survivors must still be served.
    assert_eq!(
        clients[0].transport.send_message(&make_tagged_message(0), &server_ep),
        Result::SUCCESS
    );
    assert_eq!(
        clients[2].transport.send_message(&make_tagged_message(2), &server_ep),
        Result::SUCCESS
    );

    assert!(
        server_listener.wait_for_messages(2, Duration::from_millis(5000)),
        "surviving peers must still be serviced"
    );

    let _ = clients[0].transport.disconnect();
    let _ = clients[0].transport.stop();
    let _ = clients[2].transport.disconnect();
    let _ = clients[2].transport.stop();
    let _ = server.stop();
}

/// TC_TCP_ROUTE_UNKNOWN_PEER. Tests REQ_TRANSPORT_002_E04.
///
/// Sending to an endpoint with no connection fails instead of misrouting.
#[test]
fn send_to_unknown_peer_does_not_misroute() {
    let config = config();
    let server = TcpTransport::new(&config);
    assert_eq!(server.initialize(&Endpoint::new(b"127.0.0.1", 0)), Result::SUCCESS);
    assert_eq!(server.enable_server_mode(5), Result::SUCCESS);
    assert_eq!(server.start(), Result::SUCCESS);

    let server_ep = server.get_local_endpoint();

    let client = TcpTransport::new(&config);
    assert_eq!(client.initialize(&Endpoint::new(b"127.0.0.1", 0)), Result::SUCCESS);
    assert_eq!(client.start(), Result::SUCCESS);
    assert_eq!(client.connect(&server_ep), Result::SUCCESS);

    poll_until(Duration::from_secs(5), Duration::from_millis(20), || {
        server.connection_count() >= 1
    });
    assert_eq!(server.connection_count(), 1);

    // A well-formed TCP endpoint that is not one of the server's peers.
    let stranger = Endpoint::with_protocol(b"127.0.0.1", 1, TransportProtocol::TCP);
    assert!(!server.is_peer_connected(&stranger));
    assert_eq!(
        server.send_message(&make_tagged_message(0), &stranger),
        Result::NOT_CONNECTED,
        "an unknown peer must not fall back to another connection"
    );

    assert_eq!(
        server.send_message(&make_tagged_message(0), &Endpoint::new(b"not-an-ip", 100)),
        Result::INVALID_ENDPOINT
    );

    let _ = client.disconnect();
    let _ = client.stop();
    let _ = server.stop();
}

/// TC_TCP_DISCONNECT_PEER. Tests REQ_TRANSPORT_003b, REQ_TRANSPORT_018.
///
/// disconnect_peer() closes the named peer and only that peer.
#[test]
fn disconnect_peer_closes_only_that_peer() {
    const NUM_CLIENTS: usize = 3;

    let config = config();
    let server = TcpTransport::new(&config);
    assert_eq!(server.initialize(&Endpoint::new(b"127.0.0.1", 0)), Result::SUCCESS);
    assert_eq!(server.enable_server_mode(5), Result::SUCCESS);

    let server_listener = TestTcpListener::new();
    server.set_listener(Some(server_listener.clone()));
    assert_eq!(server.start(), Result::SUCCESS);

    let server_ep = server.get_local_endpoint();

    let mut clients: Vec<ConnectedClient> = Vec::new();
    for _ in 0..NUM_CLIENTS {
        let client = ConnectedClient::new(&config);
        assert_eq!(client.transport.initialize(&Endpoint::new(b"127.0.0.1", 0)), Result::SUCCESS);
        client.transport.set_listener(Some(client.listener.clone()));
        assert_eq!(client.transport.start(), Result::SUCCESS);
        assert_eq!(client.transport.connect(&server_ep), Result::SUCCESS);
        clients.push(client);
    }

    // Each client announces itself so the server learns its peer endpoint.
    for (i, client) in clients.iter().enumerate() {
        assert_eq!(
            client.transport.send_message(&make_tagged_message(i as u8), &server_ep),
            Result::SUCCESS
        );
    }
    assert!(server_listener.wait_for_messages(NUM_CLIENTS, Duration::from_millis(5000)));

    let mut peers: Vec<Endpoint> = Vec::new();
    for (_message, sender) in server_listener.get_received_messages() {
        peers.push(sender);
    }
    assert_eq!(peers.len(), NUM_CLIENTS);

    let victim = peers[1].clone();
    assert!(server.is_peer_connected(&victim));
    assert_eq!(server.disconnect_peer(&victim), Result::SUCCESS);

    assert!(!server.is_peer_connected(&victim));
    assert_eq!(server.connection_count(), NUM_CLIENTS - 1, "only the named peer may be closed");

    // A second close of the same peer finds nothing left to claim.
    assert_eq!(server.disconnect_peer(&victim), Result::NOT_CONNECTED);

    // The loss is reported once, by whichever thread claimed the teardown. A
    // second report would mean two threads both believed they owned the close.
    let losses = server_listener.get_lost_endpoints();
    assert_eq!(
        losses.iter().filter(|ep| ep.get_port() == victim.get_port()).count(),
        1,
        "a closed peer must be reported lost exactly once"
    );

    server_listener.clear_messages();

    // The untouched peers must still be served over their own connections.
    assert_eq!(
        clients[0].transport.send_message(&make_tagged_message(0), &server_ep),
        Result::SUCCESS
    );
    assert_eq!(
        clients[2].transport.send_message(&make_tagged_message(2), &server_ep),
        Result::SUCCESS
    );
    assert!(
        server_listener.wait_for_messages(2, Duration::from_millis(5000)),
        "surviving peers must still be serviced"
    );

    for client in &clients {
        let _ = client.transport.disconnect();
        let _ = client.transport.stop();
    }
    let _ = server.stop();
}

/// TC_TCP_CAPACITY_CLAMP. Tests REQ_TRANSPORT_003_E01.
///
/// max_connections is clamped to the compile-time slot table capacity.
///
/// The slot table is a fixed array of SOMEIP_MAX_TCP_CONNECTIONS entries, so a
/// configuration asking for more peers than that must be reported honestly
/// rather than accepted and then silently under-served.
#[test]
fn max_connections_clamped_to_compile_time_capacity() {
    let mut oversized = config();
    oversized.max_connections = MAX_TCP_CONNECTIONS + 100;

    let server = TcpTransport::new(&oversized);
    assert_eq!(server.max_connections(), MAX_TCP_CONNECTIONS);

    // Zero is meaningless for a transport that has to serve somebody, so it is
    // raised to one rather than locking the transport out of accepting at all.
    let mut zeroed = config();
    zeroed.max_connections = 0;
    let minimal = TcpTransport::new(&zeroed);
    assert_eq!(minimal.max_connections(), 1);

    let mut under = config();
    under.max_connections = 2;
    // Not named `small`: the Windows SDK's rpcndr.h defines `small` as `char`.
    let compact = TcpTransport::new(&under);
    assert_eq!(compact.max_connections(), 2, "a limit below capacity is left alone");
}

/// TC_TCP_CLOSE_STALLED_PEER. Tests REQ_TRANSPORT_003b, REQ_TRANSPORT_019.
///
/// Closing a peer whose send is blocked completes instead of hanging.
///
/// Teardown waits for the connection's in-flight I/O to finish, so the send it
/// waits on has to be bounded. With an unbounded retry a peer that stops reading
/// pins its connection for good and this disconnect, and with it stop() and the
/// destructor, never returns. A regression therefore shows up as this suite
/// hitting the 30s ctest timeout rather than as a failed expectation.
#[test]
fn disconnecting_stalled_peer_does_not_hang() {
    let mut slow = config();
    slow.send_timeout = Duration::from_millis(300);
    slow.magic_cookie_enabled = false;

    let server = Arc::new(TcpTransport::new(&slow));
    assert_eq!(server.initialize(&Endpoint::new(b"127.0.0.1", 0)), Result::SUCCESS);
    assert_eq!(server.enable_server_mode(5), Result::SUCCESS);

    let server_listener = TestTcpListener::new();
    server.set_listener(Some(server_listener.clone()));
    assert_eq!(server.start(), Result::SUCCESS);

    let server_ep = server.get_local_endpoint();

    // A peer that never reads, with its receive buffer pinned small. A second
    // TcpTransport is no good here: the kernel grows a loopback socket's receive
    // buffer on demand, so the server's sends trickle through instead of ever
    // blocking outright. Setting SO_RCVBUF explicitly, before connect(), turns
    // that auto-tuning off and makes the stall permanent.
    let stalled_fd = net::tcp_socket();
    assert_ne!(stalled_fd, SOMEIP_INVALID_SOCKET);

    let rcvbuf = 2048;
    assert_eq!(net::setsockopt_int(stalled_fd, net::SOL_SOCKET, net::SO_RCVBUF, rcvbuf), 0);

    assert_eq!(net::connect_socket(stalled_fd, &sock_addr(&server_ep)), 0);

    let stalled_ep = local_endpoint_of(stalled_fd);

    let healthy = ConnectedClient::new(&slow);
    assert_eq!(healthy.transport.initialize(&Endpoint::new(b"127.0.0.1", 0)), Result::SUCCESS);
    healthy.transport.set_listener(Some(healthy.listener.clone()));
    assert_eq!(healthy.transport.start(), Result::SUCCESS);
    assert_eq!(healthy.transport.connect(&server_ep), Result::SUCCESS);

    poll_until(Duration::from_secs(5), Duration::from_millis(20), || {
        server.connection_count() >= 2
    });
    assert_eq!(server.connection_count(), 2);
    assert!(server.is_peer_connected(&stalled_ep));

    let keep_sending = Arc::new(AtomicBool::new(true));
    let sends_completed = Arc::new(AtomicUsize::new(0));
    let flooder = thread::spawn({
        let server = server.clone();
        let keep_sending = keep_sending.clone();
        let sends_completed = sends_completed.clone();
        let stalled_ep = stalled_ep.clone();
        move || {
            let payload: Vec<u8> = vec![0xCD; 1024];
            let mut big = make_tagged_message(0xAB);
            big.set_payload_from(&payload);
            while keep_sending.load(Ordering::SeqCst) {
                if server.send_message(&big, &stalled_ep) == Result::SUCCESS {
                    sends_completed.fetch_add(1, Ordering::SeqCst);
                } else if !server.is_peer_connected(&stalled_ep) {
                    break; // A send that gave up mid-message closed the peer.
                }
            }
        }
    });

    // Wait until the flooder stops making progress, i.e. it is inside a send the
    // stalled peer is not taking and is holding that connection's I/O rights.
    //
    // The window has to be generous. The kernel grows the server's send buffer
    // on demand, so early sends keep succeeding at a falling rate for a while;
    // only once that buffer hits its ceiling with the peer's window shut does a
    // send block outright. A short window mistakes the slow phase for the
    // stalled one and measures a close that never had to wait for anything.
    let blocked_deadline = Instant::now() + Duration::from_secs(10);
    let mut blocked = false;
    while !blocked && Instant::now() < blocked_deadline {
        let last = sends_completed.load(Ordering::SeqCst);
        thread::sleep(Duration::from_millis(1000));
        blocked = (sends_completed.load(Ordering::SeqCst) == last) && (last > 0);
    }
    assert!(blocked, "could not get a send to block on the stalled peer");

    // The close waits that send out, but only for the send budget. The flooder
    // may instead win the race and close the peer itself, once its own send
    // times out having written part of a message; either outcome is correct.
    // What must not happen is this call failing to return.
    let close_start = Instant::now();
    let closed = server.disconnect_peer(&stalled_ep);
    let close_ms = close_start.elapsed().as_millis();

    assert!(
        closed == Result::SUCCESS || closed == Result::NOT_CONNECTED,
        "unexpected result {closed:?}"
    );
    assert!(
        close_ms < 3000,
        "closing a stalled peer took {close_ms}ms, so the send it waits on is not bounded by \
         send_timeout"
    );

    keep_sending.store(false, Ordering::SeqCst);
    let _ = flooder.join();

    assert!(!server.is_peer_connected(&stalled_ep));

    // Whether the flooder or this thread claimed the teardown, only one of them
    // may report it. Two reports would mean both believed they owned the close.
    let losses = server_listener.get_lost_endpoints();
    assert_eq!(
        losses.iter().filter(|ep| ep.get_port() == stalled_ep.get_port()).count(),
        1,
        "the stalled peer must be reported lost exactly once"
    );

    // The healthy peer is untouched by any of this.
    assert_eq!(server.connection_count(), 1);
    assert!(server.is_peer_connected(&healthy.transport.get_local_endpoint()));

    net::close_socket(stalled_fd);
    let _ = healthy.transport.disconnect();
    let _ = healthy.transport.stop();
    let _ = server.stop();
}

/// Lets a test park the receive thread inside a delivery callback, so it can
/// arrange events that would otherwise be serviced before it can observe them.
///
/// The C++ `GatedTcpListener` derives from `TestTcpListener`; this one holds it.
struct GatedTcpListener {
    base: Arc<TestTcpListener>,
    gate_closed: AtomicBool,
    parked: AtomicBool,
    gate_mutex: Mutex<()>,
    gate_cv: Condvar,
}

impl ITransportListener for GatedTcpListener {
    fn on_message_received(&self, message: MessagePtr, sender: &Endpoint) {
        if self.gate_closed.load(Ordering::SeqCst) {
            self.parked.store(true, Ordering::SeqCst);
            let lock = self.gate_mutex.lock().unwrap();
            drop(
                self.gate_cv
                    .wait_timeout_while(lock, Duration::from_secs(10), |()| {
                        self.gate_closed.load(Ordering::SeqCst)
                    })
                    .unwrap(),
            );
            self.parked.store(false, Ordering::SeqCst);
        }
        self.base.on_message_received(message, sender);
    }

    fn on_connection_lost(&self, endpoint: &Endpoint) {
        self.base.on_connection_lost(endpoint);
    }

    fn on_connection_established(&self, endpoint: &Endpoint) {
        self.base.on_connection_established(endpoint);
    }

    fn on_error(&self, error: Result) {
        self.base.on_error(error);
    }

    fn on_message_rejected(&self, info: &MessageRejectionInfo) {
        self.base.on_message_rejected(info);
    }
}

impl GatedTcpListener {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            base: TestTcpListener::new(),
            gate_closed: AtomicBool::new(false),
            parked: AtomicBool::new(false),
            gate_mutex: Mutex::new(()),
            gate_cv: Condvar::new(),
        })
    }

    fn close_gate(&self) {
        self.gate_closed.store(true, Ordering::SeqCst);
    }

    fn open_gate(&self) {
        {
            let _lock = self.gate_mutex.lock().unwrap();
            self.gate_closed.store(false, Ordering::SeqCst);
        }
        self.gate_cv.notify_all();
    }

    fn parked(&self) -> bool {
        self.parked.load(Ordering::SeqCst)
    }
}

/// TC_TCP_STALE_PEER_RECONNECT. Tests REQ_TRANSPORT_003b.
///
/// A peer that reuses its source port replaces its own stale connection.
///
/// SOME/IP deployments routinely pin client ports, so a peer that is reset and
/// reconnects arrives on the endpoint it already occupies. receive_loop() reads
/// the listen socket before it reads the peers, so a replacement that is already
/// waiting in the backlog is accepted while the dead descriptor is still ACTIVE.
///
/// Getting there needs the receive thread held still. Left to itself the reset
/// wakes select() on its own, a beat before the new handshake finishes, and the
/// dead descriptor is reaped first — the race never runs. Parking the thread in a
/// delivery callback lets both the reset and the new connection land, which is
/// what a server busy serving other peers does anyway.
///
/// The table is sized so that the stale connection occupies the last free slot,
/// because that turns the flaw into something permanent and observable: with
/// nowhere to put the replacement the server refuses the very client it is meant
/// to be serving. With room to spare the same flaw is transient but no less
/// wrong, leaving two ACTIVE slots for one endpoint so find_active_peer_locked()
/// hands out the dead one.
#[test]
fn reconnect_from_same_source_port_replaces_stale_slot() {
    let mut paired = config();
    paired.max_connections = 2;
    paired.magic_cookie_enabled = false;

    let server = TcpTransport::new(&paired);
    assert_eq!(server.initialize(&Endpoint::new(b"127.0.0.1", 0)), Result::SUCCESS);
    assert_eq!(server.enable_server_mode(5), Result::SUCCESS);

    let server_listener = GatedTcpListener::new();
    server.set_listener(Some(server_listener.clone()));
    assert_eq!(server.start(), Result::SUCCESS);

    let server_ep = server.get_local_endpoint();

    let server_addr = sock_addr(&server_ep);

    // SO_REUSEADDR so the second socket can retake the port while the first
    // four-tuple is still winding down.
    let connect_from_port = |port: u16| -> Socket {
        let fd = net::tcp_socket();
        assert_ne!(fd, SOMEIP_INVALID_SOCKET);

        let reuse = 1;
        assert_eq!(net::setsockopt_int(fd, net::SOL_SOCKET, net::SO_REUSEADDR, reuse), 0);

        let local = SockAddrIn { addr: net::inet_addr(b"127.0.0.1"), port };
        assert_eq!(net::bind_socket(fd, &local), 0);
        assert_eq!(net::connect_socket(fd, &server_addr), 0);
        fd
    };

    let pinned_fd = connect_from_port(0);
    assert_ne!(pinned_fd, SOMEIP_INVALID_SOCKET);

    let pinned_ep = local_endpoint_of(pinned_fd);
    let pinned_port = pinned_ep.get_port();

    // A second peer, whose traffic is what parks the receive thread.
    let holder = ConnectedClient::new(&paired);
    assert_eq!(holder.transport.initialize(&Endpoint::new(b"127.0.0.1", 0)), Result::SUCCESS);
    holder.transport.set_listener(Some(holder.listener.clone()));
    assert_eq!(holder.transport.start(), Result::SUCCESS);
    assert_eq!(holder.transport.connect(&server_ep), Result::SUCCESS);

    poll_until(Duration::from_secs(5), Duration::from_millis(10), || {
        server.connection_count() >= 2
    });
    assert_eq!(server.connection_count(), 2);
    assert!(server.is_peer_connected(&pinned_ep));

    // Park the receive thread mid-delivery.
    server_listener.close_gate();
    assert_eq!(
        holder.transport.send_message(&make_tagged_message(0x01), &server_ep),
        Result::SUCCESS
    );

    poll_until(Duration::from_secs(5), Duration::from_millis(5), || server_listener.parked());
    assert!(server_listener.parked(), "could not park the receive thread");

    // Reset rather than close: a zero linger timeout sends RST, so the client
    // keeps no TIME_WAIT and can retake the port at once. The reconnect completes
    // into the listen backlog while the server is still parked.
    assert_eq!(net::setsockopt_linger(pinned_fd, true, 0), 0);
    net::close_socket(pinned_fd);

    let replacement_fd = connect_from_port(pinned_port);
    assert_ne!(replacement_fd, SOMEIP_INVALID_SOCKET);

    // Both the reset and the pending accept are now waiting on the same wakeup.
    thread::sleep(Duration::from_millis(200));
    server_listener.open_gate();

    let stale_losses = || {
        let losses = server_listener.base.get_lost_endpoints();
        losses.iter().filter(|ep| ep.get_port() == pinned_port).count()
    };

    // The stale connection ends up reported gone either way — retiring it on
    // accept says so, and so does the reaping that follows a refused
    // replacement. Waiting on that report, rather than on the table looking
    // right, is what stops these assertions from reading the state that the
    // stale connection is itself still propping up.
    poll_until(Duration::from_secs(5), Duration::from_millis(20), || stale_losses() != 0);
    assert!(stale_losses() > 0, "the stale connection must be reported lost");

    // Give a refusal time to show up as one, so the table below is settled.
    thread::sleep(Duration::from_millis(300));

    assert!(
        server.is_peer_connected(&pinned_ep),
        "a client reusing its source port must end up connected, not refused"
    );
    assert_eq!(
        server.connection_count(),
        2,
        "the replacement must occupy the slot its own stale connection left"
    );

    // Retiring the stale connection on accept must not double up with the
    // reaping service_peer() would otherwise do.
    assert_eq!(stale_losses(), 1, "the stale connection must be reported lost exactly once");

    net::close_socket(replacement_fd);
    let _ = holder.transport.disconnect();
    let _ = holder.transport.stop();
    let _ = server.stop();
}

/// The CPU time the calling thread has used, in milliseconds, where the C++ reads
/// `std::clock()`: the thread's user and system time, which Linux reports in ticks of
/// 10 ms.
fn thread_cpu_ms() -> u64 {
    let stat = std::fs::read_to_string("/proc/thread-self/stat").unwrap();
    // The command name is in parentheses and may hold spaces; the fields after it do not.
    let fields: Vec<&str> = stat[stat.rfind(')').unwrap() + 1..].split_whitespace().collect();
    // utime and stime are fields 14 and 15 of the line, and the first one here is field 3.
    let ticks = fields[11].parse::<u64>().unwrap() + fields[12].parse::<u64>().unwrap();
    ticks * 10
}

/// TC_TCP_CLIENT_SEND_NO_SPIN. Tests REQ_TRANSPORT_002_E02.
///
/// A client-mode send to a stalled peer waits rather than spins.
///
/// connect() bounds its handshake by making the socket non-blocking, and the
/// descriptor it hands to the connection table has to be put back into blocking
/// mode afterwards. If it is not, SO_SNDTIMEO no longer paces send_data(): every
/// someip_send() returns EAGAIN at once and the retry burns a core until the send
/// budget expires, all while holding that connection's I/O rights. The budget
/// alone hides this, since the call still returns on time, so this measures CPU
/// against wall time instead of only measuring the deadline.
#[test]
fn client_send_to_stalled_peer_waits_without_spinning() {
    let mut slow = config();
    slow.send_timeout = Duration::from_millis(300);
    slow.magic_cookie_enabled = false;

    // A bare listening socket whose accepted peer never reads, with the receive
    // buffer pinned small before the handshake so the kernel cannot grow it.
    let listen_fd = net::tcp_socket();
    assert_ne!(listen_fd, SOMEIP_INVALID_SOCKET);

    let reuse = 1;
    assert_eq!(net::setsockopt_int(listen_fd, net::SOL_SOCKET, net::SO_REUSEADDR, reuse), 0);

    let rcvbuf = 2048;
    assert_eq!(net::setsockopt_int(listen_fd, net::SOL_SOCKET, net::SO_RCVBUF, rcvbuf), 0);

    let listen_addr = SockAddrIn { addr: net::inet_addr(b"127.0.0.1"), port: 0 };
    assert_eq!(net::bind_socket(listen_fd, &listen_addr), 0);
    assert_eq!(net::listen_socket(listen_fd, 1), 0);

    let stalled_server_ep = local_endpoint_of(listen_fd);

    let client = TcpTransport::new(&slow);
    assert_eq!(client.initialize(&Endpoint::new(b"127.0.0.1", 0)), Result::SUCCESS);
    // Do not start() the receive loop: std::clock() is process-wide (notably on
    // Windows), so a second thread would charge CPU against this measurement.
    assert_eq!(client.connect(&stalled_server_ep), Result::SUCCESS);

    let (accepted_fd, _peer) = net::accept_socket(listen_fd);
    assert_ne!(accepted_fd, SOMEIP_INVALID_SOCKET);

    // Fill the path until a send gives up, then compare what that cost. A
    // blocking socket parks in the kernel, so the CPU charged to this process
    // stays far below the time spent; a spin charges close to all of it.
    let payload: Vec<u8> = vec![0xEF; 1024];
    let mut big = make_tagged_message(0xEE);
    big.set_payload_from(&payload);

    let wall_start = Instant::now();
    let cpu_start = thread_cpu_ms();

    let mut last = Result::SUCCESS;
    let flood_deadline = wall_start + Duration::from_secs(20);
    while Instant::now() < flood_deadline {
        last = client.send_message(&big, &stalled_server_ep);
        if last != Result::SUCCESS {
            break;
        }
    }

    let wall_ms = wall_start.elapsed().as_millis() as u64;
    let cpu_ms = thread_cpu_ms() - cpu_start;

    assert_ne!(last, Result::SUCCESS, "the stalled peer should have blocked a send");
    assert!(wall_ms > 0);
    assert!(
        cpu_ms * 2 < wall_ms,
        "client-mode send spun instead of waiting: {cpu_ms}ms CPU over {wall_ms}ms"
    );

    net::close_socket(accepted_fd);
    net::close_socket(listen_fd);
    let _ = client.disconnect();
}

/// TC_TCP_E2E_001. Tests REQ_E2E_RECEIVE_001.
///
/// TCP parse applies both receive policies to the default 12-byte layout.
#[test]
fn parse_applies_e2e_receive_policy() {
    let _lock = super::E2E_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let config = config();
    let mut binding = E2EReceiveBinding::default();
    binding.service_id = 0x1234;
    binding.method_id = 0x0007;
    binding.data_id = 0x0100;
    binding.enable_freshness = false;
    binding.policy = E2EReceivePolicy::STACK_MANAGED;

    let mut stack_cfg = config.clone();
    assert_eq!(stack_cfg.e2e_receive.add(&binding), Result::SUCCESS);

    let mut original = request(0x1234, 0x0007, 0x0001, 0x0001);
    let payload: Vec<u8> = vec![0x0A, 0x0B, 0x0C, 0x0D];
    original.set_payload(payload.clone());
    let mut e2e_config = E2EConfig::new(0x0100);
    e2e_config.enable_freshness = false;
    let protection = E2EProtection::new();
    assert_eq!(protection.protect(&mut original, &e2e_config), Result::SUCCESS);

    let stack = TcpTransport::new(&stack_cfg);
    let mut good = original.serialize();
    let mut parsed: Option<MessagePtr> = None;
    let mut rejection = Result::SUCCESS;
    let mut stage = MessageRejectionStage::DESERIALIZE;
    let mut skip: usize = 0;
    assert_eq!(
        stack.parse_next_message(&mut good, &mut parsed, &mut rejection, &mut stage, &mut skip),
        TcpParseOutcome::MESSAGE
    );
    assert!(parsed.is_some());
    assert_eq!(parsed.as_ref().unwrap().get_payload(), &payload);
    assert!(parsed.as_ref().unwrap().has_e2e_header());

    let mut corrupt = original.clone();
    let mut flipped = corrupt.get_payload().clone();
    flipped[0] ^= 0xFF;
    corrupt.set_payload(flipped.clone());
    let mut bad = corrupt.serialize();
    assert_eq!(
        stack.parse_next_message(&mut bad, &mut parsed, &mut rejection, &mut stage, &mut skip),
        TcpParseOutcome::REJECTED
    );
    assert_eq!(stage, MessageRejectionStage::E2E_INTEGRITY);
    assert_eq!(rejection, Result::INVALID_ARGUMENT);

    binding.policy = E2EReceivePolicy::APPLICATION_MANAGED;
    let mut app_cfg = config.clone();
    assert_eq!(app_cfg.e2e_receive.add(&binding), Result::SUCCESS);
    let app = TcpTransport::new(&app_cfg);
    let mut app_bad = corrupt.serialize();
    assert_eq!(
        app.parse_next_message(&mut app_bad, &mut parsed, &mut rejection, &mut stage, &mut skip),
        TcpParseOutcome::MESSAGE
    );
    assert!(parsed.is_some());
    let parsed = parsed.unwrap();
    assert_eq!(parsed.get_payload(), &flipped);
    assert!(parsed.get_e2e_header().is_some());
    assert_eq!(protection.validate(&parsed, &e2e_config), Result::INVALID_ARGUMENT);
}

/// TC_TCP_E2E_002. Tests REQ_E2E_RECEIVE_001.
///
/// A live TCP server reports E2E integrity failure and does not deliver.
#[test]
fn stack_managed_e2e_notifies_rejection() {
    let _lock = super::E2E_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let config = config();
    let mut binding = E2EReceiveBinding::default();
    binding.service_id = 0x1234;
    binding.method_id = 0x0007;
    binding.data_id = 0x0100;
    binding.policy = E2EReceivePolicy::STACK_MANAGED;
    binding.enable_freshness = false;
    let mut server_cfg = config.clone();
    assert_eq!(server_cfg.e2e_receive.add(&binding), Result::SUCCESS);

    let server = TcpTransport::new(&server_cfg);
    let server_bind = Endpoint::new(b"127.0.0.1", 0);
    assert_eq!(server.initialize(&server_bind), Result::SUCCESS);
    assert_eq!(server.enable_server_mode(5), Result::SUCCESS);
    let server_listener = TestTcpListener::new();
    server.set_listener(Some(server_listener.clone()));
    assert_eq!(server.start(), Result::SUCCESS);
    let server_ep = server.get_local_endpoint();

    let client = TcpTransport::new(&config);
    assert_eq!(client.initialize(&Endpoint::new(b"127.0.0.1", 0)), Result::SUCCESS);
    assert_eq!(client.start(), Result::SUCCESS);
    assert_eq!(client.connect(&server_ep), Result::SUCCESS);
    assert!(server_listener.wait_for_connection_established(DEFAULT_WAIT));

    let mut bad = request(0x1234, 0x0007, 0x0001, 0x0003);
    bad.set_payload(vec![0x01, 0x02, 0x03, 0x04]);
    let mut e2e_config = E2EConfig::new(0x0100);
    e2e_config.enable_freshness = false;
    let protection = E2EProtection::new();
    assert_eq!(protection.protect(&mut bad, &e2e_config), Result::SUCCESS);
    let mut flipped = bad.get_payload().clone();
    flipped[0] ^= 0xFF;
    bad.set_payload(flipped);
    assert_eq!(client.send_message(&bad, &server_ep), Result::SUCCESS);

    assert!(server_listener.wait_for_rejection(DEFAULT_WAIT));
    assert!(!server_listener.wait_for_message(Duration::from_millis(150)));
    let rejections = server_listener.get_rejections();
    assert_eq!(rejections.len(), 1);
    assert_eq!(rejections[0].stage, MessageRejectionStage::E2E_INTEGRITY);
    assert_eq!(rejections[0].result, Result::INVALID_ARGUMENT);
    assert!(server_listener.get_received_messages().is_empty());

    let _ = client.disconnect();
    let _ = client.stop();
    let _ = server.stop();
}

/// TC_TCP_PAYLOAD_64K.
///
/// A payload above 65535 is a frame when max_receive_buffer allows it.
#[test]
fn configured_buffer_accepts_payload_above_64_kib() {
    const K_PAYLOAD: usize = 65536;
    let mut original = request(0x1234, 0x0001, 0x0001, 0x0001);
    original.set_payload(vec![0x5A; K_PAYLOAD]);
    assert!(original.is_valid());

    let mut wire = original.serialize();
    assert_eq!(wire.len(), Message::get_header_size() + K_PAYLOAD);

    let mut config = config();
    config.max_receive_buffer = wire.len();
    let transport = TcpTransport::new(&config);
    let mut parsed: Option<MessagePtr> = None;
    let mut rejection = Result::SUCCESS;
    let mut stage = MessageRejectionStage::DESERIALIZE;
    let mut skip: usize = 0;
    assert_eq!(
        transport.parse_next_message(&mut wire, &mut parsed, &mut rejection, &mut stage, &mut skip),
        TcpParseOutcome::MESSAGE
    );
    assert!(parsed.is_some());
    let message = parsed.clone().unwrap();
    assert_eq!(message.get_payload().len(), K_PAYLOAD);
    assert_eq!(message.get_payload()[0], 0x5A);
    assert_eq!(message.get_payload()[K_PAYLOAD - 1], 0x5A);

    let limited = TcpTransportConfig::default();
    let limited_transport = TcpTransport::new(&limited);
    let mut again = original.serialize();
    assert_eq!(
        limited_transport.parse_next_message(
            &mut again,
            &mut parsed,
            &mut rejection,
            &mut stage,
            &mut skip
        ),
        TcpParseOutcome::REJECTED
    );
    assert_eq!(rejection, Result::BUFFER_OVERFLOW);
}
