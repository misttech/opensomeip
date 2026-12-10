// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// tests/test_udp_transport.cpp. Every case there has a counterpart here. The GTEST_SKIP
// branches of MaxUdpPayloadSize and MessageExceedsMtu, and the EXPECT_FALSE(enable_tp) of
// PayloadOf1400IsOneDatagram, are for the static backend, which is not ported. The cases
// that open a socket of their own use std::net::UdpSocket for it.
//
// The basic E2E profile's counters are one per process, and GoogleTest runs the cases one
// after another, so the two cases that protect a message hold E2E_TEST_LOCK, which the TCP
// cases share.

// A config or a binding is default-constructed and then assigned field by field, as the
// C++ does.
#![allow(clippy::field_reassign_with_default)]

extern crate std;

use alloc::sync::Arc;
use core::time::Duration;
use std::io::ErrorKind;
use std::net::UdpSocket;
use std::sync::{Condvar, Mutex};
use std::thread;
use std::time::Instant;
use std::vec;
use std::vec::Vec;

use opensomeip_common::Result;
use opensomeip_e2e::{E2EConfig, E2EProtection, E2EReceiveBinding, E2EReceivePolicy};
use opensomeip_someip::{Message, MessageId, MessagePtr, MessageType, RequestId, ReturnCode};
use opensomeip_tp::{DEFAULT_MAX_SEGMENT_PAYLOAD, DEFAULT_SINGLE_DATAGRAM_SIZE};

use crate::{
    Endpoint, IMulticastTransport, ITransport, ITransportListener, MessageRejectionInfo,
    MessageRejectionStage, UdpTransport, UdpTransportConfig, fill_rejection_ids,
};

/// The C++ fixture `UdpTransportTest`: what its SetUp leaves in `config`.
///
/// UDP Transport unit tests: REQ_TRANSPORT_001a, REQ_TRANSPORT_001b, REQ_TRANSPORT_001c,
/// REQ_TRANSPORT_004a, REQ_TRANSPORT_004b, REQ_TRANSPORT_004c, REQ_TRANSPORT_004d,
/// REQ_TRANSPORT_005, REQ_PLATFORM_LWIP_001, REQ_PLATFORM_LWIP_002, feat_req_someip_800,
/// feat_req_someip_801, feat_req_someip_802, REQ_TRANSPORT_006, REQ_TRANSPORT_010,
/// REQ_TRANSPORT_011, REQ_TRANSPORT_012, REQ_TRANSPORT_013, REQ_TRANSPORT_014,
/// REQ_TRANSPORT_015, REQ_TRANSPORT_022, REQ_TRANSPORT_023, REQ_TRANSPORT_024,
/// REQ_TRANSPORT_026, REQ_TRANSPORT_001_E01, REQ_TRANSPORT_001_E02, REQ_TRANSPORT_001_E03,
/// REQ_TRANSPORT_006_E01, REQ_TRANSPORT_011_E01, REQ_TRANSPORT_011_E02,
/// REQ_TRANSPORT_014_E01, REQ_TP_090, REQ_TP_091, feat_req_someiptp_785.
fn config() -> UdpTransportConfig {
    let mut config = UdpTransportConfig::default();
    // Default config for most tests
    config.blocking = true;
    config.receive_buffer_size = 65536;
    config.send_buffer_size = 65536;
    config.reuse_address = true;
    config.reuse_port = false;
    config.enable_broadcast = false;
    config.multicast_interface = Vec::new();
    config.multicast_ttl = 1;
    config.max_message_size = 1400;
    config
}

/// The fixture's `local_endpoint`.
fn local_endpoint() -> Endpoint {
    Endpoint::new(b"127.0.0.1", 0) // Port 0 = auto-assign
}

/// The C++ one-argument constructor, for a local endpoint that is valid.
fn transport(local_endpoint: &Endpoint) -> UdpTransport {
    transport_with(local_endpoint, &UdpTransportConfig::default())
}

/// The C++ two-argument constructor, for a local endpoint that is valid.
fn transport_with(local_endpoint: &Endpoint, config: &UdpTransportConfig) -> UdpTransport {
    match UdpTransport::new(local_endpoint, config) {
        Ok(transport) => transport,
        Err(error) => panic!("UdpTransport::new failed: {error:?}"),
    }
}

/// The default timeout of the C++ listener's wait helpers.
const DEFAULT_WAIT: Duration = Duration::from_millis(1000);

struct ListenerState {
    received_messages: Vec<(MessagePtr, Endpoint)>,
    rejections: Vec<MessageRejectionInfo>,
    connection_lost: bool,
    connection_established: bool,
    last_error: Result,
    error_count: i32,
}

/// The C++ `TestUdpListener`.
struct TestUdpListener {
    state: Mutex<ListenerState>,
    cv: Condvar,
}

impl ITransportListener for TestUdpListener {
    fn on_message_received(&self, message: MessagePtr, sender: &Endpoint) {
        self.state.lock().unwrap().received_messages.push((message, sender.clone()));
        self.cv.notify_one();
    }

    fn on_connection_lost(&self, _endpoint: &Endpoint) {
        self.state.lock().unwrap().connection_lost = true;
        self.cv.notify_one();
    }

    fn on_connection_established(&self, _endpoint: &Endpoint) {
        self.state.lock().unwrap().connection_established = true;
        self.cv.notify_one();
    }

    fn on_error(&self, error: Result) {
        let mut state = self.state.lock().unwrap();
        state.last_error = error;
        state.error_count += 1;
        self.cv.notify_one();
    }

    fn on_message_rejected(&self, info: &MessageRejectionInfo) {
        self.state.lock().unwrap().rejections.push(info.clone());
        self.cv.notify_one();
    }
}

// No case calls wait_for_error or reset, or reads what they and the connection and error
// callbacks keep; they stay as the C++ listener has them.
#[allow(dead_code)]
impl TestUdpListener {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(ListenerState {
                received_messages: Vec::new(),
                rejections: Vec::new(),
                connection_lost: false,
                connection_established: false,
                last_error: Result::SUCCESS,
                error_count: 0,
            }),
            cv: Condvar::new(),
        })
    }

    // Helper methods

    fn wait_until(&self, timeout: Duration, ready: impl Fn(&ListenerState) -> bool) -> bool {
        let state = self.state.lock().unwrap();
        let (state, _) = self.cv.wait_timeout_while(state, timeout, |s| !ready(s)).unwrap();
        ready(&state)
    }

    fn wait_for_message(&self, timeout: Duration) -> bool {
        self.wait_until(timeout, |s| !s.received_messages.is_empty())
    }

    fn wait_for_error(&self, timeout: Duration) -> bool {
        self.wait_until(timeout, |s| s.error_count > 0)
    }

    fn wait_for_rejection(&self, timeout: Duration) -> bool {
        self.wait_until(timeout, |s| !s.rejections.is_empty())
    }

    fn wait_for_messages(&self, expected_count: usize, timeout: Duration) -> bool {
        self.wait_until(timeout, |s| s.received_messages.len() >= expected_count)
    }

    /// The C++ `get_received_messages()`, and its `received_messages_` read directly.
    fn received_messages(&self) -> Vec<(MessagePtr, Endpoint)> {
        self.state.lock().unwrap().received_messages.clone()
    }

    /// The C++ `rejections_`.
    fn rejections(&self) -> Vec<MessageRejectionInfo> {
        self.state.lock().unwrap().rejections.clone()
    }

    fn reset(&self) {
        let mut state = self.state.lock().unwrap();
        state.received_messages.clear();
        state.connection_lost = false;
        state.connection_established = false;
        state.last_error = Result::SUCCESS;
        state.error_count = 0;
        state.rejections.clear();
    }
}

// Test basic initialization with default config
#[test]
fn initialization_with_default_config() {
    let transport = transport(&local_endpoint());

    assert!(!transport.is_running());
    assert!(!transport.is_connected());
    assert_eq!(transport.get_local_endpoint().get_address(), b"127.0.0.1");
}

// Test initialization with custom config
#[test]
fn initialization_with_custom_config() {
    let mut config = config();
    config.blocking = false;
    config.receive_buffer_size = 32768;
    config.send_buffer_size = 32768;
    config.enable_broadcast = true;

    let transport = transport_with(&local_endpoint(), &config);

    assert!(!transport.is_running());
    assert!(!transport.is_connected());
}

// Test initialization with all new config options
#[test]
fn initialization_with_full_config() {
    let mut config = config();
    config.blocking = true;
    config.receive_buffer_size = 65536;
    config.send_buffer_size = 65536;
    config.reuse_address = true;
    config.reuse_port = true; // New option
    config.enable_broadcast = false;
    config.multicast_interface = Vec::new(); // New option
    config.multicast_ttl = 1; // New option
    config.max_message_size = 1400; // New option (SOME/IP spec recommendation)

    let transport = transport_with(&local_endpoint(), &config);
    let listener = TestUdpListener::new();
    transport.set_listener(Some(listener.clone()));

    assert_eq!(transport.start(), Result::SUCCESS);
    assert!(transport.is_running());

    let _ = transport.stop();
}

// Test blocking mode transport lifecycle
#[test]
fn blocking_mode_lifecycle() {
    let mut config = config();
    config.blocking = true;
    let transport = transport_with(&local_endpoint(), &config);
    let listener = TestUdpListener::new();

    transport.set_listener(Some(listener.clone()));

    // Start transport
    assert_eq!(transport.start(), Result::SUCCESS);
    assert!(transport.is_running());
    assert!(transport.is_connected()); // UDP socket is bound and ready

    // Check that local endpoint got assigned a port
    assert_ne!(transport.get_local_endpoint().get_port(), 0);

    // Stop transport
    assert_eq!(transport.stop(), Result::SUCCESS);
    assert!(!transport.is_running());
}

// Test non-blocking mode transport lifecycle
#[test]
fn non_blocking_mode_lifecycle() {
    let mut config = config();
    config.blocking = false;
    let transport = transport_with(&local_endpoint(), &config);
    let listener = TestUdpListener::new();

    transport.set_listener(Some(listener.clone()));

    // Start transport
    assert_eq!(transport.start(), Result::SUCCESS);
    assert!(transport.is_running());

    // Stop transport
    assert_eq!(transport.stop(), Result::SUCCESS);
    assert!(!transport.is_running());
}

// Test socket configuration options
#[test]
fn socket_configuration_options() {
    let mut config = config();
    // Test with broadcast enabled
    config.enable_broadcast = true;
    config.receive_buffer_size = 131072; // 128KB
    config.send_buffer_size = 131072;

    let transport = transport_with(&local_endpoint(), &config);
    let listener = TestUdpListener::new();
    transport.set_listener(Some(listener.clone()));

    assert_eq!(transport.start(), Result::SUCCESS);
    assert!(transport.is_running());

    let _ = transport.stop();
}

// Test message sending (requires two transports)
#[test]
fn message_round_trip() {
    let mut config = config();
    config.blocking = true;
    let sender = transport_with(&local_endpoint(), &config);
    let receiver = transport_with(&local_endpoint(), &config); // Will get different port

    let sender_listener = TestUdpListener::new();
    let receiver_listener = TestUdpListener::new();

    sender.set_listener(Some(sender_listener.clone()));
    receiver.set_listener(Some(receiver_listener.clone()));

    // Start both transports
    assert_eq!(sender.start(), Result::SUCCESS);
    assert_eq!(receiver.start(), Result::SUCCESS);

    // Get the actual endpoints after binding
    let sender_endpoint = sender.get_local_endpoint();
    let receiver_endpoint = receiver.get_local_endpoint();

    // Create and send a message
    let mut message = Message::new();
    message.set_service_id(0x1234);
    message.set_method_id(0x5678);
    message.set_client_id(0x9ABC);
    message.set_session_id(0xDEF0);
    message.set_protocol_version(1);
    message.set_interface_version(1);
    message.set_message_type(MessageType::REQUEST);
    message.set_return_code(ReturnCode::E_OK);

    // Add some payload
    let payload: Vec<u8> = vec![0x01, 0x02, 0x03, 0x04];
    message.set_payload(payload.clone());

    // Send message from sender to receiver
    assert_eq!(sender.send_message(&message, &receiver_endpoint), Result::SUCCESS);

    // Wait for receiver to get the message
    assert!(receiver_listener.wait_for_message(DEFAULT_WAIT));

    // Verify received message
    let received_messages = receiver_listener.received_messages();
    assert_eq!(received_messages.len(), 1);
    let (received_msg, actual_sender_endpoint) = &received_messages[0];

    assert_eq!(received_msg.get_service_id(), 0x1234);
    assert_eq!(received_msg.get_method_id(), 0x5678);
    assert_eq!(received_msg.get_client_id(), 0x9ABC);
    assert_eq!(received_msg.get_session_id(), 0xDEF0);
    assert_eq!(received_msg.get_payload(), &payload);

    // Verify sender endpoint information
    assert_eq!(actual_sender_endpoint.get_address(), sender_endpoint.get_address());
    assert_eq!(actual_sender_endpoint.get_port(), sender_endpoint.get_port());

    // Clean up
    let _ = sender.stop();
    let _ = receiver.stop();
}

/// TC_UDP_REJECT_001. Tests REQ_TRANSPORT_026.
///
/// A malformed UDP datagram produces one rejection and no message callback.
#[test]
fn malformed_datagram_notifies_rejection_not_message() {
    let mut config = config();
    config.blocking = true;
    config.enable_tp = false;
    let sender = transport_with(&local_endpoint(), &config);
    let receiver = transport_with(&local_endpoint(), &config);

    let sender_listener = TestUdpListener::new();
    let receiver_listener = TestUdpListener::new();
    sender.set_listener(Some(sender_listener.clone()));
    receiver.set_listener(Some(receiver_listener.clone()));

    assert_eq!(sender.start(), Result::SUCCESS);
    assert_eq!(receiver.start(), Result::SUCCESS);

    let mut bad = Message::new();
    bad.set_service_id(0x1234);
    bad.set_method_id(0x5678);
    bad.set_client_id(0x9ABC);
    bad.set_session_id(0x0001);
    bad.set_protocol_version(0x99);
    bad.set_interface_version(1);
    bad.set_message_type(MessageType::REQUEST);
    bad.set_return_code(ReturnCode::E_OK);
    bad.set_payload(vec![0x01, 0x02]);

    assert_eq!(sender.send_message(&bad, &receiver.get_local_endpoint()), Result::SUCCESS);

    assert!(receiver_listener.wait_for_rejection(DEFAULT_WAIT));
    assert!(!receiver_listener.wait_for_message(Duration::from_millis(150)));
    let rejections = receiver_listener.rejections();
    assert_eq!(rejections.len(), 1);
    assert_eq!(receiver_listener.received_messages().len(), 0);
    let info = &rejections[0];
    assert_eq!(info.result, Result::MALFORMED_MESSAGE);
    assert_eq!(info.stage, MessageRejectionStage::DESERIALIZE);
    assert!(info.has_message_id);
    assert_eq!(info.message_id.service_id, 0x1234);
    assert_eq!(info.message_id.method_id, 0x5678);
    assert!(info.has_request_id);
    assert_eq!(info.request_id.client_id, 0x9ABC);

    let _ = sender.stop();
    let _ = receiver.stop();
}

#[test]
fn short_wire_prefix_reports_message_id_only() {
    let wire: [u8; 6] = [0x12, 0x34, 0x56, 0x78, 0xAA, 0xBB];
    let mut info = MessageRejectionInfo::default();
    fill_rejection_ids(&mut info, &wire);
    assert!(info.has_message_id);
    assert_eq!(info.message_id.service_id, 0x1234);
    assert_eq!(info.message_id.method_id, 0x5678);
    assert!(!info.has_request_id);
}

// Test non-blocking mode behavior (should not block on receive)
#[test]
fn non_blocking_mode_behavior() {
    let mut config = config();
    config.blocking = false;
    let transport = transport_with(&local_endpoint(), &config);
    let listener = TestUdpListener::new();
    transport.set_listener(Some(listener.clone()));

    assert_eq!(transport.start(), Result::SUCCESS);

    // In non-blocking mode, receive_message should return nullptr when no data
    // (this test may be timing-dependent, but should work in most cases)
    let _msg = transport.receive_message();
    // We can't guarantee no messages, but if there are none, it should return nullptr quickly

    let _ = transport.stop();
}

// Test error handling
#[test]
fn error_handling() {
    let transport = transport(&local_endpoint());
    let listener = TestUdpListener::new();
    transport.set_listener(Some(listener.clone()));

    // Try operations on non-started transport
    let message = Message::new();
    let remote_endpoint = Endpoint::new(b"127.0.0.1", 12345);

    assert_eq!(transport.send_message(&message, &remote_endpoint), Result::NOT_CONNECTED);
    assert_eq!(transport.connect(&remote_endpoint), Result::SUCCESS); // UDP connect is different
    assert_eq!(transport.disconnect(), Result::SUCCESS);
}

// Test invalid endpoint handling
#[test]
fn invalid_endpoint_handling() {
    // Invalid address (should throw in constructor)
    let invalid_endpoint = Endpoint::new(b"999.999.999.999", 12345);
    assert_eq!(
        UdpTransport::new(&invalid_endpoint, &UdpTransportConfig::default()).err(),
        Some(Result::INVALID_ARGUMENT)
    );

    // Valid transport with invalid remote endpoint (transport not started)
    let transport = transport(&local_endpoint());
    let message = Message::new();
    let invalid_remote = Endpoint::new(b"invalid.address", 12345);

    // Should fail because transport is not started
    assert_eq!(transport.send_message(&message, &invalid_remote), Result::NOT_CONNECTED);

    // Start transport and try again - should detect invalid endpoint
    assert_eq!(transport.start(), Result::SUCCESS);
    assert_eq!(transport.send_message(&message, &invalid_remote), Result::INVALID_ENDPOINT);
}

// Test multicast functionality
#[test]
fn multicast_support() {
    let transport = transport(&local_endpoint());
    let listener = TestUdpListener::new();
    transport.set_listener(Some(listener.clone()));

    // Start the transport first
    assert_eq!(transport.start(), Result::SUCCESS);

    // Now test multicast operations
    let result1 = transport.join_multicast_group(b"224.0.0.1");
    let result2 = transport.leave_multicast_group(b"224.0.0.1");

    // Should succeed since the functionality is implemented
    assert_eq!(result1, Result::SUCCESS);
    assert_eq!(result2, Result::SUCCESS);

    let _ = transport.stop();
}

/// TC_UDP_MC_E01. Tests REQ_TRANSPORT_011_E01.
///
/// A failed multicast join returns MULTICAST_ERROR with diagnostics.
///
/// injected_multicast_join_errno skips IP_ADD_MEMBERSHIP, so the failure does not depend
/// on whether the configured interface is assigned on this host.
#[test]
fn multicast_join_failure_is_reported_with_diagnostics() {
    let mut config = config();
    config.multicast_interface = b"203.0.113.1".to_vec();
    config.injected_multicast_join_errno = 99;

    let transport = transport_with(&local_endpoint(), &config);
    let listener = TestUdpListener::new();
    transport.set_listener(Some(listener.clone()));

    assert_eq!(transport.start(), Result::SUCCESS);
    assert_eq!(transport.join_multicast_group(b"239.255.255.251"), Result::MULTICAST_ERROR);

    let error = transport.last_multicast_error();
    assert!(error.is_some());
    let error = error.unwrap();
    assert_eq!(error.group_address, b"239.255.255.251");
    assert_eq!(error.interface_address, b"203.0.113.1");
    assert_eq!(error.system_error, 99);

    let _ = transport.stop();
}

/// TC_UDP_MC_E02. Tests REQ_TRANSPORT_011_E01.
///
/// A successful join clears previously recorded failure context.
#[test]
fn multicast_join_success_clears_diagnostics() {
    let transport = transport_with(&local_endpoint(), &config());
    let listener = TestUdpListener::new();
    transport.set_listener(Some(listener.clone()));

    assert_eq!(transport.start(), Result::SUCCESS);

    // Seed diagnostics with a leave of a group that was never joined.
    assert_eq!(transport.leave_multicast_group(b"224.0.0.1"), Result::MULTICAST_ERROR);
    assert!(transport.last_multicast_error().is_some());

    assert_eq!(transport.join_multicast_group(b"224.0.0.1"), Result::SUCCESS);
    assert!(transport.last_multicast_error().is_none());
    assert_eq!(transport.leave_multicast_group(b"224.0.0.1"), Result::SUCCESS);

    let _ = transport.stop();
}

// Test multicast address validation (per SOME/IP spec, valid range: 224.0.0.0 - 239.255.255.255)
#[test]
fn multicast_address_validation() {
    let transport = transport(&local_endpoint());
    let listener = TestUdpListener::new();
    transport.set_listener(Some(listener.clone()));

    assert_eq!(transport.start(), Result::SUCCESS);

    // Valid multicast addresses (224.0.0.0 - 239.255.255.255)
    assert_eq!(transport.join_multicast_group(b"224.0.0.1"), Result::SUCCESS);
    assert_eq!(transport.leave_multicast_group(b"224.0.0.1"), Result::SUCCESS);

    assert_eq!(transport.join_multicast_group(b"239.255.255.250"), Result::SUCCESS);
    assert_eq!(transport.leave_multicast_group(b"239.255.255.250"), Result::SUCCESS);

    // SOME/IP SD commonly uses 224.224.224.245
    assert_eq!(transport.join_multicast_group(b"224.224.224.245"), Result::SUCCESS);
    assert_eq!(transport.leave_multicast_group(b"224.224.224.245"), Result::SUCCESS);

    // Invalid multicast addresses (should fail)
    assert_eq!(transport.join_multicast_group(b"192.168.1.1"), Result::INVALID_ENDPOINT);
    assert_eq!(transport.join_multicast_group(b"255.255.255.255"), Result::INVALID_ENDPOINT);
    assert_eq!(transport.join_multicast_group(b"10.0.0.1"), Result::INVALID_ENDPOINT);

    let _ = transport.stop();
}

// Test multicast with custom TTL setting (per SOME/IP spec, TTL should be configurable)
#[test]
fn multicast_ttl_configuration() {
    let mut config = config();
    config.multicast_ttl = 16; // Non-default TTL value

    let transport = transport_with(&local_endpoint(), &config);
    let listener = TestUdpListener::new();
    transport.set_listener(Some(listener.clone()));

    assert_eq!(transport.start(), Result::SUCCESS);

    // Multicast should work with custom TTL
    assert_eq!(transport.join_multicast_group(b"224.0.0.1"), Result::SUCCESS);
    assert_eq!(transport.leave_multicast_group(b"224.0.0.1"), Result::SUCCESS);

    let _ = transport.stop();
}

// Test multicast with specific interface configuration
#[test]
fn multicast_interface_configuration() {
    let mut config = config();
    config.multicast_interface = b"127.0.0.1".to_vec(); // Use loopback for testing

    let transport = transport_with(&local_endpoint(), &config);
    let listener = TestUdpListener::new();
    transport.set_listener(Some(listener.clone()));

    assert_eq!(transport.start(), Result::SUCCESS);

    // Multicast should work with specific interface
    assert_eq!(transport.join_multicast_group(b"224.0.0.1"), Result::SUCCESS);
    assert_eq!(transport.leave_multicast_group(b"224.0.0.1"), Result::SUCCESS);

    let _ = transport.stop();
}

// Test SO_REUSEPORT option for multicast SD port sharing
#[test]
fn reuse_port_configuration() {
    let mut config = config();
    config.reuse_port = true;
    config.reuse_address = true;

    // Create first transport on a specific port
    let endpoint1 = Endpoint::new(b"127.0.0.1", 30490); // SOME/IP SD port
    let transport1 = transport_with(&endpoint1, &config);
    let listener1 = TestUdpListener::new();
    transport1.set_listener(Some(listener1.clone()));

    assert_eq!(transport1.start(), Result::SUCCESS);

    // Create second transport on the same port (should work with SO_REUSEPORT)
    let endpoint2 = Endpoint::new(b"127.0.0.1", 30490);
    let transport2 = transport_with(&endpoint2, &config);
    let listener2 = TestUdpListener::new();
    transport2.set_listener(Some(listener2.clone()));

    // With SO_REUSEPORT, both should be able to bind to the same port
    let result = transport2.start();
    assert_eq!(result, Result::SUCCESS);

    let _ = transport1.stop();
    let _ = transport2.stop();
}

// Test configuration validation
#[test]
fn configuration_validation() {
    let mut config = config();
    // Test various buffer sizes
    config.receive_buffer_size = 1024; // Minimum reasonable size
    config.send_buffer_size = 1024;
    let transport1 = transport_with(&local_endpoint(), &config);

    config.receive_buffer_size = 1048576; // 1MB - large but reasonable
    config.send_buffer_size = 1048576;
    let transport2 = transport_with(&local_endpoint(), &config);

    // Both should initialize successfully
    assert_eq!(transport1.start(), Result::SUCCESS);
    assert_eq!(transport2.start(), Result::SUCCESS);

    let _ = transport1.stop();
    let _ = transport2.stop();
}

// Test basic thread safety - start/stop from different threads
#[test]
fn basic_thread_safety() {
    let mut config = config();
    config.blocking = true;
    let transport = transport_with(&local_endpoint(), &config);
    let listener = TestUdpListener::new();
    transport.set_listener(Some(listener.clone()));

    // Test that we can start and stop the transport safely
    // This is a basic thread safety check
    assert_eq!(transport.start(), Result::SUCCESS);
    assert!(transport.is_running());

    // Multiple stop calls should be safe
    assert_eq!(transport.stop(), Result::SUCCESS);
    assert!(!transport.is_running());

    // Multiple stop calls should still be safe (idempotent)
    assert_eq!(transport.stop(), Result::SUCCESS);
}

// Test resource cleanup
#[test]
fn resource_cleanup() {
    {
        let listener = TestUdpListener::new();
        let transport = transport(&local_endpoint());
        transport.set_listener(Some(listener.clone()));

        assert_eq!(transport.start(), Result::SUCCESS);
        assert!(transport.is_running());
    }

    // Create another transport on same endpoint to verify cleanup
    let transport2 = transport(&local_endpoint());
    let listener2 = TestUdpListener::new();
    transport2.set_listener(Some(listener2.clone()));

    // Should be able to start on same endpoint after cleanup
    assert_eq!(transport2.start(), Result::SUCCESS);
    let _ = transport2.stop();
}

// Test message size limits per SOME/IP spec (1400 bytes payload recommended to avoid fragmentation)
#[test]
fn message_size_limit() {
    let mut config = config();
    config.max_message_size = 1400; // SOME/IP recommended max

    let sender = transport_with(&local_endpoint(), &config);
    let receiver = transport_with(&local_endpoint(), &config);

    let sender_listener = TestUdpListener::new();
    let receiver_listener = TestUdpListener::new();

    sender.set_listener(Some(sender_listener.clone()));
    receiver.set_listener(Some(receiver_listener.clone()));

    assert_eq!(sender.start(), Result::SUCCESS);
    assert_eq!(receiver.start(), Result::SUCCESS);

    let receiver_endpoint = receiver.get_local_endpoint();

    // Small message (well under 1400 bytes) - should work fine
    let mut small_message = Message::new();
    small_message.set_service_id(0x1234);
    small_message.set_method_id(0x5678);
    small_message.set_client_id(0x9ABC);
    small_message.set_session_id(0xDEF0);
    small_message.set_protocol_version(1);
    small_message.set_interface_version(1);
    small_message.set_message_type(MessageType::REQUEST);
    small_message.set_return_code(ReturnCode::E_OK);

    let small_payload = vec![0xAA_u8; 100]; // 100 bytes
    small_message.set_payload(small_payload);

    assert_eq!(sender.send_message(&small_message, &receiver_endpoint), Result::SUCCESS);

    // Wait for the message
    assert!(receiver_listener.wait_for_message(DEFAULT_WAIT));
    let received_messages = receiver_listener.received_messages();
    assert_eq!(received_messages.len(), 1);
    assert!(!received_messages[0].0.uses_tp(), "Small messages must be sent without the TP flag");

    let _ = sender.stop();
    let _ = receiver.stop();
}

// Test maximum message size (64KB limit for UDP)
#[test]
fn max_udp_payload_size() {
    let mut config = config();
    config.max_message_size = 0; // Disable size check to test raw UDP limit
    config.enable_tp = false; // This test is a single datagram, not TP segmentation

    let sender = transport_with(&local_endpoint(), &config);
    let receiver = transport_with(&local_endpoint(), &config);

    let sender_listener = TestUdpListener::new();
    let receiver_listener = TestUdpListener::new();

    sender.set_listener(Some(sender_listener.clone()));
    receiver.set_listener(Some(receiver_listener.clone()));

    assert_eq!(sender.start(), Result::SUCCESS);
    assert_eq!(receiver.start(), Result::SUCCESS);

    let receiver_endpoint = receiver.get_local_endpoint();

    // Large message (close to UDP max of 65507 bytes)
    let mut large_message = Message::new();
    large_message.set_service_id(0x1234);
    large_message.set_method_id(0x5678);
    large_message.set_client_id(0x9ABC);
    large_message.set_session_id(0xDEF1);
    large_message.set_protocol_version(1);
    large_message.set_interface_version(1);
    large_message.set_message_type(MessageType::REQUEST);
    large_message.set_return_code(ReturnCode::E_OK);

    // Create payload that fits within UDP max (accounting for SOME/IP header of 16 bytes)
    let large_payload = vec![0xBB_u8; 60000]; // ~60KB
    large_message.set_payload(large_payload);

    assert_eq!(sender.send_message(&large_message, &receiver_endpoint), Result::SUCCESS);

    // Wait for the message
    assert!(receiver_listener.wait_for_message(Duration::from_millis(2000)));
    let received_messages = receiver_listener.received_messages();
    assert_eq!(received_messages.len(), 1);

    // Verify payload was received correctly
    let (received_msg, _endpoint) = &received_messages[0];
    assert_eq!(received_msg.get_payload().len(), 60000);

    let _ = sender.stop();
    let _ = receiver.stop();
}

// Test multicast join/leave before transport started (should fail)
#[test]
fn multicast_before_start() {
    let transport = transport(&local_endpoint());
    let listener = TestUdpListener::new();
    transport.set_listener(Some(listener.clone()));

    // Multicast operations should fail when transport is not started
    assert_eq!(transport.join_multicast_group(b"224.0.0.1"), Result::NOT_CONNECTED);
    assert_eq!(transport.leave_multicast_group(b"224.0.0.1"), Result::NOT_CONNECTED);
}

// Test nPDU feature concept - multiple messages in quick succession
// Per SOME/IP spec, the UDP binding shall support transporting more than one message in a UDP
// packet
#[test]
fn multiple_messages_rapid_fire() {
    let mut config = config();
    config.blocking = true;
    let sender = transport_with(&local_endpoint(), &config);
    let receiver = transport_with(&local_endpoint(), &config);

    let sender_listener = TestUdpListener::new();
    let receiver_listener = TestUdpListener::new();

    sender.set_listener(Some(sender_listener.clone()));
    receiver.set_listener(Some(receiver_listener.clone()));

    assert_eq!(sender.start(), Result::SUCCESS);
    assert_eq!(receiver.start(), Result::SUCCESS);

    let receiver_endpoint = receiver.get_local_endpoint();

    // Send multiple messages rapidly
    const NUM_MESSAGES: usize = 10;
    for i in 0..NUM_MESSAGES {
        let mut message = Message::new();
        message.set_service_id(0x1234);
        message.set_method_id(0x5678);
        message.set_client_id(0x9ABC);
        message.set_session_id((i + 1) as u16);
        message.set_protocol_version(1);
        message.set_interface_version(1);
        message.set_message_type(MessageType::REQUEST);
        message.set_return_code(ReturnCode::E_OK);

        let payload = vec![i as u8];
        message.set_payload(payload);

        assert_eq!(sender.send_message(&message, &receiver_endpoint), Result::SUCCESS);
    }

    // Wait for all messages to be received
    thread::sleep(Duration::from_millis(500));

    // Should have received all messages
    let received_messages = receiver_listener.received_messages();
    assert_eq!(received_messages.len(), NUM_MESSAGES);

    // Verify session IDs are correct (in order)
    for (i, (received, _)) in received_messages.iter().enumerate() {
        assert_eq!(received.get_session_id(), (i + 1) as u16);
    }

    let _ = sender.stop();
    let _ = receiver.stop();
}

/// TC_UDP_E01. Tests REQ_TRANSPORT_001_E01.
///
/// Test UDP bind to already-used port.
#[test]
fn bind_to_used_port() {
    let config = config();
    // Bind first transport on ephemeral port
    let endpoint1 = Endpoint::new(b"127.0.0.1", 0);
    let first = transport_with(&endpoint1, &config);
    assert_eq!(first.start(), Result::SUCCESS);

    // Use the same port for the second transport with reuse disabled
    let bound_port = first.get_local_endpoint().get_port();
    let mut no_reuse_config = config.clone();
    no_reuse_config.reuse_address = false;
    no_reuse_config.reuse_port = false;
    let endpoint2 = Endpoint::new(b"127.0.0.1", bound_port);
    let second = transport_with(&endpoint2, &no_reuse_config);
    let start_result = second.start();
    assert_ne!(
        start_result,
        Result::SUCCESS,
        "Binding to an already-used port with reuse disabled should fail"
    );
    if start_result == Result::SUCCESS {
        let _ = second.stop();
    }

    let _ = first.stop();
}

/// TC_UDP_E02. Tests REQ_TRANSPORT_001_E02.
///
/// Test UDP send to invalid address.
#[test]
fn send_to_invalid_address() {
    let transport = transport_with(&local_endpoint(), &config());
    assert_eq!(transport.start(), Result::SUCCESS);

    let mut msg = Message::new();
    msg.set_service_id(0x1234);
    msg.set_method_id(0x0001);
    let payload: Vec<u8> = vec![0x01, 0x02, 0x03];
    msg.set_payload(payload);

    let invalid_endpoint = Endpoint::new(b"0.0.0.0", 0);
    let result = transport.send_message(&msg, &invalid_endpoint);
    assert_ne!(result, Result::SUCCESS, "Send to 0.0.0.0:0 should fail");

    let _ = transport.stop();
}

/// TC_UDP_E03. Tests REQ_TRANSPORT_001_E03.
///
/// Test UDP receive on unbound transport.
#[test]
fn receive_without_bind() {
    let transport = transport(&local_endpoint());
    assert!(!transport.is_running());

    // Attempting to receive on an unbound transport should return nullptr
    let received = transport.receive_message();
    assert!(received.is_none(), "Receive on unbound transport should return nullptr");
}

/// TC_UDP_E04. Tests REQ_TRANSPORT_006_E01.
///
/// Test UDP multicast with invalid group address.
#[test]
fn invalid_multicast_group() {
    let transport = transport_with(&local_endpoint(), &config());
    assert_eq!(transport.start(), Result::SUCCESS);

    let joined = transport.join_multicast_group(b"192.168.1.1");
    assert_ne!(joined, Result::SUCCESS, "Non-multicast address should be rejected");

    let _ = transport.stop();
}

/// TC_UDP_E05. Tests REQ_TRANSPORT_011_E01, REQ_TRANSPORT_011_E02.
///
/// Test UDP message size exceeding max UDP payload.
#[test]
fn message_exceeds_mtu() {
    let mut config = config();
    // Disable the configurable size check to test the raw UDP max-payload rejection
    config.max_message_size = 0;
    config.enable_tp = false;
    let transport = transport_with(&local_endpoint(), &config);
    assert_eq!(transport.start(), Result::SUCCESS);

    let mut msg = Message::new();
    msg.set_service_id(0x1234);
    msg.set_method_id(0x0001);
    let payload = vec![0xAA_u8; 65508];
    msg.set_payload(payload);

    let remote = Endpoint::new(b"127.0.0.1", 12345);
    let result = transport.send_message(&msg, &remote);
    assert_ne!(result, Result::SUCCESS, "Message exceeding UDP max payload should be rejected");

    let _ = transport.stop();
}

/// TC_UDP_LISTENER_QUEUE_RETENTION.
///
/// Listener-only mode must not retain messages in receive_queue_ (issue #269).
///
/// When set_listener() is used without a receive_message() consumer, the internal queue
/// must remain empty. Before the fix, every received datagram was enqueued AND dispatched
/// to the listener, causing unbounded queue growth (memory leak on POSIX, pool exhaustion
/// on FreeRTOS).
#[test]
fn listener_only_does_not_retain_queue_messages() {
    let mut config = config();
    config.blocking = true;
    let sender = transport_with(&local_endpoint(), &config);
    let receiver = transport_with(&local_endpoint(), &config);

    let sender_listener = TestUdpListener::new();
    let receiver_listener = TestUdpListener::new();

    sender.set_listener(Some(sender_listener.clone()));
    receiver.set_listener(Some(receiver_listener.clone()));

    assert_eq!(sender.start(), Result::SUCCESS);
    assert_eq!(receiver.start(), Result::SUCCESS);

    let receiver_endpoint = receiver.get_local_endpoint();

    const NUM_MESSAGES: usize = 5;
    for i in 0..NUM_MESSAGES {
        let mut message = Message::new();
        message.set_service_id(0x1234);
        message.set_method_id(0x5678);
        message.set_client_id(0x9ABC);
        message.set_session_id((i + 1) as u16);
        message.set_protocol_version(1);
        message.set_interface_version(1);
        message.set_message_type(MessageType::REQUEST);
        message.set_return_code(ReturnCode::E_OK);

        let payload = vec![i as u8];
        message.set_payload(payload);

        assert_eq!(sender.send_message(&message, &receiver_endpoint), Result::SUCCESS);
    }

    assert!(
        receiver_listener.wait_for_messages(NUM_MESSAGES, DEFAULT_WAIT),
        "Listener should have received all messages"
    );

    let queued = receiver.receive_message();
    assert!(queued.is_none(), "receive_queue_ must be empty in listener-only mode (issue #269)");

    let _ = sender.stop();
    let _ = receiver.stop();
}

/// TC_UDP_POLLING_STILL_WORKS.
///
/// Polling mode (no listener) must still deliver messages via receive_message().
#[test]
fn polling_mode_without_listener_works() {
    let mut config = config();
    config.blocking = true;
    let sender = transport_with(&local_endpoint(), &config);
    let receiver = transport_with(&local_endpoint(), &config);

    let sender_listener = TestUdpListener::new();
    sender.set_listener(Some(sender_listener.clone()));

    assert_eq!(sender.start(), Result::SUCCESS);
    assert_eq!(receiver.start(), Result::SUCCESS);

    let receiver_endpoint = receiver.get_local_endpoint();

    let mut message = Message::new();
    message.set_service_id(0x1234);
    message.set_method_id(0x5678);
    message.set_client_id(0x9ABC);
    message.set_session_id(0x0001);
    message.set_protocol_version(1);
    message.set_interface_version(1);
    message.set_message_type(MessageType::REQUEST);
    message.set_return_code(ReturnCode::E_OK);

    let payload: Vec<u8> = vec![0x01, 0x02, 0x03];
    message.set_payload(payload);

    assert_eq!(sender.send_message(&message, &receiver_endpoint), Result::SUCCESS);

    let mut received = None;
    let deadline = Instant::now() + Duration::from_millis(2000);
    while Instant::now() < deadline {
        received = receiver.receive_message();
        if received.is_some() {
            break;
        }
        thread::sleep(Duration::from_millis(10));
    }
    let received =
        received.expect("Polling mode must still enqueue messages when no listener is set");
    assert_eq!(received.get_service_id(), 0x1234);
    assert_eq!(received.get_session_id(), 0x0001);

    let _ = sender.stop();
    let _ = receiver.stop();
}

/// TC_UDP_RECEIVE_WITH_SENDER.
///
/// receive_message_with_sender() exposes the sender endpoint in polling mode.
#[test]
fn receive_message_with_sender_endpoint() {
    let mut config = config();
    config.blocking = true;
    let sender = transport_with(&local_endpoint(), &config);
    let receiver = transport_with(&local_endpoint(), &config);

    let sender_listener = TestUdpListener::new();
    sender.set_listener(Some(sender_listener.clone()));

    assert_eq!(sender.start(), Result::SUCCESS);
    assert_eq!(receiver.start(), Result::SUCCESS);

    let sender_endpoint = sender.get_local_endpoint();
    let receiver_endpoint = receiver.get_local_endpoint();

    let mut message = Message::new();
    message.set_service_id(0xAAAA);
    message.set_method_id(0xBBBB);
    message.set_client_id(0xCCCC);
    message.set_session_id(0x0001);
    message.set_protocol_version(1);
    message.set_interface_version(1);
    message.set_message_type(MessageType::REQUEST);
    message.set_return_code(ReturnCode::E_OK);

    let payload: Vec<u8> = vec![0x10, 0x20];
    message.set_payload(payload);

    assert_eq!(sender.send_message(&message, &receiver_endpoint), Result::SUCCESS);

    let mut received = None;
    let deadline = Instant::now() + Duration::from_millis(2000);
    while Instant::now() < deadline {
        received = receiver.receive_message_with_sender();
        if received.is_some() {
            break;
        }
        thread::sleep(Duration::from_millis(10));
    }
    assert!(received.is_some());
    let (received, actual_sender) = received.unwrap();
    assert_eq!(received.get_service_id(), 0xAAAA);
    assert_eq!(actual_sender.get_address(), sender_endpoint.get_address());
    assert_eq!(actual_sender.get_port(), sender_endpoint.get_port());

    let _ = sender.stop();
    let _ = receiver.stop();
}

/// TC_UDP_MODE_SWITCH.
///
/// Messages route correctly across no-listener → listener → cleared-listener transitions.
///
/// Phase 1: No listener set — messages are enqueued for polling.
/// Phase 2: Listener installed — new messages go to listener only; queue empty for new
///          traffic. Already-queued messages from phase 1 remain drainable via polling.
/// Phase 3: Listener cleared — messages enqueue again for polling.
#[test]
fn mode_switch_polling_to_listener_and_back() {
    let mut config = config();
    config.blocking = true;
    let sender = transport_with(&local_endpoint(), &config);
    let receiver = transport_with(&local_endpoint(), &config);

    let sender_listener = TestUdpListener::new();
    sender.set_listener(Some(sender_listener.clone()));

    assert_eq!(sender.start(), Result::SUCCESS);
    assert_eq!(receiver.start(), Result::SUCCESS);

    let receiver_endpoint = receiver.get_local_endpoint();

    let send_msg = |service_id: u16, session_id: u16| {
        let mut message = Message::new();
        message.set_service_id(service_id);
        message.set_method_id(0x0001);
        message.set_client_id(0x0001);
        message.set_session_id(session_id);
        message.set_protocol_version(1);
        message.set_interface_version(1);
        message.set_message_type(MessageType::REQUEST);
        message.set_return_code(ReturnCode::E_OK);
        assert_eq!(sender.send_message(&message, &receiver_endpoint), Result::SUCCESS);
    };

    let poll_until = || -> Option<MessagePtr> {
        let deadline = Instant::now() + Duration::from_millis(2000);
        while Instant::now() < deadline {
            let received = receiver.receive_message();
            if received.is_some() {
                return received;
            }
            thread::sleep(Duration::from_millis(10));
        }
        None
    };

    // --- Phase 1: polling mode (no listener on receiver) ---
    send_msg(0x1111, 0x0001);

    let polled = poll_until().expect("Phase 1: polling must receive the message");
    assert_eq!(polled.get_service_id(), 0x1111);

    // --- Phase 2: install listener ---
    let receiver_listener = TestUdpListener::new();
    receiver.set_listener(Some(receiver_listener.clone()));

    send_msg(0x2222, 0x0002);

    assert!(
        receiver_listener.wait_for_messages(1, DEFAULT_WAIT),
        "Phase 2: listener must receive the message"
    );
    {
        let msgs = receiver_listener.received_messages();
        assert_eq!(msgs[0].0.get_service_id(), 0x2222);
    }

    let stale = receiver.receive_message();
    assert!(stale.is_none(), "Phase 2: queue must be empty for new listener traffic");

    // --- Phase 3: clear listener → polling resumes ---
    receiver.set_listener(None);

    send_msg(0x3333, 0x0003);

    let polled3 = poll_until().expect("Phase 3: polling must resume after listener cleared");
    assert_eq!(polled3.get_service_id(), 0x3333);

    let _ = sender.stop();
    let _ = receiver.stop();
}

/// TC_UDP_QUEUED_BEFORE_LISTENER.
///
/// Messages already queued before listener installation remain drainable via polling.
///
/// Verifies that installing a listener does not discard or redirect messages that are
/// already sitting in receive_queue_. Two messages are sent before the listener is
/// installed; the first is polled to confirm the receive path is active, leaving the
/// second in the queue. After listener installation the pre-existing message must still
/// be returned by receive_message().
#[test]
fn queued_messages_preserved_when_listener_installed() {
    let mut config = config();
    config.blocking = true;
    let sender = transport_with(&local_endpoint(), &config);
    let receiver = transport_with(&local_endpoint(), &config);

    let sender_listener = TestUdpListener::new();
    sender.set_listener(Some(sender_listener.clone()));

    assert_eq!(sender.start(), Result::SUCCESS);
    assert_eq!(receiver.start(), Result::SUCCESS);

    let receiver_endpoint = receiver.get_local_endpoint();

    let make_msg = |service_id: u16, session_id: u16| {
        let mut m = Message::new();
        m.set_service_id(service_id);
        m.set_method_id(0x0001);
        m.set_client_id(0x0001);
        m.set_session_id(session_id);
        m.set_protocol_version(1);
        m.set_interface_version(1);
        m.set_message_type(MessageType::REQUEST);
        m.set_return_code(ReturnCode::E_OK);
        m
    };

    // Send two messages while no listener is installed (both should be queued)
    let msg1 = make_msg(0xBEEF, 0x0001);
    let msg2 = make_msg(0xCAFE, 0x0002);
    assert_eq!(sender.send_message(&msg1, &receiver_endpoint), Result::SUCCESS);
    assert_eq!(sender.send_message(&msg2, &receiver_endpoint), Result::SUCCESS);

    // Poll msg1 to confirm the receive path is active; msg2 should also
    // be enqueued by the time msg1 arrives (or shortly after).
    let poll_until = || -> Option<MessagePtr> {
        let dl = Instant::now() + Duration::from_millis(2000);
        while Instant::now() < dl {
            let m = receiver.receive_message();
            if m.is_some() {
                return m;
            }
            thread::sleep(Duration::from_millis(10));
        }
        None
    };

    let polled1 = poll_until().expect("First message must arrive in polling mode");
    assert_eq!(polled1.get_service_id(), 0xBEEF);

    // Brief wait to let the receive loop process msg2 into the queue
    thread::sleep(Duration::from_millis(100));

    // Install listener — msg2 is already queued and must survive
    let receiver_listener = TestUdpListener::new();
    receiver.set_listener(Some(receiver_listener.clone()));

    // Pre-existing queued message must still be drainable via polling
    let polled2 = receiver
        .receive_message()
        .expect("Pre-existing queued message must survive listener installation");
    assert_eq!(polled2.get_service_id(), 0xCAFE);

    // New traffic must go to the listener, not the queue
    let msg3 = make_msg(0xFACE, 0x0003);
    assert_eq!(sender.send_message(&msg3, &receiver_endpoint), Result::SUCCESS);
    assert!(
        receiver_listener.wait_for_messages(1, DEFAULT_WAIT),
        "New message must go to listener after installation"
    );
    {
        let msgs = receiver_listener.received_messages();
        assert_eq!(msgs[0].0.get_service_id(), 0xFACE);
    }

    let leaked = receiver.receive_message();
    assert!(leaked.is_none(), "Listener traffic must not also be enqueued");

    let _ = sender.stop();
    let _ = receiver.stop();
}

/// TC_UDP_TP_REASSEMBLY. Tests REQ_TP_090, REQ_TP_091, REQ_TP_078, feat_req_someiptp_785.
///
/// Large UDP payload is segmented and delivered as one message with TP flag cleared.
#[test]
fn tp_segments_and_reassembles_large_payload() {
    let mut config = config();
    config.enable_tp = true;
    config.tp_config.max_segment_size = 32; // TP chunk size, 16-byte aligned
    config.tp_config.max_message_size = 10000;
    // Budget is the serialized message. An 80-byte payload is 96 bytes on
    // the wire, which is past this ceiling, so it is segmented.
    config.max_message_size = Message::get_header_size() + 32;

    let sender = transport_with(&local_endpoint(), &config);
    let receiver = transport_with(&local_endpoint(), &config);

    let receiver_listener = TestUdpListener::new();
    receiver.set_listener(Some(receiver_listener.clone()));

    assert_eq!(sender.start(), Result::SUCCESS);
    assert_eq!(receiver.start(), Result::SUCCESS);

    let receiver_endpoint = receiver.get_local_endpoint();

    let mut large_message = Message::new();
    large_message.set_service_id(0x1234);
    large_message.set_method_id(0x5678);
    large_message.set_client_id(0x9ABC);
    large_message.set_session_id(0x0001);
    large_message.set_protocol_version(1);
    large_message.set_interface_version(1);
    large_message.set_message_type(MessageType::REQUEST);
    large_message.set_return_code(ReturnCode::E_OK);

    let mut payload = vec![0_u8; 80];
    for (i, byte) in payload.iter_mut().enumerate() {
        *byte = (i & 0xFF) as u8;
    }
    large_message.set_payload(payload.clone());

    assert_eq!(sender.send_message(&large_message, &receiver_endpoint), Result::SUCCESS);
    assert!(receiver_listener.wait_for_message(Duration::from_millis(2000)));
    let received_messages = receiver_listener.received_messages();
    assert_eq!(received_messages.len(), 1);

    let received = &received_messages[0].0;
    assert!(!received.uses_tp(), "Reassembled message must have TP flag cleared");
    assert_eq!(received.get_message_type(), MessageType::REQUEST);
    assert_eq!(received.get_payload().len(), payload.len());
    assert_eq!(received.get_payload(), &payload);
    assert_eq!(received.get_service_id(), 0x1234);
    assert_eq!(received.get_session_id(), 0x0001);

    let _ = sender.stop();
    let _ = receiver.stop();
}

/// TC_UDP_TP_SMALL_NO_FLAG. Tests REQ_TP_090.
///
/// Small UDP messages are not TP-flagged when enable_tp is true.
#[test]
fn small_message_not_tp_flagged() {
    let mut config = config();
    config.enable_tp = true;
    config.tp_config.max_segment_size = 32;

    let sender = transport_with(&local_endpoint(), &config);
    let receiver = transport_with(&local_endpoint(), &config);

    let receiver_listener = TestUdpListener::new();
    receiver.set_listener(Some(receiver_listener.clone()));

    assert_eq!(sender.start(), Result::SUCCESS);
    assert_eq!(receiver.start(), Result::SUCCESS);

    let mut small_msg = Message::new();
    small_msg.set_service_id(0x2222);
    small_msg.set_method_id(0x0001);
    small_msg.set_client_id(0x0001);
    small_msg.set_session_id(0x0001);
    small_msg.set_message_type(MessageType::REQUEST);
    small_msg.set_payload(vec![0x01, 0x02, 0x03]);

    assert_eq!(sender.send_message(&small_msg, &receiver.get_local_endpoint()), Result::SUCCESS);
    assert!(receiver_listener.wait_for_message(DEFAULT_WAIT));
    let received_messages = receiver_listener.received_messages();
    assert_eq!(received_messages.len(), 1);
    assert!(!received_messages[0].0.uses_tp());
    assert_eq!(received_messages[0].0.get_message_type(), MessageType::REQUEST);
    assert_eq!(received_messages[0].0.get_payload().len(), 3);

    let _ = sender.stop();
    let _ = receiver.stop();
}

fn protect_udp_message() -> Message {
    let mut message = Message::with_ids(
        MessageId::new(0x1234, 0x0007),
        RequestId::new(0x0001, 0x0002),
        MessageType::REQUEST,
        ReturnCode::E_OK,
    );
    message.set_payload(vec![0x0A, 0x0B, 0x0C, 0x0D]);
    let mut e2e_config = E2EConfig::new(0x0100);
    e2e_config.enable_freshness = false;
    let protection = E2EProtection::new();
    assert_eq!(protection.protect(&mut message, &e2e_config), Result::SUCCESS);
    message
}

fn udp_e2e_binding(policy: E2EReceivePolicy) -> E2EReceiveBinding {
    let mut binding = E2EReceiveBinding::default();
    binding.service_id = 0x1234;
    binding.method_id = 0x0007;
    binding.data_id = 0x0100;
    binding.policy = policy;
    binding.enable_freshness = false;
    binding
}

/// TC_UDP_E2E_001. Tests REQ_E2E_RECEIVE_001.
///
/// Stack-managed UDP receive validates the default layout and rejects a bad CRC.
#[test]
fn stack_managed_e2e_rejects_corruption() {
    let _lock = super::E2E_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let mut config = config();
    config.blocking = true;
    config.enable_tp = false;
    let sender = transport_with(&local_endpoint(), &config);

    let mut recv_config = config.clone();
    assert_eq!(
        recv_config.e2e_receive.add(&udp_e2e_binding(E2EReceivePolicy::STACK_MANAGED)),
        Result::SUCCESS
    );
    let receiver = transport_with(&local_endpoint(), &recv_config);

    let receiver_listener = TestUdpListener::new();
    receiver.set_listener(Some(receiver_listener.clone()));
    assert_eq!(sender.start(), Result::SUCCESS);
    assert_eq!(receiver.start(), Result::SUCCESS);

    let good = protect_udp_message();
    let payload = good.get_payload().clone();
    assert_eq!(sender.send_message(&good, &receiver.get_local_endpoint()), Result::SUCCESS);
    assert!(receiver_listener.wait_for_message(DEFAULT_WAIT));
    let received_messages = receiver_listener.received_messages();
    assert_eq!(received_messages.len(), 1);
    assert_eq!(received_messages[0].0.get_payload(), &payload);
    assert!(received_messages[0].0.has_e2e_header());
    assert!(receiver_listener.rejections().is_empty());

    let mut bad = protect_udp_message();
    let mut flipped = bad.get_payload().clone();
    flipped[0] ^= 0xFF;
    bad.set_payload(flipped);
    assert_eq!(sender.send_message(&bad, &receiver.get_local_endpoint()), Result::SUCCESS);
    assert!(receiver_listener.wait_for_rejection(DEFAULT_WAIT));
    let rejections = receiver_listener.rejections();
    assert_eq!(rejections.len(), 1);
    assert_eq!(rejections[0].stage, MessageRejectionStage::E2E_INTEGRITY);
    assert_eq!(rejections[0].result, Result::INVALID_ARGUMENT);
    assert_eq!(rejections[0].message_id.service_id, 0x1234);
    assert_eq!(rejections[0].message_id.method_id, 0x0007);
    assert_eq!(receiver_listener.received_messages().len(), 1);

    let _ = sender.stop();
    let _ = receiver.stop();
}

/// TC_UDP_E2E_002. Tests REQ_E2E_RECEIVE_001.
///
/// Application-managed UDP receive exposes a clean payload and E2E metadata.
#[test]
fn application_managed_e2e_exposes_metadata() {
    let _lock = super::E2E_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let mut config = config();
    config.blocking = true;
    config.enable_tp = false;
    let sender = transport_with(&local_endpoint(), &config);

    let mut recv_config = config.clone();
    assert_eq!(
        recv_config.e2e_receive.add(&udp_e2e_binding(E2EReceivePolicy::APPLICATION_MANAGED)),
        Result::SUCCESS
    );
    let receiver = transport_with(&local_endpoint(), &recv_config);

    let receiver_listener = TestUdpListener::new();
    receiver.set_listener(Some(receiver_listener.clone()));
    assert_eq!(sender.start(), Result::SUCCESS);
    assert_eq!(receiver.start(), Result::SUCCESS);

    let mut sent = protect_udp_message();
    let mut flipped = sent.get_payload().clone();
    let original = flipped.clone();
    flipped[0] ^= 0xFF;
    sent.set_payload(flipped.clone());
    assert_eq!(sender.send_message(&sent, &receiver.get_local_endpoint()), Result::SUCCESS);
    assert!(receiver_listener.wait_for_message(DEFAULT_WAIT));
    assert!(receiver_listener.rejections().is_empty());
    let received_messages = receiver_listener.received_messages();
    let received = &received_messages[0].0;
    assert_eq!(received.get_payload(), &flipped);
    assert_eq!(received.get_payload().len(), original.len());
    assert!(received.get_e2e_header().is_some());

    let mut e2e_config = E2EConfig::new(0x0100);
    e2e_config.enable_freshness = false;
    let protection = E2EProtection::new();
    assert_eq!(protection.validate(received, &e2e_config), Result::INVALID_ARGUMENT);

    let _ = sender.stop();
    let _ = receiver.stop();
}

/// TC_UDP_E2E_003. Tests REQ_E2E_RECEIVE_001, REQ_TRANSPORT_026.
///
/// A bound datagram shorter than the SOME/IP header reports wire IDs.
#[test]
fn bound_short_datagram_reports_wire_ids() {
    let mut config = config();
    config.blocking = true;
    config.enable_tp = false;
    let mut recv_config = config.clone();
    assert_eq!(
        recv_config.e2e_receive.add(&udp_e2e_binding(E2EReceivePolicy::STACK_MANAGED)),
        Result::SUCCESS
    );
    let receiver = transport_with(&local_endpoint(), &recv_config);
    let receiver_listener = TestUdpListener::new();
    receiver.set_listener(Some(receiver_listener.clone()));
    assert_eq!(receiver.start(), Result::SUCCESS);

    let socket = UdpSocket::bind("0.0.0.0:0");
    assert!(socket.is_ok());
    let socket = socket.unwrap();
    let dest = receiver.get_local_endpoint();

    // Twelve bytes stop try_deserialize before it writes Message IDs.
    let wire: Vec<u8> =
        vec![0x12, 0x34, 0x00, 0x07, 0x00, 0x00, 0x00, 0x04, 0x00, 0x11, 0x00, 0x22];
    assert_eq!(socket.send_to(&wire, ("127.0.0.1", dest.get_port())).ok(), Some(wire.len()));
    drop(socket);

    assert!(receiver_listener.wait_for_rejection(DEFAULT_WAIT));
    let rejections = receiver_listener.rejections();
    assert_eq!(rejections.len(), 1);
    let info = &rejections[0];
    assert_eq!(info.stage, MessageRejectionStage::DESERIALIZE);
    assert_eq!(info.result, Result::MALFORMED_MESSAGE);
    assert!(info.has_message_id);
    assert_eq!(info.message_id.service_id, 0x1234);
    assert_eq!(info.message_id.method_id, 0x0007);
    assert!(info.has_request_id);
    assert_eq!(info.request_id.client_id, 0x0011);
    assert_eq!(info.request_id.session_id, 0x0022);
    assert!(receiver_listener.received_messages().is_empty());

    let _ = receiver.stop();
}

const K_SOME_IP_HEADER_SIZE: usize = 16;
const K_APPLICATION_PAYLOAD: usize = 1400;
const K_SINGLE_DATAGRAM_SIZE: usize = K_SOME_IP_HEADER_SIZE + K_APPLICATION_PAYLOAD;

#[derive(Clone, Copy)]
struct CapturedDatagram {
    bytes: [u8; 2048],
    size: usize,
}

impl Default for CapturedDatagram {
    fn default() -> Self {
        Self { bytes: [0; 2048], size: 0 }
    }
}

/// The C++ `LoopbackPeer`: a socket of the test's own, bound to loopback.
struct LoopbackPeer {
    socket: Option<UdpSocket>,
    port: u16,
}

impl LoopbackPeer {
    fn new() -> Self {
        let Ok(socket) = UdpSocket::bind("127.0.0.1:0") else {
            return Self { socket: None, port: 0 };
        };
        let port = socket.local_addr().map_or(0, |addr| addr.port());
        Self { socket: Some(socket), port }
    }

    fn ok(&self) -> bool {
        self.socket.is_some() && self.port != 0
    }

    fn port(&self) -> u16 {
        self.port
    }

    fn capture(&self, out: &mut [CapturedDatagram; 8]) -> usize {
        let Some(socket) = &self.socket else {
            return 0;
        };
        let _ = socket.set_read_timeout(Some(Duration::from_millis(2000)));
        let mut count = 0;
        while count < out.len() {
            let mut buf = [0_u8; 2048];
            let got = match socket.recv_from(&mut buf) {
                Ok((got, _src)) => got,
                Err(error) if error.kind() == ErrorKind::Interrupted => continue,
                Err(_) => break,
            };
            out[count].size = got;
            out[count].bytes[..got].copy_from_slice(&buf[..got]);
            count += 1;
            let _ = socket.set_read_timeout(Some(Duration::from_millis(200)));
        }
        count
    }
}

fn message_with_payload(
    message_type: MessageType,
    session: u16,
    payload_size: usize,
    fill: u8,
) -> Message {
    let mut message = Message::with_ids(
        MessageId::new(0x1234, 0x0001),
        RequestId::new(0x00A1, session),
        message_type,
        ReturnCode::E_OK,
    );
    message.set_payload(vec![fill; payload_size]);
    message
}

fn read_be32(bytes: &[u8]) -> u32 {
    (u32::from(bytes[0]) << 24)
        | (u32::from(bytes[1]) << 16)
        | (u32::from(bytes[2]) << 8)
        | u32::from(bytes[3])
}

fn expect_one_unsegmented(datagram: &CapturedDatagram, message_type: MessageType, fill: u8) {
    assert_eq!(datagram.size, K_SINGLE_DATAGRAM_SIZE);
    assert_eq!(datagram.bytes[14], message_type.0);
    assert_eq!(datagram.bytes[14] & 0x20, 0);
    assert_eq!(read_be32(&datagram.bytes[4..]), 8 + K_APPLICATION_PAYLOAD as u32);
    assert_ne!(K_APPLICATION_PAYLOAD % 16, 0);
    let mut payload_ok = true;
    for i in 0..K_APPLICATION_PAYLOAD {
        if datagram.bytes[K_SOME_IP_HEADER_SIZE + i] != fill {
            payload_ok = false;
            break;
        }
    }
    assert!(payload_ok);
}

/// TC_UDP_TP_SINGLE_1400. Tests REQ_TP_090.
///
/// A 1400-byte request and a 1400-byte response are each one datagram.
#[test]
fn payload_of_1400_is_one_datagram() {
    let config = UdpTransportConfig::default();
    assert_eq!(config.max_message_size, DEFAULT_SINGLE_DATAGRAM_SIZE as usize);
    assert_eq!(config.max_message_size, K_SINGLE_DATAGRAM_SIZE);
    assert_eq!(config.tp_config.max_segment_size, DEFAULT_MAX_SEGMENT_PAYLOAD);
    assert_eq!(config.tp_config.max_single_datagram_size, DEFAULT_SINGLE_DATAGRAM_SIZE);
    assert!(config.enable_tp);

    let peer = LoopbackPeer::new();
    assert!(peer.ok());

    let sender = transport_with(&Endpoint::new(b"127.0.0.1", 0), &config);
    assert_eq!(sender.start(), Result::SUCCESS);
    let dest = Endpoint::new(b"127.0.0.1", peer.port());

    let request = message_with_payload(MessageType::REQUEST, 0x0001, K_APPLICATION_PAYLOAD, 0x11);
    assert_eq!(request.get_payload().len(), K_APPLICATION_PAYLOAD);
    assert_eq!(request.get_total_size(), K_SINGLE_DATAGRAM_SIZE);
    assert_eq!(sender.send_message(&request, &dest), Result::SUCCESS);

    let mut datagrams = [CapturedDatagram::default(); 8];
    let request_count = peer.capture(&mut datagrams);
    assert_eq!(request_count, 1);
    expect_one_unsegmented(&datagrams[0], MessageType::REQUEST, 0x11);

    let response = message_with_payload(MessageType::RESPONSE, 0x0001, K_APPLICATION_PAYLOAD, 0x22);
    assert_eq!(response.get_total_size(), K_SINGLE_DATAGRAM_SIZE);
    assert_eq!(sender.send_message(&response, &dest), Result::SUCCESS);

    let response_count = peer.capture(&mut datagrams);
    assert_eq!(response_count, 1);
    expect_one_unsegmented(&datagrams[0], MessageType::RESPONSE, 0x22);

    let _ = sender.stop();
}

/// TC_UDP_TP_PAST_BUDGET. Tests REQ_TP_090, REQ_TP_003.
///
/// A payload one byte past the UDP budget is segmented, and real segments stay aligned.
#[test]
fn payload_past_datagram_budget_is_segmented() {
    let mut config = UdpTransportConfig::default();
    config.enable_tp = true;
    assert_eq!(config.max_message_size, K_SINGLE_DATAGRAM_SIZE);

    let peer = LoopbackPeer::new();
    assert!(peer.ok());

    let sender = transport_with(&Endpoint::new(b"127.0.0.1", 0), &config);
    assert_eq!(sender.start(), Result::SUCCESS);

    const K_OVER_PAYLOAD: usize = K_APPLICATION_PAYLOAD + 1;
    let over = message_with_payload(MessageType::REQUEST, 0x0002, K_OVER_PAYLOAD, 0x33);
    assert_eq!(over.get_payload().len(), K_OVER_PAYLOAD);
    assert_eq!(over.get_total_size(), K_SINGLE_DATAGRAM_SIZE + 1);
    assert_eq!(
        sender.send_message(&over, &Endpoint::new(b"127.0.0.1", peer.port())),
        Result::SUCCESS
    );

    let mut datagrams = [CapturedDatagram::default(); 8];
    let count = peer.capture(&mut datagrams);
    assert!(count > 1);

    let mut application_bytes = 0;
    let mut saw_non_final = false;
    for (i, datagram) in datagrams.iter().enumerate().take(count) {
        assert!(datagram.size >= 20, "segment {i}");
        assert_eq!(datagram.bytes[14] & 0x20, 0x20, "segment {i} TP flag");
        let tp_header = read_be32(&datagram.bytes[16..]);
        let more = (tp_header & 0x01) != 0;
        let offset = (tp_header >> 4) * 16;
        let segment_payload = datagram.size - 20;
        application_bytes += segment_payload;
        if more {
            saw_non_final = true;
            assert_eq!(segment_payload % 16, 0, "non-final segment {i}");
            assert_eq!(segment_payload, DEFAULT_MAX_SEGMENT_PAYLOAD as usize);
        }
        if i == 0 {
            assert_eq!(offset, 0);
        }
    }
    assert!(saw_non_final);
    assert_eq!(application_bytes, K_OVER_PAYLOAD);

    let receiver = transport_with(&Endpoint::new(b"127.0.0.1", 0), &config);
    let listener = TestUdpListener::new();
    receiver.set_listener(Some(listener.clone()));
    assert_eq!(receiver.start(), Result::SUCCESS);
    assert_eq!(sender.send_message(&over, &receiver.get_local_endpoint()), Result::SUCCESS);
    assert!(listener.wait_for_message(Duration::from_millis(2000)));
    let received_messages = listener.received_messages();
    assert_eq!(received_messages.len(), 1);
    let received = &received_messages[0].0;
    assert!(!received.uses_tp());
    assert_eq!(received.get_message_type(), MessageType::REQUEST);
    assert_eq!(received.get_payload().len(), K_OVER_PAYLOAD);
    assert_eq!(received.get_payload(), over.get_payload());

    let _ = sender.stop();
    let _ = receiver.stop();
}

/// TC_UDP_TP_ZERO_BUDGET_RX. Tests REQ_TP_090.
///
/// max_message_size 0 still receives a datagram that fits the TP budget.
#[test]
fn zero_message_budget_receives_fitting_datagram() {
    let mut config = UdpTransportConfig::default();
    config.enable_tp = true;
    config.max_message_size = 0;
    config.tp_config.max_segment_size = 32;
    config.receive_buffer_size = 64;
    assert_eq!(config.tp_config.max_single_datagram_size, DEFAULT_SINGLE_DATAGRAM_SIZE);

    const K_PAYLOAD: usize = 80;
    let message = message_with_payload(MessageType::REQUEST, 0x0004, K_PAYLOAD, 0x44);
    assert!(message.get_total_size() > config.receive_buffer_size);
    assert!(message.get_total_size() <= config.tp_config.max_single_datagram_size as usize);

    let sender = transport_with(&Endpoint::new(b"127.0.0.1", 0), &config);
    let receiver = transport_with(&Endpoint::new(b"127.0.0.1", 0), &config);
    let listener = TestUdpListener::new();
    receiver.set_listener(Some(listener.clone()));
    assert_eq!(sender.start(), Result::SUCCESS);
    assert_eq!(receiver.start(), Result::SUCCESS);

    assert_eq!(sender.send_message(&message, &receiver.get_local_endpoint()), Result::SUCCESS);
    assert!(listener.wait_for_message(Duration::from_millis(2000)));
    let received_messages = listener.received_messages();
    assert_eq!(received_messages.len(), 1);
    let received = &received_messages[0].0;
    assert!(!received.uses_tp());
    assert_eq!(received.get_payload().len(), K_PAYLOAD);
    assert_eq!(received.get_payload(), message.get_payload());

    let _ = sender.stop();
    let _ = receiver.stop();
}
