// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// tests/test_event_driven_udp_transport.cpp. Every case there has a counterpart here. The
// C++ adapter and listeners are objects the transport borrows; here the transport shares
// them, so the mock adapter keeps its state behind a lock, and the listener of
// StopFromListenerDoesNotDeadlock reaches the transport through a weak pointer.
//
// The basic E2E profile's counters are one per process, and GoogleTest runs the cases one
// after another, so the case that protects a message holds E2E_TEST_LOCK.

// A config or a binding is default-constructed and then assigned field by field, as the
// C++ does.
#![allow(clippy::field_reassign_with_default)]

extern crate std;

use alloc::sync::{Arc, Weak};
use core::sync::atomic::{AtomicBool, AtomicI32, Ordering};
use core::time::Duration;
use std::sync::{Condvar, Mutex};
use std::vec;
use std::vec::Vec;

use opensomeip_common::Result;
use opensomeip_e2e::{E2EConfig, E2EProtection, E2EReceiveBinding, E2EReceivePolicy};
use opensomeip_someip::{Message, MessagePtr, MessageType, ReturnCode};

use crate::{
    Endpoint, EventDrivenUdpTransport, EventDrivenUdpTransportConfig, IMulticastTransport,
    ITransport, ITransportListener, IUdpSocketAdapter, MessageRejectionInfo, MessageRejectionStage,
    TransportProtocol, UdpReceiveCallback,
};

/// The default timeout of the C++ listener's wait helpers.
const DEFAULT_WAIT: Duration = Duration::from_millis(500);

struct ListenerState {
    received_messages: Vec<(MessagePtr, Endpoint)>,
    rejections: Vec<MessageRejectionInfo>,
    last_error: Result,
    error_count: i32,
}

/// The C++ `TestEventUdpListener`.
struct TestEventUdpListener {
    state: Mutex<ListenerState>,
    cv: Condvar,
}

impl ITransportListener for TestEventUdpListener {
    fn on_message_received(&self, message: MessagePtr, sender: &Endpoint) {
        self.state.lock().unwrap().received_messages.push((message, sender.clone()));
        self.cv.notify_one();
    }

    fn on_connection_lost(&self, _endpoint: &Endpoint) {}

    fn on_connection_established(&self, _endpoint: &Endpoint) {}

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

// No case calls message_method_id; it stays as the C++ listener has it.
#[allow(dead_code)]
impl TestEventUdpListener {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(ListenerState {
                received_messages: Vec::new(),
                rejections: Vec::new(),
                last_error: Result::SUCCESS,
                error_count: 0,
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

    fn wait_for_error(&self, timeout: Duration) -> bool {
        self.wait_until(timeout, |s| s.error_count > 0)
    }

    fn message_count(&self) -> usize {
        self.state.lock().unwrap().received_messages.len()
    }

    fn message_sender(&self, index: usize) -> Endpoint {
        self.state.lock().unwrap().received_messages[index].1.clone()
    }

    fn message_service_id(&self, index: usize) -> u16 {
        self.state.lock().unwrap().received_messages[index].0.get_service_id()
    }

    fn message_method_id(&self, index: usize) -> u16 {
        self.state.lock().unwrap().received_messages[index].0.get_method_id()
    }

    fn message_payload(&self, index: usize) -> Vec<u8> {
        self.state.lock().unwrap().received_messages[index].0.get_payload().clone()
    }

    fn message_has_e2e(&self, index: usize) -> bool {
        self.state.lock().unwrap().received_messages[index].0.has_e2e_header()
    }

    fn wait_for_rejection(&self, timeout: Duration) -> bool {
        self.wait_until(timeout, |s| !s.rejections.is_empty())
    }

    fn rejections(&self) -> Vec<MessageRejectionInfo> {
        self.state.lock().unwrap().rejections.clone()
    }

    /// The C++ `last_error_`.
    fn last_error(&self) -> Result {
        self.state.lock().unwrap().last_error
    }

    /// The C++ `error_count_`.
    fn error_count(&self) -> i32 {
        self.state.lock().unwrap().error_count
    }
}

struct MockUdpState {
    last_send_data: Vec<u8>,
    last_send_dest: Endpoint,
    joins: Vec<Vec<u8>>,
    leaves: Vec<Vec<u8>>,
    join_result: Result,
    leave_result: Result,
    open: bool,
    local: Endpoint,
    cb: Option<UdpReceiveCallback>,
    open_result: Result,
}

/// The C++ `MockUdpAdapter`. No lock is held while the receive callback runs, so the
/// callback can clear itself, as the C++ one can.
struct MockUdpAdapter {
    state: Mutex<MockUdpState>,
}

impl IUdpSocketAdapter for MockUdpAdapter {
    fn open(&self, local_endpoint: &Endpoint) -> Result {
        let mut state = self.state.lock().unwrap();
        if state.open_result != Result::SUCCESS {
            return state.open_result;
        }
        state.open = true;
        state.local = local_endpoint.clone();
        if state.local.get_port() == 0 {
            state.local.set_port(54321);
        }
        Result::SUCCESS
    }

    fn close(&self) {
        let _cb = {
            let mut state = self.state.lock().unwrap();
            state.open = false;
            state.cb.take()
        };
    }

    fn send(&self, data: &Vec<u8>, destination: &Endpoint) -> Result {
        let mut state = self.state.lock().unwrap();
        state.last_send_data = data.clone();
        state.last_send_dest = destination.clone();
        Result::SUCCESS
    }

    fn join_multicast(&self, multicast_address: &[u8], _interface_address: &[u8]) -> Result {
        let mut state = self.state.lock().unwrap();
        state.joins.push(multicast_address.to_vec());
        state.join_result
    }

    fn leave_multicast(&self, multicast_address: &[u8], _interface_address: &[u8]) -> Result {
        let mut state = self.state.lock().unwrap();
        state.leaves.push(multicast_address.to_vec());
        state.leave_result
    }

    fn set_receive_callback(&self, callback: Option<UdpReceiveCallback>) {
        let _previous = core::mem::replace(&mut self.state.lock().unwrap().cb, callback);
    }

    fn get_local_endpoint(&self) -> Endpoint {
        self.state.lock().unwrap().local.clone()
    }
}

impl MockUdpAdapter {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(MockUdpState {
                last_send_data: Vec::new(),
                last_send_dest: Endpoint::new(b"0.0.0.0", 0),
                joins: Vec::new(),
                leaves: Vec::new(),
                join_result: Result::SUCCESS,
                leave_result: Result::SUCCESS,
                open: false,
                local: Endpoint::new(b"127.0.0.1", 0),
                cb: None,
                open_result: Result::SUCCESS,
            }),
        })
    }

    fn set_open_result(&self, r: Result) {
        self.state.lock().unwrap().open_result = r;
    }

    /// The C++ test assigns `join_result_`.
    fn set_join_result(&self, r: Result) {
        self.state.lock().unwrap().join_result = r;
    }

    fn inject_receive(&self, data: &[u8], sender: &Endpoint) {
        let cb = self.state.lock().unwrap().cb.clone();
        if let Some(cb) = cb {
            cb(&data.to_vec(), sender);
        }
    }

    fn is_open(&self) -> bool {
        self.state.lock().unwrap().open
    }

    /// The C++ `last_send_data_`.
    fn last_send_data(&self) -> Vec<u8> {
        self.state.lock().unwrap().last_send_data.clone()
    }

    /// The C++ `last_send_dest_`.
    fn last_send_dest(&self) -> Endpoint {
        self.state.lock().unwrap().last_send_dest.clone()
    }

    /// The C++ `joins_`.
    fn joins(&self) -> Vec<Vec<u8>> {
        self.state.lock().unwrap().joins.clone()
    }

    /// The C++ `leaves_`.
    fn leaves(&self) -> Vec<Vec<u8>> {
        self.state.lock().unwrap().leaves.clone()
    }
}

/// The C++ two-argument constructor, for a local endpoint that is valid.
fn transport(adapter: &Arc<MockUdpAdapter>, local_endpoint: &Endpoint) -> EventDrivenUdpTransport {
    transport_with(adapter, local_endpoint, &EventDrivenUdpTransportConfig::default())
}

/// The C++ three-argument constructor, for a local endpoint that is valid.
fn transport_with(
    adapter: &Arc<MockUdpAdapter>,
    local_endpoint: &Endpoint,
    config: &EventDrivenUdpTransportConfig,
) -> EventDrivenUdpTransport {
    match EventDrivenUdpTransport::new(adapter.clone(), local_endpoint, config) {
        Ok(transport) => transport,
        Err(error) => panic!("EventDrivenUdpTransport::new failed: {error:?}"),
    }
}

fn make_sample_message() -> Message {
    let mut message = Message::new();
    message.set_service_id(0x1234);
    message.set_method_id(0x5678);
    message.set_client_id(0x9ABC);
    message.set_session_id(0xDEF0);
    message.set_protocol_version(1);
    message.set_interface_version(1);
    message.set_message_type(MessageType::REQUEST);
    message.set_return_code(ReturnCode::E_OK);
    message.set_payload(vec![0x01, 0x02, 0x03]);
    message
}

#[test]
fn construction_not_running() {
    let adapter = MockUdpAdapter::new();
    let local = Endpoint::new(b"127.0.0.1", 0);
    let transport = transport(&adapter, &local);

    assert!(!transport.is_running());
    assert!(!transport.is_connected());
    assert_eq!(transport.get_local_endpoint().get_address(), b"127.0.0.1");
}

#[test]
fn start_stop_lifecycle() {
    let adapter = MockUdpAdapter::new();
    let transport = transport(&adapter, &Endpoint::new(b"127.0.0.1", 0));

    assert_eq!(transport.start(), Result::SUCCESS);
    assert!(transport.is_running());
    assert!(transport.is_connected());
    assert!(adapter.is_open());
    assert_eq!(transport.get_local_endpoint().get_port(), 54321);

    assert_eq!(transport.stop(), Result::SUCCESS);
    assert!(!transport.is_running());
    assert!(!adapter.is_open());
}

#[test]
fn start_propagates_open_failure() {
    let adapter = MockUdpAdapter::new();
    adapter.set_open_result(Result::NETWORK_ERROR);
    let transport = transport(&adapter, &Endpoint::new(b"127.0.0.1", 30490));

    assert_eq!(transport.start(), Result::NETWORK_ERROR);
    assert!(!transport.is_running());
}

#[test]
fn send_forwards_to_adapter() {
    let adapter = MockUdpAdapter::new();
    let transport = transport(&adapter, &Endpoint::new(b"127.0.0.1", 0));
    assert_eq!(transport.start(), Result::SUCCESS);

    let msg = make_sample_message();
    let dest = Endpoint::new(b"127.0.0.1", 40000);
    assert_eq!(transport.send_message(&msg, &dest), Result::SUCCESS);

    assert_eq!(adapter.last_send_dest(), dest);
    let expected = msg.serialize();
    assert_eq!(adapter.last_send_data(), expected);

    let _ = transport.stop();
}

#[test]
fn receive_callback_notifies_listener() {
    let adapter = MockUdpAdapter::new();
    let transport = transport(&adapter, &Endpoint::new(b"127.0.0.1", 0));
    let listener = TestEventUdpListener::new();
    transport.set_listener(Some(listener.clone()));

    assert_eq!(transport.start(), Result::SUCCESS);

    let sent = make_sample_message();
    let raw = sent.serialize();
    let sender = Endpoint::with_protocol(b"10.0.0.5", 5000, TransportProtocol::UDP);
    adapter.inject_receive(&raw, &sender);

    assert!(listener.wait_for_message(DEFAULT_WAIT));
    assert_eq!(listener.message_count(), 1);
    assert_eq!(listener.message_sender(0), sender);
    assert_eq!(listener.message_service_id(0), sent.get_service_id());

    let queued = transport.receive_message();
    assert!(queued.is_none());

    let _ = transport.stop();
}

#[test]
fn malformed_datagram_invokes_on_error() {
    let adapter = MockUdpAdapter::new();
    let transport = transport(&adapter, &Endpoint::new(b"127.0.0.1", 0));
    let listener = TestEventUdpListener::new();
    transport.set_listener(Some(listener.clone()));

    assert_eq!(transport.start(), Result::SUCCESS);

    adapter.inject_receive(&[0x00, 0x01], &Endpoint::new(b"127.0.0.1", 1234));

    assert!(listener.wait_for_error(DEFAULT_WAIT));
    assert_eq!(listener.last_error(), Result::INVALID_MESSAGE);

    let _ = transport.stop();
}

#[test]
fn multicast_join_leave() {
    let adapter = MockUdpAdapter::new();
    let transport = transport(&adapter, &Endpoint::new(b"127.0.0.1", 0));
    assert_eq!(transport.start(), Result::SUCCESS);

    assert_eq!(transport.join_multicast_group(b"224.0.0.251"), Result::SUCCESS);
    assert_eq!(transport.leave_multicast_group(b"224.0.0.251"), Result::SUCCESS);
    assert_eq!(adapter.joins().len(), 1);
    assert_eq!(adapter.leaves().len(), 1);
    assert_eq!(adapter.joins()[0], b"224.0.0.251");
    assert_eq!(adapter.leaves()[0], b"224.0.0.251");

    let _ = transport.stop();
}

/// Tests REQ_TRANSPORT_011_E01.
///
/// Adapter MULTICAST_ERROR is propagated, not rewritten as success
#[test]
fn multicast_join_failure_propagates() {
    let adapter = MockUdpAdapter::new();
    adapter.set_join_result(Result::MULTICAST_ERROR);
    let transport = transport(&adapter, &Endpoint::new(b"127.0.0.1", 0));
    assert_eq!(transport.start(), Result::SUCCESS);

    assert_eq!(transport.join_multicast_group(b"224.0.0.251"), Result::MULTICAST_ERROR);
    assert_eq!(adapter.joins().len(), 1);

    let _ = transport.stop();
}

#[test]
fn connect_multicast_udp_joins_adapter() {
    let adapter = MockUdpAdapter::new();
    let transport = transport(&adapter, &Endpoint::new(b"127.0.0.1", 0));
    assert_eq!(transport.start(), Result::SUCCESS);

    let mc = Endpoint::with_protocol(b"239.0.0.1", 30490, TransportProtocol::MULTICAST_UDP);
    assert_eq!(transport.connect(&mc), Result::SUCCESS);
    assert_eq!(adapter.joins().len(), 1);
    assert_eq!(adapter.joins()[0], b"239.0.0.1");

    let _ = transport.stop();
}

#[test]
fn stop_clears_receive_callback() {
    let adapter = MockUdpAdapter::new();
    let transport = transport(&adapter, &Endpoint::new(b"127.0.0.1", 0));
    let listener = TestEventUdpListener::new();
    transport.set_listener(Some(listener.clone()));

    assert_eq!(transport.start(), Result::SUCCESS);
    let _ = transport.stop();

    let sent = make_sample_message();
    adapter.inject_receive(&sent.serialize(), &Endpoint::new(b"127.0.0.1", 1));

    assert!(!listener.wait_for_message(Duration::from_millis(50)));
}

#[test]
fn multicast_before_start() {
    let adapter = MockUdpAdapter::new();
    let transport = transport(&adapter, &Endpoint::new(b"127.0.0.1", 0));

    assert_eq!(transport.join_multicast_group(b"224.0.0.1"), Result::NOT_CONNECTED);
    assert_eq!(transport.leave_multicast_group(b"224.0.0.1"), Result::NOT_CONNECTED);
    assert_eq!(
        transport.connect(&Endpoint::with_protocol(
            b"224.0.0.1",
            30490,
            TransportProtocol::MULTICAST_UDP
        )),
        Result::NOT_CONNECTED
    );
    assert!(adapter.joins().is_empty());
    assert!(adapter.leaves().is_empty());
}

/// The C++ `StoppingListener` of StopFromListenerDoesNotDeadlock.
struct StoppingListener {
    transport: Weak<EventDrivenUdpTransport>,
    messages: AtomicI32,
    stopped: AtomicBool,
    stop_result: Mutex<Result>,
}

impl ITransportListener for StoppingListener {
    fn on_message_received(&self, _message: MessagePtr, _sender: &Endpoint) {
        self.messages.fetch_add(1, Ordering::SeqCst);
        if let Some(transport) = self.transport.upgrade() {
            let stop_result = transport.stop();
            *self.stop_result.lock().unwrap() = stop_result;
            self.stopped.store(true, Ordering::SeqCst);
        }
    }

    fn on_connection_lost(&self, _endpoint: &Endpoint) {}
    fn on_connection_established(&self, _endpoint: &Endpoint) {}
    fn on_error(&self, _error: Result) {}
}

/// Listener may call stop() from on_message_received without deadlocking.
///
/// Assumption: the adapter is single-threaded (callbacks are not concurrent) and
/// clearing the receive callback from inside the active callback returns without
/// waiting for that same callback to finish (see IUdpSocketAdapter quiescence).
#[test]
fn stop_from_listener_does_not_deadlock() {
    let adapter = MockUdpAdapter::new();
    let transport = Arc::new(transport(&adapter, &Endpoint::new(b"127.0.0.1", 0)));

    let listener = Arc::new(StoppingListener {
        transport: Arc::downgrade(&transport),
        messages: AtomicI32::new(0),
        stopped: AtomicBool::new(false),
        stop_result: Mutex::new(Result::SUCCESS),
    });

    transport.set_listener(Some(listener.clone()));
    assert_eq!(transport.start(), Result::SUCCESS);

    adapter.inject_receive(&make_sample_message().serialize(), &Endpoint::new(b"10.0.0.5", 5000));

    assert_eq!(listener.messages.load(Ordering::SeqCst), 1);
    assert!(listener.stopped.load(Ordering::SeqCst));
    assert_eq!(*listener.stop_result.lock().unwrap(), Result::SUCCESS);
    assert!(!transport.is_running());
}

#[test]
fn stack_managed_e2e_rejects_corruption() {
    let _lock = super::E2E_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let adapter = MockUdpAdapter::new();
    let mut cfg = EventDrivenUdpTransportConfig::default();
    let mut binding = E2EReceiveBinding::default();
    binding.service_id = 0x1234;
    binding.method_id = 0x5678;
    binding.data_id = 0x0100;
    binding.policy = E2EReceivePolicy::STACK_MANAGED;
    binding.enable_freshness = false;
    assert_eq!(cfg.e2e_receive.add(&binding), Result::SUCCESS);

    let transport = transport_with(&adapter, &Endpoint::new(b"127.0.0.1", 0), &cfg);
    let listener = TestEventUdpListener::new();
    transport.set_listener(Some(listener.clone()));
    assert_eq!(transport.start(), Result::SUCCESS);

    let mut sent = make_sample_message();
    let mut e2e_config = E2EConfig::new(0x0100);
    e2e_config.enable_freshness = false;
    let protection = E2EProtection::new();
    assert_eq!(protection.protect(&mut sent, &e2e_config), Result::SUCCESS);
    let payload = sent.get_payload().clone();
    adapter.inject_receive(&sent.serialize(), &Endpoint::new(b"10.0.0.5", 5000));
    assert!(listener.wait_for_message(DEFAULT_WAIT));
    assert_eq!(listener.message_payload(0), payload);
    assert!(listener.message_has_e2e(0));
    assert_eq!(listener.error_count(), 0);

    let mut flipped = sent.get_payload().clone();
    flipped[0] ^= 0xFF;
    sent.set_payload(flipped);
    adapter.inject_receive(&sent.serialize(), &Endpoint::new(b"10.0.0.5", 5000));
    assert!(listener.wait_for_rejection(DEFAULT_WAIT));
    assert_eq!(listener.rejections().len(), 1);
    assert_eq!(listener.rejections()[0].stage, MessageRejectionStage::E2E_INTEGRITY);
    assert_eq!(listener.rejections()[0].message_id.service_id, 0x1234);
    assert_eq!(listener.rejections()[0].message_id.method_id, 0x5678);
    assert_eq!(listener.message_count(), 1);

    let _ = transport.stop();
}

/// TC_ED_UDP_E2E_002. Tests REQ_E2E_RECEIVE_001, REQ_TRANSPORT_026.
///
/// A bound datagram shorter than the SOME/IP header reports wire IDs.
#[test]
fn bound_short_datagram_reports_wire_ids() {
    let adapter = MockUdpAdapter::new();
    let mut cfg = EventDrivenUdpTransportConfig::default();
    let mut binding = E2EReceiveBinding::default();
    binding.service_id = 0x1234;
    binding.method_id = 0x5678;
    binding.policy = E2EReceivePolicy::STACK_MANAGED;
    assert_eq!(cfg.e2e_receive.add(&binding), Result::SUCCESS);

    let transport = transport_with(&adapter, &Endpoint::new(b"127.0.0.1", 0), &cfg);
    let listener = TestEventUdpListener::new();
    transport.set_listener(Some(listener.clone()));
    assert_eq!(transport.start(), Result::SUCCESS);

    // Twelve bytes stop try_deserialize before it writes Message IDs.
    adapter.inject_receive(
        &[0x12, 0x34, 0x56, 0x78, 0x00, 0x00, 0x00, 0x04, 0x00, 0x11, 0x00, 0x22],
        &Endpoint::new(b"10.0.0.5", 5000),
    );
    assert!(listener.wait_for_rejection(DEFAULT_WAIT));
    let rejections = listener.rejections();
    assert_eq!(rejections.len(), 1);
    let info = &rejections[0];
    assert_eq!(info.stage, MessageRejectionStage::DESERIALIZE);
    assert_eq!(info.result, Result::MALFORMED_MESSAGE);
    assert!(info.has_message_id);
    assert_eq!(info.message_id.service_id, 0x1234);
    assert_eq!(info.message_id.method_id, 0x5678);
    assert!(info.has_request_id);
    assert_eq!(info.request_id.client_id, 0x0011);
    assert_eq!(info.request_id.session_id, 0x0022);
    assert_eq!(listener.message_count(), 0);

    let _ = transport.stop();
}
