// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// tests/test_event_driven_tcp_transport.cpp. Every case there has a counterpart here. The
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
use opensomeip_someip::{Message, MessageId, MessagePtr, MessageType, RequestId, ReturnCode};

use crate::{
    Endpoint, EventDrivenTcpTransport, EventDrivenTcpTransportConfig, ITcpSocketAdapter,
    ITransport, ITransportListener, MessageRejectionInfo, MessageRejectionStage,
    TcpConnectedCallback, TcpDisconnectedCallback, TcpReceiveCallback, TransportProtocol,
};

/// The default timeout of the C++ listeners' wait helpers.
const DEFAULT_WAIT: Duration = Duration::from_millis(500);

// No case reads the endpoints the connection callbacks keep; they stay as the C++ listener
// has them.
#[allow(dead_code)]
struct ListenerState {
    received_messages: Vec<(MessagePtr, Endpoint)>,
    rejections: Vec<MessageRejectionInfo>,
    connection_established_count: i32,
    connection_lost_count: i32,
    last_error: Result,
    error_count: i32,
    established_endpoint: Endpoint,
    lost_endpoint: Endpoint,
}

/// The C++ `TestEventTcpListener`.
struct TestEventTcpListener {
    state: Mutex<ListenerState>,
    cv: Condvar,
}

impl ITransportListener for TestEventTcpListener {
    fn on_message_received(&self, message: MessagePtr, sender: &Endpoint) {
        self.state.lock().unwrap().received_messages.push((message, sender.clone()));
        self.cv.notify_one();
    }

    fn on_connection_lost(&self, endpoint: &Endpoint) {
        let mut state = self.state.lock().unwrap();
        state.lost_endpoint = endpoint.clone();
        state.connection_lost_count += 1;
        self.cv.notify_one();
    }

    fn on_connection_established(&self, endpoint: &Endpoint) {
        let mut state = self.state.lock().unwrap();
        state.established_endpoint = endpoint.clone();
        state.connection_established_count += 1;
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

impl TestEventTcpListener {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(ListenerState {
                received_messages: Vec::new(),
                rejections: Vec::new(),
                connection_established_count: 0,
                connection_lost_count: 0,
                last_error: Result::SUCCESS,
                error_count: 0,
                established_endpoint: Endpoint::new(b"0.0.0.0", 0),
                lost_endpoint: Endpoint::new(b"0.0.0.0", 0),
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

    fn wait_for_messages(&self, count: usize, timeout: Duration) -> bool {
        self.wait_until(timeout, |s| s.received_messages.len() >= count)
    }

    fn wait_for_error(&self, timeout: Duration) -> bool {
        self.wait_until(timeout, |s| s.error_count > 0)
    }

    fn wait_for_rejection(&self, timeout: Duration) -> bool {
        self.wait_until(timeout, |s| !s.rejections.is_empty())
    }

    fn wait_for_connection(&self, timeout: Duration) -> bool {
        self.wait_until(timeout, |s| s.connection_established_count > 0)
    }

    fn wait_for_disconnect(&self, timeout: Duration) -> bool {
        self.wait_until(timeout, |s| s.connection_lost_count > 0)
    }

    fn message_count(&self) -> usize {
        self.state.lock().unwrap().received_messages.len()
    }

    fn message_service_id(&self, index: usize) -> u16 {
        self.state.lock().unwrap().received_messages[index].0.get_service_id()
    }

    fn message_session_id(&self, index: usize) -> u16 {
        self.state.lock().unwrap().received_messages[index].0.get_session_id()
    }

    fn message_payload(&self, index: usize) -> Vec<u8> {
        self.state.lock().unwrap().received_messages[index].0.get_payload().clone()
    }

    fn message_has_e2e(&self, index: usize) -> bool {
        self.state.lock().unwrap().received_messages[index].0.has_e2e_header()
    }

    fn message_at(&self, index: usize) -> MessagePtr {
        self.state.lock().unwrap().received_messages[index].0.clone()
    }

    fn rejection_count(&self) -> usize {
        self.state.lock().unwrap().rejections.len()
    }

    fn last_rejection_result(&self) -> Result {
        self.state.lock().unwrap().rejections.last().map_or(Result::SUCCESS, |info| info.result)
    }

    fn last_rejection_stage(&self) -> MessageRejectionStage {
        let state = self.state.lock().unwrap();
        state.rejections.last().map_or(MessageRejectionStage::DESERIALIZE, |info| info.stage)
    }

    /// The C++ `connection_established_count_`.
    fn connection_established_count(&self) -> i32 {
        self.state.lock().unwrap().connection_established_count
    }

    /// The C++ `connection_lost_count_`.
    fn connection_lost_count(&self) -> i32 {
        self.state.lock().unwrap().connection_lost_count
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

// No case reads the remote the adapter keeps; it stays as the C++ adapter has it.
#[allow(dead_code)]
struct MockTcpState {
    last_send_data: Vec<u8>,
    open: bool,
    connected: bool,
    listening: bool,
    pending_connection: bool,
    local: Endpoint,
    remote: Endpoint,
    pending_remote: Endpoint,
    receive_cb: Option<TcpReceiveCallback>,
    connected_cb: Option<TcpConnectedCallback>,
    disconnected_cb: Option<TcpDisconnectedCallback>,
    open_result: Result,
    connect_result: Result,
}

/// The C++ `MockTcpAdapter`. No lock is held while a callback runs, so the callback can
/// clear itself, as the C++ one can.
struct MockTcpAdapter {
    state: Mutex<MockTcpState>,
}

impl ITcpSocketAdapter for MockTcpAdapter {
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
        let _callbacks = {
            let mut state = self.state.lock().unwrap();
            state.open = false;
            state.connected = false;
            (state.receive_cb.take(), state.connected_cb.take(), state.disconnected_cb.take())
        };
    }

    fn listen(&self, _backlog: i32) -> Result {
        let mut state = self.state.lock().unwrap();
        if !state.open {
            return Result::INVALID_STATE;
        }
        state.listening = true;
        Result::SUCCESS
    }

    fn connect(&self, remote_endpoint: &Endpoint) -> Result {
        let connected_cb = {
            let mut state = self.state.lock().unwrap();
            if state.connect_result != Result::SUCCESS {
                return state.connect_result;
            }
            state.connected = true;
            state.remote = remote_endpoint.clone();
            state.connected_cb.clone()
        };
        if let Some(connected_cb) = connected_cb {
            connected_cb(remote_endpoint);
        }
        Result::SUCCESS
    }

    fn accept(&self) -> core::result::Result<Endpoint, Result> {
        let mut state = self.state.lock().unwrap();
        if !state.listening {
            return Err(Result::INVALID_STATE);
        }
        if !state.pending_connection {
            return Err(Result::TIMEOUT);
        }
        state.connected = true;
        state.pending_connection = false;
        Ok(state.pending_remote.clone())
    }

    fn send(&self, data: &Vec<u8>) -> Result {
        let mut state = self.state.lock().unwrap();
        if !state.connected {
            return Result::NOT_CONNECTED;
        }
        state.last_send_data = data.clone();
        Result::SUCCESS
    }

    fn set_receive_callback(&self, callback: Option<TcpReceiveCallback>) {
        let _previous = core::mem::replace(&mut self.state.lock().unwrap().receive_cb, callback);
    }

    fn set_connected_callback(&self, callback: Option<TcpConnectedCallback>) {
        let _previous = core::mem::replace(&mut self.state.lock().unwrap().connected_cb, callback);
    }

    fn set_disconnected_callback(&self, callback: Option<TcpDisconnectedCallback>) {
        let _previous =
            core::mem::replace(&mut self.state.lock().unwrap().disconnected_cb, callback);
    }

    fn get_local_endpoint(&self) -> Endpoint {
        self.state.lock().unwrap().local.clone()
    }

    fn is_connected(&self) -> bool {
        self.state.lock().unwrap().connected
    }
}

// No case calls set_connect_result or is_open; they stay as the C++ adapter has them.
#[allow(dead_code)]
impl MockTcpAdapter {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(MockTcpState {
                last_send_data: Vec::new(),
                open: false,
                connected: false,
                listening: false,
                pending_connection: false,
                local: Endpoint::new(b"127.0.0.1", 0),
                remote: Endpoint::new(b"0.0.0.0", 0),
                pending_remote: Endpoint::new(b"0.0.0.0", 0),
                receive_cb: None,
                connected_cb: None,
                disconnected_cb: None,
                open_result: Result::SUCCESS,
                connect_result: Result::SUCCESS,
            }),
        })
    }

    fn inject_receive(&self, data: &[u8]) {
        let receive_cb = self.state.lock().unwrap().receive_cb.clone();
        if let Some(receive_cb) = receive_cb {
            receive_cb(&data.to_vec());
        }
    }

    fn inject_connected(&self, remote: &Endpoint) {
        let connected_cb = {
            let mut state = self.state.lock().unwrap();
            state.connected = true;
            state.remote = remote.clone();
            state.connected_cb.clone()
        };
        if let Some(connected_cb) = connected_cb {
            connected_cb(remote);
        }
    }

    fn inject_disconnected(&self) {
        let disconnected_cb = {
            let mut state = self.state.lock().unwrap();
            state.connected = false;
            state.disconnected_cb.clone()
        };
        if let Some(disconnected_cb) = disconnected_cb {
            disconnected_cb();
        }
    }

    fn set_open_result(&self, r: Result) {
        self.state.lock().unwrap().open_result = r;
    }

    fn set_connect_result(&self, r: Result) {
        self.state.lock().unwrap().connect_result = r;
    }

    fn stage_pending_connection(&self, remote: &Endpoint) {
        let mut state = self.state.lock().unwrap();
        state.pending_connection = true;
        state.pending_remote = remote.clone();
    }

    fn is_open(&self) -> bool {
        self.state.lock().unwrap().open
    }

    /// The C++ `last_send_data_`.
    fn last_send_data(&self) -> Vec<u8> {
        self.state.lock().unwrap().last_send_data.clone()
    }
}

/// The C++ one-argument constructor.
fn transport(adapter: &Arc<MockTcpAdapter>) -> EventDrivenTcpTransport {
    transport_with(adapter, &EventDrivenTcpTransportConfig::default())
}

/// The C++ two-argument constructor.
fn transport_with(
    adapter: &Arc<MockTcpAdapter>,
    config: &EventDrivenTcpTransportConfig,
) -> EventDrivenTcpTransport {
    EventDrivenTcpTransport::new(adapter.clone(), config)
}

/// The C++ `make_tcp_sample_message`, whose arguments default to 0x1234 and 0xDEF0.
fn make_tcp_sample_message(service_id: u16, session_id: u16) -> Message {
    let mut message = Message::new();
    message.set_service_id(service_id);
    message.set_method_id(0x5678);
    message.set_client_id(0x9ABC);
    message.set_session_id(session_id);
    message.set_protocol_version(1);
    message.set_interface_version(1);
    message.set_message_type(MessageType::REQUEST);
    message.set_return_code(ReturnCode::E_OK);
    message.set_payload(vec![0x01, 0x02, 0x03]);
    message
}

/// `make_tcp_sample_message()` with its default arguments.
fn make_tcp_sample_message_default() -> Message {
    make_tcp_sample_message(0x1234, 0xDEF0)
}

fn concatenate_frames(messages: &[Message]) -> Vec<u8> {
    let mut combined = Vec::new();
    for message in messages {
        let raw = message.serialize();
        combined.extend_from_slice(&raw);
    }
    combined
}

#[test]
fn construction_not_running() {
    let adapter = MockTcpAdapter::new();
    let transport = transport(&adapter);

    assert!(!transport.is_running());
    assert!(!transport.is_connected());
}

#[test]
fn initialize_and_start() {
    let adapter = MockTcpAdapter::new();
    let transport = transport(&adapter);

    let local = Endpoint::with_protocol(b"127.0.0.1", 30490, TransportProtocol::TCP);
    assert_eq!(transport.initialize(&local), Result::SUCCESS);
    assert_eq!(transport.start(), Result::SUCCESS);
    assert!(transport.is_running());
    assert_eq!(transport.get_local_endpoint().get_port(), 30490);

    let _ = transport.stop();
    assert!(!transport.is_running());
}

#[test]
fn start_without_initialize_fails() {
    let adapter = MockTcpAdapter::new();
    let transport = transport(&adapter);

    assert_eq!(transport.start(), Result::NOT_INITIALIZED);
    assert!(!transport.is_running());
}

#[test]
fn initialize_propagates_open_failure() {
    let adapter = MockTcpAdapter::new();
    adapter.set_open_result(Result::NETWORK_ERROR);
    let transport = transport(&adapter);

    assert_eq!(transport.initialize(&Endpoint::new(b"127.0.0.1", 30490)), Result::NETWORK_ERROR);
}

#[test]
fn double_initialize_fails() {
    let adapter = MockTcpAdapter::new();
    let transport = transport(&adapter);

    assert_eq!(transport.initialize(&Endpoint::new(b"127.0.0.1", 0)), Result::SUCCESS);
    assert_eq!(transport.initialize(&Endpoint::new(b"127.0.0.1", 0)), Result::INVALID_STATE);
}

#[test]
fn connect_callback_notifies_listener() {
    let adapter = MockTcpAdapter::new();
    let transport = transport(&adapter);
    let listener = TestEventTcpListener::new();
    transport.set_listener(Some(listener.clone()));

    assert_eq!(transport.initialize(&Endpoint::new(b"127.0.0.1", 0)), Result::SUCCESS);
    assert_eq!(transport.start(), Result::SUCCESS);

    let remote = Endpoint::with_protocol(b"10.0.0.1", 5000, TransportProtocol::TCP);
    adapter.inject_connected(&remote);

    assert!(listener.wait_for_connection(DEFAULT_WAIT));
    assert_eq!(listener.connection_established_count(), 1);

    let _ = transport.stop();
}

#[test]
fn disconnect_callback_notifies_listener() {
    let adapter = MockTcpAdapter::new();
    let transport = transport(&adapter);
    let listener = TestEventTcpListener::new();
    transport.set_listener(Some(listener.clone()));

    assert_eq!(transport.initialize(&Endpoint::new(b"127.0.0.1", 0)), Result::SUCCESS);
    assert_eq!(transport.start(), Result::SUCCESS);

    let remote = Endpoint::with_protocol(b"10.0.0.1", 5000, TransportProtocol::TCP);
    adapter.inject_connected(&remote);
    assert!(listener.wait_for_connection(DEFAULT_WAIT));

    adapter.inject_disconnected();
    assert!(listener.wait_for_disconnect(DEFAULT_WAIT));
    assert_eq!(listener.connection_lost_count(), 1);

    let _ = transport.stop();
}

#[test]
fn send_forwards_to_adapter() {
    let adapter = MockTcpAdapter::new();
    let transport = transport(&adapter);

    assert_eq!(transport.initialize(&Endpoint::new(b"127.0.0.1", 0)), Result::SUCCESS);
    assert_eq!(transport.start(), Result::SUCCESS);

    adapter.inject_connected(&Endpoint::with_protocol(b"10.0.0.1", 5000, TransportProtocol::TCP));

    let msg = make_tcp_sample_message_default();
    let dest = Endpoint::new(b"10.0.0.1", 5000);
    assert_eq!(transport.send_message(&msg, &dest), Result::SUCCESS);

    let expected = msg.serialize();
    assert_eq!(adapter.last_send_data(), expected);

    let _ = transport.stop();
}

#[test]
fn send_when_not_connected_fails() {
    let adapter = MockTcpAdapter::new();
    let transport = transport(&adapter);

    assert_eq!(transport.initialize(&Endpoint::new(b"127.0.0.1", 0)), Result::SUCCESS);
    assert_eq!(transport.start(), Result::SUCCESS);

    let msg = make_tcp_sample_message_default();
    assert_eq!(
        transport.send_message(&msg, &Endpoint::new(b"10.0.0.1", 5000)),
        Result::NOT_CONNECTED
    );

    let _ = transport.stop();
}

#[test]
fn receive_callback_reassembles_message() {
    let adapter = MockTcpAdapter::new();
    let transport = transport(&adapter);
    let listener = TestEventTcpListener::new();
    transport.set_listener(Some(listener.clone()));

    assert_eq!(transport.initialize(&Endpoint::new(b"127.0.0.1", 0)), Result::SUCCESS);
    assert_eq!(transport.start(), Result::SUCCESS);

    adapter.inject_connected(&Endpoint::with_protocol(b"10.0.0.1", 5000, TransportProtocol::TCP));

    let sent = make_tcp_sample_message_default();
    let raw = sent.serialize();
    adapter.inject_receive(&raw);

    assert!(listener.wait_for_message(DEFAULT_WAIT));
    assert_eq!(listener.message_count(), 1);
    assert_eq!(listener.message_service_id(0), sent.get_service_id());

    let queued = transport.receive_message();
    assert!(queued.is_none());

    let _ = transport.stop();
}

#[test]
fn receive_fragmented_message() {
    let adapter = MockTcpAdapter::new();
    let transport = transport(&adapter);
    let listener = TestEventTcpListener::new();
    transport.set_listener(Some(listener.clone()));

    assert_eq!(transport.initialize(&Endpoint::new(b"127.0.0.1", 0)), Result::SUCCESS);
    assert_eq!(transport.start(), Result::SUCCESS);

    adapter.inject_connected(&Endpoint::with_protocol(b"10.0.0.1", 5000, TransportProtocol::TCP));

    let sent = make_tcp_sample_message_default();
    let raw = sent.serialize();

    let half = raw.len() / 2;
    let first_half = raw[..half].to_vec();
    let second_half = raw[half..].to_vec();

    adapter.inject_receive(&first_half);
    assert!(!listener.wait_for_message(Duration::from_millis(50)));

    adapter.inject_receive(&second_half);
    assert!(listener.wait_for_message(DEFAULT_WAIT));
    assert_eq!(listener.message_count(), 1);
    assert_eq!(listener.message_service_id(0), sent.get_service_id());

    let _ = transport.stop();
}

#[test]
fn server_mode_enable_and_accept() {
    let adapter = MockTcpAdapter::new();
    let transport = transport(&adapter);

    assert_eq!(transport.initialize(&Endpoint::new(b"127.0.0.1", 30490)), Result::SUCCESS);
    assert_eq!(transport.enable_server_mode(5), Result::SUCCESS);
    assert_eq!(transport.start(), Result::SUCCESS);

    let remote = Endpoint::with_protocol(b"10.0.0.2", 40000, TransportProtocol::TCP);
    adapter.stage_pending_connection(&remote);

    let accepted = transport.try_accept_connection();
    assert_eq!(accepted.as_ref().err(), None);
    assert_eq!(accepted.ok(), Some(remote));

    let _ = transport.stop();
}

#[test]
fn server_mode_without_initialize_fails() {
    let adapter = MockTcpAdapter::new();
    let transport = transport(&adapter);

    assert_eq!(transport.enable_server_mode(5), Result::NOT_INITIALIZED);
}

#[test]
fn connect_in_server_mode_fails() {
    let adapter = MockTcpAdapter::new();
    let transport = transport(&adapter);

    assert_eq!(transport.initialize(&Endpoint::new(b"127.0.0.1", 0)), Result::SUCCESS);
    assert_eq!(transport.enable_server_mode(5), Result::SUCCESS);
    assert_eq!(transport.start(), Result::SUCCESS);

    assert_eq!(transport.connect(&Endpoint::new(b"10.0.0.1", 5000)), Result::INVALID_STATE);

    let _ = transport.stop();
}

#[test]
fn listener_preserved_across_stop_start() {
    let adapter = MockTcpAdapter::new();
    let transport = transport(&adapter);
    let listener = TestEventTcpListener::new();
    transport.set_listener(Some(listener.clone()));

    assert_eq!(transport.initialize(&Endpoint::new(b"127.0.0.1", 0)), Result::SUCCESS);
    assert_eq!(transport.start(), Result::SUCCESS);
    let _ = transport.stop();

    assert_eq!(transport.initialize(&Endpoint::new(b"127.0.0.1", 0)), Result::SUCCESS);
    assert_eq!(transport.start(), Result::SUCCESS);

    adapter.inject_connected(&Endpoint::with_protocol(b"10.0.0.1", 5000, TransportProtocol::TCP));

    let sent = make_tcp_sample_message_default();
    adapter.inject_receive(&sent.serialize());

    assert!(listener.wait_for_message(DEFAULT_WAIT));
    assert_eq!(listener.message_count(), 1);

    let _ = transport.stop();
}

#[test]
fn stop_clears_callbacks() {
    let adapter = MockTcpAdapter::new();
    let transport = transport(&adapter);
    let listener = TestEventTcpListener::new();
    transport.set_listener(Some(listener.clone()));

    assert_eq!(transport.initialize(&Endpoint::new(b"127.0.0.1", 0)), Result::SUCCESS);
    assert_eq!(transport.start(), Result::SUCCESS);
    let _ = transport.stop();

    adapter.inject_receive(&[0x00, 0x01, 0x02]);

    assert!(!listener.wait_for_message(Duration::from_millis(50)));
}

#[test]
fn magic_cookie_is_skipped() {
    let adapter = MockTcpAdapter::new();
    let transport = transport(&adapter);
    let listener = TestEventTcpListener::new();
    transport.set_listener(Some(listener.clone()));

    assert_eq!(transport.initialize(&Endpoint::new(b"127.0.0.1", 0)), Result::SUCCESS);
    assert_eq!(transport.start(), Result::SUCCESS);

    adapter.inject_connected(&Endpoint::with_protocol(b"10.0.0.1", 5000, TransportProtocol::TCP));

    #[rustfmt::skip]
    let client_cookie: Vec<u8> = vec![
        0xFF, 0xFF, 0x00, 0x00,
        0x00, 0x00, 0x00, 0x08,
        0xDE, 0xAD, 0xBE, 0xEF,
        0x01, 0x01, 0x01, 0x00,
    ];

    let sent = make_tcp_sample_message_default();
    let raw = sent.serialize();

    let mut combined = Vec::new();
    combined.extend_from_slice(&client_cookie);
    combined.extend_from_slice(&raw);

    adapter.inject_receive(&combined);

    assert!(listener.wait_for_message(DEFAULT_WAIT));
    assert_eq!(listener.message_count(), 1);
    assert_eq!(listener.message_service_id(0), sent.get_service_id());

    let _ = transport.stop();
}

#[test]
fn server_magic_cookie_is_skipped() {
    let adapter = MockTcpAdapter::new();
    let transport = transport(&adapter);
    let listener = TestEventTcpListener::new();
    transport.set_listener(Some(listener.clone()));

    assert_eq!(transport.initialize(&Endpoint::new(b"127.0.0.1", 0)), Result::SUCCESS);
    assert_eq!(transport.start(), Result::SUCCESS);

    adapter.inject_connected(&Endpoint::with_protocol(b"10.0.0.1", 5000, TransportProtocol::TCP));

    #[rustfmt::skip]
    let server_cookie: Vec<u8> = vec![
        0xFF, 0xFF, 0x80, 0x00,
        0x00, 0x00, 0x00, 0x08,
        0xDE, 0xAD, 0xBE, 0xEF,
        0x01, 0x01, 0x02, 0x00,
    ];

    let sent = make_tcp_sample_message_default();
    let raw = sent.serialize();

    let mut combined = Vec::new();
    combined.extend_from_slice(&server_cookie);
    combined.extend_from_slice(&raw);

    adapter.inject_receive(&combined);

    assert!(listener.wait_for_message(DEFAULT_WAIT));
    assert_eq!(listener.message_count(), 1);
    assert_eq!(listener.message_service_id(0), sent.get_service_id());

    let _ = transport.stop();
}

struct BurstState {
    sessions: Vec<u16>,
    last_error: Result,
    error_count: i32,
}

/// The C++ `BurstListener` of ConcatenatedBurstDeliversAllInOrder.
struct BurstListener {
    state: Mutex<BurstState>,
    cv: Condvar,
}

impl ITransportListener for BurstListener {
    fn on_message_received(&self, message: MessagePtr, _sender: &Endpoint) {
        self.state.lock().unwrap().sessions.push(message.get_session_id());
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
}

impl BurstListener {
    fn wait_for(&self, count: usize, timeout: Duration) -> bool {
        let state = self.state.lock().unwrap();
        let (state, _) =
            self.cv.wait_timeout_while(state, timeout, |s| s.sessions.len() < count).unwrap();
        state.sessions.len() >= count
    }

    fn sessions(&self) -> Vec<u16> {
        self.state.lock().unwrap().sessions.clone()
    }

    /// The C++ `error_count_`.
    fn error_count(&self) -> i32 {
        self.state.lock().unwrap().error_count
    }
}

/// TC_ED_TCP_NPDU_001. Tests REQ_TRANSPORT_027, REQ_TRANSPORT_024.
///
/// One adapter callback with more than 32 concatenated frames delivers all in order.
///
/// The listener records session IDs and drops the MessagePtr so a 16-slot static
/// pool can recycle across the burst. Parse-one/deliver-one avoids a bounded
/// staging vector that could not hold 40 frames even when the pool could recycle.
#[test]
fn concatenated_burst_delivers_all_in_order() {
    let adapter = MockTcpAdapter::new();
    let transport = transport(&adapter);

    let listener = Arc::new(BurstListener {
        state: Mutex::new(BurstState {
            sessions: Vec::new(),
            last_error: Result::SUCCESS,
            error_count: 0,
        }),
        cv: Condvar::new(),
    });

    transport.set_listener(Some(listener.clone()));

    assert_eq!(transport.initialize(&Endpoint::new(b"127.0.0.1", 0)), Result::SUCCESS);
    assert_eq!(transport.start(), Result::SUCCESS);
    adapter.inject_connected(&Endpoint::with_protocol(b"10.0.0.1", 5000, TransportProtocol::TCP));

    const K_FRAME_COUNT: usize = 40;
    let mut messages = Vec::with_capacity(K_FRAME_COUNT);
    for i in 0..K_FRAME_COUNT {
        messages.push(make_tcp_sample_message(0x1234, (i + 1) as u16));
    }
    adapter.inject_receive(&concatenate_frames(&messages));

    assert!(listener.wait_for(K_FRAME_COUNT, DEFAULT_WAIT));
    let sessions = listener.sessions();
    assert_eq!(sessions.len(), K_FRAME_COUNT);
    for (i, session) in sessions.iter().enumerate() {
        assert_eq!(*session, (i + 1) as u16);
    }
    assert!(transport.receive_message().is_none());
    assert_eq!(listener.error_count(), 0);

    let _ = transport.stop();
}

/// TC_ED_TCP_QUEUE_001. Tests REQ_TRANSPORT_027.
///
/// Without a listener, concatenated frames are queued in order and not dropped.
#[test]
fn concatenated_burst_enqueued_without_listener() {
    let adapter = MockTcpAdapter::new();
    let transport = transport(&adapter);

    assert_eq!(transport.initialize(&Endpoint::new(b"127.0.0.1", 0)), Result::SUCCESS);
    assert_eq!(transport.start(), Result::SUCCESS);
    adapter.inject_connected(&Endpoint::with_protocol(b"10.0.0.1", 5000, TransportProtocol::TCP));

    let messages = vec![
        make_tcp_sample_message(0x1111, 1),
        make_tcp_sample_message(0x2222, 2),
        make_tcp_sample_message(0x3333, 3),
    ];
    adapter.inject_receive(&concatenate_frames(&messages));

    for message in &messages {
        let queued = transport.receive_message();
        assert!(queued.is_some());
        let queued = queued.unwrap();
        assert_eq!(queued.get_service_id(), message.get_service_id());
        assert_eq!(queued.get_session_id(), message.get_session_id());
    }
    assert!(transport.receive_message().is_none());

    let _ = transport.stop();
}

/// TC_ED_TCP_FRAG_001. Tests REQ_TRANSPORT_027, REQ_TRANSPORT_028.
///
/// Incomplete trailing frame is left for the next adapter callback.
#[test]
fn incomplete_trailing_frame_left_for_next_callback() {
    let adapter = MockTcpAdapter::new();
    let transport = transport(&adapter);
    let listener = TestEventTcpListener::new();
    transport.set_listener(Some(listener.clone()));

    assert_eq!(transport.initialize(&Endpoint::new(b"127.0.0.1", 0)), Result::SUCCESS);
    assert_eq!(transport.start(), Result::SUCCESS);
    adapter.inject_connected(&Endpoint::with_protocol(b"10.0.0.1", 5000, TransportProtocol::TCP));

    let first = make_tcp_sample_message(0x1001, 1);
    let second = make_tcp_sample_message(0x1002, 2);
    let third = make_tcp_sample_message(0x1003, 3);
    let first_raw = first.serialize();
    let second_raw = second.serialize();
    let third_raw = third.serialize();

    let mut combined = Vec::new();
    combined.extend_from_slice(&first_raw);
    combined.extend_from_slice(&second_raw);
    let partial = third_raw.len() / 2;
    combined.extend_from_slice(&third_raw[..partial]);

    adapter.inject_receive(&combined);
    assert!(listener.wait_for_messages(2, DEFAULT_WAIT));
    assert_eq!(listener.message_count(), 2);
    assert_eq!(listener.message_session_id(0), 1);
    assert_eq!(listener.message_session_id(1), 2);

    let rest = third_raw[partial..].to_vec();
    adapter.inject_receive(&rest);
    assert!(listener.wait_for_messages(3, DEFAULT_WAIT));
    assert_eq!(listener.message_count(), 3);
    assert_eq!(listener.message_session_id(2), 3);

    let _ = transport.stop();
}

/// TC_ED_TCP_OOM_001. Tests REQ_TRANSPORT_029, REQ_PAL_MEM_EXHAUST_E01.
///
/// Pool exhaustion consumes the current complete frame, notifies OOM, and keeps parsing.
#[test]
fn alloc_failure_consumes_frame_and_notifies_oom() {
    let adapter = MockTcpAdapter::new();
    let transport = transport(&adapter);
    let listener = TestEventTcpListener::new();
    transport.set_listener(Some(listener.clone()));

    assert_eq!(transport.initialize(&Endpoint::new(b"127.0.0.1", 0)), Result::SUCCESS);
    assert_eq!(transport.start(), Result::SUCCESS);
    adapter.inject_connected(&Endpoint::with_protocol(b"10.0.0.1", 5000, TransportProtocol::TCP));

    transport.testing_fail_next_allocations(1);

    let messages = vec![
        make_tcp_sample_message(0x2001, 1),
        make_tcp_sample_message(0x2002, 2),
        make_tcp_sample_message(0x2003, 3),
    ];
    adapter.inject_receive(&concatenate_frames(&messages));

    assert!(listener.wait_for_error(DEFAULT_WAIT));
    assert_eq!(listener.last_error(), Result::OUT_OF_MEMORY);
    assert_eq!(listener.error_count(), 1);
    assert!(listener.wait_for_messages(2, DEFAULT_WAIT));
    assert_eq!(listener.message_count(), 2);
    assert_eq!(listener.message_session_id(0), 2);
    assert_eq!(listener.message_session_id(1), 3);
    assert_eq!(listener.rejection_count(), 0);

    adapter.inject_receive(&make_tcp_sample_message(0x2004, 4).serialize());
    assert!(listener.wait_for_messages(3, DEFAULT_WAIT));
    assert_eq!(listener.message_session_id(2), 4);
    assert_eq!(listener.error_count(), 1);

    let _ = transport.stop();
}

/// TC_ED_TCP_REJECT_001. Tests REQ_TRANSPORT_026.
///
/// A complete malformed frame is rejected and does not stall later frames.
#[test]
fn complete_malformed_frame_notifies_rejection() {
    let adapter = MockTcpAdapter::new();
    let transport = transport(&adapter);
    let listener = TestEventTcpListener::new();
    transport.set_listener(Some(listener.clone()));

    assert_eq!(transport.initialize(&Endpoint::new(b"127.0.0.1", 0)), Result::SUCCESS);
    assert_eq!(transport.start(), Result::SUCCESS);
    adapter.inject_connected(&Endpoint::with_protocol(b"10.0.0.1", 5000, TransportProtocol::TCP));

    let mut bad = make_tcp_sample_message(0x3001, 1);
    bad.set_protocol_version(0x99);
    let good = make_tcp_sample_message(0x3002, 2);
    adapter.inject_receive(&concatenate_frames(&[bad, good]));

    assert!(listener.wait_for_messages(1, DEFAULT_WAIT));
    assert_eq!(listener.message_count(), 1);
    assert_eq!(listener.message_session_id(0), 2);
    assert_eq!(listener.rejection_count(), 1);

    let _ = transport.stop();
}

/// TC_ED_TCP_BUF_001. Tests REQ_TRANSPORT_028, REQ_TRANSPORT_027.
///
/// Complete frames are delivered before buffer exhaustion resets and signals.
///
/// A single callback carries two complete frames plus a Length-declared frame
/// larger than max_receive_buffer. The complete frames must be delivered in
/// order; the oversized declaration discards the reassembly buffer and reports
/// BUFFER_OVERFLOW via on_message_rejected (not silent, not on_error).
#[test]
fn receive_buffer_exhaustion_resets_and_signals() {
    let adapter = MockTcpAdapter::new();
    let mut config = EventDrivenTcpTransportConfig::default();
    config.max_receive_buffer = 64;
    let transport = transport_with(&adapter, &config);
    let listener = TestEventTcpListener::new();
    transport.set_listener(Some(listener.clone()));

    assert_eq!(transport.initialize(&Endpoint::new(b"127.0.0.1", 0)), Result::SUCCESS);
    assert_eq!(transport.start(), Result::SUCCESS);
    adapter.inject_connected(&Endpoint::with_protocol(b"10.0.0.1", 5000, TransportProtocol::TCP));

    let first = make_tcp_sample_message(0x4001, 1);
    let second = make_tcp_sample_message(0x4002, 2);
    let first_raw = first.serialize();
    let second_raw = second.serialize();
    assert!(first_raw.len() + second_raw.len() < config.max_receive_buffer);

    // Declared Length implies a frame larger than max_receive_buffer.
    #[rustfmt::skip]
    let oversized_header: Vec<u8> = vec![
        0x40, 0x03, 0x00, 0x01,  // service/method
        0x00, 0x00, 0x01, 0x00,  // length = 256 → total 264 bytes
        0x00, 0x01, 0x00, 0x03,  // client/session
        0x01, 0x01, 0x00, 0x00,  // proto/iface/type/return
    ];

    let mut combined = Vec::new();
    combined.extend_from_slice(&first_raw);
    combined.extend_from_slice(&second_raw);
    combined.extend_from_slice(&oversized_header);
    // Pad past max_receive_buffer so a regress-to-early-clear would also drop
    // the complete frames if it ran before parse-one/deliver-one.
    while combined.len() <= config.max_receive_buffer + oversized_header.len() {
        combined.push(0xAB);
    }

    adapter.inject_receive(&combined);

    assert!(listener.wait_for_messages(2, DEFAULT_WAIT));
    assert_eq!(listener.message_count(), 2);
    assert_eq!(listener.message_session_id(0), 1);
    assert_eq!(listener.message_session_id(1), 2);

    assert!(listener.wait_for_rejection(DEFAULT_WAIT));
    assert_eq!(listener.rejection_count(), 1);
    assert_eq!(listener.last_rejection_result(), Result::BUFFER_OVERFLOW);
    assert_eq!(listener.last_rejection_stage(), MessageRejectionStage::TCP_FRAMING);
    assert_eq!(listener.error_count(), 0);

    // Stream continues after reset: a later complete frame still delivers.
    adapter.inject_receive(&make_tcp_sample_message(0x4004, 4).serialize());
    assert!(listener.wait_for_messages(3, DEFAULT_WAIT));
    assert_eq!(listener.message_session_id(2), 4);
    assert_eq!(listener.rejection_count(), 1);

    let _ = transport.stop();
}

/// The C++ `StoppingListener` of StopFromListenerDoesNotDeadlock.
struct StoppingListener {
    transport: Weak<EventDrivenTcpTransport>,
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
/// clearing callbacks from inside the active receive callback returns without
/// waiting for that same callback to finish (see ITcpSocketAdapter quiescence).
#[test]
fn stop_from_listener_does_not_deadlock() {
    let adapter = MockTcpAdapter::new();
    let transport = Arc::new(transport(&adapter));

    let listener = Arc::new(StoppingListener {
        transport: Arc::downgrade(&transport),
        messages: AtomicI32::new(0),
        stopped: AtomicBool::new(false),
        stop_result: Mutex::new(Result::SUCCESS),
    });

    transport.set_listener(Some(listener.clone()));
    assert_eq!(transport.initialize(&Endpoint::new(b"127.0.0.1", 0)), Result::SUCCESS);
    assert_eq!(transport.start(), Result::SUCCESS);
    adapter.inject_connected(&Endpoint::with_protocol(b"10.0.0.1", 5000, TransportProtocol::TCP));

    adapter.inject_receive(&make_tcp_sample_message_default().serialize());

    assert_eq!(listener.messages.load(Ordering::SeqCst), 1);
    assert!(listener.stopped.load(Ordering::SeqCst));
    assert_eq!(*listener.stop_result.lock().unwrap(), Result::SUCCESS);
    assert!(!transport.is_running());
}

#[test]
fn application_managed_e2e_exposes_metadata() {
    let _lock = super::E2E_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let adapter = MockTcpAdapter::new();
    let mut cfg = EventDrivenTcpTransportConfig::default();
    let mut binding = E2EReceiveBinding::default();
    binding.service_id = 0x1234;
    binding.method_id = 0x5678;
    binding.data_id = 0x0100;
    binding.policy = E2EReceivePolicy::APPLICATION_MANAGED;
    binding.enable_freshness = false;
    assert_eq!(cfg.e2e_receive.add(&binding), Result::SUCCESS);

    let transport = transport_with(&adapter, &cfg);
    let listener = TestEventTcpListener::new();
    transport.set_listener(Some(listener.clone()));
    assert_eq!(transport.initialize(&Endpoint::new(b"127.0.0.1", 0)), Result::SUCCESS);
    assert_eq!(transport.start(), Result::SUCCESS);
    adapter.inject_connected(&Endpoint::with_protocol(b"10.0.0.1", 5000, TransportProtocol::TCP));

    let mut sent = make_tcp_sample_message_default();
    let mut e2e_config = E2EConfig::new(0x0100);
    e2e_config.enable_freshness = false;
    let protection = E2EProtection::new();
    assert_eq!(protection.protect(&mut sent, &e2e_config), Result::SUCCESS);
    let mut flipped = sent.get_payload().clone();
    flipped[0] ^= 0xFF;
    sent.set_payload(flipped.clone());
    adapter.inject_receive(&sent.serialize());

    assert!(listener.wait_for_message(DEFAULT_WAIT));
    assert_eq!(listener.rejection_count(), 0);
    assert_eq!(listener.message_payload(0), flipped);
    assert!(listener.message_has_e2e(0));
    assert_eq!(protection.validate(&listener.message_at(0), &e2e_config), Result::INVALID_ARGUMENT);

    let _ = transport.stop();
}

/// TC_ED_TCP_PAYLOAD_64K.
///
/// Event-driven TCP delivers a payload above 65535 when the buffer allows it.
#[test]
fn configured_buffer_accepts_payload_above_64_kib() {
    const K_PAYLOAD: usize = 65536;
    let mut original = Message::with_ids(
        MessageId::new(0x1234, 0x0001),
        RequestId::new(0x0001, 0x0001),
        MessageType::REQUEST,
        ReturnCode::E_OK,
    );
    original.set_payload(vec![0x5A; K_PAYLOAD]);
    assert!(original.is_valid());
    let wire = original.serialize();

    let adapter = MockTcpAdapter::new();
    let mut config = EventDrivenTcpTransportConfig::default();
    config.max_receive_buffer = wire.len();
    let transport = transport_with(&adapter, &config);
    let listener = TestEventTcpListener::new();
    transport.set_listener(Some(listener.clone()));

    assert_eq!(transport.initialize(&Endpoint::new(b"127.0.0.1", 0)), Result::SUCCESS);
    assert_eq!(transport.start(), Result::SUCCESS);
    adapter.inject_connected(&Endpoint::with_protocol(b"10.0.0.1", 5000, TransportProtocol::TCP));
    adapter.inject_receive(&wire);

    assert!(listener.wait_for_message(DEFAULT_WAIT));
    assert_eq!(listener.rejection_count(), 0);
    assert_eq!(listener.message_payload(0).len(), K_PAYLOAD);
    assert_eq!(listener.message_payload(0)[0], 0x5A);

    let _ = transport.stop();
}

/// TC_ED_TCP_LENGTH_WRAP.
///
/// A Length that wraps u32 addition is rejected instead of spinning.
#[test]
fn huge_declared_length_does_not_spin() {
    let adapter = MockTcpAdapter::new();
    let transport = transport(&adapter);
    let listener = TestEventTcpListener::new();
    transport.set_listener(Some(listener.clone()));

    assert_eq!(transport.initialize(&Endpoint::new(b"127.0.0.1", 0)), Result::SUCCESS);
    assert_eq!(transport.start(), Result::SUCCESS);
    adapter.inject_connected(&Endpoint::with_protocol(b"10.0.0.1", 5000, TransportProtocol::TCP));

    let mut header: Vec<u8> = vec![0; 16];
    header[0] = 0x12;
    header[1] = 0x34;
    header[3] = 0x01;
    header[4] = 0xFF;
    header[5] = 0xFF;
    header[6] = 0xFF;
    header[7] = 0xF8;
    header[11] = 0x01;
    header[12] = 0x01;
    adapter.inject_receive(&header);

    assert!(listener.wait_for_rejection(DEFAULT_WAIT));
    // 0xFFFFFFF8 fits in a 64-bit size and is only too big for the buffer. On a 32-bit
    // usize it is not representable, so the parser resyncs.
    let declared_length: u32 = 0xFFFF_FFF8;
    let length_unrepresentable = declared_length as usize > usize::MAX - 8;
    assert_eq!(
        listener.last_rejection_result(),
        if length_unrepresentable { Result::MALFORMED_MESSAGE } else { Result::BUFFER_OVERFLOW }
    );
    assert_eq!(listener.message_count(), 0);

    let _ = transport.stop();
}
