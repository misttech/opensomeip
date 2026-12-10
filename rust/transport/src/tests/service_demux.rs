// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// tests/test_service_demux.cpp. TwoServiceIdsShareOneUdpPort, ReregisteringServiceIdFails,
// TwoInstancesOfOneServiceUseTwoPorts and TwoServiceIdsShareOneTcpListener drive the demux
// through RpcServer, and are ported with the rpc crate, along with the helpers only they
// use (tcp_config, register_echo, read_exact, is_magic_cookie, read_someip, tcp_exchange,
// kMarkerB). BroadcastExceptionReleasesClaims has no counterpart: its handler throws from
// on_error, and the Rust build aborts on panic, so a callback cannot fail that way. The
// case that opens a socket of its own uses std::net::UdpSocket for it.
//
// Shared-socket demux driven by a raw UDP or TCP peer. Tests REQ_TRANSPORT_013,
// REQ_TRANSPORT_017, REQ_TRANSPORT_022, feat_req_someip_445, feat_req_someip_732.

// A config is default-constructed and then assigned field by field, as the C++ does.
#![allow(clippy::field_reassign_with_default)]

extern crate std;

use alloc::sync::{Arc, Weak};
use core::sync::atomic::{AtomicI32, Ordering};
use core::time::Duration;
use std::net::{SocketAddr, UdpSocket};
use std::sync::Mutex;
use std::vec::Vec;

use opensomeip_common::Result;
use opensomeip_someip::{Message, MessageId, MessagePtr, MessageType, RequestId, ReturnCode};

use crate::{
    Endpoint, ITransport, ITransportListener, ITransportPtr, MAX_DEMUX_SERVICES, ServiceDemux,
    TransportProtocol, UdpTransport, UdpTransportConfig,
};

const K_CLIENT_ID: u16 = 0x00A1;
const K_METHOD_ID: u16 = 0x0007;
const K_SERVICE_A: u16 = 0x1001;
const K_SERVICE_B: u16 = 0x2002;
const K_MARKER_A: u8 = 0xA1;
const K_IO_TIMEOUT_MS: u64 = 2000;

/// The C++ `NopListener`.
struct NopListener;

impl ITransportListener for NopListener {
    fn on_message_received(&self, _message: MessagePtr, _sender: &Endpoint) {}
    fn on_connection_lost(&self, _endpoint: &Endpoint) {}
    fn on_connection_established(&self, _endpoint: &Endpoint) {}
    fn on_error(&self, _error: Result) {}
}

struct RecordingState {
    sender: Endpoint,
    received: bool,
}

/// The C++ `RecordingHandler`.
struct RecordingHandler {
    transport: ITransportPtr,
    marker: u8,
    state: Mutex<RecordingState>,
}

impl ITransportListener for RecordingHandler {
    fn on_message_received(&self, message: MessagePtr, sender: &Endpoint) {
        {
            let mut state = self.state.lock().unwrap();
            state.sender = sender.clone();
            state.received = true;
        }
        let mut response = Message::with_ids(
            message.get_message_id(),
            message.get_request_id(),
            MessageType::RESPONSE,
            ReturnCode::E_OK,
        );
        response.set_interface_version(message.get_interface_version());
        let body = [self.marker];
        response.set_payload_from(&body);
        let _ = self.transport.send_message(&response, sender);
    }

    fn on_connection_lost(&self, _endpoint: &Endpoint) {}
    fn on_connection_established(&self, _endpoint: &Endpoint) {}
    fn on_error(&self, _error: Result) {}
}

impl RecordingHandler {
    fn new(transport: &ITransportPtr, marker: u8) -> Arc<Self> {
        Arc::new(Self {
            transport: transport.clone(),
            marker,
            state: Mutex::new(RecordingState { sender: Endpoint::unresolved(), received: false }),
        })
    }

    fn received(&self) -> bool {
        self.state.lock().unwrap().received
    }

    fn sender(&self) -> Endpoint {
        self.state.lock().unwrap().sender.clone()
    }
}

fn udp_config() -> UdpTransportConfig {
    let mut config = UdpTransportConfig::default();
    config.blocking = true;
    config.enable_tp = false;
    config
}

/// The C++ `UdpTransport transport(Endpoint("127.0.0.1", 0), udp_config())`, shared as
/// the demux borrows it.
fn udp_transport() -> Arc<UdpTransport> {
    match UdpTransport::new(&Endpoint::new(b"127.0.0.1", 0), &udp_config()) {
        Ok(transport) => Arc::new(transport),
        Err(error) => panic!("UdpTransport::new failed: {error:?}"),
    }
}

fn make_request(service_id: u16, session_id: u16) -> Vec<u8> {
    let mut request = Message::with_ids(
        MessageId::new(service_id, K_METHOD_ID),
        RequestId::new(K_CLIENT_ID, session_id),
        MessageType::REQUEST,
        ReturnCode::E_OK,
    );
    let body = [0x42];
    request.set_payload_from(&body);
    request.serialize()
}

fn expect_echo(response: &Message, service_id: u16, session_id: u16, marker: u8) {
    assert_eq!(response.get_service_id(), service_id);
    assert_eq!(response.get_method_id(), K_METHOD_ID);
    assert_eq!(response.get_client_id(), K_CLIENT_ID);
    assert_eq!(response.get_session_id(), session_id);
    assert_eq!(response.get_message_type(), MessageType::RESPONSE);
    assert_eq!(response.get_return_code(), ReturnCode::E_OK);
    assert_eq!(response.get_payload().len(), 1);
    assert_eq!(response.get_payload()[0], marker);
}

fn set_timeouts(fd: &UdpSocket) -> bool {
    fd.set_read_timeout(Some(Duration::from_millis(K_IO_TIMEOUT_MS))).is_ok()
        && fd.set_write_timeout(Some(Duration::from_millis(K_IO_TIMEOUT_MS))).is_ok()
}

/// The C++ `Socket peer(AF_INET, SOCK_DGRAM, IPPROTO_UDP)` and its `bind_udp`: a
/// std::net::UdpSocket is bound as it is made.
fn bind_udp() -> Option<(UdpSocket, u16)> {
    let fd = UdpSocket::bind("127.0.0.1:0").ok()?;
    let port = fd.local_addr().ok()?.port();
    (port != 0).then_some((fd, port))
}

fn udp_exchange(
    fd: &UdpSocket,
    server_port: u16,
    service_id: u16,
    session_id: u16,
    response: &mut Message,
    source: Option<&mut SocketAddr>,
) -> bool {
    let bytes = make_request(service_id, session_id);
    if fd.send_to(&bytes, ("127.0.0.1", server_port)).ok() != Some(bytes.len()) {
        return false;
    }

    let mut buffer = [0_u8; 256];
    let Ok((nread, src)) = fd.recv_from(&mut buffer) else {
        return false;
    };
    if nread < Message::get_header_size() {
        return false;
    }
    if let Some(source) = source {
        *source = src;
    }
    response.deserialize(&buffer[..nread], false)
}

/// TC_DEMUX_CAPACITY. Tests REQ_TRANSPORT_013.
///
/// The fixed table keeps the first service id when a later registration does not fit.
#[test]
fn fixed_capacity_keeps_existing_services() {
    let transport = udp_transport();
    let demux = ServiceDemux::new(transport.clone());
    let listeners: Vec<Arc<NopListener>> =
        (0..MAX_DEMUX_SERVICES).map(|_| Arc::new(NopListener)).collect();

    for service_id in 0..MAX_DEMUX_SERVICES as u16 {
        assert_eq!(
            demux.register_service(service_id, listeners[service_id as usize].clone()),
            Result::SUCCESS
        );
    }

    let extra = Arc::new(NopListener);
    assert_eq!(demux.register_service(0, extra.clone()), Result::INVALID_STATE);
    assert_eq!(
        demux.register_service(MAX_DEMUX_SERVICES as u16, extra.clone()),
        Result::RESOURCE_EXHAUSTED
    );
    assert!(demux.contains(0));
    assert!(demux.contains(1));

    assert_eq!(demux.unregister_service(0), Result::SUCCESS);
    assert!(!demux.contains(0));
    assert!(demux.contains(1));
    assert_eq!(demux.register_service(0, extra.clone()), Result::SUCCESS);
    assert!(demux.contains(0));
    assert!(demux.contains(1));
}

/// TC_DEMUX_UDP_SENDER. Tests REQ_TRANSPORT_013.
///
/// The sender endpoint delivered to the transport listener reaches the service handler.
#[test]
fn sender_endpoint_reaches_handler() {
    let transport = udp_transport();
    let demux = ServiceDemux::new(transport.clone());
    let handler = RecordingHandler::new(demux.transport(), K_MARKER_A);
    assert_eq!(demux.register_service(K_SERVICE_A, handler.clone()), Result::SUCCESS);
    assert_eq!(demux.start(), Result::SUCCESS);
    let server_port = transport.get_local_endpoint().get_port();

    let peer = bind_udp();
    assert!(peer.is_some());
    let (peer, peer_port) = peer.unwrap();
    assert!(set_timeouts(&peer));

    let mut response = Message::new();
    assert!(udp_exchange(&peer, server_port, K_SERVICE_A, 0x0007, &mut response, None));
    expect_echo(&response, K_SERVICE_A, 0x0007, K_MARKER_A);
    assert!(handler.received());
    let sender = handler.sender();
    assert_eq!(sender.get_address(), b"127.0.0.1");
    assert_eq!(sender.get_port(), peer_port);
    assert_eq!(sender.get_protocol(), TransportProtocol::UDP);
    assert_eq!(demux.stop(), Result::SUCCESS);
}

/// The C++ `DropOtherHandler`. The demux holds its handlers, so the handler reaches the
/// demux through a weak pointer.
struct DropOtherHandler {
    demux: Weak<ServiceDemux>,
    other: u16,
    established: AtomicI32,
    drop_result: Mutex<Result>,
}

impl ITransportListener for DropOtherHandler {
    fn on_message_received(&self, _message: MessagePtr, _sender: &Endpoint) {}
    fn on_connection_lost(&self, _endpoint: &Endpoint) {}
    fn on_connection_established(&self, _endpoint: &Endpoint) {
        self.established.fetch_add(1, Ordering::SeqCst);
        if let Some(demux) = self.demux.upgrade() {
            let drop_result = demux.unregister_service(self.other);
            *self.drop_result.lock().unwrap() = drop_result;
        }
    }
    fn on_error(&self, _error: Result) {}
}

/// The C++ `CountHandler`.
struct CountHandler {
    established: AtomicI32,
    errors: AtomicI32,
}

impl ITransportListener for CountHandler {
    fn on_message_received(&self, _message: MessagePtr, _sender: &Endpoint) {}
    fn on_connection_lost(&self, _endpoint: &Endpoint) {}
    fn on_connection_established(&self, _endpoint: &Endpoint) {
        self.established.fetch_add(1, Ordering::SeqCst);
    }
    fn on_error(&self, _error: Result) {
        self.errors.fetch_add(1, Ordering::SeqCst);
    }
}

/// TC_DEMUX_UNREGISTER_LATER_SERVICE. Tests REQ_TRANSPORT_013, REQ_TRANSPORT_022.
///
/// A callback may unregister a later service without waiting on that callback.
#[test]
fn callback_unregisters_later_service() {
    let transport = udp_transport();
    let demux = ServiceDemux::new(transport.clone());
    let first = Arc::new(DropOtherHandler {
        demux: Arc::downgrade(&demux),
        other: K_SERVICE_B,
        established: AtomicI32::new(0),
        drop_result: Mutex::new(Result::INVALID_STATE),
    });
    let second =
        Arc::new(CountHandler { established: AtomicI32::new(0), errors: AtomicI32::new(0) });
    assert_eq!(demux.register_service(K_SERVICE_A, first.clone()), Result::SUCCESS);
    assert_eq!(demux.register_service(K_SERVICE_B, second.clone()), Result::SUCCESS);

    demux.on_connection_established(&Endpoint::new(b"127.0.0.1", 9));

    assert_eq!(first.established.load(Ordering::SeqCst), 1);
    assert_eq!(*first.drop_result.lock().unwrap(), Result::SUCCESS);
    assert_eq!(second.established.load(Ordering::SeqCst), 0);
    assert!(!demux.contains(K_SERVICE_B));
    assert!(demux.contains(K_SERVICE_A));
    assert_eq!(demux.unregister_service(K_SERVICE_A), Result::SUCCESS);
}
