// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0
//
// Ported from tests/test_service_demux.cpp, Copyright (c) 2025 Vinicius Tadeu Zein.

//! The cases of tests/test_service_demux.cpp that drive the demux through RpcServer:
//! TwoServiceIdsShareOneUdpPort, ReregisteringServiceIdFails,
//! TwoInstancesOfOneServiceUseTwoPorts and TwoServiceIdsShareOneTcpListener, with the
//! helpers only they use. The other cases are with the transport crate, in
//! rust/transport/src/tests/service_demux.rs. The cases open a socket of their own, and
//! use std::net for it; a std::net::TcpStream is connected as it is made, so its timeouts
//! and TCP_NODELAY are set after the connection and not before it.
//!
//! Shared-socket demux driven by a raw UDP or TCP peer. Tests REQ_TRANSPORT_013,
//! REQ_TRANSPORT_017, REQ_TRANSPORT_022, feat_req_someip_445, feat_req_someip_732.

// A config is default-constructed and then assigned field by field, as the C++ does.
#![allow(clippy::field_reassign_with_default)]

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream, UdpSocket};
use std::sync::Arc;
use std::time::Duration;

use opensomeip_common::Result;
use opensomeip_rpc::{MethodSemantics, RpcResult, RpcServer};
use opensomeip_someip::{Message, MessageId, MessageType, RequestId, ReturnCode};
use opensomeip_transport::{
    Endpoint, ITransport, ServiceDemux, TcpTransport, TcpTransportConfig, UdpTransport,
    UdpTransportConfig,
};

const K_CLIENT_ID: u16 = 0x00A1;
const K_METHOD_ID: u16 = 0x0007;
const K_SERVICE_A: u16 = 0x1001;
const K_SERVICE_B: u16 = 0x2002;
const K_MARKER_A: u8 = 0xA1;
const K_MARKER_B: u8 = 0xB2;
const K_IO_TIMEOUT_MS: u64 = 2000;

fn udp_config() -> UdpTransportConfig {
    let mut config = UdpTransportConfig::default();
    config.blocking = true;
    config.enable_tp = false;
    config
}

fn tcp_config() -> TcpTransportConfig {
    let mut config = TcpTransportConfig::default();
    config.magic_cookie_enabled = false;
    config.connection_timeout = Duration::from_millis(K_IO_TIMEOUT_MS);
    config.receive_timeout = Duration::from_millis(100);
    config.send_timeout = Duration::from_millis(K_IO_TIMEOUT_MS);
    config.max_receive_buffer = 4096;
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

/// The C++ `RpcServer(service_id, demux)`: interface version 0x01.
fn rpc_server(service_id: u16, demux: &Arc<ServiceDemux>) -> RpcServer {
    RpcServer::with_demux(service_id, demux.clone(), 0x01)
}

fn register_echo(server: &RpcServer, marker: u8) -> bool {
    server.register_method(
        K_METHOD_ID,
        Arc::new(move |_client, _session, _input: &Vec<u8>, output: &mut Vec<u8>| {
            output.resize(1, 0);
            output[0] = marker;
            RpcResult::SUCCESS
        }),
        MethodSemantics::REQUEST_RESPONSE,
    )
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

/// The C++ `set_timeouts` on the TCP peer.
fn set_tcp_timeouts(fd: &TcpStream) -> bool {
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

fn read_exact(fd: &mut TcpStream, data: &mut [u8]) -> bool {
    let mut got = 0;
    while got < data.len() {
        match fd.read(&mut data[got..]) {
            Ok(nread) if nread > 0 => got += nread,
            _ => return false,
        }
    }
    true
}

fn is_magic_cookie(header: &[u8; 16]) -> bool {
    let server_cookie = TcpTransport::make_magic_cookie_server();
    let client_cookie = TcpTransport::make_magic_cookie_client();
    let server = server_cookie.len() == 16 && header[..] == server_cookie[..];
    let client = client_cookie.len() == 16 && header[..] == client_cookie[..];
    server || client
}

fn read_someip(fd: &mut TcpStream, message: &mut Message) -> bool {
    for _frame in 0..4 {
        let mut header = [0_u8; 16];
        if !read_exact(fd, &mut header) {
            return false;
        }
        if is_magic_cookie(&header) {
            continue;
        }
        let length = u32::from_be_bytes([header[4], header[5], header[6], header[7]]);
        if !(8..=1400).contains(&length) {
            return false;
        }
        let mut frame_bytes = vec![0_u8; 8 + length as usize];
        frame_bytes[..header.len()].copy_from_slice(&header);
        let rest = length as usize - 8;
        if rest > 0 && !read_exact(fd, &mut frame_bytes[header.len()..]) {
            return false;
        }
        return message.deserialize(&frame_bytes, false);
    }
    false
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

fn tcp_exchange(
    fd: &mut TcpStream,
    service_id: u16,
    session_id: u16,
    response: &mut Message,
) -> bool {
    let bytes = make_request(service_id, session_id);
    let mut sent = 0;
    while sent < bytes.len() {
        match fd.write(&bytes[sent..]) {
            Ok(nwrite) if nwrite > 0 => sent += nwrite,
            _ => return false,
        }
    }
    read_someip(fd, response)
}

/// What a `sockaddr_in source{}` holds before `udp_exchange` fills it.
fn no_source() -> SocketAddr {
    SocketAddr::from(([0, 0, 0, 0], 0))
}

/// TC_DEMUX_UDP_TWO_SERVICES. Tests REQ_TRANSPORT_013, feat_req_someip_732.
///
/// Two service ids on one UDP port are answered by their own handlers.
#[test]
fn two_service_ids_share_one_udp_port() {
    let transport = udp_transport();
    let demux = ServiceDemux::new(transport.clone());
    let first = rpc_server(K_SERVICE_A, &demux);
    let second = rpc_server(K_SERVICE_B, &demux);
    assert!(register_echo(&first, K_MARKER_A));
    assert!(register_echo(&second, K_MARKER_B));
    assert!(first.initialize());
    assert!(second.initialize());
    assert_eq!(demux.start(), Result::SUCCESS);
    assert!(first.is_ready());
    assert!(second.is_ready());

    let server_port = transport.get_local_endpoint().get_port();
    assert_ne!(server_port, 0);

    let peer = bind_udp();
    assert!(peer.is_some());
    let (peer, peer_port) = peer.unwrap();
    assert!(set_timeouts(&peer));

    let mut response_a = Message::new();
    let mut source_a = no_source();
    assert!(udp_exchange(
        &peer,
        server_port,
        K_SERVICE_A,
        0x0001,
        &mut response_a,
        Some(&mut source_a)
    ));
    expect_echo(&response_a, K_SERVICE_A, 0x0001, K_MARKER_A);
    assert_eq!(source_a.port(), server_port);

    let mut response_b = Message::new();
    let mut source_b = no_source();
    assert!(udp_exchange(
        &peer,
        server_port,
        K_SERVICE_B,
        0x0002,
        &mut response_b,
        Some(&mut source_b)
    ));
    expect_echo(&response_b, K_SERVICE_B, 0x0002, K_MARKER_B);
    assert_eq!(source_b.port(), server_port);
    assert_ne!(peer_port, server_port);
    assert_eq!(demux.stop(), Result::SUCCESS);
}

/// TC_DEMUX_UDP_REREGISTER. Tests REQ_TRANSPORT_013, feat_req_someip_445.
///
/// Registering a service id that is already on the socket fails and leaves both handlers.
#[test]
fn reregistering_service_id_fails() {
    let transport = udp_transport();
    let demux = ServiceDemux::new(transport.clone());
    let first = rpc_server(K_SERVICE_A, &demux);
    let second = rpc_server(K_SERVICE_B, &demux);
    assert!(register_echo(&first, K_MARKER_A));
    assert!(register_echo(&second, K_MARKER_B));
    assert!(first.initialize());
    assert!(second.initialize());
    assert_eq!(demux.start(), Result::SUCCESS);
    let server_port = transport.get_local_endpoint().get_port();

    {
        let duplicate = rpc_server(K_SERVICE_A, &demux);
        assert!(register_echo(&duplicate, 0xFF));
        assert!(!duplicate.initialize());
        assert_eq!(duplicate.get_transport_result(), Result::INVALID_STATE);
        assert!(demux.contains(K_SERVICE_A));
        assert!(demux.contains(K_SERVICE_B));
    }

    let peer = bind_udp();
    assert!(peer.is_some());
    let (peer, _peer_port) = peer.unwrap();
    assert!(set_timeouts(&peer));

    let mut response_a = Message::new();
    assert!(udp_exchange(&peer, server_port, K_SERVICE_A, 0x0003, &mut response_a, None));
    expect_echo(&response_a, K_SERVICE_A, 0x0003, K_MARKER_A);

    let mut response_b = Message::new();
    assert!(udp_exchange(&peer, server_port, K_SERVICE_B, 0x0004, &mut response_b, None));
    expect_echo(&response_b, K_SERVICE_B, 0x0004, K_MARKER_B);
    assert_eq!(demux.stop(), Result::SUCCESS);
}

/// TC_DEMUX_UDP_INSTANCES. Tests REQ_TRANSPORT_022, feat_req_someip_445.
///
/// Two instances of one service id use two ports. The second port is a second socket.
#[test]
fn two_instances_of_one_service_use_two_ports() {
    let first_transport = udp_transport();
    let second_transport = udp_transport();
    let first_demux = ServiceDemux::new(first_transport.clone());
    let second_demux = ServiceDemux::new(second_transport.clone());
    let first = rpc_server(K_SERVICE_A, &first_demux);
    let second = rpc_server(K_SERVICE_A, &second_demux);
    assert!(register_echo(&first, K_MARKER_A));
    assert!(register_echo(&second, K_MARKER_B));
    assert!(first.initialize());
    assert!(second.initialize());
    assert_eq!(first_demux.start(), Result::SUCCESS);
    assert_eq!(second_demux.start(), Result::SUCCESS);

    let first_port = first_transport.get_local_endpoint().get_port();
    let second_port = second_transport.get_local_endpoint().get_port();
    assert_ne!(first_port, 0);
    assert_ne!(second_port, 0);
    assert_ne!(first_port, second_port);

    let rejected = rpc_server(K_SERVICE_A, &first_demux);
    assert!(register_echo(&rejected, 0xFF));
    assert!(!rejected.initialize());
    assert!(first_demux.contains(K_SERVICE_A));
    assert!(second_demux.contains(K_SERVICE_A));

    let peer = bind_udp();
    assert!(peer.is_some());
    let (peer, _peer_port) = peer.unwrap();
    assert!(set_timeouts(&peer));

    let mut from_first = Message::new();
    let mut source_first = no_source();
    assert!(udp_exchange(
        &peer,
        first_port,
        K_SERVICE_A,
        0x0005,
        &mut from_first,
        Some(&mut source_first)
    ));
    expect_echo(&from_first, K_SERVICE_A, 0x0005, K_MARKER_A);
    assert_eq!(source_first.port(), first_port);

    let mut from_second = Message::new();
    let mut source_second = no_source();
    assert!(udp_exchange(
        &peer,
        second_port,
        K_SERVICE_A,
        0x0006,
        &mut from_second,
        Some(&mut source_second)
    ));
    expect_echo(&from_second, K_SERVICE_A, 0x0006, K_MARKER_B);
    assert_eq!(source_second.port(), second_port);
    assert_eq!(first_demux.stop(), Result::SUCCESS);
    assert_eq!(second_demux.stop(), Result::SUCCESS);
}

/// TC_DEMUX_TCP_TWO_SERVICES. Tests REQ_TRANSPORT_013, REQ_TRANSPORT_017,
/// feat_req_someip_732.
///
/// One TCP listener demuxes two service ids for a raw connected peer.
#[test]
fn two_service_ids_share_one_tcp_listener() {
    let transport = Arc::new(TcpTransport::new(&tcp_config()));
    assert_eq!(transport.initialize(&Endpoint::new(b"127.0.0.1", 0)), Result::SUCCESS);
    assert_eq!(transport.enable_server_mode(5), Result::SUCCESS);
    let demux = ServiceDemux::new(transport.clone());
    let first = rpc_server(K_SERVICE_A, &demux);
    let second = rpc_server(K_SERVICE_B, &demux);
    assert!(register_echo(&first, K_MARKER_A));
    assert!(register_echo(&second, K_MARKER_B));
    assert!(first.initialize());
    assert!(second.initialize());
    assert_eq!(demux.start(), Result::SUCCESS);
    let server_port = transport.get_local_endpoint().get_port();
    assert_ne!(server_port, 0);

    {
        let duplicate = rpc_server(K_SERVICE_A, &demux);
        assert!(register_echo(&duplicate, 0xFF));
        assert!(!duplicate.initialize());
        assert!(demux.contains(K_SERVICE_A));
        assert!(demux.contains(K_SERVICE_B));
    }

    let peer = TcpStream::connect(("127.0.0.1", server_port));
    assert!(peer.is_ok(), "{peer:?}");
    let mut peer = peer.unwrap();
    assert!(set_tcp_timeouts(&peer));
    assert!(peer.set_nodelay(true).is_ok());

    let mut response_a = Message::new();
    assert!(tcp_exchange(&mut peer, K_SERVICE_A, 0x0008, &mut response_a));
    expect_echo(&response_a, K_SERVICE_A, 0x0008, K_MARKER_A);

    let mut response_b = Message::new();
    assert!(tcp_exchange(&mut peer, K_SERVICE_B, 0x0009, &mut response_b));
    expect_echo(&response_b, K_SERVICE_B, 0x0009, K_MARKER_B);
    assert_eq!(demux.stop(), Result::SUCCESS);
}
