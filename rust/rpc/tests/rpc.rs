// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0
//
// Ported from tests/test_rpc.cpp, Copyright (c) 2025 Vinicius Tadeu Zein.

//! tests/test_rpc.cpp. Every case there has a counterpart here.
//!
//! RPC (Request/Response) unit tests: REQ_ARCH_001, REQ_ARCH_002, feat_req_someip_700,
//! feat_req_someip_710, REQ_MSG_114, REQ_MSG_115, REQ_MSG_116, REQ_MSG_118, REQ_MSG_127,
//! REQ_MSG_128, REQ_MSG_129, REQ_MSG_130, REQ_MSG_131, REQ_MSG_132a, REQ_MSG_132b,
//! REQ_MSG_133a, REQ_MSG_133b, REQ_MSG_133c, REQ_TRANSPORT_026.
//!
//! Only `server_default_port_is_not_sd_port` binds a fixed port, so no case here needs a
//! test lock.

// A timeout is default-constructed and then assigned field by field, as the C++ does.
#![allow(clippy::field_reassign_with_default)]

use std::sync::atomic::{AtomicI32, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use opensomeip_common::Result;
use opensomeip_platform::buffer_pool::ByteBuffer;
use opensomeip_rpc::{
    MethodHandler, MethodSemantics, RpcClient, RpcRequest, RpcResponse, RpcResult, RpcServer,
    RpcTimeout, SOMEIP_DEFAULT_RPC_PORT,
};
use opensomeip_someip::{Message, MessageId, MessagePtr, MessageType, RequestId, ReturnCode};
use opensomeip_transport::{
    Endpoint, ITransport, MessageRejectionInfo, UdpTransport, UdpTransportConfig,
};

// The fixture `RpcTest`: test service and method IDs.
const TEST_SERVICE_ID: u16 = 0x1234;
const TEST_METHOD_ID: u16 = 0x0001;
const CLIENT_ID: u16 = 0xABCD;

/// The C++ `RpcServer(service_id, interface_version, bind_endpoint)`, for an endpoint that
/// is valid.
fn rpc_server(service_id: u16, interface_version: u8, bind_endpoint: &Endpoint) -> RpcServer {
    match RpcServer::new(service_id, interface_version, bind_endpoint) {
        Ok(server) => server,
        Err(error) => panic!("RpcServer::new failed: {error:?}"),
    }
}

/// The C++ `RpcServer(service_id)`: interface version 0x01 on `127.0.0.1:30501`.
fn default_rpc_server(service_id: u16) -> RpcServer {
    rpc_server(service_id, 0x01, &Endpoint::new(b"127.0.0.1", SOMEIP_DEFAULT_RPC_PORT))
}

/// The C++ `RpcClient(client_id, interface_version)`: bound to `0.0.0.0:0`.
fn rpc_client(client_id: u16, interface_version: u8) -> RpcClient {
    match RpcClient::new(client_id, interface_version, &Endpoint::new(b"0.0.0.0", 0)) {
        Ok(client) => client,
        Err(error) => panic!("RpcClient::new failed: {error:?}"),
    }
}

/// The C++ `UdpTransport(Endpoint("127.0.0.1", 0))`.
fn udp_transport() -> UdpTransport {
    match UdpTransport::new(&Endpoint::new(b"127.0.0.1", 0), &UdpTransportConfig::default()) {
        Ok(transport) => transport,
        Err(error) => panic!("UdpTransport::new failed: {error:?}"),
    }
}

/// A lambda given to `register_method`.
fn method(
    handler: impl Fn(u16, u16, &ByteBuffer, &mut ByteBuffer) -> RpcResult + Send + Sync + 'static,
) -> MethodHandler {
    Arc::new(handler)
}

fn wait_for_udp_message(transport: &UdpTransport, retries: i32) -> Option<MessagePtr> {
    for _ in 0..retries {
        if let Some(msg) = transport.receive_message() {
            return Some(msg);
        }
        thread::sleep(Duration::from_millis(10));
    }
    None
}

/// The default `retries` of the C++ `wait_for_udp_message`.
const DEFAULT_RETRIES: i32 = 80;

#[test]
fn default_transports_receive_after_restart() {
    let server = rpc_server(TEST_SERVICE_ID, 1, &Endpoint::new(b"127.0.0.1", 0));
    let client = rpc_client(CLIENT_ID, 0x01);
    let mut timeout = RpcTimeout::default();
    timeout.response_timeout = Duration::from_millis(1000);

    for _iteration in 0..2 {
        assert!(server.register_method(
            TEST_METHOD_ID,
            method(|_, _, input, output| {
                *output = input.clone();
                RpcResult::SUCCESS
            }),
            MethodSemantics::REQUEST_RESPONSE,
        ));
        assert!(server.initialize());
        assert!(client.initialize());
        let parameters: ByteBuffer = vec![0x12, 0x34];
        let response = client.call_method_sync_to(
            TEST_SERVICE_ID,
            TEST_METHOD_ID,
            &parameters,
            &server.get_local_endpoint(),
            &timeout,
        );
        assert_eq!(response.result, RpcResult::SUCCESS);
        assert_eq!(response.return_values, parameters);
        client.shutdown();
        server.shutdown();
        assert_eq!(client.get_transport_result(), Result::SUCCESS);
        assert_eq!(server.get_transport_result(), Result::SUCCESS);
    }
}

/// Test RPC types.
#[test]
fn rpc_result_values() {
    assert_eq!(RpcResult::SUCCESS as i32, 0);
    assert_eq!(RpcResult::TIMEOUT as i32, 1);
    assert_eq!(RpcResult::NETWORK_ERROR as i32, 2);
    assert_eq!(RpcResult::INVALID_PARAMETERS as i32, 3);
    assert_eq!(RpcResult::METHOD_NOT_FOUND as i32, 4);
    assert_eq!(RpcResult::SERVICE_NOT_AVAILABLE as i32, 5);
    assert_eq!(RpcResult::WRONG_INTERFACE_VERSION as i32, 6);
    assert_eq!(RpcResult::INTERNAL_ERROR as i32, 7);
}

#[test]
fn rpc_request_construction() {
    let request = RpcRequest::new(TEST_SERVICE_ID, TEST_METHOD_ID, CLIENT_ID, 0x1234);

    assert_eq!(request.service_id, TEST_SERVICE_ID);
    assert_eq!(request.method_id, TEST_METHOD_ID);
    assert_eq!(request.client_id, CLIENT_ID);
    assert_eq!(request.session_id, 0x1234);
    assert!(request.parameters.is_empty());
}

#[test]
fn rpc_response_construction() {
    let response =
        RpcResponse::new(TEST_SERVICE_ID, TEST_METHOD_ID, CLIENT_ID, 0x1234, RpcResult::SUCCESS);

    assert_eq!(response.service_id, TEST_SERVICE_ID);
    assert_eq!(response.method_id, TEST_METHOD_ID);
    assert_eq!(response.client_id, CLIENT_ID);
    assert_eq!(response.session_id, 0x1234);
    assert_eq!(response.result, RpcResult::SUCCESS);
    assert!(response.return_values.is_empty());
}

/// Test server method registration.
#[test]
fn server_method_registration() {
    let server = default_rpc_server(TEST_SERVICE_ID);

    // Should be able to register a method
    let handler = method(|_client_id, _session_id, _input, output| {
        *output = vec![0x01, 0x02, 0x03];
        RpcResult::SUCCESS
    });

    assert!(server.register_method(
        TEST_METHOD_ID,
        handler.clone(),
        MethodSemantics::REQUEST_RESPONSE
    ));
    assert!(server.is_method_registered(TEST_METHOD_ID));

    let methods = server.get_registered_methods();
    assert_eq!(methods.len(), 1);
    assert_eq!(methods[0], TEST_METHOD_ID);

    // Should not be able to register the same method twice
    assert!(!server.register_method(TEST_METHOD_ID, handler, MethodSemantics::REQUEST_RESPONSE));

    // Should be able to unregister
    assert!(server.unregister_method(TEST_METHOD_ID));
    assert!(!server.is_method_registered(TEST_METHOD_ID));

    // Unregistering non-existent method should fail
    assert!(!server.unregister_method(TEST_METHOD_ID));
}

/// Test client basic functionality.
#[test]
fn client_basic_functionality() {
    let client = rpc_client(CLIENT_ID, 0x01);

    assert!(!client.is_ready());

    // Initialize client
    assert!(client.initialize());
    assert!(client.is_ready());

    // Shutdown client
    client.shutdown();
    assert!(!client.is_ready());
}

/// Test timeout configuration.
#[test]
fn rpc_timeout_configuration() {
    let timeout = RpcTimeout::default();

    // Default values
    assert_eq!(timeout.request_timeout, Duration::from_millis(1000));
    assert_eq!(timeout.response_timeout, Duration::from_millis(5000));

    // Custom values
    let mut custom_timeout = RpcTimeout::default();
    custom_timeout.request_timeout = Duration::from_millis(500);
    custom_timeout.response_timeout = Duration::from_millis(2000);

    assert_eq!(custom_timeout.request_timeout, Duration::from_millis(500));
    assert_eq!(custom_timeout.response_timeout, Duration::from_millis(2000));
}

/// Test statistics structure.
#[test]
fn client_statistics() {
    let client = rpc_client(CLIENT_ID, 0x01);

    let stats = client.get_statistics();

    // Initially all zeros (TODO: implement actual statistics tracking)
    assert_eq!(stats.total_calls, 0);
    assert_eq!(stats.successful_calls, 0);
    assert_eq!(stats.failed_calls, 0);
    assert_eq!(stats.timeout_calls, 0);
    assert_eq!(stats.average_response_time, Duration::from_millis(0));
}

#[test]
fn server_statistics() {
    let server = default_rpc_server(TEST_SERVICE_ID);

    let stats = server.get_statistics();

    // Initially all zeros (TODO: implement actual statistics tracking)
    assert_eq!(stats.total_calls_received, 0);
    assert_eq!(stats.successful_calls, 0);
    assert_eq!(stats.failed_calls, 0);
    assert_eq!(stats.method_not_found_errors, 0);
    assert_eq!(stats.average_processing_time, Duration::from_millis(0));
}

/// Tests REQ_MSG_041.
///
/// RpcClient does not send to the SD port when no endpoint is configured.
#[test]
fn client_fails_without_remote_endpoint() {
    let client = rpc_client(CLIENT_ID, 0x01);
    assert!(client.initialize());

    let mut timeout = RpcTimeout::default();
    timeout.response_timeout = Duration::from_millis(200);
    let result = client.call_method_sync(TEST_SERVICE_ID, TEST_METHOD_ID, &[], &timeout);
    assert_eq!(result.result, RpcResult::SERVICE_NOT_AVAILABLE);

    client.shutdown();
}

/// Tests feat_req_someip_92, REQ_MSG_041.
///
/// Default RpcServer bind is not the SD port 30490.
#[test]
fn server_default_port_is_not_sd_port() {
    let server = default_rpc_server(TEST_SERVICE_ID);
    assert!(server.initialize());
    assert_eq!(server.get_local_endpoint().get_port(), SOMEIP_DEFAULT_RPC_PORT);
    assert_ne!(server.get_local_endpoint().get_port(), 30490);
    server.shutdown();
}

/// Tests REQ_MSG_041, feat_req_someip_92.
///
/// Interface Version 0x02 (service major) round-trips request/response.
#[test]
fn interface_version_two_round_trip() {
    let major: u8 = 0x02;
    let server = rpc_server(TEST_SERVICE_ID, major, &Endpoint::new(b"127.0.0.1", 0));
    assert!(server.register_method(
        TEST_METHOD_ID,
        method(|_, _, input, out| {
            *out = input.clone();
            RpcResult::SUCCESS
        }),
        MethodSemantics::REQUEST_RESPONSE,
    ));
    assert!(server.initialize());
    assert_ne!(server.get_local_endpoint().get_port(), 30490);
    assert_ne!(server.get_local_endpoint().get_port(), 0);

    let client = rpc_client(CLIENT_ID, major);
    assert!(client.initialize());
    client.set_remote_endpoint(&server.get_local_endpoint());

    let params: ByteBuffer = vec![0x11, 0x22];
    let mut timeout = RpcTimeout::default();
    timeout.response_timeout = Duration::from_millis(2000);
    let result = client.call_method_sync(TEST_SERVICE_ID, TEST_METHOD_ID, &params, &timeout);
    assert_eq!(result.result, RpcResult::SUCCESS);
    assert_eq!(result.return_values, params);

    client.shutdown();
    server.shutdown();
}

/// Tests REQ_MSG_042, feat_req_someip_92.
///
/// RpcServer returns E_WRONG_INTERFACE_VERSION when request major mismatches.
#[test]
fn wrong_interface_version_returns_error() {
    let server = rpc_server(TEST_SERVICE_ID, 0x02, &Endpoint::new(b"127.0.0.1", 0));
    assert!(server.register_method(
        TEST_METHOD_ID,
        method(|_, _, _, _| RpcResult::SUCCESS),
        MethodSemantics::REQUEST_RESPONSE,
    ));
    assert!(server.initialize());

    let probe = udp_transport();
    assert_eq!(probe.start(), Result::SUCCESS);

    let mut request = Message::with_ids(
        MessageId::new(TEST_SERVICE_ID, TEST_METHOD_ID),
        RequestId::new(CLIENT_ID, 0x0001),
        MessageType::REQUEST,
        ReturnCode::E_OK,
    );
    request.set_interface_version(0x01);
    assert_eq!(probe.send_message(&request, &server.get_local_endpoint()), Result::SUCCESS);

    let reply = wait_for_udp_message(&probe, DEFAULT_RETRIES);
    assert!(reply.is_some());
    let reply = reply.unwrap();
    assert_eq!(reply.get_message_type(), MessageType(0x81));
    assert_eq!(reply.get_return_code(), ReturnCode::E_WRONG_INTERFACE_VERSION);
    assert_eq!(reply.get_interface_version(), 0x01);

    let _ = probe.stop();
    server.shutdown();
}

/// Tests REQ_MSG_041.
///
/// RpcClient does not treat a response with the wrong Interface Version as success.
#[test]
fn client_rejects_mismatched_response_interface_version() {
    let spy = udp_transport();
    assert_eq!(spy.start(), Result::SUCCESS);

    let client = rpc_client(CLIENT_ID, 0x02);
    assert!(client.initialize());
    client.set_remote_endpoint(&spy.get_local_endpoint());

    thread::scope(|scope| {
        let responder = scope.spawn(|| {
            let Some(req) = wait_for_udp_message(&spy, 100) else {
                return;
            };
            let mut reply = Message::with_ids(
                MessageId::new(req.get_service_id(), req.get_method_id()),
                req.get_request_id(),
                MessageType::RESPONSE,
                ReturnCode::E_OK,
            );
            reply.set_interface_version(0x01);
            let _ = spy.send_message(
                &reply,
                &Endpoint::new(b"127.0.0.1", client.get_local_endpoint().get_port()),
            );
        });

        let mut timeout = RpcTimeout::default();
        timeout.response_timeout = Duration::from_millis(2000);
        let result = client.call_method_sync(TEST_SERVICE_ID, TEST_METHOD_ID, &[], &timeout);
        let _ = responder.join();
        assert_eq!(result.result, RpcResult::WRONG_INTERFACE_VERSION);
    });

    client.shutdown();
    let _ = spy.stop();
}

/// Tests REQ_MSG_052.
///
/// send_request_no_return writes message type 0x01 and does not wait.
#[test]
fn fire_and_forget_wire_type_no_wait() {
    let spy = udp_transport();
    assert_eq!(spy.start(), Result::SUCCESS);

    let client = rpc_client(CLIENT_ID, 0x02);
    assert!(client.initialize());

    let params: ByteBuffer = vec![0xAB];
    let start = Instant::now();
    assert!(client.send_request_no_return(
        TEST_SERVICE_ID,
        TEST_METHOD_ID,
        &params,
        &spy.get_local_endpoint()
    ));
    let elapsed = start.elapsed();
    assert!(elapsed < Duration::from_millis(500));

    let got = wait_for_udp_message(&spy, DEFAULT_RETRIES);
    assert!(got.is_some());
    let got = got.unwrap();
    assert_eq!(got.get_message_type(), MessageType::REQUEST_NO_RETURN);
    assert_eq!(got.get_message_type().0, 0x01);
    assert_eq!(got.get_interface_version(), 0x02);
    assert_eq!(got.get_return_code(), ReturnCode::E_OK);
    assert_eq!(*got.get_payload(), params);

    let extra = spy.receive_message();
    assert!(extra.is_none());

    client.shutdown();
    let _ = spy.stop();
}

/// Tests REQ_MSG_052.
///
/// Fire-and-forget method does not send RESPONSE; REQUEST gets E_WRONG_MESSAGE_TYPE.
#[test]
fn fire_and_forget_server_does_not_respond() {
    let calls = Arc::new(AtomicI32::new(0));
    let server = rpc_server(TEST_SERVICE_ID, 0x01, &Endpoint::new(b"127.0.0.1", 0));
    assert!(server.register_method(
        TEST_METHOD_ID,
        method({
            let calls = calls.clone();
            move |_, _, _, _| {
                calls.fetch_add(1, Ordering::SeqCst);
                RpcResult::SUCCESS
            }
        }),
        MethodSemantics::FIRE_AND_FORGET,
    ));
    assert!(server.initialize());

    let probe = udp_transport();
    assert_eq!(probe.start(), Result::SUCCESS);

    let no_return = Message::with_ids(
        MessageId::new(TEST_SERVICE_ID, TEST_METHOD_ID),
        RequestId::new(CLIENT_ID, 0x0002),
        MessageType::REQUEST_NO_RETURN,
        ReturnCode::E_OK,
    );
    assert_eq!(probe.send_message(&no_return, &server.get_local_endpoint()), Result::SUCCESS);

    let mut i = 0;
    while i < 50 && calls.load(Ordering::SeqCst) == 0 {
        thread::sleep(Duration::from_millis(10));
        i += 1;
    }
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    let unexpected = wait_for_udp_message(&probe, 20);
    assert!(unexpected.is_none());

    let request = Message::with_ids(
        MessageId::new(TEST_SERVICE_ID, TEST_METHOD_ID),
        RequestId::new(CLIENT_ID, 0x0003),
        MessageType::REQUEST,
        ReturnCode::E_OK,
    );
    assert_eq!(probe.send_message(&request, &server.get_local_endpoint()), Result::SUCCESS);

    let err = wait_for_udp_message(&probe, DEFAULT_RETRIES);
    assert!(err.is_some());
    let err = err.unwrap();
    assert_eq!(err.get_message_type(), MessageType(0x81));
    assert_eq!(err.get_return_code(), ReturnCode::E_WRONG_MESSAGE_TYPE);

    let _ = probe.stop();
    server.shutdown();
}

/// Tests REQ_TRANSPORT_026.
///
/// RpcServer surfaces deserialize rejection through the public handler.
#[test]
fn server_rejection_handler_sees_malformed_request() {
    let server = rpc_server(TEST_SERVICE_ID, 0x01, &Endpoint::new(b"127.0.0.1", 0));
    let method_calls = Arc::new(AtomicI32::new(0));
    assert!(server.register_method(
        TEST_METHOD_ID,
        method({
            let method_calls = method_calls.clone();
            move |_, _, _, _| {
                method_calls.fetch_add(1, Ordering::SeqCst);
                RpcResult::SUCCESS
            }
        }),
        MethodSemantics::REQUEST_RESPONSE,
    ));

    let rejections: Arc<Mutex<Vec<MessageRejectionInfo>>> = Arc::new(Mutex::new(Vec::new()));
    server.set_message_rejection_handler(Some(Arc::new({
        let rejections = rejections.clone();
        move |info: &MessageRejectionInfo| {
            rejections.lock().unwrap().push(info.clone());
        }
    })));
    assert!(server.initialize());

    let probe = udp_transport();
    assert_eq!(probe.start(), Result::SUCCESS);

    let mut bad = Message::with_ids(
        MessageId::new(TEST_SERVICE_ID, TEST_METHOD_ID),
        RequestId::new(CLIENT_ID, 0x0001),
        MessageType::REQUEST,
        ReturnCode::E_OK,
    );
    bad.set_protocol_version(0x99);
    assert_eq!(probe.send_message(&bad, &server.get_local_endpoint()), Result::SUCCESS);

    let mut saw_rejection = false;
    for _ in 0..50 {
        saw_rejection = !rejections.lock().unwrap().is_empty();
        if saw_rejection {
            break;
        }
        thread::sleep(Duration::from_millis(10));
    }

    assert!(saw_rejection);
    assert_eq!(method_calls.load(Ordering::SeqCst), 0);
    {
        let rejections = rejections.lock().unwrap();
        assert_eq!(rejections.len(), 1);
        assert_eq!(rejections[0].result, Result::MALFORMED_MESSAGE);
        assert!(rejections[0].has_message_id);
        assert_eq!(rejections[0].message_id.service_id, TEST_SERVICE_ID);
    }

    let _ = probe.stop();
    server.shutdown();
}
