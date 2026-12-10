// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0
//
// Ported from zephyr/samples/someip_client/src/main.cpp, Copyright (c) 2025 Vinicius
// Tadeu Zein.

//! The Rust twin of `zephyr/samples/someip_client`: three requests to the hello method
//! of service 0x1000, each waiting for its response. It prints what the C++ sample
//! prints.

#![no_std]

extern crate alloc;

use core::ffi::{CStr, c_char};
use core::time::Duration;

use opensomeip_common::Result;
use opensomeip_platform::thread::this_thread;
use opensomeip_platform::time::steady_now;
use opensomeip_someip::{Message, MessageId, MessageType, RequestId, ReturnCode};
use opensomeip_transport::{Endpoint, ITransport, UdpTransport, UdpTransportConfig};
use rt::{Text, print};

const SERVICE_ID: u16 = 0x1000;
const METHOD_HELLO: u16 = 0x0001;
const SERVER_PORT: u16 = 30490;
const TIMEOUT_MS: u64 = 3000;

unsafe extern "C" {
    /// `CONFIG_SOMEIP_SAMPLE_SERVER_ADDR`, from `config.c`.
    fn sample_server_addr() -> *const c_char;
    /// `CONFIG_SOMEIP_SAMPLE_CLIENT_PORT`, from `config.c`.
    fn sample_client_port() -> u16;
}

fn send_and_receive(
    transport: &UdpTransport,
    server: &Endpoint,
    text: &[u8],
    session_id: u16,
) -> bool {
    let mut request = Message::with_ids(
        MessageId::new(SERVICE_ID, METHOD_HELLO),
        RequestId::new(0x0001, session_id),
        MessageType::REQUEST,
        ReturnCode::E_OK,
    );
    request.set_payload_from(text);

    print!("[client] Sending: '{}' (session {:#06X})\n", Text(text), session_id);
    let rc = transport.send_message(&request, server);
    if rc != Result::SUCCESS {
        print!("[client] Send failed: {}\n", rc as i32);
        return false;
    }

    let deadline = steady_now() + Duration::from_millis(TIMEOUT_MS);
    while steady_now() < deadline {
        if let Some(reply) = transport.receive_message()
            && reply.get_service_id() == SERVICE_ID
            && reply.get_method_id() == METHOD_HELLO
            && reply.is_response()
        {
            print!("[client] Response: '{}'\n", Text(reply.get_payload()));
            return true;
        }
        this_thread::sleep_for(Duration::from_millis(10));
    }

    print!("[client] Timeout waiting for response\n");
    false
}

/// The sample's `main`.
#[unsafe(no_mangle)]
pub extern "C" fn rust_main() -> i32 {
    print!("=== SOME/IP Client (Zephyr native_sim) ===\n");

    // SAFETY: the function takes nothing and returns a constant.
    let client_ep = Endpoint::new(b"0.0.0.0", unsafe { sample_client_port() });
    let Ok(transport) = UdpTransport::new(&client_ep, &UdpTransportConfig::default()) else {
        return 1;
    };

    if transport.start() != Result::SUCCESS {
        print!("[client] Failed to start transport\n");
        return 1;
    }

    let bound = transport.get_local_endpoint();
    print!("[client] Bound to port {}\n", bound.get_port());

    // SAFETY: the function returns a string constant of the application's.
    let server_addr = unsafe { CStr::from_ptr(sample_server_addr()) };
    let server = Endpoint::new(server_addr.to_bytes(), SERVER_PORT);

    let messages: [&[u8]; 3] = [b"Hello from Zephyr!", b"SOME/IP on RTOS works", b"Goodbye"];

    let mut ok = 0;
    for (i, message) in messages.iter().enumerate() {
        if send_and_receive(&transport, &server, message, (i + 1) as u16) {
            ok += 1;
        }
        this_thread::sleep_for(Duration::from_millis(100));
    }

    let _ = transport.stop();
    print!("\n=== Result: {}/3 round-trips OK ===\n", ok);
    if ok == 3 { 0 } else { 1 }
}
