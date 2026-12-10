// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0
//
// Ported from zephyr/samples/someip_server/src/main.cpp, Copyright (c) 2025 Vinicius
// Tadeu Zein.

//! The Rust twin of `zephyr/samples/someip_server`: it answers the hello method of
//! service 0x1000 on UDP port 30490, and prints what the C++ sample prints.

#![no_std]

extern crate alloc;

use alloc::sync::Arc;
use alloc::vec::Vec;
use core::sync::atomic::{AtomicU32, Ordering};
use core::time::Duration;

use opensomeip_common::Result;
use opensomeip_platform::thread::this_thread;
use opensomeip_someip::{Message, MessageId, MessagePtr, MessageType, RequestId, ReturnCode};
use opensomeip_transport::{
    Endpoint, ITransport, ITransportListener, UdpTransport, UdpTransportConfig,
};
use rt::{Text, print};

const SERVICE_ID: u16 = 0x1000;
const METHOD_HELLO: u16 = 0x0001;
const LISTEN_PORT: u16 = 30490;

struct Server {
    transport: UdpTransport,
    count: AtomicU32,
}

impl Server {
    fn new() -> Option<Arc<Self>> {
        let transport = UdpTransport::new(
            &Endpoint::new(b"0.0.0.0", LISTEN_PORT),
            &UdpTransportConfig::default(),
        )
        .ok()?;
        let server = Arc::new(Self { transport, count: AtomicU32::new(0) });
        server.transport.set_listener(Some(server.clone()));
        Some(server)
    }

    fn start(&self) -> bool {
        if self.transport.start() != Result::SUCCESS {
            print!("[server] Failed to start transport\n");
            return false;
        }
        let ep = self.transport.get_local_endpoint();
        print!("[server] Listening on {}:{}\n", Text(ep.get_address()), ep.get_port());
        true
    }
}

impl ITransportListener for Server {
    fn on_message_received(&self, msg: MessagePtr, sender: &Endpoint) {
        print!(
            "[server] Message from {}:{}  service={:#06X} method={:#06X}\n",
            Text(sender.get_address()),
            sender.get_port(),
            msg.get_service_id(),
            msg.get_method_id()
        );

        if msg.get_service_id() != SERVICE_ID
            || msg.get_method_id() != METHOD_HELLO
            || !msg.is_request()
        {
            print!("[server] Ignoring non-matching message\n");
            return;
        }

        let text = msg.get_payload();
        print!("[server] Client says: '{}'\n", Text(text));

        let mut reply: Vec<u8> = b"Server got: ".to_vec();
        reply.extend_from_slice(text);

        let mut response = Message::with_ids(
            MessageId::new(SERVICE_ID, METHOD_HELLO),
            RequestId::new(msg.get_client_id(), msg.get_session_id()),
            MessageType::RESPONSE,
            ReturnCode::E_OK,
        );
        response.set_payload_from(&reply);

        let rc = self.transport.send_message(&response, sender);
        if rc == Result::SUCCESS {
            print!("[server] Replied: '{}'\n", Text(&reply));
            self.count.fetch_add(1, Ordering::SeqCst);
        } else {
            print!("[server] Send failed: {}\n", rc as i32);
        }
    }

    fn on_connection_lost(&self, _endpoint: &Endpoint) {}

    fn on_connection_established(&self, _endpoint: &Endpoint) {}

    fn on_error(&self, err: Result) {
        print!("[server] Transport error: {}\n", err as i32);
    }
}

/// The sample's `main`.
#[unsafe(no_mangle)]
pub extern "C" fn rust_main() -> i32 {
    print!("=== SOME/IP Server (Zephyr native_sim) ===\n");

    let Some(server) = Server::new() else {
        return 1;
    };
    if !server.start() {
        return 1;
    }

    print!("[server] Waiting for requests... (runs until killed)\n");

    loop {
        this_thread::sleep_for(Duration::from_millis(100));
    }
}
