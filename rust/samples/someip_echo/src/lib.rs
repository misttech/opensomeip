// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0
//
// Ported from zephyr/samples/someip_echo/src/main.cpp, Copyright (c) 2025 Vinicius Tadeu
// Zein.

//! The Rust twin of `zephyr/samples/someip_echo`: a message through serialization and
//! back, and an endpoint. It prints what the C++ sample prints.

#![no_std]

extern crate alloc;

use alloc::vec;

use opensomeip_someip::{Message, MessageId, MessageType, RequestId, ReturnCode};
use opensomeip_transport::Endpoint;
use rt::print;

fn yes_no(value: bool) -> &'static str {
    if value { "yes" } else { "no" }
}

/// The sample's `main`.
#[unsafe(no_mangle)]
pub extern "C" fn rust_main() -> i32 {
    print!("=== SOME/IP Echo Demo on Zephyr ===\n");

    let mut msg = Message::with_ids(
        MessageId::new(0x1234, 0x0001),
        RequestId::new(0x0010, 0x0001),
        MessageType::REQUEST,
        ReturnCode::E_OK,
    );

    let payload = vec![0x48, 0x65, 0x6C, 0x6C, 0x6F]; // "Hello"
    msg.set_payload(payload);

    print!(
        "Created message: service={:#06X} method={:#06X}\n",
        msg.get_service_id(),
        msg.get_method_id()
    );
    print!("  payload size: {} bytes\n", msg.get_payload().len());

    let serialized = msg.serialize();
    print!("  serialized: {} bytes\n", serialized.len());

    let mut decoded = Message::new();
    if !decoded.deserialize(&serialized, false) {
        print!("  deserialized FAILED\n");
        return 1;
    }
    print!(
        "  deserialized OK: service={:#06X} method={:#06X}\n",
        decoded.get_service_id(),
        decoded.get_method_id()
    );

    let matches = decoded.get_service_id() == msg.get_service_id()
        && decoded.get_method_id() == msg.get_method_id()
        && decoded.get_payload() == msg.get_payload();
    print!("  round-trip: {}\n", if matches { "PASS" } else { "FAIL" });
    if !matches {
        return 1;
    }

    let ep = Endpoint::new(b"192.168.1.100", 30490);
    print!("\nEndpoint: {} (valid={}, ipv4={})\n", ep, yes_no(ep.is_valid()), yes_no(ep.is_ipv4()));
    if !ep.is_valid() {
        return 1;
    }

    print!("=== SOME/IP Echo Demo complete ===\n");
    0
}
