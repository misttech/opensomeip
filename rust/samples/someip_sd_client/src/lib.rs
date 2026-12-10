// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0
//
// Ported from zephyr/samples/someip_sd_client/src/main.cpp, Copyright (c) 2025 Vinicius
// Tadeu Zein.

//! The Rust twin of `zephyr/samples/someip_sd_client`: it finds service 0x1000 by
//! Service Discovery and sends it three requests. It prints what the C++ sample prints.

#![no_std]

extern crate alloc;

use alloc::sync::Arc;
use alloc::vec::Vec;
use core::ffi::{CStr, c_char};
use core::time::Duration;

use opensomeip_common::Result;
use opensomeip_platform::thread::{Locked, this_thread};
use opensomeip_sd::{SdClient, SdConfig, ServiceInstance};
use opensomeip_someip::{Message, MessageId, MessageType, RequestId, ReturnCode};
use opensomeip_transport::{Endpoint, ITransport, UdpTransport, UdpTransportConfig};
use rt::{Text, print};

const SERVICE_ID: u16 = 0x1000;
const METHOD_HELLO: u16 = 0x0001;

unsafe extern "C" {
    /// `CONFIG_SOMEIP_SAMPLE_UNICAST_ADDR`, from `config.c`.
    fn sample_unicast_addr() -> *const c_char;
}

/// The address and port of the service once it is found: the C++ `discovered`,
/// `disc_address` and `disc_port`.
type Discovered = Arc<Locked<Option<(Vec<u8>, u16)>>>;

fn on_found(discovered: &Discovered, services: &[ServiceInstance]) {
    for svc in services {
        if svc.service_id == SERVICE_ID && !svc.ip_address.is_empty() && svc.port != 0 {
            *discovered.lock() = Some((svc.ip_address.clone(), svc.port));
            print!(
                "[sd] Discovered service {:#06X} at {}:{}\n",
                svc.service_id,
                Text(&svc.ip_address),
                svc.port
            );
        }
    }
}

fn send_and_recv(tp: &UdpTransport, server: &Endpoint, text: &[u8], session: u16) -> bool {
    let mut req = Message::with_ids(
        MessageId::new(SERVICE_ID, METHOD_HELLO),
        RequestId::new(0x0001, session),
        MessageType::REQUEST,
        ReturnCode::E_OK,
    );
    req.set_payload_from(text);

    if tp.send_message(&req, server) != Result::SUCCESS {
        print!("[client] Send failed\n");
        return false;
    }

    for _ in 0..50 {
        if let Some(resp) = tp.receive_message() {
            print!("[client] Response: '{}'\n", Text(resp.get_payload()));
            return true;
        }
        this_thread::sleep_for(Duration::from_millis(20));
    }
    print!("[client] Timeout waiting for response\n");
    false
}

/// The sample's `main`.
#[unsafe(no_mangle)]
pub extern "C" fn rust_main() -> i32 {
    print!("=== SOME/IP SD Client (Zephyr native_sim) ===\n");

    let cfg = SdConfig {
        multicast_address: b"239.255.255.251".to_vec(),
        multicast_port: 30490,
        // SAFETY: the function returns a string constant of the application's.
        unicast_address: unsafe { CStr::from_ptr(sample_unicast_addr()) }.to_bytes().to_vec(),
        ..SdConfig::default()
    };

    let sd = SdClient::new(&cfg);
    if !sd.initialize() {
        print!("[sd] Failed to initialise SD client\n");
        return 1;
    }

    print!("[sd] Finding service {:#06X} ...\n", SERVICE_ID);
    let discovered: Discovered = Arc::new(Locked::new(None));
    let found = discovered.clone();
    sd.find_service(
        SERVICE_ID,
        Some(Arc::new(move |services: &[ServiceInstance]| on_found(&found, services))),
        Duration::from_millis(10000),
    );

    let mut wait_ms = 0;
    while discovered.lock().is_none() && wait_ms < 15000 {
        this_thread::sleep_for(Duration::from_millis(200));
        wait_ms += 200;
    }

    let service = discovered.lock().clone();
    let Some((disc_address, disc_port)) = service else {
        print!("[sd] Service not found after {} ms\n", wait_ms);
        sd.shutdown();
        return 1;
    };

    // Connect to the discovered service endpoint
    let tp = UdpTransport::new(&Endpoint::new(b"0.0.0.0", 0), &UdpTransportConfig::default());
    let tp = match tp {
        Ok(tp) if tp.start() == Result::SUCCESS => tp,
        _ => {
            print!("[client] Failed to start transport\n");
            sd.shutdown();
            return 1;
        }
    };

    let server = Endpoint::new(&disc_address, disc_port);
    print!("[client] Sending requests to {}:{}\n", Text(&disc_address), disc_port);

    let msgs: [&[u8]; 3] = [b"Hello via SD!", b"Zephyr found the host", b"Goodbye"];
    let mut ok = 0;
    for (i, msg) in msgs.iter().enumerate() {
        this_thread::sleep_for(Duration::from_millis(500));
        if send_and_recv(&tp, &server, msg, (i + 1) as u16) {
            ok += 1;
        }
    }

    print!("\n=== Result: {}/3 round-trips OK ===\n", ok);

    let _ = tp.stop();
    sd.shutdown();
    if ok == 3 { 0 } else { 1 }
}
