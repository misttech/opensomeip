// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! `SdServer::shutdown` while FindService datagrams keep arriving.
//!
//! This case has no C++ counterpart. The C++ `shutdown` keeps the offered-services lock
//! while it stops the transport, which waits for the receive thread, and that thread
//! takes the same lock to answer a FindService: with Finds arriving, the C++ shutdown
//! does not return. The port releases the lock first (`sd_server.rs`), and this case
//! holds it to that.

mod common;

use std::net::UdpSocket;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
use std::thread;
use std::time::Duration;

use opensomeip_sd::{
    EntryType, SdConfig, SdEntry, SdMessage, SdServer, ServiceEntry, ServiceInstance,
};
use opensomeip_someip::{Message, MessageId, MessageType, RequestId, ReturnCode};

use common::test_lock;

const PORT: u16 = 20777;

/// One FindService for service 0x1234, as a SOME/IP-SD datagram.
fn find_service_datagram() -> Vec<u8> {
    let mut find = ServiceEntry::new(EntryType::FIND_SERVICE);
    find.set_service_id(0x1234);
    find.set_instance_id(0xFFFF);
    find.set_major_version(0xFF);
    find.set_ttl(3);
    let mut sd = SdMessage::new();
    sd.add_entry(find);

    let mut message = Message::with_ids(
        MessageId::new(0xFFFF, 0x8100),
        RequestId::new(0x0000, 0x0001),
        MessageType::NOTIFICATION,
        ReturnCode::E_OK,
    );
    message.set_payload(sd.serialize());
    message.serialize()
}

#[test]
fn shutdown_returns_while_find_service_keeps_arriving() {
    let _lock = test_lock();
    let datagram = find_service_datagram();

    for round in 1..=50 {
        let config = SdConfig {
            unicast_address: b"127.0.0.1".to_vec(),
            unicast_port: PORT,
            multicast_port: PORT,
            ..SdConfig::default()
        };
        let server = SdServer::new(&config);
        assert!(server.initialize(), "round {round}");
        let mut instance = ServiceInstance::new(0x1234, 0x0001, 1, 0);
        instance.ttl_seconds = 30;
        assert!(server.offer_service(&instance, b"127.0.0.1:30509", b"", &[]));

        let flood = Arc::new(AtomicBool::new(true));
        let sender = {
            let (flood, datagram) = (flood.clone(), datagram.clone());
            thread::spawn(move || {
                let socket = UdpSocket::bind("127.0.0.1:0").unwrap();
                while flood.load(Ordering::SeqCst) {
                    let _ = socket.send_to(&datagram, ("127.0.0.1", PORT));
                }
            })
        };

        thread::sleep(Duration::from_millis(20));

        let (done, finished) = mpsc::channel();
        let stopper = thread::spawn(move || {
            server.shutdown();
            let _ = done.send(());
        });
        let returned = finished.recv_timeout(Duration::from_secs(5)).is_ok();
        flood.store(false, Ordering::SeqCst);
        sender.join().unwrap();
        assert!(returned, "round {round}: shutdown() has not returned after 5 s");
        stopper.join().unwrap();
    }
}
