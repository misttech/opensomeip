// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0
//
// Ported from tests/test_sd.cpp, Copyright (c) 2025 Vinicius Tadeu Zein.

// The cases of tests/test_sd.cpp that use events::EventPublisher. The others are in
// sd.rs and sd_message.rs.
//
// GoogleTest runs the cases one after another, and the SD server joins 239.255.255.251,
// so each case that opens a socket holds common::test_lock for its whole body.
// GTEST_SKIP is the skip! macro: the case returns and says so on stderr.

// A config is default-constructed and then assigned field by field, as the C++ does.
#![allow(clippy::field_reassign_with_default)]

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicU16, Ordering};
use std::thread::sleep;
use std::time::{Duration, Instant};

use common::{
    DEFAULT_RECEIVE, create_test_config, get_unique_port, loopback, ms, nonblocking_config,
    receive_sd_ack, sd_someip_message, skip, test_lock, udp_transport,
};
use opensomeip_common::Result;
use opensomeip_events::{EventConfig, EventFilter, EventPublisher, NotificationType};
use opensomeip_sd::{
    EntryType, EventGroupEntry, IPv4EndpointOption, InitialDataDelivery, SdEntry, SdMessage,
    SdServer, ServiceInstance,
};
use opensomeip_someip::{Message, SOMEIP_SD_INTERFACE_VERSION};
use opensomeip_transport::{Endpoint, ITransport, UdpTransport};

/// TC_SD_TTL_003.
///
/// EventPublisher stops delivering events to expired subscribers.
///
/// End-to-end test verifying that publish_event() filters out subscribers whose TTL has
/// elapsed — the core behavior the bug report described.
#[test]
fn event_publisher_stops_events_after_ttl_expiry() {
    let publisher = EventPublisher::new(0x1234, 0x0001, 0x01);
    publisher.set_default_client_endpoint(b"127.0.0.1", 50000);

    let mut cfg = EventConfig::default();
    cfg.event_id = 0x8001;
    cfg.eventgroup_id = 0x0001;
    cfg.notification_type = NotificationType::ON_CHANGE;
    publisher.register_event(&cfg);

    assert!(publisher.handle_subscription_with_ttl(0x0001, 0x0100, 1, &[]));
    assert!(publisher.handle_subscription_with_ttl(0x0001, 0x0200, 3600, &[]));

    let mut subs = publisher.get_subscriptions(0x0001);
    assert_eq!(subs.len(), 2, "Both subscribers active immediately after subscribe");

    sleep(ms(1500));

    subs = publisher.get_subscriptions(0x0001);
    assert_eq!(subs.len(), 1, "Short-TTL subscriber must have expired");
    assert_eq!(subs[0], 0x0200, "Only long-TTL subscriber should remain");

    let cleaned = publisher.cleanup_expired_subscriptions();
    assert_eq!(cleaned, 1);
    subs = publisher.get_subscriptions(0x0001);
    assert_eq!(subs.len(), 1);
}

fn build_flagged_subscribe(capable: bool, request_initial: bool, event_port: u16) -> Message {
    let mut entry = EventGroupEntry::new(EntryType::SUBSCRIBE_EVENTGROUP);
    entry.set_service_id(0x1234);
    entry.set_instance_id(0x0001);
    entry.set_eventgroup_id(0x0001);
    entry.set_major_version(0x01);
    entry.set_ttl(1800);
    entry.set_index1(0);
    entry.set_num_opts1(1);
    entry.set_initial_data_requested(request_initial);

    let mut option = IPv4EndpointOption::new();
    option.set_ipv4_address_from_string(b"127.0.0.1");
    option.set_port(event_port);
    option.set_protocol(0x11);

    let mut sd_msg = SdMessage::new();
    sd_msg.set_reboot(true);
    sd_msg.set_unicast(true);
    sd_msg.set_explicit_initial_data_control(capable);
    sd_msg.add_entry(entry);
    sd_msg.add_option(option);

    let mut someip_msg = sd_someip_message(0x0001);
    someip_msg.set_interface_version(SOMEIP_SD_INTERFACE_VERSION);
    someip_msg.set_payload(sd_msg.serialize());
    someip_msg
}

fn count_field_notifications(transport: &UdpTransport, timeout: Duration) -> i32 {
    let mut count = 0;
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        let Some(msg) = transport.receive_message() else {
            sleep(ms(10));
            continue;
        };
        if msg.get_method_id() == 0x8001 {
            count += 1;
        }
    }
    count
}

/// TC_SD_1194_FIELD. Tests REQ_SD_331, REQ_MSG_125, feat_req_someipsd_1188,
/// feat_req_someipsd_1194.
///
/// Capable peers select or suppress the initial field; legacy peers keep the implicit
/// burst.
#[test]
fn explicit_initial_data_controls_field_delivery() {
    let _lock = test_lock();
    let server_port = get_unique_port();
    let source_port = get_unique_port();
    let field_port = get_unique_port();

    let server_config = create_test_config(server_port, server_port);
    let server = SdServer::new(&server_config);
    assert!(server.initialize());
    let mut svc = ServiceInstance::new(0x1234, 0x0001, 1, 0);
    svc.ttl_seconds = 30;
    assert!(server.offer_service(&svc, b"127.0.0.1:30509", b"", &[0x0001]));

    let publisher = Arc::new(EventPublisher::new(0x1234, 0x0001, 0x01));
    publisher.set_default_client_endpoint(b"127.0.0.1", field_port);
    assert!(publisher.initialize());
    let mut event_cfg = EventConfig::default();
    event_cfg.event_id = 0x8001;
    event_cfg.eventgroup_id = 0x0001;
    event_cfg.is_field = true;
    assert!(publisher.register_event(&event_cfg));
    let payload = vec![0x42u8];
    assert!(publisher.publish_field(0x8001, &payload));

    // The callback holds the publisher weakly, as the C++ lambda holds a reference.
    let client_id = Arc::new(AtomicU16::new(0x0100));
    let callback_client_id = client_id.clone();
    let callback_publisher = Arc::downgrade(&publisher);
    server.set_subscription_accepted_callback(Arc::new(
        move |_: u16, _: u16, eventgroup: u16, _: &Endpoint, delivery: InitialDataDelivery| {
            let Some(publisher) = callback_publisher.upgrade() else {
                return;
            };
            let client_id = callback_client_id.load(Ordering::SeqCst);
            let filters: Vec<EventFilter> = Vec::new();
            if delivery == InitialDataDelivery::DEFAULT {
                publisher.handle_subscription_with_ttl(eventgroup, client_id, 1800, &filters);
            } else {
                publisher.handle_subscription_with_initial_events(
                    eventgroup,
                    client_id,
                    1800,
                    &filters,
                    delivery == InitialDataDelivery::REQUESTED,
                );
            }
        },
    ));

    let cfg = nonblocking_config();
    let source = udp_transport(source_port, &cfg);
    let field_rx = udp_transport(field_port, &cfg);
    assert_eq!(source.start(), Result::SUCCESS);
    assert_eq!(field_rx.start(), Result::SUCCESS);

    let server_ep = loopback(server_port);
    assert_eq!(
        source.send_message(&build_flagged_subscribe(true, true, field_port), &server_ep),
        Result::SUCCESS
    );
    let acked = receive_sd_ack(&source, DEFAULT_RECEIVE).is_some();
    if !acked {
        let _ = source.stop();
        let _ = field_rx.stop();
        publisher.shutdown();
        server.shutdown();
        skip!("ACK not received (loopback may be unavailable)");
    }
    assert_eq!(count_field_notifications(&field_rx, ms(800)), 1);

    client_id.store(0x0101, Ordering::SeqCst);
    assert_eq!(
        source.send_message(&build_flagged_subscribe(true, false, field_port), &server_ep),
        Result::SUCCESS
    );
    assert!(receive_sd_ack(&source, DEFAULT_RECEIVE).is_some());
    assert_eq!(count_field_notifications(&field_rx, ms(400)), 0);

    client_id.store(0x0102, Ordering::SeqCst);
    assert_eq!(
        source.send_message(&build_flagged_subscribe(false, false, field_port), &server_ep),
        Result::SUCCESS
    );
    assert!(receive_sd_ack(&source, DEFAULT_RECEIVE).is_some());
    assert_eq!(count_field_notifications(&field_rx, ms(800)), 1);

    client_id.store(0x0103, Ordering::SeqCst);
    assert_eq!(
        source.send_message(&build_flagged_subscribe(false, true, field_port), &server_ep),
        Result::SUCCESS
    );
    assert!(receive_sd_ack(&source, DEFAULT_RECEIVE).is_some());
    assert_eq!(count_field_notifications(&field_rx, ms(800)), 1);

    let _ = source.stop();
    let _ = field_rx.stop();
    server.shutdown();
    publisher.shutdown();
}
