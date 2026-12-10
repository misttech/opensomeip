// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0
//
// Ported from tests/test_events.cpp, Copyright (c) 2025 Vinicius Tadeu Zein.

// tests/test_events.cpp. Every case there has a counterpart here.
//
// GoogleTest runs the cases one after another. The two cases that bind the SOME/IP-SD port
// on the loopback interface hold SD_PORT_LOCK.

// A config is default-constructed and then assigned field by field, as the C++ does.
#![allow(clippy::field_reassign_with_default)]
// A payload is built by push_back, as the C++ builds it.
#![allow(clippy::vec_init_then_push)]

mod common;

use std::sync::{Arc, Mutex, PoisonError};
use std::thread;
use std::time::{Duration, Instant};

use opensomeip_common::Result;
use opensomeip_events::{
    EventConfig, EventFilter, EventNotification, EventNotificationCallback, EventPublisher,
    EventResult, EventSubscriber, EventSubscription, FieldSetOutcome, NotificationType,
    Reliability, SubscriptionState,
};
use opensomeip_platform::buffer_pool::ByteBuffer;
use opensomeip_someip::{Message, MessageId, MessagePtr, MessageType, RequestId, ReturnCode};
use opensomeip_transport::{
    Endpoint, ITransport, UdpTransport, UdpTransportConfig, someip_sd_multicast_endpoint,
};

use common::ignore;

/// Held by the cases that bind the SOME/IP-SD port.
static SD_PORT_LOCK: Mutex<()> = Mutex::new(());

/// The C++ `transport::UdpTransport name(endpoint, config)`, for an endpoint that is valid.
fn udp_transport(local_endpoint: &Endpoint, config: &UdpTransportConfig) -> UdpTransport {
    match UdpTransport::new(local_endpoint, config) {
        Ok(transport) => transport,
        Err(error) => panic!("UdpTransport::new failed: {error:?}"),
    }
}

/// The C++ `rx_cfg` of the cases that only clear `blocking`.
fn rx_cfg() -> UdpTransportConfig {
    let mut rx_cfg = UdpTransportConfig::default();
    rx_cfg.blocking = false;
    rx_cfg
}

// Events and Subscriptions unit tests (the C++ fixture `EventsTest`).
//
// Covers event type/enum definitions and struct construction. Functional event delivery,
// subscription routing, and session handling tests belong in dedicated integration tests.
//
// Tests REQ_ARCH_001, feat_req_someip_720, feat_req_someip_730.

// Test event types and enums
#[test]
fn reliability_types() {
    assert_eq!(Reliability::UNKNOWN as u8, 0);
    assert_eq!(Reliability::UNRELIABLE as u8, 1);
    assert_eq!(Reliability::RELIABLE as u8, 2);
}

#[test]
fn notification_types() {
    assert_eq!(NotificationType::UNKNOWN as u8, 0);
    assert_eq!(NotificationType::PERIODIC as u8, 1);
    assert_eq!(NotificationType::ON_CHANGE as u8, 2);
    assert_eq!(NotificationType::ON_CHANGE_WITH_FILTER as u8, 3);
    assert_eq!(NotificationType::POLLING as u8, 4);
}

#[test]
fn subscription_states() {
    assert_eq!(SubscriptionState::REQUESTED as u8, 0);
    assert_eq!(SubscriptionState::SUBSCRIBED as u8, 1);
    assert_eq!(SubscriptionState::PENDING as u8, 2);
    assert_eq!(SubscriptionState::REJECTED as u8, 3);
    assert_eq!(SubscriptionState::EXPIRED as u8, 4);
}

// Test event configuration
#[test]
fn event_config_construction() {
    let config = EventConfig::default();

    assert_eq!(config.event_id, 0);
    assert_eq!(config.eventgroup_id, 0);
    assert_eq!(config.reliability, Reliability::UNKNOWN);
    assert_eq!(config.notification_type, NotificationType::UNKNOWN);
    assert_eq!(config.cycle_time, Duration::from_millis(1000));
    assert!(!config.is_field);
    assert_eq!(config.event_name, b"");
}

// Test event subscription
#[test]
fn event_subscription_construction() {
    let subscription = EventSubscription::new(0x1234, 0x0001, 0x8001, 0x0001);

    assert_eq!(subscription.service_id, 0x1234);
    assert_eq!(subscription.instance_id, 0x0001);
    assert_eq!(subscription.event_id, 0x8001);
    assert_eq!(subscription.eventgroup_id, 0x0001);
    assert_eq!(subscription.state, SubscriptionState::REQUESTED);
    assert_eq!(subscription.reliability, Reliability::UNKNOWN);
    assert_eq!(subscription.notification_type, NotificationType::UNKNOWN);
    assert_eq!(subscription.cycle_time, Duration::from_millis(0));
}

// Test event notification
#[test]
fn event_notification_construction() {
    let notification = EventNotification::new(0x1234, 0x0001, 0x8001);

    assert_eq!(notification.service_id, 0x1234);
    assert_eq!(notification.instance_id, 0x0001);
    assert_eq!(notification.event_id, 0x8001);
    assert_eq!(notification.client_id, 0);
    assert_eq!(notification.session_id, 0);
    assert!(notification.event_data.is_empty());
}

// Test event filter
#[test]
fn event_filter_comparison() {
    let filter1 = EventFilter { event_id: 0x8001, filter_data: vec![0x01, 0x02] };
    let filter2 = EventFilter { event_id: 0x8001, filter_data: vec![0x01, 0x02] };
    let filter3 = EventFilter { event_id: 0x8002, filter_data: vec![0x01, 0x02] };

    assert!(filter1 == filter2);
    assert!(filter1 != filter3);
}

// Test publication policies (implicitly tested through enums above)

// Test result codes
#[test]
fn event_result_codes() {
    assert_eq!(EventResult::SUCCESS as i32, 0);
    assert_eq!(EventResult::EVENT_NOT_FOUND as i32, 1);
    assert_eq!(EventResult::SUBSCRIPTION_FAILED as i32, 2);
    assert_eq!(EventResult::NETWORK_ERROR as i32, 3);
    assert_eq!(EventResult::TIMEOUT as i32, 4);
    assert_eq!(EventResult::INVALID_PARAMETERS as i32, 5);
}

// Test event configuration with different types
#[test]
fn event_config_periodic() {
    let mut config = EventConfig::default();
    config.event_id = 0x8001;
    config.eventgroup_id = 0x0001;
    config.reliability = Reliability::UNRELIABLE;
    config.notification_type = NotificationType::PERIODIC;
    config.cycle_time = Duration::from_millis(500);
    config.is_field = false;
    config.event_name = b"PeriodicSensor".to_vec();

    assert_eq!(config.event_id, 0x8001);
    assert_eq!(config.notification_type, NotificationType::PERIODIC);
    assert_eq!(config.cycle_time, Duration::from_millis(500));
    assert!(!config.is_field);
    assert_eq!(config.event_name, b"PeriodicSensor");
}

#[test]
fn event_config_on_change() {
    let mut config = EventConfig::default();
    config.event_id = 0x8002;
    config.eventgroup_id = 0x0001;
    config.reliability = Reliability::RELIABLE;
    config.notification_type = NotificationType::ON_CHANGE;
    config.is_field = true;
    config.event_name = b"OnChangeField".to_vec();

    assert_eq!(config.event_id, 0x8002);
    assert_eq!(config.notification_type, NotificationType::ON_CHANGE);
    assert!(config.is_field);
    assert_eq!(config.event_name, b"OnChangeField");
}

// Test event subscription state transitions
#[test]
fn subscription_state_transitions() {
    let mut subscription = EventSubscription::new(0x1234, 0x0001, 0x8001, 0x0001);

    // Initial state
    assert_eq!(subscription.state, SubscriptionState::REQUESTED);

    // Simulate state changes
    subscription.state = SubscriptionState::PENDING;
    assert_eq!(subscription.state, SubscriptionState::PENDING);

    subscription.state = SubscriptionState::SUBSCRIBED;
    assert_eq!(subscription.state, SubscriptionState::SUBSCRIBED);

    subscription.state = SubscriptionState::EXPIRED;
    assert_eq!(subscription.state, SubscriptionState::EXPIRED);
}

// Test event notification data handling
#[test]
fn event_notification_data() {
    let mut notification = EventNotification::new(0x1234, 0x0001, 0x8001);

    let test_data: ByteBuffer = vec![0x01, 0x02, 0x03, 0x04, 0x05];
    notification.event_data = test_data;
    notification.client_id = 0xABCD;
    notification.session_id = 0x1234;

    assert_eq!(notification.event_data.len(), 5);
    assert_eq!(notification.event_data[0], 0x01);
    assert_eq!(notification.event_data[4], 0x05);
    assert_eq!(notification.client_id, 0xABCD);
    assert_eq!(notification.session_id, 0x1234);
}

// Test event filter with different data
#[test]
fn event_filter_complex() {
    let mut filter = EventFilter::default();
    filter.event_id = 0x8001;
    filter.filter_data = vec![0xFF, 0x00, 0xAA, 0x55];

    assert_eq!(filter.event_id, 0x8001);
    assert_eq!(filter.filter_data.len(), 4);
    assert_eq!(filter.filter_data[0], 0xFF);
    assert_eq!(filter.filter_data[3], 0x55);
}

// Test publication policy enum values (implicitly tested above)

// Test that event configurations can be copied and compared
#[test]
fn event_config_copy() {
    let mut config1 = EventConfig::default();
    config1.event_id = 0x8001;
    config1.eventgroup_id = 0x0001;
    config1.reliability = Reliability::UNRELIABLE;
    config1.notification_type = NotificationType::PERIODIC;
    config1.cycle_time = Duration::from_millis(1000);
    config1.is_field = false;
    config1.event_name = b"TestEvent".to_vec();

    let config2 = config1.clone(); // Copy

    assert_eq!(config2.event_id, config1.event_id);
    assert_eq!(config2.eventgroup_id, config1.eventgroup_id);
    assert_eq!(config2.reliability, config1.reliability);
    assert_eq!(config2.notification_type, config1.notification_type);
    assert_eq!(config2.cycle_time, config1.cycle_time);
    assert_eq!(config2.is_field, config1.is_field);
    assert_eq!(config2.event_name, config1.event_name);
}

// ============================================================================
// Subscription TTL Enforcement Tests (Issue #266)
//
// These tests verify that the server-side EventPublisher correctly tracks
// subscription TTL and stops considering subscribers whose TTL has expired.
// ============================================================================

const TEST_SERVICE_ID: u16 = 0x1234;
const TEST_INSTANCE_ID: u16 = 0x0001;
const TEST_EVENTGROUP_ID: u16 = 0x0001;
const TEST_CLIENT_A: u16 = 0x0100;
const TEST_CLIENT_B: u16 = 0x0200;

/// The C++ fixture `EventsSubscriptionTTLTest`: its `publisher`, after SetUp.
fn ttl_publisher() -> EventPublisher {
    let publisher = EventPublisher::new(TEST_SERVICE_ID, TEST_INSTANCE_ID, 0x01);
    publisher.set_default_client_endpoint(b"127.0.0.1", 50000);
    publisher
}

/// TC_EVT_TTL_001: Subscription with explicit TTL is stored and retrievable.
#[test]
fn subscription_with_ttl_stored() {
    let publisher = ttl_publisher();
    assert!(publisher.handle_subscription_with_ttl(TEST_EVENTGROUP_ID, TEST_CLIENT_A, 3600, &[]));

    let subs = publisher.get_subscriptions(TEST_EVENTGROUP_ID);
    assert_eq!(subs.len(), 1);
    assert_eq!(subs[0], TEST_CLIENT_A);
}

/// TC_EVT_TTL_002: Subscription with short TTL expires and is no longer returned.
///
/// This is the core regression: before the fix, a subscription persisted forever
/// regardless of TTL.
#[test]
fn subscription_expires_after_ttl() {
    let publisher = ttl_publisher();
    assert!(publisher.handle_subscription_with_ttl(TEST_EVENTGROUP_ID, TEST_CLIENT_A, 1, &[]));

    let subs = publisher.get_subscriptions(TEST_EVENTGROUP_ID);
    assert_eq!(subs.len(), 1, "Subscription should be active immediately after subscribe");

    thread::sleep(Duration::from_millis(1500));

    let subs = publisher.get_subscriptions(TEST_EVENTGROUP_ID);
    assert_eq!(subs.len(), 0, "Subscription must expire after TTL elapses");
}

/// TC_EVT_TTL_003: TTL=0 means StopSubscribeEventgroup — immediate removal.
#[test]
fn ttl_zero_means_stop_subscribe() {
    let publisher = ttl_publisher();
    assert!(publisher.handle_subscription_with_ttl(TEST_EVENTGROUP_ID, TEST_CLIENT_A, 3600, &[]));

    let subs = publisher.get_subscriptions(TEST_EVENTGROUP_ID);
    assert_eq!(subs.len(), 1);

    publisher.handle_subscription_with_ttl(TEST_EVENTGROUP_ID, TEST_CLIENT_A, 0, &[]);

    let subs = publisher.get_subscriptions(TEST_EVENTGROUP_ID);
    assert_eq!(subs.len(), 0, "TTL=0 must immediately remove subscription");
}

/// TC_EVT_TTL_004: Re-subscribing before expiry refreshes the TTL.
#[test]
fn resubscribe_refreshes_ttl() {
    let publisher = ttl_publisher();
    assert!(publisher.handle_subscription_with_ttl(TEST_EVENTGROUP_ID, TEST_CLIENT_A, 1, &[]));

    thread::sleep(Duration::from_millis(600));

    assert!(publisher.handle_subscription_with_ttl(TEST_EVENTGROUP_ID, TEST_CLIENT_A, 3600, &[]));

    thread::sleep(Duration::from_millis(600));

    let subs = publisher.get_subscriptions(TEST_EVENTGROUP_ID);
    assert_eq!(subs.len(), 1, "Re-subscription should have refreshed TTL");
}

/// TC_EVT_TTL_005: cleanup_expired_subscriptions removes only expired entries.
#[test]
fn cleanup_expired_subscriptions() {
    let publisher = ttl_publisher();
    assert!(publisher.handle_subscription_with_ttl(TEST_EVENTGROUP_ID, TEST_CLIENT_A, 1, &[]));
    assert!(publisher.handle_subscription_with_ttl(TEST_EVENTGROUP_ID, TEST_CLIENT_B, 3600, &[]));

    thread::sleep(Duration::from_millis(1500));

    let removed = publisher.cleanup_expired_subscriptions();
    assert_eq!(removed, 1);

    let subs = publisher.get_subscriptions(TEST_EVENTGROUP_ID);
    assert_eq!(subs.len(), 1);
    assert_eq!(subs[0], TEST_CLIENT_B);
}

/// TC_EVT_TTL_006: TTL=0xFFFFFF (24-bit max) means infinite — never expires.
#[test]
fn infinite_ttl_never_expires() {
    let publisher = ttl_publisher();
    assert!(publisher.handle_subscription_with_ttl(
        TEST_EVENTGROUP_ID,
        TEST_CLIENT_A,
        0xFF_FFFF,
        &[]
    ));

    publisher.cleanup_expired_subscriptions();
    let subs = publisher.get_subscriptions(TEST_EVENTGROUP_ID);
    assert_eq!(subs.len(), 1);
}

/// TC_EVT_TTL_007: Backward-compatible handle_subscription (no TTL) uses infinite TTL.
#[test]
fn backward_compatible_subscription_is_infinite() {
    let publisher = ttl_publisher();
    assert!(publisher.handle_subscription(TEST_EVENTGROUP_ID, TEST_CLIENT_A, &[]));

    publisher.cleanup_expired_subscriptions();
    let subs = publisher.get_subscriptions(TEST_EVENTGROUP_ID);
    assert_eq!(subs.len(), 1, "Default (no TTL) subscription must not expire");
}

/// TC_EVT_TTL_008: Multiple subscribers with different TTLs expire independently.
#[test]
fn multiple_subscribers_different_ttl() {
    let publisher = ttl_publisher();
    assert!(publisher.handle_subscription_with_ttl(TEST_EVENTGROUP_ID, TEST_CLIENT_A, 1, &[]));
    assert!(publisher.handle_subscription_with_ttl(TEST_EVENTGROUP_ID, TEST_CLIENT_B, 10, &[]));

    let subs = publisher.get_subscriptions(TEST_EVENTGROUP_ID);
    assert_eq!(subs.len(), 2);

    thread::sleep(Duration::from_millis(1500));

    let subs = publisher.get_subscriptions(TEST_EVENTGROUP_ID);
    assert_eq!(subs.len(), 1, "Only short-TTL subscriber should have expired");
    assert_eq!(subs[0], TEST_CLIENT_B);
}

/// TC_EVT_TTL_009: TTL=0 for a non-existent subscription returns false.
#[test]
fn stop_subscribe_non_existent_returns_false() {
    let publisher = ttl_publisher();
    let result = publisher.handle_subscription_with_ttl(TEST_EVENTGROUP_ID, TEST_CLIENT_A, 0, &[]);
    assert!(!result, "StopSubscribe for unknown client should return false");
}

/// TC_EVT_FIELD_001: A new subscriber receives the current field value after Subscribe.
/// Tests REQ_MSG_125.
#[test]
fn event_publisher_sends_initial_field_on_new_subscription() {
    let rx_cfg = rx_cfg();
    let rx = udp_transport(&Endpoint::new(b"0.0.0.0", 0), &rx_cfg);
    assert_eq!(rx.start(), Result::SUCCESS);
    let port = rx.get_local_endpoint().get_port();

    let publisher = EventPublisher::new(0x1234, 0x0001, 0x01);
    publisher.set_default_client_endpoint(b"127.0.0.1", port);
    assert!(publisher.initialize());

    let mut cfg = EventConfig::default();
    cfg.event_id = 0x8001;
    cfg.eventgroup_id = 0x0001;
    cfg.is_field = true;
    cfg.notification_type = NotificationType::ON_CHANGE;
    assert!(publisher.register_event(&cfg));

    let mut payload = ByteBuffer::new();
    payload.push(0x11);
    payload.push(0x22);
    payload.push(0x33);
    assert!(publisher.publish_field(0x8001, &payload));

    assert!(publisher.handle_subscription_with_ttl(0x0001, 0x0100, 3600, &[]));

    let mut got = false;
    let mut received = ByteBuffer::new();
    let deadline = Instant::now() + Duration::from_millis(1500);
    while Instant::now() < deadline && !got {
        let Some(msg) = rx.receive_message() else {
            thread::sleep(Duration::from_millis(10));
            continue;
        };
        if msg.get_method_id() == 0x8001 {
            received = msg.get_payload().clone();
            got = true;
        }
    }

    publisher.shutdown();
    let _ = rx.stop();
    assert!(got);
    assert_eq!(received.len(), 3);
    assert_eq!(received[0], 0x11);
    assert_eq!(received[1], 0x22);
    assert_eq!(received[2], 0x33);
}

/// TC_EVT_FIELD_003: Periodic republish of a field keeps the cached value.
/// Tests REQ_MSG_125.
#[test]
fn periodic_field_publish_keeps_cached_value() {
    let rx_cfg = rx_cfg();
    let rx = udp_transport(&Endpoint::new(b"0.0.0.0", 0), &rx_cfg);
    assert_eq!(rx.start(), Result::SUCCESS);
    let port = rx.get_local_endpoint().get_port();

    let publisher = EventPublisher::new(0x1234, 0x0001, 0x01);
    publisher.set_default_client_endpoint(b"127.0.0.1", port);
    assert!(publisher.initialize());

    let mut cfg = EventConfig::default();
    cfg.event_id = 0x8001;
    cfg.eventgroup_id = 0x0001;
    cfg.is_field = true;
    cfg.notification_type = NotificationType::PERIODIC;
    cfg.cycle_time = Duration::from_millis(100);
    assert!(publisher.register_event(&cfg));

    let mut payload = ByteBuffer::new();
    payload.push(0xAB);
    payload.push(0xCD);
    assert!(publisher.publish_field(0x8001, &payload));
    assert!(publisher.handle_subscription_with_ttl(0x0001, 0x0100, 3600, &[]));

    thread::sleep(Duration::from_millis(350));

    let rx2 = udp_transport(&Endpoint::new(b"0.0.0.0", 0), &rx_cfg);
    assert_eq!(rx2.start(), Result::SUCCESS);
    publisher.set_default_client_endpoint(b"127.0.0.1", rx2.get_local_endpoint().get_port());
    assert!(publisher.handle_subscription_with_ttl(0x0001, 0x0200, 3600, &[]));

    let mut got = false;
    let mut received = ByteBuffer::new();
    let deadline = Instant::now() + Duration::from_millis(1500);
    while Instant::now() < deadline && !got {
        let Some(msg) = rx2.receive_message() else {
            thread::sleep(Duration::from_millis(10));
            continue;
        };
        if msg.get_method_id() == 0x8001 {
            received = msg.get_payload().clone();
            got = true;
        }
    }

    publisher.shutdown();
    let _ = rx.stop();
    let _ = rx2.stop();
    assert!(got);
    assert_eq!(received.len(), 2);
    assert_eq!(received[0], 0xAB);
    assert_eq!(received[1], 0xCD);
}

/// TC_EVT_FIELD_002: TTL refresh of an existing client_id does not resend the initial
/// field burst. Tests REQ_MSG_125.
#[test]
fn event_publisher_no_duplicate_initial_on_refresh() {
    let rx_cfg = rx_cfg();
    let rx = udp_transport(&Endpoint::new(b"0.0.0.0", 0), &rx_cfg);
    assert_eq!(rx.start(), Result::SUCCESS);
    let port = rx.get_local_endpoint().get_port();

    let publisher = EventPublisher::new(0x1234, 0x0001, 0x01);
    publisher.set_default_client_endpoint(b"127.0.0.1", port);
    assert!(publisher.initialize());

    let mut cfg = EventConfig::default();
    cfg.event_id = 0x8001;
    cfg.eventgroup_id = 0x0001;
    cfg.is_field = true;
    assert!(publisher.register_event(&cfg));

    let mut payload = ByteBuffer::new();
    payload.push(0xAB);
    assert!(publisher.publish_field(0x8001, &payload));
    assert!(publisher.handle_subscription_with_ttl(0x0001, 0x0100, 3600, &[]));

    let mut count = 0;
    let drain_until = Instant::now() + Duration::from_millis(400);
    while Instant::now() < drain_until {
        let msg = rx.receive_message();
        if msg.is_some_and(|msg| msg.get_method_id() == 0x8001) {
            count += 1;
        } else {
            thread::sleep(Duration::from_millis(10));
        }
    }
    assert!(count >= 1);

    assert!(publisher.handle_subscription_with_ttl(0x0001, 0x0100, 3600, &[]));
    let mut extra = 0;
    let extra_until = Instant::now() + Duration::from_millis(300);
    while Instant::now() < extra_until {
        let msg = rx.receive_message();
        if msg.is_some_and(|msg| msg.get_method_id() == 0x8001) {
            extra += 1;
        } else {
            thread::sleep(Duration::from_millis(10));
        }
    }

    publisher.shutdown();
    let _ = rx.stop();
    assert_eq!(extra, 0, "TTL refresh must not duplicate the initial field notification");
}

fn wait_for_method(rx: &UdpTransport, method_id: u16, timeout: Duration) -> Option<MessagePtr> {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        let msg = rx.receive_message();
        if let Some(msg) = msg
            && msg.get_method_id() == method_id
        {
            return Some(msg);
        }
        thread::sleep(Duration::from_millis(10));
    }
    None
}

fn count_messages(rx: &UdpTransport, timeout: Duration) -> i32 {
    let mut count = 0;
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if rx.receive_message().is_some() {
            count += 1;
        } else {
            thread::sleep(Duration::from_millis(10));
        }
    }
    count
}

fn nonblocking_udp_config() -> UdpTransportConfig {
    let mut cfg = UdpTransportConfig::default();
    cfg.blocking = false;
    cfg.reuse_address = true;
    cfg
}

/// TC_TRANSPORT_014_UNRESOLVED: An unconfigured subscriber fails before send and emits
/// nothing to the SD port. Tests REQ_TRANSPORT_014.
#[test]
fn unresolved_destination_fails_before_send() {
    let _sd_port = SD_PORT_LOCK.lock().unwrap_or_else(PoisonError::into_inner);

    let sd_port = someip_sd_multicast_endpoint().get_port();
    let sd_listener =
        udp_transport(&Endpoint::new(b"127.0.0.1", sd_port), &nonblocking_udp_config());
    assert_eq!(sd_listener.start(), Result::SUCCESS);

    let subscriber = EventSubscriber::new(0x0001);
    assert!(subscriber.initialize());

    assert_eq!(
        subscriber.subscribe_eventgroup(0x1234, 0x0001, 0x0001, ignore(), None, &[]),
        Result::INVALID_ENDPOINT
    );
    assert!(!subscriber.request_field(0x1234, 0x0001, 0x8001, ignore(), 0x01));
    assert!(subscriber.get_active_subscriptions().is_empty());

    // Port 0 is not a remote application port.
    subscriber.set_default_endpoint(b"127.0.0.1", 0);
    assert_eq!(
        subscriber.subscribe_eventgroup(0x1234, 0x0001, 0x0001, ignore(), None, &[]),
        Result::INVALID_ENDPOINT
    );
    assert!(!subscriber.request_field(0x1234, 0x0001, 0x8001, ignore(), 0x01));

    subscriber.set_endpoint_resolver(Some(Arc::new(|_, _| Endpoint::default())));
    assert_eq!(
        subscriber.subscribe_eventgroup(0x1234, 0x0001, 0x0001, ignore(), None, &[]),
        Result::INVALID_ENDPOINT
    );
    assert!(!subscriber.request_field(0x1234, 0x0001, 0x8001, ignore(), 0x01));

    assert_eq!(count_messages(&sd_listener, Duration::from_millis(200)), 0);

    subscriber.shutdown();
    let _ = sd_listener.stop();
}

/// TC_TRANSPORT_014_EXPLICIT: An explicit non-SD destination receives subscription and
/// field-request sends. Tests REQ_TRANSPORT_014.
#[test]
fn explicit_destination_receives_application_send() {
    let _sd_port = SD_PORT_LOCK.lock().unwrap_or_else(PoisonError::into_inner);

    let sd_port = someip_sd_multicast_endpoint().get_port();
    let cfg = nonblocking_udp_config();
    let app_listener = udp_transport(&Endpoint::new(b"127.0.0.1", 0), &cfg);
    let sd_listener = udp_transport(&Endpoint::new(b"127.0.0.1", sd_port), &cfg);
    assert_eq!(app_listener.start(), Result::SUCCESS);
    assert_eq!(sd_listener.start(), Result::SUCCESS);

    let app_port = app_listener.get_local_endpoint().get_port();
    assert_ne!(app_port, 0);
    assert_ne!(app_port, sd_port);

    let subscriber = EventSubscriber::new(0x00AB);
    subscriber.set_default_endpoint(b"127.0.0.1", app_port);
    assert!(subscriber.initialize());

    assert_eq!(
        Result::SUCCESS,
        subscriber.subscribe_eventgroup(0x1234, 0x0001, 0x0010, ignore(), None, &[])
    );
    let subscribe_msg = wait_for_method(&app_listener, 0x0001, Duration::from_millis(1000));
    let subscribe_msg = subscribe_msg.expect("subscribe_msg");
    assert_eq!(subscribe_msg.get_service_id(), 0x1234);
    assert_eq!(subscribe_msg.get_client_id(), 0x00AB);

    let resolved = EventSubscriber::new(0x00CD);
    resolved
        .set_endpoint_resolver(Some(Arc::new(move |_, _| Endpoint::new(b"127.0.0.1", app_port))));
    assert!(resolved.initialize());
    const K_GETTER_METHOD: u16 = 0x0100;
    assert!(resolved.request_field(0x1234, 0x0001, K_GETTER_METHOD, ignore(), 0x01));
    let field_msg = wait_for_method(&app_listener, K_GETTER_METHOD, Duration::from_millis(1000));
    let field_msg = field_msg.expect("field_msg");
    assert_eq!(field_msg.get_service_id(), 0x1234);
    assert_eq!(field_msg.get_client_id(), 0x00CD);
    assert_eq!(field_msg.get_message_type(), MessageType::REQUEST);
    assert!(field_msg.get_payload().is_empty());
    assert_ne!(field_msg.get_method_id(), 0x0003);
    assert_ne!(field_msg.get_session_id(), 0);

    assert_eq!(count_messages(&sd_listener, Duration::from_millis(200)), 0);

    subscriber.shutdown();
    resolved.shutdown();
    let _ = app_listener.stop();
    let _ = sd_listener.stop();
}

/// The C++ `FieldWait`.
struct FieldWait {
    mu: Mutex<FieldWaitState>,
}

struct FieldWaitState {
    got: bool,
    note: EventNotification,
}

impl FieldWait {
    fn new() -> Arc<Self> {
        let state = FieldWaitState { got: false, note: EventNotification::default() };
        Arc::new(Self { mu: Mutex::new(state) })
    }

    /// The C++ `std::lock_guard lock(wait.mu)` and then `wait.note`.
    fn note(&self) -> EventNotification {
        self.mu.lock().unwrap().note.clone()
    }
}

fn field_waiter(wait: &Arc<FieldWait>) -> Option<EventNotificationCallback> {
    let wait = wait.clone();
    Some(Arc::new(move |note: &EventNotification| {
        let mut state = wait.mu.lock().unwrap();
        state.note = note.clone();
        state.got = true;
    }))
}

fn wait_until(wait: &FieldWait, timeout: Duration) -> bool {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if wait.mu.lock().unwrap().got {
            return true;
        }
        thread::sleep(Duration::from_millis(10));
    }
    wait.mu.lock().unwrap().got
}

fn loopback_port(port: u16) -> Endpoint {
    Endpoint::new(b"127.0.0.1", port)
}

fn field_with_accessors(notifier: u16, getter: u16, setter: u16) -> EventConfig {
    let mut cfg = EventConfig::default();
    cfg.event_id = notifier;
    cfg.eventgroup_id = 0x0001;
    cfg.is_field = true;
    cfg.has_notifier = notifier != 0;
    cfg.has_getter = getter != 0;
    cfg.getter_method_id = getter;
    cfg.has_setter = setter != 0;
    cfg.setter_method_id = setter;
    cfg.notification_type = NotificationType::ON_CHANGE;
    cfg
}

/// The C++ `ask` lambda: a REQUEST for `method` from `client`, and its reply.
fn ask(client: &UdpTransport, dest: &Endpoint, method: u16) -> Option<MessagePtr> {
    let request = Message::with_ids(
        MessageId::new(0x1234, method),
        RequestId::new(0x0001, method),
        MessageType::REQUEST,
        ReturnCode::E_OK,
    );
    assert_eq!(client.send_message(&request, dest), Result::SUCCESS);
    wait_for_method(client, method, Duration::from_millis(1000))
}

/// TC_EVT_FIELD_GET_001: Getter and setter requests use the configured method ids. A
/// getter payload is empty. A setter payload is the value. Method 0x0003 with an event id
/// in the payload is not the wire format. Tests REQ_MSG_123, REQ_MSG_124.
#[test]
fn field_getter_and_setter_use_configured_methods() {
    let cfg = nonblocking_udp_config();
    let app_listener = udp_transport(&Endpoint::new(b"127.0.0.1", 0), &cfg);
    assert_eq!(app_listener.start(), Result::SUCCESS);
    let app_port = app_listener.get_local_endpoint().get_port();

    let subscriber = EventSubscriber::new(0x00CD);
    subscriber.set_default_endpoint(b"127.0.0.1", app_port);
    assert!(subscriber.initialize());

    const K_GETTER: u16 = 0x0100;
    const K_SETTER: u16 = 0x0101;
    assert!(subscriber.request_field(0x1234, 0x0001, K_GETTER, ignore(), 0x01));
    let getter = wait_for_method(&app_listener, K_GETTER, Duration::from_millis(1000));
    let getter = getter.expect("getter");
    assert_eq!(getter.get_message_type(), MessageType::REQUEST);
    assert!(getter.get_payload().is_empty());
    assert_ne!(getter.get_method_id(), 0x0003);
    assert_eq!(getter.get_session_id(), 1);

    let mut value = ByteBuffer::new();
    value.push(0x42);
    value.push(0x43);
    assert!(subscriber.set_field(0x1234, 0x0001, K_SETTER, &value, ignore(), 0x01));
    let setter = wait_for_method(&app_listener, K_SETTER, Duration::from_millis(1000));
    let setter = setter.expect("setter");
    assert_eq!(setter.get_message_type(), MessageType::REQUEST);
    assert_eq!(setter.get_payload().len(), 2);
    assert_eq!(setter.get_payload()[0], 0x42);
    assert_eq!(setter.get_payload()[1], 0x43);
    assert_ne!(setter.get_payload()[0], 0x80);

    subscriber.shutdown();
    let _ = app_listener.stop();
}

/// TC_EVT_FIELD_REG_001: A field with no getter, setter, or notifier is rejected.
/// Registering the same notifier again replaces the getter method and keeps the value.
/// Tests REQ_MSG_126, REQ_MSG_125_E01.
#[test]
fn field_registration_requires_an_accessor_and_replaces_notifier() {
    let publisher = EventPublisher::new(0x1234, 0x0001, 0x01);
    assert!(publisher.initialize());

    let mut empty = EventConfig::default();
    empty.is_field = true;
    empty.has_notifier = false;
    empty.event_id = 0;
    assert!(!publisher.register_event(&empty));
    assert!(publisher.get_registered_events().is_empty());

    assert!(publisher.register_event(&field_with_accessors(0x8001, 0x0100, 0)));
    let mut stored = ByteBuffer::new();
    stored.push(0x11);
    assert!(publisher.publish_field(0x8001, &stored));

    assert!(publisher.register_event(&field_with_accessors(0x8001, 0x0102, 0)));
    let events = publisher.get_registered_events();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0], 0x8001);

    let rx_cfg = nonblocking_udp_config();
    let client = udp_transport(&Endpoint::new(b"0.0.0.0", 0), &rx_cfg);
    assert_eq!(client.start(), Result::SUCCESS);
    let dest = loopback_port(publisher.get_local_endpoint().get_port());

    let stale = Message::with_ids(
        MessageId::new(0x1234, 0x0100),
        RequestId::new(0x0001, 0x0001),
        MessageType::REQUEST,
        ReturnCode::E_OK,
    );
    assert_eq!(client.send_message(&stale, &dest), Result::SUCCESS);
    let stale_reply = wait_for_method(&client, 0x0100, Duration::from_millis(1000));
    let stale_reply = stale_reply.expect("stale_reply");
    assert_eq!(stale_reply.get_message_type(), MessageType::ERROR);
    assert_eq!(stale_reply.get_return_code(), ReturnCode::E_UNKNOWN_METHOD);

    let getter = Message::with_ids(
        MessageId::new(0x1234, 0x0102),
        RequestId::new(0x0001, 0x0002),
        MessageType::REQUEST,
        ReturnCode::E_OK,
    );
    assert_eq!(client.send_message(&getter, &dest), Result::SUCCESS);
    let reply = wait_for_method(&client, 0x0102, Duration::from_millis(1000));
    let reply = reply.expect("reply");
    assert_eq!(reply.get_message_type(), MessageType::RESPONSE);
    assert_eq!(reply.get_payload().len(), 1);
    assert_eq!(reply.get_payload()[0], 0x11);

    publisher.shutdown();
    let _ = client.stop();
}

/// TC_EVT_FIELD_REG_002: A notifier field and a notifier-less field cannot share a
/// storage id. Tests REQ_MSG_126, REQ_MSG_125_E01.
#[test]
fn field_registration_rejects_the_other_notifier_kind() {
    let publisher = EventPublisher::new(0x1234, 0x0001, 0x01);
    assert!(publisher.initialize());
    assert!(publisher.register_event(&field_with_accessors(0x0100, 0x0101, 0)));
    let mut stored = ByteBuffer::new();
    stored.push(0x11);
    assert!(publisher.publish_field(0x0100, &stored));
    assert!(!publisher.register_event(&field_with_accessors(0, 0x0100, 0x0102)));

    let events = publisher.get_registered_events();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0], 0x0100);

    let rx_cfg = nonblocking_udp_config();
    let client = udp_transport(&Endpoint::new(b"0.0.0.0", 0), &rx_cfg);
    assert_eq!(client.start(), Result::SUCCESS);
    let dest = loopback_port(publisher.get_local_endpoint().get_port());

    let kept = ask(&client, &dest, 0x0101).expect("kept");
    assert_eq!(kept.get_message_type(), MessageType::RESPONSE);
    assert_eq!(kept.get_payload().len(), 1);
    assert_eq!(kept.get_payload()[0], 0x11);

    let stolen = ask(&client, &dest, 0x0100).expect("stolen");
    assert_eq!(stolen.get_message_type(), MessageType::ERROR);
    assert_eq!(stolen.get_return_code(), ReturnCode::E_UNKNOWN_METHOD);

    publisher.shutdown();
    let _ = client.stop();

    let reverse = EventPublisher::new(0x1234, 0x0001, 0x01);
    assert!(reverse.initialize());
    assert!(reverse.register_event(&field_with_accessors(0, 0x0200, 0)));
    assert!(reverse.publish_field(0x0200, &stored));
    assert!(!reverse.register_event(&field_with_accessors(0x0200, 0x0201, 0)));
    assert!(reverse.get_registered_events().is_empty());

    let reverse_client = udp_transport(&Endpoint::new(b"0.0.0.0", 0), &rx_cfg);
    assert_eq!(reverse_client.start(), Result::SUCCESS);
    let reverse_dest = loopback_port(reverse.get_local_endpoint().get_port());
    let getter = Message::with_ids(
        MessageId::new(0x1234, 0x0200),
        RequestId::new(0x0001, 0x0003),
        MessageType::REQUEST,
        ReturnCode::E_OK,
    );
    assert_eq!(reverse_client.send_message(&getter, &reverse_dest), Result::SUCCESS);
    let reply = wait_for_method(&reverse_client, 0x0200, Duration::from_millis(1000));
    let reply = reply.expect("reply");
    assert_eq!(reply.get_message_type(), MessageType::RESPONSE);
    assert_eq!(reply.get_payload().len(), 1);
    assert_eq!(reply.get_payload()[0], 0x11);

    reverse.shutdown();
    let _ = reverse_client.stop();
}

/// TC_EVT_FIELD_REG_003: Updating the named notifier replaces that field. Disabling the
/// notifier drops the event id and serves the stored value from the new getter.
/// Tests REQ_MSG_126, REQ_MSG_123.
#[test]
fn update_keeps_the_named_field_when_the_notifier_is_removed() {
    let publisher = EventPublisher::new(0x1234, 0x0001, 0x01);
    assert!(publisher.initialize());
    assert!(publisher.register_event(&field_with_accessors(0x8001, 0x0100, 0x0101)));
    let mut stored = ByteBuffer::new();
    stored.push(0x11);
    assert!(publisher.publish_field(0x8001, &stored));
    assert!(publisher.register_event(&field_with_accessors(0, 0x0102, 0)));
    let mut other = ByteBuffer::new();
    other.push(0x22);
    assert!(publisher.publish_field(0x0102, &other));

    assert!(!publisher.update_event_config(0x8001, &field_with_accessors(0, 0x0102, 0x0103)));
    let still = publisher.get_registered_events();
    assert_eq!(still.len(), 1);
    assert_eq!(still[0], 0x8001);

    assert!(publisher.update_event_config(0x8001, &field_with_accessors(0, 0x0106, 0x0107)));
    assert!(publisher.get_registered_events().is_empty());

    let rx_cfg = nonblocking_udp_config();
    let client = udp_transport(&Endpoint::new(b"0.0.0.0", 0), &rx_cfg);
    assert_eq!(client.start(), Result::SUCCESS);
    let dest = loopback_port(publisher.get_local_endpoint().get_port());

    let moved = ask(&client, &dest, 0x0106).expect("moved");
    assert_eq!(moved.get_message_type(), MessageType::RESPONSE);
    assert_eq!(moved.get_payload().len(), 1);
    assert_eq!(moved.get_payload()[0], 0x11);

    let old_getter = ask(&client, &dest, 0x0100).expect("old_getter");
    assert_eq!(old_getter.get_message_type(), MessageType::ERROR);
    assert_eq!(old_getter.get_return_code(), ReturnCode::E_UNKNOWN_METHOD);

    let untouched = ask(&client, &dest, 0x0102).expect("untouched");
    assert_eq!(untouched.get_message_type(), MessageType::RESPONSE);
    assert_eq!(untouched.get_payload().len(), 1);
    assert_eq!(untouched.get_payload()[0], 0x22);

    publisher.shutdown();
    let _ = client.stop();
}

/// TC_EVT_FIELD_GET_002: The publisher answers a getter with the stored value (type 0x80)
/// and a setter with the value it stored. An unknown method and a rejected setter are
/// errors. Tests REQ_MSG_123, REQ_MSG_123_E01, REQ_MSG_124, REQ_MSG_124_E01.
#[test]
fn field_getter_and_setter_round_trip() {
    let publisher = EventPublisher::new(0x1234, 0x0001, 0x01);
    publisher.set_field_setter(Some(Arc::new(
        |_: u16, requested: &ByteBuffer, accepted: &mut ByteBuffer| {
            if !requested.is_empty() && requested[0] == 0xFF {
                *accepted = requested.clone();
                accepted[0] = 0x7F;
                return FieldSetOutcome::ACCEPTED;
            }
            if !requested.is_empty() && requested[0] == 0x00 {
                return FieldSetOutcome::REJECTED;
            }
            *accepted = requested.clone();
            FieldSetOutcome::ACCEPTED
        },
    )));
    assert!(publisher.initialize());
    assert!(publisher.register_event(&field_with_accessors(0x8001, 0x0100, 0x0101)));

    let mut initial = ByteBuffer::new();
    initial.push(0x11);
    assert!(publisher.publish_field(0x8001, &initial));

    let got = FieldWait::new();
    let set_wait = FieldWait::new();
    let reject_wait = FieldWait::new();

    let dest = loopback_port(publisher.get_local_endpoint().get_port());
    let subscriber = EventSubscriber::new(0x00AB);
    subscriber.set_default_endpoint(dest.get_address(), dest.get_port());
    assert!(subscriber.initialize());

    let rx_cfg = nonblocking_udp_config();
    let notifier_rx = udp_transport(&Endpoint::new(b"0.0.0.0", 0), &rx_cfg);
    assert_eq!(notifier_rx.start(), Result::SUCCESS);
    publisher
        .set_default_client_endpoint(b"127.0.0.1", notifier_rx.get_local_endpoint().get_port());
    assert!(publisher.handle_subscription_with_ttl(0x0001, 0x00AB, 3600, &[]));
    assert!(wait_for_method(&notifier_rx, 0x8001, Duration::from_millis(1000)).is_some());

    assert!(subscriber.request_field(0x1234, 0x0001, 0x0100, field_waiter(&got), 0x01));
    assert!(wait_until(&got, Duration::from_millis(1000)));
    {
        let note = got.note();
        assert_eq!(note.message_type, MessageType::RESPONSE);
        assert_eq!(note.return_code, ReturnCode::E_OK);
        assert_eq!(note.event_id, 0x0100);
        assert_eq!(note.event_data.len(), 1);
        assert_eq!(note.event_data[0], 0x11);
    }

    let mut adapt = ByteBuffer::new();
    adapt.push(0xFF);
    assert!(subscriber.set_field(0x1234, 0x0001, 0x0101, &adapt, field_waiter(&set_wait), 0x01));
    assert!(wait_until(&set_wait, Duration::from_millis(1000)));
    {
        let note = set_wait.note();
        assert_eq!(note.message_type, MessageType::RESPONSE);
        assert_eq!(note.return_code, ReturnCode::E_OK);
        assert_eq!(note.event_data.len(), 1);
        assert_eq!(note.event_data[0], 0x7F);
    }
    let notified = wait_for_method(&notifier_rx, 0x8001, Duration::from_millis(1000));
    let notified = notified.expect("notified");
    assert_eq!(notified.get_message_type(), MessageType::NOTIFICATION);
    assert_eq!(notified.get_payload().len(), 1);
    assert_eq!(notified.get_payload()[0], 0x7F);

    let mut rejected = ByteBuffer::new();
    rejected.push(0x00);
    assert!(subscriber.set_field(
        0x1234,
        0x0001,
        0x0101,
        &rejected,
        field_waiter(&reject_wait),
        0x01
    ));
    assert!(wait_until(&reject_wait, Duration::from_millis(1000)));
    {
        let note = reject_wait.note();
        assert_eq!(note.message_type, MessageType::ERROR);
        assert_eq!(note.return_code, ReturnCode::E_NOT_OK);
        assert_eq!(note.event_data.len(), 1);
        assert_eq!(note.event_data[0], 0x7F);
    }

    let probe = udp_transport(&Endpoint::new(b"0.0.0.0", 0), &rx_cfg);
    assert_eq!(probe.start(), Result::SUCCESS);
    let unknown = Message::with_ids(
        MessageId::new(0x1234, 0x01FF),
        RequestId::new(0x0002, 0x0009),
        MessageType::REQUEST,
        ReturnCode::E_OK,
    );
    assert_eq!(probe.send_message(&unknown, &dest), Result::SUCCESS);
    let unknown_reply = wait_for_method(&probe, 0x01FF, Duration::from_millis(1000));
    let unknown_reply = unknown_reply.expect("unknown_reply");
    assert_eq!(unknown_reply.get_message_type(), MessageType::ERROR);
    assert_eq!(unknown_reply.get_return_code(), ReturnCode::E_UNKNOWN_METHOD);

    let mut stuffed = Message::with_ids(
        MessageId::new(0x1234, 0x0100),
        RequestId::new(0x0002, 0x000A),
        MessageType::REQUEST,
        ReturnCode::E_OK,
    );
    let mut event_id_bytes = ByteBuffer::new();
    event_id_bytes.push(0x80);
    event_id_bytes.push(0x01);
    stuffed.set_payload(event_id_bytes);
    assert_eq!(probe.send_message(&stuffed, &dest), Result::SUCCESS);
    let stuffed_reply = wait_for_method(&probe, 0x0100, Duration::from_millis(1000));
    let stuffed_reply = stuffed_reply.expect("stuffed_reply");
    assert_eq!(stuffed_reply.get_message_type(), MessageType::ERROR);
    assert_eq!(stuffed_reply.get_return_code(), ReturnCode::E_MALFORMED_MESSAGE);

    subscriber.shutdown();
    publisher.shutdown();
    let _ = notifier_rx.stop();
    let _ = probe.stop();
}

/// TC_EVT_FIELD_RESERVED_001: Subscribe/unsubscribe datagrams must not be treated as
/// field operations. Method ids 0x0001 and 0x0002 are reserved for subscribe/unsubscribe.
#[test]
fn subscribe_unsubscribe_do_not_interfere_with_fields() {
    let publisher = EventPublisher::new(0x1234, 0x0001, 0x01);
    assert!(publisher.initialize());
    assert!(publisher.register_event(&field_with_accessors(0x8001, 0x0100, 0x0101)));

    let mut initial = ByteBuffer::new();
    initial.push(0x11);
    assert!(publisher.publish_field(0x8001, &initial));

    let dest = loopback_port(publisher.get_local_endpoint().get_port());

    let getter_wait = FieldWait::new();
    let getter2 = FieldWait::new();
    let subscriber = EventSubscriber::new(0x00AB);
    subscriber.set_default_endpoint(dest.get_address(), dest.get_port());
    assert!(subscriber.initialize());

    // Start a pending getter.
    assert!(subscriber.request_field(0x1234, 0x0001, 0x0100, field_waiter(&getter_wait), 0x01));

    // subscribe_eventgroup sends method 0x0001 session 0x0001
    assert_eq!(
        Result::SUCCESS,
        subscriber.subscribe_eventgroup(0x1234, 0x0001, 0x0001, ignore(), None, &[])
    );
    // unsubscribe_eventgroup sends method 0x0002 session 0x0002
    assert!(subscriber.unsubscribe_eventgroup(0x1234, 0x0001, 0x0001));

    // Wait for the first getter to complete (response came).
    assert!(wait_until(&getter_wait, Duration::from_millis(1000)));
    {
        let note = getter_wait.note();
        assert_eq!(note.message_type, MessageType::RESPONSE);
        assert_eq!(note.event_data.len(), 1);
        assert_eq!(note.event_data[0], 0x11);
    }

    // The stored field value must not have changed.
    assert!(subscriber.request_field(0x1234, 0x0001, 0x0100, field_waiter(&getter2), 0x01));
    assert!(wait_until(&getter2, Duration::from_millis(1000)));
    {
        let note = getter2.note();
        assert_eq!(note.message_type, MessageType::RESPONSE);
        assert_eq!(note.event_data.len(), 1);
        assert_eq!(note.event_data[0], 0x11);
    }

    subscriber.shutdown();
    publisher.shutdown();
}

/// TC_EVT_FIELD_RESERVED_002: Registering a getter or setter with method id 0x0001 or
/// 0x0002 fails.
#[test]
fn reserved_method_ids_rejected_on_registration() {
    let publisher = EventPublisher::new(0x1234, 0x0001, 0x01);
    assert!(publisher.initialize());

    assert!(!publisher.register_event(&field_with_accessors(0x8001, 0x0001, 0)));
    assert!(!publisher.register_event(&field_with_accessors(0x8001, 0, 0x0001)));
    assert!(!publisher.register_event(&field_with_accessors(0x8001, 0x0002, 0)));
    assert!(!publisher.register_event(&field_with_accessors(0x8001, 0, 0x0002)));

    // Valid registration works
    assert!(publisher.register_event(&field_with_accessors(0x8001, 0x0003, 0x0004)));

    // update_event_config also rejects reserved ids
    assert!(!publisher.update_event_config(0x8001, &field_with_accessors(0x8001, 0x0001, 0)));
    assert!(!publisher.update_event_config(0x8001, &field_with_accessors(0x8001, 0, 0x0002)));

    publisher.shutdown();
}

/// TC_EVT_FIELD_GETTER_UNSET: A getter with no stored value returns ERROR / E_NOT_OK and
/// empty payload.
#[test]
fn getter_with_no_stored_value_returns_error() {
    let publisher = EventPublisher::new(0x1234, 0x0001, 0x01);
    assert!(publisher.initialize());
    assert!(publisher.register_event(&field_with_accessors(0x8001, 0x0100, 0x0101)));
    // No publish_field

    let dest = loopback_port(publisher.get_local_endpoint().get_port());
    let got = FieldWait::new();
    let subscriber = EventSubscriber::new(0x00AB);
    subscriber.set_default_endpoint(dest.get_address(), dest.get_port());
    assert!(subscriber.initialize());

    assert!(subscriber.request_field(0x1234, 0x0001, 0x0100, field_waiter(&got), 0x01));
    assert!(wait_until(&got, Duration::from_millis(1000)));
    {
        let note = got.note();
        assert_eq!(note.message_type, MessageType::ERROR);
        assert_eq!(note.return_code, ReturnCode::E_NOT_OK);
        assert!(note.event_data.is_empty());
    }

    subscriber.shutdown();
    publisher.shutdown();
}

/// TC_EVT_FIELD_VERSION_001: Interface version is stamped on responses and checked on
/// requests.
#[test]
fn interface_version_on_field_requests_and_responses() {
    let publisher = EventPublisher::new(0x1234, 0x0001, 0x02);
    assert!(publisher.initialize());
    assert!(publisher.register_event(&field_with_accessors(0x8001, 0x0100, 0x0101)));

    let mut initial = ByteBuffer::new();
    initial.push(0xAA);
    assert!(publisher.publish_field(0x8001, &initial));

    let dest = loopback_port(publisher.get_local_endpoint().get_port());
    let ok_wait = FieldWait::new();
    let bad_wait = FieldWait::new();
    let subscriber = EventSubscriber::new(0x00AB);
    subscriber.set_default_endpoint(dest.get_address(), dest.get_port());
    assert!(subscriber.initialize());

    // Request with matching version 0x02: success
    assert!(subscriber.request_field(0x1234, 0x0001, 0x0100, field_waiter(&ok_wait), 0x02));
    assert!(wait_until(&ok_wait, Duration::from_millis(1000)));
    {
        let note = ok_wait.note();
        assert_eq!(note.message_type, MessageType::RESPONSE);
        assert_eq!(note.return_code, ReturnCode::E_OK);
        assert_eq!(note.interface_version, 0x02);
        assert_eq!(note.event_data.len(), 1);
        assert_eq!(note.event_data[0], 0xAA);
    }

    // Request with wrong version 0x01: E_WRONG_INTERFACE_VERSION
    assert!(subscriber.request_field(0x1234, 0x0001, 0x0100, field_waiter(&bad_wait), 0x01));
    assert!(wait_until(&bad_wait, Duration::from_millis(1000)));
    {
        let note = bad_wait.note();
        assert_eq!(note.message_type, MessageType::ERROR);
        assert_eq!(note.return_code, ReturnCode::E_WRONG_INTERFACE_VERSION);
    }

    subscriber.shutdown();
    publisher.shutdown();
}
