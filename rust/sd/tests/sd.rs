// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0
//
// Ported from tests/test_sd.cpp, Copyright (c) 2025 Vinicius Tadeu Zein.

// The cases of tests/test_sd.cpp that construct an SdClient or an SdServer. The cases
// for the message codec and the SD types are in sd_message.rs.
//
// SdIntegrationTest.EventPublisherStopsEventsAfterTTLExpiry and
// SdIntegrationTest.ExplicitInitialDataControlsFieldDelivery, which use the events
// module, are in sd_events.rs. The fixture and the helpers both files use are in
// common/mod.rs.
//
// GoogleTest runs the cases one after another. The SdTest cases bind the SD port 30490,
// and all of them join 239.255.255.251, so each case that opens a socket holds
// common::test_lock for its whole body. GTEST_SKIP is the skip! macro: the case returns
// and says so on stderr.

// A config or an entry is default-constructed and then assigned field by field, as the
// C++ does.
#![allow(clippy::field_reassign_with_default)]

mod common;

use std::sync::atomic::{AtomicBool, AtomicI32, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::thread::sleep;
use std::time::{Duration, Instant};

use common::{
    DEFAULT_RECEIVE, MulticastFake, create_test_config, get_unique_port, loopback, ms,
    nonblocking_config, receive_sd_ack, sd_someip_message, skip, test_lock, udp_transport,
};
use opensomeip_common::Result;
use opensomeip_platform::buffer_pool::ByteBuffer;
use opensomeip_platform::net;
use opensomeip_sd::sd_client::set_replay_before_commit_hook;
use opensomeip_sd::{
    ConfigurationOption, EntryType, EventGroupEntry, FindServiceCallback, IPv4EndpointOption,
    IPv4MulticastOption, IPv4SdEndpointOption, IPv6EndpointOption, IPv6SdEndpointOption,
    InitialDataDelivery, MulticastState, SdClient, SdConfig, SdEntry, SdEntryStorage, SdMessage,
    SdOptionStorage, SdServer, SdSessionState, ServiceAvailableCallback, ServiceEntry,
    ServiceInstance, SubscriptionState, canonical_ipv6_address, sd_address_in_configured_subnet,
};
use opensomeip_someip::{
    Message, MessagePtr, RequestId, SOMEIP_SD_CLIENT_ID, SOMEIP_SD_INTERFACE_VERSION,
};
use opensomeip_transport::{
    Endpoint, IMulticastTransport, ITransport, TransportProtocol, UdpTransport, UdpTransportConfig,
};

/// The C++ `for (int i = 0; i < tries && !done; ++i) { done = ...; if (!done) sleep }`,
/// with its 20 ms sleep.
fn poll(tries: usize, mut check: impl FnMut() -> bool) -> bool {
    for _ in 0..tries {
        if check() {
            return true;
        }
        sleep(ms(20));
    }
    false
}

/// A callback that does nothing: the C++ `[](const ServiceInstance&) {}`.
fn ignore_instance() -> Option<ServiceAvailableCallback> {
    Some(Arc::new(|_: &ServiceInstance| {}))
}

/// The C++ `[](const platform::Vector<ServiceInstance>&) {}`.
fn ignore_found() -> Option<FindServiceCallback> {
    Some(Arc::new(|_: &[ServiceInstance]| {}))
}

/// The C++ `sniff_cfg`: non-blocking, sharing the port, multicast on loopback.
fn sniff_config() -> UdpTransportConfig {
    let mut config = UdpTransportConfig::default();
    config.blocking = false;
    config.reuse_port = true;
    config.multicast_interface = b"127.0.0.1".to_vec();
    config
}

// ============================================================================
// SD Client/Server Integration Tests
// ============================================================================

#[test]
fn server_initialize_and_shutdown() {
    let _lock = test_lock();
    let config = create_test_config(get_unique_port(), get_unique_port());
    let server = SdServer::new(&config);

    assert!(!server.is_ready());

    let init_result = server.initialize();
    assert!(init_result);
    assert!(server.is_ready());

    server.shutdown();
    assert!(!server.is_ready());
}

#[test]
fn client_initialize_and_shutdown() {
    let _lock = test_lock();
    let config = create_test_config(get_unique_port(), get_unique_port());
    let client = SdClient::new(&config);

    assert!(!client.is_ready());

    let init_result = client.initialize();
    assert!(init_result);
    assert!(client.is_ready());

    client.shutdown();
    assert!(!client.is_ready());
}

/// TC_SD_INTEGRATION_001. Tests REQ_SD_030, REQ_SD_031, REQ_SD_032.
///
/// Test server service offering.
#[test]
fn server_offer_service() {
    let _lock = test_lock();
    let config = create_test_config(get_unique_port(), get_unique_port());
    let server = SdServer::new(&config);
    assert!(server.initialize());

    let mut instance = ServiceInstance::new(0x1234, 0x5678, 1, 0);
    instance.ttl_seconds = 30;

    let offer_result = server.offer_service(&instance, b"127.0.0.1:30509", b"", &[]);
    assert!(offer_result);

    let offered = server.get_offered_services();
    assert_eq!(offered.len(), 1);
    assert_eq!(offered[0].service_id, 0x1234);
    assert_eq!(offered[0].instance_id, 0x5678);

    server.shutdown();
}

#[test]
fn server_offer_multiple_services() {
    let _lock = test_lock();
    let config = create_test_config(get_unique_port(), get_unique_port());
    let server = SdServer::new(&config);
    assert!(server.initialize());

    // Offer 3 different services
    for i in 0..3_u16 {
        let mut instance = ServiceInstance::new(0x1000 + i, 0x0001, 1, 0);
        instance.ttl_seconds = 30;
        let endpoint = format!("127.0.0.1:{}", 30500 + i);
        assert!(server.offer_service(&instance, endpoint.as_bytes(), b"", &[]));
    }

    let offered = server.get_offered_services();
    assert_eq!(offered.len(), 3);

    server.shutdown();
}

/// TC_SD_INTEGRATION_002. Tests REQ_SD_033, REQ_SD_034.
///
/// Test server stop offering service.
#[test]
fn server_stop_offer_service() {
    let _lock = test_lock();
    let config = create_test_config(get_unique_port(), get_unique_port());
    let server = SdServer::new(&config);
    assert!(server.initialize());

    let instance = ServiceInstance::new(0x1234, 0x5678, 1, 0);
    assert!(server.offer_service(&instance, b"127.0.0.1:30509", b"", &[]));
    assert_eq!(server.get_offered_services().len(), 1);

    let stop_result = server.stop_offer_service(0x1234, 0x5678);
    assert!(stop_result);
    assert_eq!(server.get_offered_services().len(), 0);

    // Stopping non-existent service should return false
    assert!(!server.stop_offer_service(0x9999, 0x0001));

    server.shutdown();
}

#[test]
fn server_update_service_ttl() {
    let _lock = test_lock();
    let config = create_test_config(get_unique_port(), get_unique_port());
    let server = SdServer::new(&config);
    assert!(server.initialize());

    let mut instance = ServiceInstance::new(0x1234, 0x5678, 1, 0);
    instance.ttl_seconds = 30;
    assert!(server.offer_service(&instance, b"127.0.0.1:30509", b"", &[]));

    let update_result = server.update_service_ttl(0x1234, 0x5678, 60);
    assert!(update_result);

    let offered = server.get_offered_services();
    assert_eq!(offered.len(), 1);
    assert_eq!(offered[0].ttl_seconds, 60);

    // Update non-existent service should return false
    assert!(!server.update_service_ttl(0x9999, 0x0001, 100));

    server.shutdown();
}

#[test]
fn client_get_available_services_empty() {
    let _lock = test_lock();
    let config = create_test_config(get_unique_port(), get_unique_port());
    let client = SdClient::new(&config);
    assert!(client.initialize());

    let services = client.get_available_services(0);
    assert!(services.is_empty());

    let stats = client.get_statistics();
    assert_eq!(stats.services_found, 0);

    client.shutdown();
}

/// TC_SD_INTEGRATION_003. Tests REQ_SD_090, REQ_SD_091, REQ_SD_092, REQ_SD_093.
///
/// Test client subscribe and unsubscribe service.
#[test]
fn client_subscribe_unsubscribe_service() {
    let _lock = test_lock();
    let config = create_test_config(get_unique_port(), get_unique_port());
    let client = SdClient::new(&config);
    assert!(client.initialize());

    let available_count = Arc::new(AtomicI32::new(0));
    let unavailable_count = Arc::new(AtomicI32::new(0));

    let available = available_count.clone();
    let unavailable = unavailable_count.clone();
    let sub_result = client.subscribe_service(
        0x1234,
        Some(Arc::new(move |_: &ServiceInstance| {
            available.fetch_add(1, Ordering::SeqCst);
        })),
        Some(Arc::new(move |_: &ServiceInstance| {
            unavailable.fetch_add(1, Ordering::SeqCst);
        })),
    );
    assert!(sub_result);

    let unsub_result = client.unsubscribe_service(0x1234);
    assert!(unsub_result);

    // Unsubscribing again should return false
    assert!(!client.unsubscribe_service(0x1234));

    client.shutdown();
}

/// TC_SD_INTEGRATION_004. Tests REQ_SD_110, REQ_SD_160, REQ_SD_161.
///
/// Server→Client integration: minor_version > 255 survives the full offer path through
/// real multicast transport.
///
/// Regression for #245: SdServer did not propagate minor_version into the wire-format
/// entry, and SdClient hardcoded it to 0 on receive.
#[test]
fn minor_version_survives_server_to_client() {
    let _lock = test_lock();
    let mcast_port = get_unique_port();
    let server_config = create_test_config(get_unique_port(), mcast_port);
    let client_config = create_test_config(get_unique_port(), mcast_port);

    let client = SdClient::new(&client_config);
    assert!(client.initialize());

    let expected_minor: u32 = 0x0003_0007;
    let offer_received = Arc::new(AtomicBool::new(false));
    let received_instance = Arc::new(Mutex::new(ServiceInstance::default()));

    let received_flag = offer_received.clone();
    let received_slot = received_instance.clone();
    assert!(client.subscribe_service(
        0xBEEF,
        Some(Arc::new(move |inst: &ServiceInstance| {
            *received_slot.lock().unwrap() = inst.clone();
            received_flag.store(true, Ordering::SeqCst);
        })),
        ignore_instance(),
    ));

    let server = SdServer::new(&server_config);
    assert!(server.initialize());

    let mut offered = ServiceInstance::new(0xBEEF, 0x0001, 2, expected_minor);
    offered.ttl_seconds = 30;
    assert!(server.offer_service(&offered, b"127.0.0.1:30509", b"", &[]));

    // Wait for the multicast offer to arrive (short timeout; local loopback)
    for _ in 0..50 {
        if offer_received.load(Ordering::SeqCst) {
            break;
        }
        sleep(ms(20));
    }

    server.shutdown();
    client.shutdown();

    if offer_received.load(Ordering::SeqCst) {
        let received_instance = received_instance.lock().unwrap().clone();
        assert_eq!(received_instance.service_id, 0xBEEF);
        assert_eq!(received_instance.instance_id, 0x0001);
        assert_eq!(received_instance.major_version, 2);
        assert_eq!(
            received_instance.minor_version, expected_minor,
            "minor_version must survive SdServer -> multicast -> SdClient"
        );
        assert_eq!(received_instance.ttl_seconds, 30);
    } else {
        // Multicast loopback may not work in all CI/sandbox environments.
        // The wire-level test MinorVersionPreservedThroughOfferPath covers
        // the same logic unconditionally.
        skip!("Multicast offer not received (loopback may be unavailable)");
    }
}

// ============================================================================
// SD Server Error Handling Tests
// ============================================================================

/// TC_SD_SERVER_001. Tests REQ_SD_040_E01.
///
/// Test server duplicate service offer.
#[test]
fn server_duplicate_offer() {
    let _lock = test_lock();
    let config = SdConfig::default();
    let server = Arc::new(SdServer::new(&config));

    assert!(server.initialize());

    let mut service1 = ServiceInstance::default();
    service1.service_id = 0x1234;
    service1.instance_id = 0x0001;

    assert!(server.offer_service(&service1, b"127.0.0.1:30490", b"", &[]));
    assert!(!server.offer_service(&service1, b"127.0.0.1:30490", b"", &[]));

    server.shutdown();
}

/// TC_SD_OFFER_TCP_PROTO. Tests REQ_SD_290.
///
/// A TCP service offer carries a TCP endpoint option (protocol 0x06, the offered port)
/// on the multicast Offer and the Find reply.
#[test]
fn tcp_offer_advertises_instance_protocol() {
    let net = Arc::new(MulticastFake::new());
    let mut config = SdConfig::default();
    config.has_initial_delay_override = true;
    config.initial_delay_override_ms = 0;
    config.repetition_base = ms(60000);
    config.repetition_max = ms(60000);
    config.cyclic_offer = ms(60000);
    let server = SdServer::with_transport(&config, net.clone());
    assert!(server.initialize());

    let mut svc = ServiceInstance::new(0x1234, 0x0001, 1, 0);
    svc.protocol = 0x06;
    svc.ttl_seconds = 30;
    assert!(server.offer_service(&svc, b"192.0.2.20:30509", b"", &[]));

    let multicast = Endpoint::new(&config.multicast_address, config.multicast_port);
    let mut multicast_index: Option<usize> = None;
    for _ in 0..40 {
        if multicast_index.is_some() {
            break;
        }
        multicast_index = net.destinations().iter().position(|destination| {
            destination.get_address() == multicast.get_address()
                && destination.get_port() == multicast.get_port()
        });
        if multicast_index.is_none() {
            sleep(ms(50));
        }
    }
    assert!(multicast_index.is_some());
    let mut multicast_offer = SdMessage::new();
    assert!(multicast_offer.deserialize(net.messages()[multicast_index.unwrap()].get_payload()));
    assert!(!multicast_offer.get_options().is_empty());
    let SdOptionStorage::IPv4Endpoint(multicast_endpoint) = &multicast_offer.get_options()[0]
    else {
        panic!("the multicast Offer's first option is not an IPv4 endpoint");
    };
    assert_eq!(multicast_endpoint.get_protocol(), 0x06);
    assert_eq!(multicast_endpoint.get_port(), 30509);
    assert_eq!(multicast_endpoint.get_ipv4_address_string(), b"192.0.2.20");

    let mut find = ServiceEntry::new(EntryType::FIND_SERVICE);
    find.set_service_id(0x1234);
    find.set_instance_id(0x0001);
    find.set_major_version(1);
    find.set_ttl(3);
    let mut find_msg = SdMessage::new();
    find_msg.set_reboot(true);
    find_msg.set_unicast(true);
    assert!(find_msg.add_entry(find));

    let mut someip_msg = sd_someip_message(0x0001);
    someip_msg.set_interface_version(SOMEIP_SD_INTERFACE_VERSION);
    someip_msg.set_payload(find_msg.serialize());

    let listener = net.listener();
    assert!(listener.is_some());
    let inbound = Arc::new(someip_msg);
    listener.unwrap().on_message_received(inbound, &Endpoint::new(b"192.0.2.10", 40000));

    let unicast_index = net.destinations().iter().position(|destination| {
        destination.get_address() == b"192.0.2.10" && destination.get_port() == 40000
    });
    assert!(unicast_index.is_some());
    let mut unicast_offer = SdMessage::new();
    assert!(unicast_offer.deserialize(net.messages()[unicast_index.unwrap()].get_payload()));
    assert!(!unicast_offer.get_options().is_empty());
    let SdOptionStorage::IPv4Endpoint(unicast_endpoint) = &unicast_offer.get_options()[0] else {
        panic!("the unicast Offer's first option is not an IPv4 endpoint");
    };
    assert_eq!(unicast_endpoint.get_protocol(), 0x06);
    assert_eq!(unicast_endpoint.get_port(), 30509);
    assert_eq!(unicast_endpoint.get_ipv4_address_string(), b"192.0.2.20");

    server.shutdown();
}

// ============================================================================
// Multicast Membership Reporting and Recovery Tests
// ============================================================================

/// TC_SD_SERVER_MC_001. Tests REQ_TRANSPORT_011_E01.
///
/// A successful SD multicast join reports Joined.
#[test]
fn server_reports_joined_on_successful_multicast_join() {
    let _lock = test_lock();
    let config = SdConfig::default();
    let server = Arc::new(SdServer::new(&config));

    assert!(server.initialize());
    assert_eq!(server.multicast_state(), MulticastState::JOINED);

    server.shutdown();
}

/// TC_SD_SERVER_MC_002. Tests REQ_TRANSPORT_011_E01.
///
/// A failed SD multicast join leaves the server explicitly degraded.
#[test]
fn server_reports_degraded_state_when_multicast_join_fails() {
    let net = Arc::new(MulticastFake::new());
    net.set_join_result(Result::MULTICAST_ERROR);
    let config = SdConfig::default();
    let server = SdServer::with_transport(&config, net.clone());

    assert!(server.initialize());
    assert_eq!(server.multicast_state(), MulticastState::RETRYING);

    server.shutdown();
}

/// TC_SD_SERVER_MC_005. Tests REQ_TRANSPORT_011_E03.
///
/// Shutdown/leave cancels a pending SD multicast re-attempt.
///
/// Complements the MulticastMembership unit test LeaveCancelsPendingReattempt by driving
/// SdServer through MulticastFake::join_result into RETRYING, then asserting leave on
/// shutdown clears that retrying state.
#[test]
fn server_shutdown_cancels_pending_multicast_reattempt() {
    let net = Arc::new(MulticastFake::new());
    net.set_join_result(Result::MULTICAST_ERROR);
    let config = SdConfig::default();
    let server = SdServer::with_transport(&config, net.clone());

    assert!(server.initialize());
    assert_eq!(server.multicast_state(), MulticastState::RETRYING);

    server.shutdown();
    assert_ne!(server.multicast_state(), MulticastState::RETRYING);
    assert_eq!(server.multicast_state(), MulticastState::JOINED);
}

/// TC_SD_SERVER_MC_003. Tests REQ_TRANSPORT_011_E03.
///
/// Re-attempts are bounded and exhaustion is reported.
#[test]
fn server_multicast_rejoin_is_bounded_and_reports_exhaustion() {
    let net = Arc::new(MulticastFake::new());
    net.set_join_result(Result::MULTICAST_ERROR);
    let mut config = SdConfig::default();
    config.multicast_rejoin_max_attempts = 1;
    config.multicast_rejoin_interval = ms(10);
    let server = SdServer::with_transport(&config, net.clone());

    assert!(server.initialize());

    for _ in 0..40 {
        if server.multicast_state() == MulticastState::EXHAUSTED {
            break;
        }
        sleep(ms(100));
    }
    assert_eq!(server.multicast_state(), MulticastState::EXHAUSTED);

    server.shutdown();
    // Initial join plus the one configured re-attempt.
    assert_eq!(net.join_count(), 2);
}

/// TC_SD_SERVER_MC_004. Tests REQ_TRANSPORT_011_E03.
///
/// A zero bound disables re-attempt and reports exhaustion immediately.
#[test]
fn server_multicast_rejoin_can_be_disabled() {
    let net = Arc::new(MulticastFake::new());
    net.set_join_result(Result::MULTICAST_ERROR);
    let mut config = SdConfig::default();
    config.multicast_rejoin_max_attempts = 0;
    let server = SdServer::with_transport(&config, net.clone());

    assert!(server.initialize());
    assert_eq!(server.multicast_state(), MulticastState::EXHAUSTED);

    server.shutdown();
}

/// TC_SD_CLIENT_MC_001. Tests REQ_TRANSPORT_011_E01.
///
/// Client initialize remains fail-closed when SD multicast join fails.
#[test]
fn client_initialize_fails_closed_on_multicast_join_failure() {
    let net = Arc::new(MulticastFake::new());
    net.set_join_result(Result::MULTICAST_ERROR);
    let config = SdConfig::default();
    let client = SdClient::with_transport(&config, net.clone());

    assert!(!client.initialize());
}

/// TC_SD_CLIENT_MC_002. Tests REQ_TRANSPORT_011_E01.
///
/// A client with no failed eventgroup membership reports Joined.
#[test]
fn client_reports_joined_with_no_failed_eventgroup_membership() {
    let _lock = test_lock();
    let config = SdConfig::default();
    let client = Arc::new(SdClient::new(&config));

    assert!(client.initialize());
    assert_eq!(client.eventgroup_multicast_state(), MulticastState::JOINED);

    client.shutdown();
}

// ============================================================================
// SD Client Error Handling Tests
// ============================================================================

/// TC_SD_CLIENT_001. Tests REQ_SD_041_E01.
///
/// Test client double subscribe returns false.
#[test]
fn client_double_subscribe() {
    let _lock = test_lock();
    let config = SdConfig::default();
    let client = Arc::new(SdClient::new(&config));

    assert!(client.initialize());

    let count = Arc::new(AtomicI32::new(0));
    let callbacks = || {
        let (up, down) = (count.clone(), count.clone());
        let available: Option<ServiceAvailableCallback> =
            Some(Arc::new(move |_: &ServiceInstance| {
                up.fetch_add(1, Ordering::SeqCst);
            }));
        let unavailable: Option<ServiceAvailableCallback> =
            Some(Arc::new(move |_: &ServiceInstance| {
                down.fetch_sub(1, Ordering::SeqCst);
            }));
        (available, unavailable)
    };
    let (available, unavailable) = callbacks();
    assert!(client.subscribe_service(0x1234, available, unavailable));
    let (available, unavailable) = callbacks();
    assert!(!client.subscribe_service(0x1234, available, unavailable));

    client.shutdown();
}

/// TC_SD_E06. Tests REQ_SD_070_E01.
///
/// Test SD subscription to non-existent service.
#[test]
fn subscribe_non_existent_service() {
    let _lock = test_lock();
    let config = SdConfig::default();
    let server = Box::new(SdServer::new(&config));
    assert!(server.initialize());

    // The current implementation always ACKs regardless of offered state;
    // verify API returns successfully and does not crash.
    // The return value depends on whether the UDP send succeeds, which is
    // environment-dependent.  The test verifies the API doesn't crash.
    let _ = server.handle_eventgroup_subscription(0x9999, 0x0001, 0x0001, b"127.0.0.1", true);

    server.shutdown();
}

/// TC_SD_E09. Tests REQ_SD_113_E01.
///
/// Test SD re-offer after stop succeeds.
#[test]
fn re_offer_after_stop() {
    let _lock = test_lock();
    let config = SdConfig::default();
    let server = Box::new(SdServer::new(&config));
    assert!(server.initialize());

    let mut instance = ServiceInstance::default();
    instance.service_id = 0x1234;
    instance.instance_id = 0x0001;
    instance.major_version = 1;
    instance.minor_version = 0;
    instance.ttl_seconds = 3;

    let first = server.offer_service(&instance, b"127.0.0.1:30509", b"", &[]);
    assert!(first);

    server.stop_offer_service(instance.service_id, instance.instance_id);

    let second = server.offer_service(&instance, b"127.0.0.1:30509", b"", &[]);
    assert!(second, "Re-offer after stop should succeed");

    server.shutdown();
}

// ============================================================================
// Subscription TTL Enforcement Tests (Issue #266)
//
// These tests verify that the SdServer reads the TTL from incoming
// SubscribeEventgroup entries, echoes it in the ACK, and correctly
// handles TTL=0 as StopSubscribeEventgroup.
// ============================================================================

/// Helper: build a SOME/IP-SD SubscribeEventgroup message.
///
/// Constructs a complete SOME/IP message wrapping an SD payload that contains a
/// SubscribeEventgroup entry with the given TTL and an IPv4EndpointOption pointing to
/// the client.
fn build_subscribe_eventgroup_message(
    service_id: u16,
    instance_id: u16,
    eventgroup_id: u16,
    ttl: u32,
    client_ip: &[u8],
    client_port: u16,
) -> Message {
    let mut entry = EventGroupEntry::new(EntryType::SUBSCRIBE_EVENTGROUP);
    entry.set_service_id(service_id);
    entry.set_instance_id(instance_id);
    entry.set_eventgroup_id(eventgroup_id);
    entry.set_major_version(0x01);
    entry.set_ttl(ttl);
    entry.set_index1(0);
    entry.set_num_opts1(1);

    let mut option = IPv4EndpointOption::new();
    option.set_ipv4_address_from_string(client_ip);
    option.set_port(client_port);
    option.set_protocol(0x11);

    let mut sd_msg = SdMessage::new();
    sd_msg.set_reboot(true);
    sd_msg.add_entry(entry);
    sd_msg.add_option(option);

    let mut someip_msg = sd_someip_message(0x0001);
    someip_msg.set_payload(sd_msg.serialize());
    someip_msg
}

struct SubscribeEndpointSpec {
    ip: &'static [u8],
    port: u16,
    protocol: u8,
}

fn build_subscribe_eventgroup_with_endpoints(
    service_id: u16,
    instance_id: u16,
    eventgroup_id: u16,
    ttl: u32,
    endpoints: &[SubscribeEndpointSpec],
) -> Message {
    let mut entry = EventGroupEntry::new(EntryType::SUBSCRIBE_EVENTGROUP);
    entry.set_service_id(service_id);
    entry.set_instance_id(instance_id);
    entry.set_eventgroup_id(eventgroup_id);
    entry.set_major_version(0x01);
    entry.set_ttl(ttl);
    entry.set_index1(0);
    entry.set_num_opts1(endpoints.len() as u8);

    let mut sd_msg = SdMessage::new();
    sd_msg.set_reboot(true);
    sd_msg.add_entry(entry);
    for endpoint in endpoints {
        let mut option = IPv4EndpointOption::new();
        option.set_ipv4_address_from_string(endpoint.ip);
        option.set_port(endpoint.port);
        option.set_protocol(endpoint.protocol);
        sd_msg.add_option(option);
    }

    let mut someip_msg = sd_someip_message(0x0001);
    someip_msg.set_payload(sd_msg.serialize());
    someip_msg
}

/// The C++ `build_offer_service_message` with `explicit_initial` and `major_version`
/// given.
fn build_offer_service_message_with(
    service_id: u16,
    instance_id: u16,
    ttl: u32,
    rpc_ip: &[u8],
    rpc_port: u16,
    explicit_initial: bool,
    major_version: u8,
) -> Message {
    let mut entry = ServiceEntry::new(EntryType::OFFER_SERVICE);
    entry.set_service_id(service_id);
    entry.set_instance_id(instance_id);
    entry.set_major_version(major_version);
    entry.set_minor_version(0);
    entry.set_ttl(ttl);
    entry.set_index1(0);
    entry.set_num_opts1(1);

    let mut option = IPv4EndpointOption::new();
    option.set_ipv4_address_from_string(rpc_ip);
    option.set_port(rpc_port);
    option.set_protocol(0x11);

    let mut sd_msg = SdMessage::new();
    sd_msg.set_reboot(true);
    sd_msg.set_unicast(true);
    if explicit_initial {
        sd_msg.set_explicit_initial_data_control(true);
    }
    sd_msg.add_entry(entry);
    sd_msg.add_option(option);

    let mut someip_msg = sd_someip_message(0x0001);
    someip_msg.set_payload(sd_msg.serialize());
    someip_msg
}

/// The C++ `build_offer_service_message` with its defaults: `explicit_initial = false`,
/// `major_version = 1`.
fn build_offer_service_message(
    service_id: u16,
    instance_id: u16,
    ttl: u32,
    rpc_ip: &[u8],
    rpc_port: u16,
) -> Message {
    build_offer_service_message_with(service_id, instance_id, ttl, rpc_ip, rpc_port, false, 1)
}

/// The C++ `build_subscribe_ack_nack_message` with every argument given.
fn build_subscribe_ack_nack_message_with(
    service_id: u16,
    instance_id: u16,
    eventgroup_id: u16,
    ttl: u32,
    multicast_ip: Option<&[u8]>,
    multicast_port: u16,
    major_version: u8,
) -> Message {
    let mut entry = EventGroupEntry::new(EntryType::SUBSCRIBE_EVENTGROUP_ACK);
    entry.set_service_id(service_id);
    entry.set_instance_id(instance_id);
    entry.set_eventgroup_id(eventgroup_id);
    entry.set_major_version(major_version);
    entry.set_ttl(ttl);

    let mut sd_msg = SdMessage::new();
    sd_msg.set_reboot(true);
    sd_msg.set_unicast(true);
    match multicast_ip {
        Some(multicast_ip) if ttl > 0 => {
            entry.set_index1(0);
            entry.set_num_opts1(1);
            let mut mc = IPv4MulticastOption::new();
            mc.set_ipv4_address_from_string(multicast_ip);
            mc.set_port(multicast_port);
            sd_msg.add_entry(entry);
            sd_msg.add_option(mc);
        }
        _ => {
            sd_msg.add_entry(entry);
        }
    }

    let mut someip_msg = sd_someip_message(0x0002);
    someip_msg.set_payload(sd_msg.serialize());
    someip_msg
}

/// The C++ `build_subscribe_ack_nack_message` with its defaults: no multicast option,
/// `major_version = 0x01`.
fn build_subscribe_ack_nack_message(
    service_id: u16,
    instance_id: u16,
    eventgroup_id: u16,
    ttl: u32,
) -> Message {
    build_subscribe_ack_nack_message_with(service_id, instance_id, eventgroup_id, ttl, None, 0, 1)
}

fn receive_sd_message(transport: &UdpTransport, timeout: Duration) -> Option<SdMessage> {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        let Some(msg) = transport.receive_message() else {
            sleep(ms(10));
            continue;
        };
        if msg.get_service_id() != 0xFFFF {
            continue;
        }
        let mut parsed = SdMessage::new();
        if parsed.deserialize(msg.get_payload()) {
            parsed.set_session_id(msg.get_session_id());
            return Some(parsed);
        }
    }
    None
}

/// TC_SD_TTL_001.
///
/// SdServer ACK echoes the subscription TTL from the request.
///
/// Before the fix the ACK always hardcoded TTL=3600. After the fix it reflects the
/// subscriber's requested TTL.
#[test]
fn subscription_ack_reflects_requested_ttl() {
    let _lock = test_lock();
    let server_port = get_unique_port();
    let client_port = get_unique_port();

    let server_config = create_test_config(server_port, server_port);
    let server = SdServer::new(&server_config);
    assert!(server.initialize());

    let mut svc = ServiceInstance::new(0x1234, 0x0001, 1, 0);
    svc.ttl_seconds = 30;
    assert!(server.offer_service(&svc, b"127.0.0.1:30509", b"", &[0x0001]));

    let client_transport = udp_transport(client_port, &nonblocking_config());
    assert_eq!(client_transport.start(), Result::SUCCESS);

    let requested_ttl: u32 = 1800;
    let subscribe_msg = build_subscribe_eventgroup_message(
        0x1234,
        0x0001,
        0x0001,
        requested_ttl,
        b"127.0.0.1",
        client_port,
    );

    let server_ep = loopback(server_port);
    assert_eq!(client_transport.send_message(&subscribe_msg, &server_ep), Result::SUCCESS);

    let received = receive_sd_ack(&client_transport, DEFAULT_RECEIVE);

    let _ = client_transport.stop();
    server.shutdown();

    if let Some(ack_entry) = received {
        assert_eq!(ack_entry.get_service_id(), 0x1234);
        assert_eq!(ack_entry.get_eventgroup_id(), 0x0001);
        assert_eq!(
            ack_entry.get_ttl(),
            requested_ttl,
            "ACK TTL must reflect the subscriber's requested TTL, not hardcoded 3600"
        );
    } else {
        skip!("ACK not received (loopback may be unavailable)");
    }
}

/// TC_SD_TTL_002.
///
/// SdServer handles StopSubscribeEventgroup (TTL=0).
///
/// Per SOME/IP-SD spec, a SubscribeEventgroup entry with TTL=0 signals
/// StopSubscribeEventgroup. The server must respond with an ACK whose TTL is also 0.
#[test]
fn stop_subscribe_eventgroup_ttl_zero() {
    let _lock = test_lock();
    let server_port = get_unique_port();
    let client_port = get_unique_port();

    let server_config = create_test_config(server_port, server_port);
    let server = SdServer::new(&server_config);
    assert!(server.initialize());

    let mut svc = ServiceInstance::new(0x1234, 0x0001, 1, 0);
    svc.ttl_seconds = 30;
    assert!(server.offer_service(&svc, b"127.0.0.1:30509", b"", &[0x0001]));

    let client_transport = udp_transport(client_port, &nonblocking_config());
    assert_eq!(client_transport.start(), Result::SUCCESS);

    let stop_msg =
        build_subscribe_eventgroup_message(0x1234, 0x0001, 0x0001, 0, b"127.0.0.1", client_port);

    let server_ep = loopback(server_port);
    assert_eq!(client_transport.send_message(&stop_msg, &server_ep), Result::SUCCESS);

    let received = receive_sd_ack(&client_transport, DEFAULT_RECEIVE);

    let _ = client_transport.stop();
    server.shutdown();

    if let Some(ack_entry) = received {
        assert_eq!(ack_entry.get_ttl(), 0, "StopSubscribe ACK must have TTL=0");
    } else {
        skip!("ACK not received (loopback may be unavailable)");
    }
}

/// TC_SD_TTL_OFFER_001. Tests REQ_SD_110.
///
/// Offer with TTL 0 applies SdConfig.ttl (ms -> s) or rejects if still 0.
#[test]
fn offer_rejects_or_applies_default_ttl() {
    let mut config = SdConfig::default();
    config.ttl = ms(3_600_000);
    let server = SdServer::new(&config);
    let mut instance = ServiceInstance::new(0x1111, 0x0001, 1, 0);
    instance.ttl_seconds = 0;
    assert!(server.offer_service(&instance, b"127.0.0.1:30509", b"", &[]));
    let offered = server.get_offered_services();
    assert_eq!(offered.len(), 1);
    assert_eq!(offered[0].ttl_seconds, 3600);

    let mut zero_ttl = SdConfig::default();
    zero_ttl.ttl = ms(0);
    let reject_server = SdServer::new(&zero_ttl);
    let mut zero = ServiceInstance::new(0x2222, 0x0001, 1, 0);
    zero.ttl_seconds = 0;
    assert!(!reject_server.offer_service(&zero, b"127.0.0.1:30510", b"", &[]));
}

/// TC_SD_SPEC_818. Tests REQ_SD_818, feat_req_someipsd_818.
///
/// SubscribeEventgroup is sent to the Offer datagram source, not the SD group.
#[test]
fn subscribe_sent_to_unicast_not_multicast() {
    let _lock = test_lock();
    let client_port = get_unique_port();
    let offerer_sd_port = get_unique_port();
    let client_config = create_test_config(get_unique_port(), client_port);

    let client = SdClient::new(&client_config);
    assert!(client.initialize());
    assert!(
        !client.subscribe_eventgroup(0x1234, 0x0001, 0x0001),
        "Subscribe without a prior Offer cannot know the unicast destination"
    );

    let offerer = udp_transport(offerer_sd_port, &nonblocking_config());
    assert_eq!(offerer.start(), Result::SUCCESS);

    let offer_msg = build_offer_service_message(0x1234, 0x0001, 30, b"127.0.0.1", 30509);
    assert_eq!(offerer.send_message(&offer_msg, &loopback(client_port)), Result::SUCCESS);

    let offer_seen = poll(50, || !client.get_available_services(0x1234).is_empty());
    if !offer_seen {
        let _ = offerer.stop();
        client.shutdown();
        skip!("Offer not received (loopback may be unavailable)");
    }

    assert!(client.subscribe_eventgroup(0x1234, 0x0001, 0x0001));

    let mut got_subscribe = false;
    let deadline = Instant::now() + ms(1500);
    while Instant::now() < deadline && !got_subscribe {
        let Some(msg) = offerer.receive_message() else {
            sleep(ms(10));
            continue;
        };
        let mut sd_msg = SdMessage::new();
        if !sd_msg.deserialize(msg.get_payload()) {
            continue;
        }
        for entry_var in sd_msg.get_entries() {
            if let Some(eg) = entry_var.as_event_group()
                && eg.get_type() == EntryType::SUBSCRIBE_EVENTGROUP
                && eg.get_ttl() > 0
                && eg.get_service_id() == 0x1234
            {
                got_subscribe = true;
            }
        }
    }

    let _ = offerer.stop();
    client.shutdown();
    assert!(
        got_subscribe,
        "SubscribeEventgroup must be sent unicast to the Offer datagram source, not the SD group"
    );
}

/// TC_SD_SUBSCRIBE_MAJOR. Tests REQ_SD_270.
///
/// Subscribe and StopSubscribe carry the offered major, not 0x01.
#[test]
fn subscribe_uses_offered_major_version() {
    const K_OFFERED_MAJOR: u8 = 7;
    let _lock = test_lock();
    let client_port = get_unique_port();
    let offerer_sd_port = get_unique_port();
    let client_config = create_test_config(get_unique_port(), client_port);

    let client = SdClient::new(&client_config);
    assert!(client.initialize());

    let offerer = udp_transport(offerer_sd_port, &nonblocking_config());
    assert_eq!(offerer.start(), Result::SUCCESS);

    let offer_msg = build_offer_service_message_with(
        0x1234,
        0x0001,
        30,
        b"127.0.0.1",
        30509,
        false,
        K_OFFERED_MAJOR,
    );
    assert_eq!(offerer.send_message(&offer_msg, &loopback(client_port)), Result::SUCCESS);

    let offer_seen = poll(50, || {
        let services = client.get_available_services(0x1234);
        !services.is_empty() && services[0].major_version == K_OFFERED_MAJOR
    });
    if !offer_seen {
        let _ = offerer.stop();
        client.shutdown();
        skip!("Offer not received (loopback may be unavailable)");
    }

    let wait_entries = |need_subscribe: bool, need_stop: bool| {
        let mut saw_subscribe = !need_subscribe;
        let mut saw_stop = !need_stop;
        let deadline = Instant::now() + ms(1500);
        while Instant::now() < deadline && !(saw_subscribe && saw_stop) {
            let Some(msg) = offerer.receive_message() else {
                sleep(ms(10));
                continue;
            };
            let mut sd_msg = SdMessage::new();
            if !sd_msg.deserialize(msg.get_payload()) {
                continue;
            }
            for entry_var in sd_msg.get_entries() {
                let Some(eg) = entry_var.as_event_group() else {
                    continue;
                };
                if eg.get_type() != EntryType::SUBSCRIBE_EVENTGROUP {
                    continue;
                }
                assert_eq!(eg.get_major_version(), K_OFFERED_MAJOR);
                if eg.get_ttl() == 0 {
                    saw_stop = true;
                } else {
                    saw_subscribe = true;
                }
            }
        }
        saw_subscribe && saw_stop
    };

    assert!(client.subscribe_eventgroup(0x1234, 0x0001, 0x0001));
    let first = wait_entries(true, false);
    // A pending Subscribe without an Ack is stopped and sent again. Both
    // entries keep the major stored from the offer.
    assert!(client.subscribe_eventgroup(0x1234, 0x0001, 0x0001));
    let repeated = wait_entries(true, true);
    assert!(client.unsubscribe_eventgroup(0x1234, 0x0001, 0x0001));
    let stopped = wait_entries(false, true);

    let _ = offerer.stop();
    client.shutdown();
    if !first {
        skip!("Subscribe not received (loopback may be unavailable)");
    }
    assert!(repeated);
    assert!(stopped);
}

/// TC_SD_SUBSCRIBE_ACK_MAJOR. Tests REQ_SD_119, REQ_SD_270.
///
/// An ACK for a different major does not accept the stored subscription.
#[test]
fn subscribe_ack_ignores_different_major() {
    const K_OFFERED_MAJOR: u8 = 7;
    let _lock = test_lock();
    let client_port = get_unique_port();
    let offerer_sd_port = get_unique_port();
    let client_config = create_test_config(get_unique_port(), client_port);

    let client = SdClient::new(&client_config);
    assert!(client.initialize());

    let offerer = udp_transport(offerer_sd_port, &nonblocking_config());
    assert_eq!(offerer.start(), Result::SUCCESS);

    let offer_msg = build_offer_service_message_with(
        0x1234,
        0x0001,
        30,
        b"127.0.0.1",
        30509,
        false,
        K_OFFERED_MAJOR,
    );
    assert_eq!(offerer.send_message(&offer_msg, &loopback(client_port)), Result::SUCCESS);

    let offer_seen = poll(50, || {
        let services = client.get_available_services(0x1234);
        !services.is_empty() && services[0].major_version == K_OFFERED_MAJOR
    });
    if !offer_seen {
        let _ = offerer.stop();
        client.shutdown();
        skip!("Offer not received (loopback may be unavailable)");
    }

    assert!(client.subscribe_eventgroup(0x1234, 0x0001, 0x0001));
    let stale_ack =
        build_subscribe_ack_nack_message_with(0x1234, 0x0001, 0x0001, 1800, None, 0, 0x01);
    assert_eq!(offerer.send_message(&stale_ack, &loopback(client_port)), Result::SUCCESS);

    let mut still_pending = false;
    for _ in 0..25 {
        still_pending = client.get_eventgroup_subscription_state(0x1234, 0x0001, 0x0001)
            == SubscriptionState::PENDING_ACK;
        if !still_pending {
            break;
        }
        sleep(ms(20));
    }
    assert!(still_pending);

    let matching_ack = build_subscribe_ack_nack_message_with(
        0x1234,
        0x0001,
        0x0001,
        1800,
        None,
        0,
        K_OFFERED_MAJOR,
    );
    assert_eq!(offerer.send_message(&matching_ack, &loopback(client_port)), Result::SUCCESS);

    let subscribed = poll(50, || {
        client.get_eventgroup_subscription_state(0x1234, 0x0001, 0x0001)
            == SubscriptionState::SUBSCRIBED
    });

    let _ = offerer.stop();
    client.shutdown();
    assert!(subscribed);
}

/// The live Subscribe entry of `sd_msg`: the last one, as the C++ loops keep.
fn live_subscribe(sd_msg: &SdMessage) -> Option<&EventGroupEntry> {
    sd_msg
        .get_entries()
        .iter()
        .filter_map(|entry_var| entry_var.as_event_group())
        .rfind(|eg| eg.get_type() == EntryType::SUBSCRIBE_EVENTGROUP && eg.get_ttl() > 0)
}

/// The next SD message from `offerer` that carries a live Subscribe, within the C++
/// 1500 ms.
fn next_subscribe_message(offerer: &UdpTransport) -> Option<SdMessage> {
    let deadline = Instant::now() + ms(1500);
    while Instant::now() < deadline {
        let Some(msg) = offerer.receive_message() else {
            sleep(ms(10));
            continue;
        };
        let mut sd_msg = SdMessage::new();
        if sd_msg.deserialize(msg.get_payload()) && live_subscribe(&sd_msg).is_some() {
            return Some(sd_msg);
        }
    }
    None
}

/// The address and port of the IPv4 endpoint option at `index`, if there is one.
fn ipv4_endpoint_at(sd_msg: &SdMessage, index: usize) -> Option<&IPv4EndpointOption> {
    match sd_msg.get_options().get(index) {
        Some(SdOptionStorage::IPv4Endpoint(option)) => Some(option),
        _ => None,
    }
}

/// TC_SD_SUBSCRIBE_ENDPOINT. Tests REQ_SD_270.
///
/// The new overload names the event socket; the old one still names the SD port.
///
/// The C++ also checks that the three-argument overload can still be selected by a
/// cast. Rust has no overloads, so that part drops out.
#[test]
fn subscribe_event_endpoint_overload() {
    let _lock = test_lock();
    let client_port = get_unique_port();
    let offerer_sd_port = get_unique_port();
    let client_config = create_test_config(get_unique_port(), client_port);
    let event_endpoint = Endpoint::new(b"192.0.2.10", 41234);

    let client = SdClient::new(&client_config);
    assert!(client.initialize());

    let offerer = udp_transport(offerer_sd_port, &nonblocking_config());
    assert_eq!(offerer.start(), Result::SUCCESS);

    let offer_msg = build_offer_service_message(0x1234, 0x0001, 30, b"127.0.0.1", 30509);
    assert_eq!(offerer.send_message(&offer_msg, &loopback(client_port)), Result::SUCCESS);

    let offer_seen = poll(50, || !client.get_available_services(0x1234).is_empty());
    if !offer_seen {
        let _ = offerer.stop();
        client.shutdown();
        skip!("Offer not received (loopback may be unavailable)");
    }

    let wait_option = |address: &[u8], port: u16| {
        let deadline = Instant::now() + ms(1500);
        while Instant::now() < deadline {
            let Some(sd_msg) = next_subscribe_message(&offerer) else {
                continue;
            };
            let Some(option) = ipv4_endpoint_at(&sd_msg, 0) else {
                continue;
            };
            let subscribe = live_subscribe(&sd_msg).unwrap();
            assert_eq!(subscribe.get_index1(), 0);
            assert_eq!(subscribe.get_num_opts1(), 1);
            assert_eq!(option.get_protocol(), 0x11);
            assert_eq!(option.get_ipv4_address_string(), address);
            assert_eq!(option.get_port(), port);
            return true;
        }
        false
    };

    assert!(!client.subscribe_eventgroup_to(
        0x1234,
        0x0001,
        0x0003,
        &Endpoint::new(b"2001:db8::1", 41234)
    ));
    assert_eq!(
        client.get_eventgroup_subscription_state(0x1234, 0x0001, 0x0003),
        SubscriptionState::REQUESTED
    );
    assert!(!client.subscribe_eventgroup_to(
        0x1234,
        0x0001,
        0x0004,
        &Endpoint::new(b"192.0.2.10", 0)
    ));
    assert_eq!(
        client.get_eventgroup_subscription_state(0x1234, 0x0001, 0x0004),
        SubscriptionState::REQUESTED
    );

    assert!(client.subscribe_eventgroup(0x1234, 0x0001, 0x0001));
    let sd_port = wait_option(b"127.0.0.1", client_port);
    assert!(client.subscribe_eventgroup_to(0x1234, 0x0001, 0x0002, &event_endpoint));
    let event_port = wait_option(event_endpoint.get_address(), event_endpoint.get_port());

    let _ = offerer.stop();
    client.shutdown();
    assert!(sd_port);
    assert!(event_port);
}

/// TC_SD_SUBSCRIBE_ENDPOINT_LEGACY_STOP. Tests REQ_SD_270.
///
/// A legacy StopSubscribe names the previous event socket when it changes.
#[test]
fn subscribe_legacy_stop_names_previous_endpoint() {
    let _lock = test_lock();
    let client_port = get_unique_port();
    let offerer_sd_port = get_unique_port();
    let client_config = create_test_config(get_unique_port(), client_port);
    let endpoint_a = Endpoint::new(b"192.0.2.10", 41011);
    let endpoint_b = Endpoint::new(b"192.0.2.11", 41012);

    let client = SdClient::new(&client_config);
    assert!(client.initialize());

    let offerer = udp_transport(offerer_sd_port, &nonblocking_config());
    assert_eq!(offerer.start(), Result::SUCCESS);

    let offer_msg = build_offer_service_message(0x1234, 0x0001, 30, b"127.0.0.1", 30509);
    assert_eq!(offerer.send_message(&offer_msg, &loopback(client_port)), Result::SUCCESS);

    let offer_seen = poll(50, || !client.get_available_services(0x1234).is_empty());
    if !offer_seen {
        let _ = offerer.stop();
        client.shutdown();
        skip!("Offer not received (loopback may be unavailable)");
    }

    let stop_and_subscribe = |sd_msg: &SdMessage| {
        let mut stop = None;
        let mut subscribe = None;
        for eg in sd_msg.get_entries().iter().filter_map(|entry_var| entry_var.as_event_group()) {
            if eg.get_type() == EntryType::STOP_SUBSCRIBE_EVENTGROUP && eg.get_ttl() == 0 {
                stop = Some(*eg);
            } else if eg.get_type() == EntryType::SUBSCRIBE_EVENTGROUP && eg.get_ttl() > 0 {
                subscribe = Some(*eg);
            }
        }
        (stop.expect("StopSubscribe entry"), subscribe.expect("Subscribe entry"))
    };

    assert!(client.subscribe_eventgroup_to(0x1234, 0x0001, 0x0001, &endpoint_a));
    assert!(next_subscribe_message(&offerer).is_some());

    assert!(client.subscribe_eventgroup_to(0x1234, 0x0001, 0x0001, &endpoint_b));
    let replaced = next_subscribe_message(&offerer).expect("replacing Subscribe");
    let (stop, subscribe) = stop_and_subscribe(&replaced);
    assert_eq!(stop.get_index1(), 0);
    assert_eq!(stop.get_num_opts1(), 1);
    assert_eq!(subscribe.get_index1(), 1);
    assert_eq!(subscribe.get_num_opts1(), 1);
    assert_eq!(replaced.get_options().len(), 2);
    let prior_option = ipv4_endpoint_at(&replaced, 0).expect("prior endpoint option");
    let next_option = ipv4_endpoint_at(&replaced, 1).expect("next endpoint option");
    assert_eq!(prior_option.get_ipv4_address_string(), *endpoint_a.get_address());
    assert_eq!(prior_option.get_port(), endpoint_a.get_port());
    assert_eq!(next_option.get_ipv4_address_string(), *endpoint_b.get_address());
    assert_eq!(next_option.get_port(), endpoint_b.get_port());

    assert!(client.subscribe_eventgroup_to(0x1234, 0x0001, 0x0001, &endpoint_b));
    let renewed = next_subscribe_message(&offerer).expect("renewing Subscribe");
    let (renewed_stop, renewed_subscribe) = stop_and_subscribe(&renewed);
    assert_eq!(renewed_stop.get_index1(), 0);
    assert_eq!(renewed_subscribe.get_index1(), 0);
    assert_eq!(renewed.get_options().len(), 1);
    let same_option = ipv4_endpoint_at(&renewed, 0).expect("shared endpoint option");
    assert_eq!(same_option.get_port(), endpoint_b.get_port());

    let _ = offerer.stop();
    client.shutdown();
}

/// TC_SD_SUBSCRIBE_ENDPOINT_REPLAY. Tests REQ_SD_270, REQ_SD_340.
///
/// A reboot replay keeps the event socket from the original Subscribe.
#[test]
fn subscribe_replay_keeps_event_endpoint() {
    let _lock = test_lock();
    let client_port = get_unique_port();
    let offerer_sd_port = get_unique_port();
    let client_config = create_test_config(get_unique_port(), client_port);
    let event_endpoint = Endpoint::new(b"192.0.2.10", 41234);

    let client = SdClient::new(&client_config);
    assert!(client.initialize());

    let offerer = udp_transport(offerer_sd_port, &nonblocking_config());
    assert_eq!(offerer.start(), Result::SUCCESS);

    let offer_msg = build_offer_service_message(0x1234, 0x0001, 30, b"127.0.0.1", 30509);
    assert_eq!(offerer.send_message(&offer_msg, &loopback(client_port)), Result::SUCCESS);

    let offer_seen = poll(50, || !client.get_available_services(0x1234).is_empty());
    if !offer_seen {
        let _ = offerer.stop();
        client.shutdown();
        skip!("Offer not received (loopback may be unavailable)");
    }

    let wait_event_port = || {
        let deadline = Instant::now() + ms(1500);
        while Instant::now() < deadline {
            let Some(sd_msg) = next_subscribe_message(&offerer) else {
                continue;
            };
            let Some(option) = ipv4_endpoint_at(&sd_msg, 0) else {
                continue;
            };
            assert_eq!(option.get_ipv4_address_string(), *event_endpoint.get_address());
            assert_eq!(option.get_port(), event_endpoint.get_port());
            assert_eq!(option.get_protocol(), 0x11);
            return true;
        }
        false
    };

    assert!(client.subscribe_eventgroup_to(0x1234, 0x0001, 0x0001, &event_endpoint));
    assert!(wait_event_port());

    assert_eq!(offerer.send_message(&offer_msg, &loopback(client_port)), Result::SUCCESS);
    let replayed = wait_event_port();

    let _ = offerer.stop();
    client.shutdown();
    assert!(replayed);
}

/// What the replay hook of `subscribe_replay_does_not_overwrite_newer_endpoint` stores:
/// the C++ `ReplayEndpointGap`.
static REPLAY_ENDPOINT_GAP: Mutex<Option<Arc<SdClient>>> = Mutex::new(None);
static REPLAY_ENDPOINT_GAP_STORED: AtomicBool = AtomicBool::new(false);

fn store_endpoint_before_replay_send() {
    let client = REPLAY_ENDPOINT_GAP.lock().unwrap().clone();
    let Some(client) = client else {
        return;
    };
    let stored = client.subscribe_eventgroup_to(
        0x1234,
        0x0001,
        0x0001,
        &Endpoint::new(b"192.0.2.11", 41002),
    );
    REPLAY_ENDPOINT_GAP_STORED.store(stored, Ordering::Release);
}

/// Removes the hook and the client however the case ends: the C++
/// `ClearReplayEndpointGap`.
struct ClearReplayEndpointGap;

impl Drop for ClearReplayEndpointGap {
    fn drop(&mut self) {
        set_replay_before_commit_hook(None);
        *REPLAY_ENDPOINT_GAP.lock().unwrap_or_else(PoisonError::into_inner) = None;
        REPLAY_ENDPOINT_GAP_STORED.store(false, Ordering::Relaxed);
    }
}

/// TC_SD_SUBSCRIBE_ENDPOINT_REPLAY_RACE. Tests REQ_SD_270, REQ_SD_340.
///
/// Replay sends the endpoint stored when that Subscribe is committed.
///
/// Endpoint A is stored, then a reboot replays the subscription. Before that Subscribe
/// is sent, subscribe_eventgroup stores endpoint B. The replayed datagram and the
/// endpoint left in the map both name B.
#[test]
fn subscribe_replay_does_not_overwrite_newer_endpoint() {
    let _lock = test_lock();
    let _clear_gap = ClearReplayEndpointGap;
    let client_port = get_unique_port();
    let offerer_sd_port = get_unique_port();
    let client_config = create_test_config(get_unique_port(), client_port);
    let endpoint_a = Endpoint::new(b"192.0.2.10", 41001);
    let endpoint_b = Endpoint::new(b"192.0.2.11", 41002);

    let client = Arc::new(SdClient::new(&client_config));
    assert!(client.initialize());

    let offerer = udp_transport(offerer_sd_port, &nonblocking_config());
    assert_eq!(offerer.start(), Result::SUCCESS);

    let offer_msg = build_offer_service_message(0x1234, 0x0001, 30, b"127.0.0.1", 30509);
    assert_eq!(offerer.send_message(&offer_msg, &loopback(client_port)), Result::SUCCESS);

    let offer_seen = poll(50, || !client.get_available_services(0x1234).is_empty());
    if !offer_seen {
        let _ = offerer.stop();
        client.shutdown();
        skip!("Offer not received (loopback may be unavailable)");
    }

    let next_subscribe_endpoint = || {
        let deadline = Instant::now() + ms(1500);
        while Instant::now() < deadline {
            let Some(sd_msg) = next_subscribe_message(&offerer) else {
                continue;
            };
            let index = usize::from(live_subscribe(&sd_msg).unwrap().get_index1());
            let Some(option) = ipv4_endpoint_at(&sd_msg, index) else {
                continue;
            };
            return Some(Endpoint::new(&option.get_ipv4_address_string(), option.get_port()));
        }
        None
    };

    assert!(client.subscribe_eventgroup_to(0x1234, 0x0001, 0x0001, &endpoint_a));
    let seen = next_subscribe_endpoint().expect("first Subscribe");
    assert_eq!(seen, endpoint_a);

    *REPLAY_ENDPOINT_GAP.lock().unwrap() = Some(Arc::clone(&client));
    REPLAY_ENDPOINT_GAP_STORED.store(false, Ordering::Relaxed);
    set_replay_before_commit_hook(Some(store_endpoint_before_replay_send));

    assert_eq!(offerer.send_message(&offer_msg, &loopback(client_port)), Result::SUCCESS);

    let replaced = next_subscribe_endpoint();
    let replayed = next_subscribe_endpoint();
    assert!(REPLAY_ENDPOINT_GAP_STORED.load(Ordering::Acquire));
    assert_eq!(replaced.expect("Subscribe stored by the hook"), endpoint_b);
    assert_eq!(replayed.expect("replayed Subscribe"), endpoint_b);

    set_replay_before_commit_hook(None);
    *REPLAY_ENDPOINT_GAP.lock().unwrap() = None;

    assert_eq!(offerer.send_message(&offer_msg, &loopback(client_port)), Result::SUCCESS);
    let still_stored = next_subscribe_endpoint().expect("Subscribe after the hook is removed");
    assert_eq!(still_stored, endpoint_b);

    let _ = offerer.stop();
    client.shutdown();
}

/// TC_SD_SPEC_613. Tests REQ_SD_119, feat_req_someipsd_613.
///
/// Client activates the subscription when SubscribeEventgroupAck (TTL>0) arrives.
#[test]
fn client_processes_subscribe_ack() {
    let _lock = test_lock();
    let client_port = get_unique_port();
    let offerer_sd_port = get_unique_port();
    let client_config = create_test_config(get_unique_port(), client_port);

    let client = SdClient::new(&client_config);
    assert!(client.initialize());

    let offerer = udp_transport(offerer_sd_port, &nonblocking_config());
    assert_eq!(offerer.start(), Result::SUCCESS);

    let offer_msg = build_offer_service_message(0x1234, 0x0001, 30, b"127.0.0.1", 30509);
    assert_eq!(offerer.send_message(&offer_msg, &loopback(client_port)), Result::SUCCESS);

    let offer_seen = poll(50, || !client.get_available_services(0x1234).is_empty());
    if !offer_seen {
        let _ = offerer.stop();
        client.shutdown();
        skip!("Offer not received (loopback may be unavailable)");
    }

    assert!(client.subscribe_eventgroup(0x1234, 0x0001, 0x0001));
    assert_eq!(
        client.get_eventgroup_subscription_state(0x1234, 0x0001, 0x0001),
        SubscriptionState::PENDING_ACK
    );

    let ack_msg = build_subscribe_ack_nack_message(0x1234, 0x0001, 0x0001, 1800);
    assert_eq!(offerer.send_message(&ack_msg, &loopback(client_port)), Result::SUCCESS);

    let subscribed = poll(50, || {
        client.get_eventgroup_subscription_state(0x1234, 0x0001, 0x0001)
            == SubscriptionState::SUBSCRIBED
    });

    let _ = offerer.stop();
    client.shutdown();
    assert!(subscribed);
}

/// TC_SD_CLIENT_MC_INT_001. Tests REQ_TRANSPORT_011_E01, REQ_SD_119.
///
/// Accepted SubscribeEventgroupAck with failed local join keeps both facts visible.
///
/// Issue #340: a successful remote ACK that requires multicast membership must not look
/// like delivery-ready success when the local join fails. JOINED is also the
/// empty-aggregate default, so this test forces the eventgroup join to fail by putting a
/// non-multicast TEST-NET-1 address in the ACK option (SD join still succeeds on
/// 127.0.0.1) and asserting EXHAUSTED while peer acceptance stays SUBSCRIBED. No
/// injectable join seam is required: the ACK group is independent of the SD multicast
/// group the client already joined at initialize().
#[test]
fn client_ack_multicast_join_keeps_acceptance_and_local_state() {
    let _lock = test_lock();
    let client_port = get_unique_port();
    let offerer_sd_port = get_unique_port();
    let mut client_config = create_test_config(get_unique_port(), client_port);
    // Zero re-attempts: first failed eventgroup join reports EXHAUSTED immediately.
    client_config.multicast_rejoin_max_attempts = 0;

    let client = SdClient::new(&client_config);
    assert!(client.initialize());
    // Empty aggregate defaults to JOINED; the post-ACK assertion must differ.
    assert_eq!(client.eventgroup_multicast_state(), MulticastState::JOINED);

    let offerer = udp_transport(offerer_sd_port, &nonblocking_config());
    assert_eq!(offerer.start(), Result::SUCCESS);

    let offer_msg = build_offer_service_message(0x1234, 0x0001, 30, b"127.0.0.1", 30509);
    assert_eq!(offerer.send_message(&offer_msg, &loopback(client_port)), Result::SUCCESS);

    let offer_seen = poll(50, || !client.get_available_services(0x1234).is_empty());
    if !offer_seen {
        let _ = offerer.stop();
        client.shutdown();
        skip!("Offer not received (loopback may be unavailable)");
    }

    assert!(client.subscribe_eventgroup(0x1234, 0x0001, 0x0001));

    // Non-multicast group in the ACK option: is_multicast_address rejects it
    // (INVALID_ENDPOINT) on both Linux and Windows without relying on the
    // shared SD multicast_interface. Do not use 224.0.0.1 as an interface —
    // Winsock may accept that.
    let ack_msg = build_subscribe_ack_nack_message_with(
        0x1234,
        0x0001,
        0x0001,
        1800,
        Some(b"192.0.2.1"),
        30500,
        0x01,
    );
    assert_eq!(offerer.send_message(&ack_msg, &loopback(client_port)), Result::SUCCESS);

    let mut subscribed = false;
    let mut membership_exhausted = false;
    for _ in 0..50 {
        if subscribed && membership_exhausted {
            break;
        }
        subscribed = client.get_eventgroup_subscription_state(0x1234, 0x0001, 0x0001)
            == SubscriptionState::SUBSCRIBED;
        membership_exhausted = client.eventgroup_multicast_state() == MulticastState::EXHAUSTED;
        if !(subscribed && membership_exhausted) {
            sleep(ms(20));
        }
    }

    assert!(subscribed);
    assert!(membership_exhausted);
    assert_eq!(client.eventgroup_multicast_state(), MulticastState::EXHAUSTED);

    let _ = offerer.stop();
    client.shutdown();
}

/// TC_SD_SPEC_120. Tests REQ_SD_120.
///
/// Client marks the subscription REJECTED when SubscribeEventgroupNack (TTL=0) arrives.
#[test]
fn client_processes_subscribe_nack() {
    let _lock = test_lock();
    let client_port = get_unique_port();
    let offerer_sd_port = get_unique_port();
    let client_config = create_test_config(get_unique_port(), client_port);

    let client = SdClient::new(&client_config);
    assert!(client.initialize());

    let offerer = udp_transport(offerer_sd_port, &nonblocking_config());
    assert_eq!(offerer.start(), Result::SUCCESS);

    let offer_msg = build_offer_service_message(0x1234, 0x0001, 30, b"127.0.0.1", 30509);
    assert_eq!(offerer.send_message(&offer_msg, &loopback(client_port)), Result::SUCCESS);

    let offer_seen = poll(50, || !client.get_available_services(0x1234).is_empty());
    if !offer_seen {
        let _ = offerer.stop();
        client.shutdown();
        skip!("Offer not received (loopback may be unavailable)");
    }

    assert!(client.subscribe_eventgroup(0x1234, 0x0001, 0x0001));

    let nack_msg = build_subscribe_ack_nack_message(0x1234, 0x0001, 0x0001, 0);
    assert_eq!(offerer.send_message(&nack_msg, &loopback(client_port)), Result::SUCCESS);

    let rejected = poll(50, || {
        client.get_eventgroup_subscription_state(0x1234, 0x0001, 0x0001)
            == SubscriptionState::REJECTED
    });

    let _ = offerer.stop();
    client.shutdown();
    assert!(rejected);
}

/// TC_SD_SPEC_272. Tests REQ_SD_272.
///
/// Ack IPv4MulticastOption uses the offered eventgroup endpoint, not the SD group.
#[test]
fn ack_multicast_option_uses_eventgroup_endpoint() {
    let _lock = test_lock();
    let server_port = get_unique_port();
    let client_port = get_unique_port();

    let server_config = create_test_config(server_port, server_port);
    let server = SdServer::new(&server_config);
    assert!(server.initialize());

    let mut svc = ServiceInstance::new(0x1234, 0x0001, 1, 0);
    svc.ttl_seconds = 30;
    assert!(server.offer_service(&svc, b"127.0.0.1:30509", b"239.1.2.3:30500", &[0x0001]));

    let client_transport = udp_transport(client_port, &nonblocking_config());
    assert_eq!(client_transport.start(), Result::SUCCESS);

    let subscribe_msg =
        build_subscribe_eventgroup_message(0x1234, 0x0001, 0x0001, 1800, b"127.0.0.1", client_port);
    assert_eq!(
        client_transport.send_message(&subscribe_msg, &loopback(server_port)),
        Result::SUCCESS
    );

    let received = receive_sd_message(&client_transport, DEFAULT_RECEIVE);
    let _ = client_transport.stop();
    server.shutdown();

    let Some(ack) = received else {
        skip!("ACK not received (loopback may be unavailable)");
    };

    assert!(!ack.get_options().is_empty());
    let SdOptionStorage::IPv4Multicast(mc) = &ack.get_options()[0] else {
        panic!("the Ack's first option is not an IPv4 multicast option");
    };
    assert_eq!(mc.get_ipv4_address_string(), b"239.1.2.3");
    assert_eq!(mc.get_port(), 30500);
}

/// TC_SD_SPEC_272_UNICAST. Tests REQ_SD_272.
///
/// Unicast eventgroups omit IPv4MulticastOption from Ack.
#[test]
fn ack_omits_multicast_option_for_unicast_eventgroup() {
    let _lock = test_lock();
    let server_port = get_unique_port();
    let client_port = get_unique_port();

    let server_config = create_test_config(server_port, server_port);
    let server = SdServer::new(&server_config);
    assert!(server.initialize());

    let mut svc = ServiceInstance::new(0x1234, 0x0001, 1, 0);
    svc.ttl_seconds = 30;
    assert!(server.offer_service(&svc, b"127.0.0.1:30509", b"", &[0x0001]));

    let client_transport = udp_transport(client_port, &nonblocking_config());
    assert_eq!(client_transport.start(), Result::SUCCESS);

    let subscribe_msg =
        build_subscribe_eventgroup_message(0x1234, 0x0001, 0x0001, 1800, b"127.0.0.1", client_port);
    assert_eq!(
        client_transport.send_message(&subscribe_msg, &loopback(server_port)),
        Result::SUCCESS
    );

    let received = receive_sd_message(&client_transport, DEFAULT_RECEIVE);
    let _ = client_transport.stop();
    server.shutdown();

    let Some(ack) = received else {
        skip!("ACK not received (loopback may be unavailable)");
    };

    for option_var in ack.get_options() {
        assert!(!matches!(option_var, SdOptionStorage::IPv4Multicast(_)));
    }
}

/// TC_SD_SPEC_304. Tests REQ_SD_060.
///
/// Ack copies Subscribe reserved+counter fields.
#[test]
fn ack_copies_subscribe_counter() {
    let _lock = test_lock();
    let server_port = get_unique_port();
    let client_port = get_unique_port();

    let server_config = create_test_config(server_port, server_port);
    let server = SdServer::new(&server_config);
    assert!(server.initialize());

    let mut svc = ServiceInstance::new(0x1234, 0x0001, 1, 0);
    svc.ttl_seconds = 30;
    assert!(server.offer_service(&svc, b"127.0.0.1:30509", b"", &[0x0001]));

    let mut entry = EventGroupEntry::new(EntryType::SUBSCRIBE_EVENTGROUP);
    entry.set_service_id(0x1234);
    entry.set_instance_id(0x0001);
    entry.set_eventgroup_id(0x0001);
    entry.set_major_version(0x01);
    entry.set_ttl(1800);
    entry.set_reserved_12bit(0xABC);
    entry.set_counter(0x05);
    entry.set_index1(0);
    entry.set_num_opts1(1);

    let mut option = IPv4EndpointOption::new();
    option.set_ipv4_address_from_string(b"127.0.0.1");
    option.set_port(client_port);
    option.set_protocol(0x11);

    let mut sd_msg = SdMessage::new();
    sd_msg.add_entry(entry);
    sd_msg.add_option(option);

    let mut someip_msg = sd_someip_message(0x0001);
    someip_msg.set_payload(sd_msg.serialize());

    let client_transport = udp_transport(client_port, &nonblocking_config());
    assert_eq!(client_transport.start(), Result::SUCCESS);
    assert_eq!(client_transport.send_message(&someip_msg, &loopback(server_port)), Result::SUCCESS);

    let received = receive_sd_ack(&client_transport, DEFAULT_RECEIVE);
    let _ = client_transport.stop();
    server.shutdown();

    let Some(ack_entry) = received else {
        skip!("ACK not received (loopback may be unavailable)");
    };
    assert_eq!(ack_entry.get_reserved_12bit(), 0xABC);
    assert_eq!(ack_entry.get_counter(), 0x05);
}

/// TC_SD_SPEC_299_OFFER. Tests REQ_SD_110.
///
/// OfferService on the wire never uses TTL 0.
#[test]
fn offer_does_not_use_ttl_zero() {
    let _lock = test_lock();
    let mcast_port = get_unique_port();
    let server_config = create_test_config(get_unique_port(), mcast_port);
    let server = SdServer::new(&server_config);
    assert!(server.initialize());

    let sniffer = udp_transport(mcast_port, &sniff_config());
    assert_eq!(sniffer.start(), Result::SUCCESS);
    let _ = sniffer.join_multicast_group(&server_config.multicast_address);

    let mut svc = ServiceInstance::new(0x1234, 0x0001, 1, 0);
    svc.ttl_seconds = 0;
    assert!(server.offer_service(&svc, b"127.0.0.1:30509", b"", &[]));

    let received = receive_sd_message(&sniffer, ms(1500));
    let _ = sniffer.stop();
    server.shutdown();

    let Some(offer_msg) = received else {
        skip!("Offer not received (loopback may be unavailable)");
    };
    assert!(offer_msg.is_unicast());
    let mut found_offer = false;
    for entry_var in offer_msg.get_entries() {
        if let Some(se) = entry_var.as_service()
            && se.get_type() == EntryType::OFFER_SERVICE
        {
            found_offer = true;
            assert_ne!(se.get_ttl(), 0);
        }
    }
    assert!(found_offer);
}

/// The first loop of StopOfferUsesTtlZero and StopOfferCarriesEndpointOption: a live
/// Offer of service 0x1234 seen within 1500 ms.
fn saw_live_offer(sniffer: &UdpTransport) -> bool {
    let mut saw_offer = false;
    let offer_deadline = Instant::now() + ms(1500);
    while Instant::now() < offer_deadline && !saw_offer {
        let Some(sd_msg) = receive_sd_message(sniffer, ms(200)) else {
            continue;
        };
        for entry_var in sd_msg.get_entries() {
            if let Some(se) = entry_var.as_service()
                && se.get_service_id() == 0x1234
                && se.get_ttl() != 0
            {
                saw_offer = true;
            }
        }
    }
    saw_offer
}

/// TC_SD_SPEC_299_STOP. Tests REQ_SD_261.
///
/// StopOfferService uses TTL 0.
#[test]
fn stop_offer_uses_ttl_zero() {
    let _lock = test_lock();
    let mcast_port = get_unique_port();
    let server_config = create_test_config(get_unique_port(), mcast_port);
    let server = SdServer::new(&server_config);
    assert!(server.initialize());

    let sniffer = udp_transport(mcast_port, &sniff_config());
    assert_eq!(sniffer.start(), Result::SUCCESS);
    let _ = sniffer.join_multicast_group(&server_config.multicast_address);

    let mut svc = ServiceInstance::new(0x1234, 0x0001, 1, 0);
    svc.ttl_seconds = 30;
    assert!(server.offer_service(&svc, b"127.0.0.1:30509", b"", &[]));

    if !saw_live_offer(&sniffer) {
        let _ = sniffer.stop();
        server.shutdown();
        skip!("Offer not received (loopback may be unavailable)");
    }

    assert!(server.stop_offer_service(0x1234, 0x0001));

    let mut saw_stop = false;
    let deadline = Instant::now() + ms(1500);
    while Instant::now() < deadline && !saw_stop {
        let Some(sd_msg) = receive_sd_message(&sniffer, ms(200)) else {
            continue;
        };
        for entry_var in sd_msg.get_entries() {
            if let Some(se) = entry_var.as_service()
                && se.get_service_id() == 0x1234
                && se.get_ttl() == 0
            {
                saw_stop = true;
            }
        }
    }

    let _ = sniffer.stop();
    server.shutdown();
    assert!(saw_stop, "StopOffer missing after multicast Offer was received");
}

/// TC_SD_STOP_OFFER_ENDPOINT. Tests REQ_SD_261.
///
/// StopOffer carries the same IPv4 endpoint option as the Offer it stops.
#[test]
fn stop_offer_carries_endpoint_option() {
    let _lock = test_lock();
    let mcast_port = get_unique_port();
    let server_config = create_test_config(get_unique_port(), mcast_port);
    let server = SdServer::new(&server_config);
    assert!(server.initialize());

    let sniffer = udp_transport(mcast_port, &sniff_config());
    assert_eq!(sniffer.start(), Result::SUCCESS);
    let _ = sniffer.join_multicast_group(&server_config.multicast_address);

    let mut svc = ServiceInstance::new(0x1234, 0x0001, 4, 0);
    svc.ttl_seconds = 30;
    svc.protocol = 0x06;
    assert!(server.offer_service(&svc, b"192.0.2.55:30555", b"", &[]));

    if !saw_live_offer(&sniffer) {
        let _ = sniffer.stop();
        server.shutdown();
        skip!("Offer not received (loopback may be unavailable)");
    }

    assert!(server.stop_offer_service(0x1234, 0x0001));

    let mut saw_stop = false;
    let deadline = Instant::now() + ms(1500);
    while Instant::now() < deadline && !saw_stop {
        let Some(sd_msg) = receive_sd_message(&sniffer, ms(200)) else {
            continue;
        };
        for entry_var in sd_msg.get_entries() {
            let Some(se) = entry_var.as_service() else {
                continue;
            };
            if se.get_service_id() != 0x1234 || se.get_ttl() != 0 {
                continue;
            }
            assert_eq!(se.get_major_version(), 4);
            assert_eq!(se.get_index1(), 0);
            assert_eq!(se.get_num_opts1(), 1);
            assert!(!sd_msg.get_options().is_empty());
            let SdOptionStorage::IPv4Endpoint(option) = &sd_msg.get_options()[0] else {
                panic!("the StopOffer's first option is not an IPv4 endpoint");
            };
            assert_eq!(option.get_ipv4_address_string(), b"192.0.2.55");
            assert_eq!(option.get_port(), 30555);
            assert_eq!(option.get_protocol(), 0x06);
            saw_stop = true;
        }
    }

    let _ = sniffer.stop();
    server.shutdown();
    assert!(saw_stop, "StopOffer missing after multicast Offer was received");
}

/// TC_SD_SPEC_818_RX. Tests REQ_SD_818, feat_req_someipsd_818.
///
/// Subscribe family received via multicast destination is ignored.
#[test]
fn multicast_subscribe_does_not_produce_ack() {
    let _lock = test_lock();
    let server_port = get_unique_port();
    let client_port = get_unique_port();

    let server_config = create_test_config(server_port, server_port);
    let server = SdServer::new(&server_config);
    assert!(server.initialize());

    let mut svc = ServiceInstance::new(0x1234, 0x0001, 1, 0);
    svc.ttl_seconds = 30;
    assert!(server.offer_service(&svc, b"127.0.0.1:30509", b"", &[0x0001]));

    let client_transport = udp_transport(client_port, &sniff_config());
    assert_eq!(client_transport.start(), Result::SUCCESS);

    let subscribe_msg =
        build_subscribe_eventgroup_message(0x1234, 0x0001, 0x0001, 1800, b"127.0.0.1", client_port);

    // Step 1: send Subscribe via multicast and check platform capability
    let mcast = Endpoint::with_protocol(
        &server_config.multicast_address,
        server_port,
        TransportProtocol::MULTICAST_UDP,
    );
    assert_eq!(client_transport.send_message(&subscribe_msg, &mcast), Result::SUCCESS);

    let mcast_acked = receive_sd_ack(&client_transport, ms(400)).is_some();

    if mcast_acked {
        let _ = client_transport.stop();
        server.shutdown();
        skip!("Destination address not available; multicast Subscribe was treated as unicast");
    }

    // Step 2: positive control — unicast Subscribe MUST be accepted
    let unicast_ep = loopback(server_port);
    assert_eq!(client_transport.send_message(&subscribe_msg, &unicast_ep), Result::SUCCESS);

    let unicast_ack = receive_sd_ack(&client_transport, ms(400));

    let _ = client_transport.stop();
    server.shutdown();

    let Some(unicast_ack) = unicast_ack else {
        panic!("Unicast Subscribe must be accepted (positive control)");
    };
    assert_eq!(unicast_ack.get_service_id(), 0x1234);
    assert_eq!(unicast_ack.get_eventgroup_id(), 0x0001);
}

/// TC_SD_848. Tests REQ_SD_848, feat_req_someipsd_848.
///
/// Subscribe with one UDP and one TCP IPv4 endpoint is accepted.
#[test]
fn subscribe_accepts_udp_and_tcp_endpoints() {
    let _lock = test_lock();
    let server_port = get_unique_port();
    let client_port = get_unique_port();
    let tcp_port = get_unique_port();

    let server_config = create_test_config(server_port, server_port);
    let server = SdServer::new(&server_config);
    assert!(server.initialize());

    let mut svc = ServiceInstance::new(0x1234, 0x0001, 1, 0);
    svc.ttl_seconds = 30;
    assert!(server.offer_service(&svc, b"127.0.0.1:30509", b"", &[0x0001]));

    let client_transport = udp_transport(client_port, &nonblocking_config());
    assert_eq!(client_transport.start(), Result::SUCCESS);

    let endpoints = [
        SubscribeEndpointSpec { ip: b"127.0.0.1", port: client_port, protocol: 0x11 },
        SubscribeEndpointSpec { ip: b"127.0.0.1", port: tcp_port, protocol: 0x06 },
    ];
    let subscribe_msg =
        build_subscribe_eventgroup_with_endpoints(0x1234, 0x0001, 0x0001, 1800, &endpoints);

    let server_ep = loopback(server_port);
    assert_eq!(client_transport.send_message(&subscribe_msg, &server_ep), Result::SUCCESS);

    let received = receive_sd_ack(&client_transport, DEFAULT_RECEIVE);

    let _ = client_transport.stop();
    server.shutdown();

    let Some(ack_entry) = received else {
        skip!("ACK not received (loopback may be unavailable)");
    };
    assert_eq!(ack_entry.get_service_id(), 0x1234);
    assert!(ack_entry.get_ttl() > 0, "UDP+TCP Subscribe must be ACKed, not NACKed");
}

/// TC_SD_848_DUP. Tests REQ_SD_848.
///
/// Two UDP endpoint options on Subscribe are a true duplicate and NACKed.
#[test]
fn subscribe_rejects_duplicate_udp_endpoints() {
    let _lock = test_lock();
    let server_port = get_unique_port();
    let client_port = get_unique_port();

    let server_config = create_test_config(server_port, server_port);
    let server = SdServer::new(&server_config);
    assert!(server.initialize());

    let mut svc = ServiceInstance::new(0x1234, 0x0001, 1, 0);
    svc.ttl_seconds = 30;
    assert!(server.offer_service(&svc, b"127.0.0.1:30509", b"", &[0x0001]));

    let client_transport = udp_transport(client_port, &nonblocking_config());
    assert_eq!(client_transport.start(), Result::SUCCESS);

    let endpoints = [
        SubscribeEndpointSpec { ip: b"127.0.0.1", port: client_port, protocol: 0x11 },
        SubscribeEndpointSpec { ip: b"127.0.0.1", port: client_port + 1, protocol: 0x11 },
    ];
    let subscribe_msg =
        build_subscribe_eventgroup_with_endpoints(0x1234, 0x0001, 0x0001, 1800, &endpoints);

    let server_ep = loopback(server_port);
    assert_eq!(client_transport.send_message(&subscribe_msg, &server_ep), Result::SUCCESS);

    let received = receive_sd_ack(&client_transport, DEFAULT_RECEIVE);

    let _ = client_transport.stop();
    server.shutdown();

    let Some(nack_entry) = received else {
        skip!("NACK not received (loopback may be unavailable)");
    };
    assert_eq!(nack_entry.get_ttl(), 0, "Duplicate UDP endpoints must be NACKed");
}

/// TC_SD_1084. Tests REQ_SD_1084, feat_req_someipsd_1084.
///
/// Subscribe Ack/NAck are sent to the SD datagram sender, not the event
/// IPv4EndpointOption address.
#[test]
fn subscribe_ack_goes_to_sd_sender_not_event_endpoint() {
    let _lock = test_lock();
    let server_port = get_unique_port();
    let sd_sender_port = get_unique_port();
    let event_port = get_unique_port();

    let server_config = create_test_config(server_port, server_port);
    let server = SdServer::new(&server_config);
    assert!(server.initialize());

    let mut svc = ServiceInstance::new(0x1234, 0x0001, 1, 0);
    svc.ttl_seconds = 30;
    assert!(server.offer_service(&svc, b"127.0.0.1:30509", b"", &[0x0001]));

    let cfg = nonblocking_config();
    let sd_sender = udp_transport(sd_sender_port, &cfg);
    let event_sink = udp_transport(event_port, &cfg);
    assert_eq!(sd_sender.start(), Result::SUCCESS);
    assert_eq!(event_sink.start(), Result::SUCCESS);

    let subscribe_msg =
        build_subscribe_eventgroup_message(0x1234, 0x0001, 0x0001, 1800, b"127.0.0.1", event_port);

    let server_ep = loopback(server_port);
    assert_eq!(sd_sender.send_message(&subscribe_msg, &server_ep), Result::SUCCESS);

    let ack_on_sender = receive_sd_ack(&sd_sender, DEFAULT_RECEIVE);
    let event_got = receive_sd_ack(&event_sink, ms(400)).is_some();

    let _ = sd_sender.stop();
    let _ = event_sink.stop();
    server.shutdown();

    let Some(ack_on_sender) = ack_on_sender else {
        skip!("ACK not received (loopback may be unavailable)");
    };
    assert!(ack_on_sender.get_ttl() > 0);
    assert!(!event_got, "Ack must not be sent to the event IPv4EndpointOption address");
}

#[derive(Clone, Copy, Default)]
struct SubscribeWire {
    got: bool,
    initial: bool,
    explicit_flag: bool,
    stop_with_subscribe: bool,
}

fn receive_subscribe_wire(transport: &UdpTransport, timeout: Duration) -> SubscribeWire {
    let mut obs = SubscribeWire::default();
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        let Some(msg) = transport.receive_message() else {
            sleep(ms(10));
            continue;
        };
        let mut sd_msg = SdMessage::new();
        if !sd_msg.deserialize(msg.get_payload()) {
            continue;
        }
        let mut saw_stop = false;
        let mut subscribe: Option<&EventGroupEntry> = None;
        for entry_var in sd_msg.get_entries() {
            if let Some(eg) = entry_var.as_event_group() {
                if eg.get_type() != EntryType::SUBSCRIBE_EVENTGROUP {
                    continue;
                }
                if eg.get_ttl() == 0 {
                    saw_stop = true;
                } else if subscribe.is_none() {
                    subscribe = Some(eg);
                }
            }
        }
        if let Some(subscribe) = subscribe {
            obs.got = true;
            obs.initial = subscribe.get_initial_data_requested();
            obs.explicit_flag = sd_msg.explicit_initial_data_control();
            obs.stop_with_subscribe = saw_stop;
            return obs;
        }
    }
    obs
}

/// TC_SD_1194_CLIENT. Tests REQ_SD_331, feat_req_someipsd_1191, feat_req_someipsd_1192,
/// feat_req_someipsd_1193, feat_req_someipsd_1194.
///
/// Initial data is requested on the first Subscribe and after reboot, not on TTL renewal.
#[test]
fn client_requests_initial_data_on_first_subscribe_not_renewal() {
    let _lock = test_lock();
    let client_port = get_unique_port();
    let offerer_port = get_unique_port();
    let client_config = create_test_config(get_unique_port(), client_port);
    let client = SdClient::new(&client_config);
    assert!(client.initialize());

    let offerer = udp_transport(offerer_port, &nonblocking_config());
    assert_eq!(offerer.start(), Result::SUCCESS);

    let mut offer = build_offer_service_message(0x1234, 0x0001, 30, b"127.0.0.1", 30509);
    offer.set_request_id(RequestId::new(SOMEIP_SD_CLIENT_ID, 5));
    assert_eq!(offerer.send_message(&offer, &loopback(client_port)), Result::SUCCESS);

    let offer_seen = poll(50, || !client.get_available_services(0x1234).is_empty());
    if !offer_seen {
        let _ = offerer.stop();
        client.shutdown();
        skip!("Offer not received (loopback may be unavailable)");
    }

    assert!(client.subscribe_eventgroup(0x1234, 0x0001, 0x0001));
    let first = receive_subscribe_wire(&offerer, ms(1500));
    if !first.got {
        let _ = offerer.stop();
        client.shutdown();
        skip!("Subscribe not received (loopback may be unavailable)");
    }
    assert!(first.explicit_flag);
    assert!(first.initial);
    assert!(!first.stop_with_subscribe);

    assert!(client.subscribe_eventgroup(0x1234, 0x0001, 0x0001));
    let pending = receive_subscribe_wire(&offerer, ms(1500));
    assert!(pending.got);
    assert!(pending.initial);
    assert!(pending.stop_with_subscribe);

    let mut ack = build_subscribe_ack_nack_message(0x1234, 0x0001, 0x0001, 1800);
    // Stay ahead of the offer session so this Ack is acceptance, not a reboot.
    ack.set_request_id(RequestId::new(SOMEIP_SD_CLIENT_ID, 6));
    assert_eq!(offerer.send_message(&ack, &loopback(client_port)), Result::SUCCESS);
    let subscribed = poll(50, || {
        client.get_eventgroup_subscription_state(0x1234, 0x0001, 0x0001)
            == SubscriptionState::SUBSCRIBED
    });
    assert!(subscribed);

    assert!(client.subscribe_eventgroup(0x1234, 0x0001, 0x0001));
    let renewal = receive_subscribe_wire(&offerer, ms(1500));
    assert!(renewal.got);
    assert!(!renewal.initial);
    assert!(!renewal.stop_with_subscribe);

    let mut reboot = build_offer_service_message(0x1234, 0x0001, 30, b"127.0.0.1", 30509);
    reboot.set_request_id(RequestId::new(SOMEIP_SD_CLIENT_ID, 1));
    assert_eq!(offerer.send_message(&reboot, &loopback(client_port)), Result::SUCCESS);
    let after_reboot = receive_subscribe_wire(&offerer, ms(1500));

    let _ = offerer.stop();
    client.shutdown();
    assert!(after_reboot.got);
    assert!(after_reboot.initial);
    assert!(!after_reboot.stop_with_subscribe);
}

/// TC_SD_1194_CAPABLE. Tests REQ_SD_331, feat_req_someipsd_1192, feat_req_someipsd_1193.
///
/// A server that advertises explicit initial-data control is retried with the I flag
/// only.
#[test]
fn capable_server_missed_ack_does_not_stop_subscribe() {
    let _lock = test_lock();
    let client_port = get_unique_port();
    let offerer_port = get_unique_port();
    let client_config = create_test_config(get_unique_port(), client_port);
    let client = SdClient::new(&client_config);
    assert!(client.initialize());

    let offerer = udp_transport(offerer_port, &nonblocking_config());
    assert_eq!(offerer.start(), Result::SUCCESS);

    let mut offer =
        build_offer_service_message_with(0x1234, 0x0001, 30, b"127.0.0.1", 30509, true, 1);
    offer.set_request_id(RequestId::new(SOMEIP_SD_CLIENT_ID, 5));
    assert_eq!(offerer.send_message(&offer, &loopback(client_port)), Result::SUCCESS);

    let offer_seen = poll(50, || !client.get_available_services(0x1234).is_empty());
    if !offer_seen {
        let _ = offerer.stop();
        client.shutdown();
        skip!("Offer not received (loopback may be unavailable)");
    }

    assert!(client.subscribe_eventgroup(0x1234, 0x0001, 0x0001));
    let first = receive_subscribe_wire(&offerer, ms(1500));
    if !first.got {
        let _ = offerer.stop();
        client.shutdown();
        skip!("Subscribe not received (loopback may be unavailable)");
    }

    assert!(client.subscribe_eventgroup(0x1234, 0x0001, 0x0001));
    let pending = receive_subscribe_wire(&offerer, ms(1500));
    let _ = offerer.stop();
    client.shutdown();
    assert!(pending.got);
    assert!(pending.initial);
    assert!(!pending.stop_with_subscribe);
}

fn wrap_sd_message(sd_msg: SdMessage, session_id: u16) -> Message {
    let mut someip_msg = sd_someip_message(session_id);
    someip_msg.set_interface_version(SOMEIP_SD_INTERFACE_VERSION);
    someip_msg.set_payload(sd_msg.serialize());
    someip_msg
}

/// The C++ helper keeps its out-parameters: a case reads what an earlier call left in
/// them.
fn receive_sd_entry(
    transport: &UdpTransport,
    raw_type: u8,
    out_ttl: &mut u32,
    out_service: &mut u16,
    timeout: Duration,
) -> bool {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        let Some(msg) = transport.receive_message() else {
            sleep(ms(10));
            continue;
        };
        if msg.get_service_id() != 0xFFFF {
            continue;
        }
        let mut parsed = SdMessage::new();
        if !parsed.deserialize(msg.get_payload()) {
            continue;
        }
        for entry_var in parsed.get_entries() {
            let entry = entry_var.as_entry();
            if entry.get_type().0 == raw_type {
                *out_ttl = entry.get_ttl();
                match entry_var {
                    SdEntryStorage::Service(se) => *out_service = se.get_service_id(),
                    SdEntryStorage::EventGroup(eg) => *out_service = eg.get_service_id(),
                }
                return true;
            }
        }
    }
    false
}

/// TC_SD_024_FIND. Tests REQ_SD_1084, REQ_SD_343, feat_req_someipsd_1084.
///
/// FindService is answered at the IPv4 SD Endpoint, not the datagram source.
#[test]
fn find_offer_uses_ipv4_sd_endpoint() {
    let _lock = test_lock();
    let server_port = get_unique_port();
    let source_port = get_unique_port();
    let sd_port = get_unique_port();

    let server_config = create_test_config(server_port, server_port);
    let server = SdServer::new(&server_config);
    assert!(server.initialize());
    let mut svc = ServiceInstance::new(0x1234, 0x0001, 1, 0);
    svc.ttl_seconds = 30;
    assert!(server.offer_service(&svc, b"127.0.0.1:30509", b"", &[]));

    let cfg = nonblocking_config();
    let source = udp_transport(source_port, &cfg);
    let sd_ep = udp_transport(sd_port, &cfg);
    assert_eq!(source.start(), Result::SUCCESS);
    assert_eq!(sd_ep.start(), Result::SUCCESS);

    let mut find = ServiceEntry::new(EntryType::FIND_SERVICE);
    find.set_service_id(0x1234);
    find.set_instance_id(0x0001);
    find.set_major_version(1);
    find.set_ttl(3);
    find.set_num_opts1(0);
    let mut sd_opt = IPv4SdEndpointOption::new();
    sd_opt.set_ipv4_address_from_string(b"127.0.0.1");
    sd_opt.set_port(sd_port);
    sd_opt.set_protocol(0x11);
    let mut sd_msg = SdMessage::new();
    sd_msg.set_reboot(true);
    sd_msg.set_unicast(true);
    assert!(sd_msg.add_entry(find));
    assert!(sd_msg.add_option(sd_opt));

    assert_eq!(
        source.send_message(&wrap_sd_message(sd_msg, 1), &loopback(server_port)),
        Result::SUCCESS
    );

    let mut ttl: u32 = 0;
    let mut service: u16 = 0;
    let at_sd = receive_sd_entry(&sd_ep, 0x01, &mut ttl, &mut service, ms(1500));
    let at_source = receive_sd_entry(&source, 0x01, &mut ttl, &mut service, ms(200));

    let _ = source.stop();
    let _ = sd_ep.stop();
    server.shutdown();

    if !at_sd {
        skip!("Offer not received (loopback may be unavailable)");
    }
    assert_eq!(service, 0x1234);
    assert!(ttl > 0);
    assert!(!at_source);
}

fn ipv6_bytes_2001_db8_10() -> [u8; 16] {
    [0x20, 0x01, 0x0d, 0xb8, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x10]
}

const IPV6_TEXT_2001_DB8_10: &[u8] = b"2001:0db8:0000:0000:0000:0000:0000:0010";

/// An IPv6 SD Endpoint Option for UDP at `port` on 2001:db8::10.
fn ipv6_sd_endpoint_option(port: u16) -> IPv6SdEndpointOption {
    let mut option = IPv6SdEndpointOption::new();
    option.set_ipv6_address(&ipv6_bytes_2001_db8_10());
    option.set_port(port);
    option.set_protocol(0x11);
    option
}

fn sd_notification(sd_msg: SdMessage, session_id: u16) -> MessagePtr {
    Arc::new(wrap_sd_message(sd_msg, session_id))
}

fn quiet_sd_config() -> SdConfig {
    let mut config = SdConfig::default();
    config.has_initial_delay_override = true;
    config.initial_delay_override_ms = 600000;
    config.cyclic_offer = ms(600000);
    config.unicast_address = b"192.0.2.20".to_vec();
    config
}

/// An Offer of 0x1234/0x0001 whose service endpoint is 192.0.2.40:30509, the option at
/// `index1`.
fn offer_192_0_2_40(index1: u8, minor_version: u32) -> (ServiceEntry, IPv4EndpointOption) {
    let mut service_ep = IPv4EndpointOption::new();
    service_ep.set_ipv4_address_from_string(b"192.0.2.40");
    service_ep.set_port(30509);
    service_ep.set_protocol(0x11);
    let mut offer = ServiceEntry::new(EntryType::OFFER_SERVICE);
    offer.set_service_id(0x1234);
    offer.set_instance_id(0x0001);
    offer.set_major_version(1);
    offer.set_minor_version(minor_version);
    offer.set_ttl(30);
    offer.set_index1(index1);
    offer.set_num_opts1(1);
    (offer, service_ep)
}

/// A Find for 0x1234/0x0001, major 1.
fn find_1234() -> ServiceEntry {
    let mut find = ServiceEntry::new(EntryType::FIND_SERVICE);
    find.set_service_id(0x1234);
    find.set_instance_id(0x0001);
    find.set_major_version(1);
    find.set_ttl(3);
    find
}

/// TC_SD_026_FIND. Tests REQ_SD_123, feat_req_someipsd_1100.
///
/// An IPv6 Find is answered at 0x26. An IPv4 Find keeps the datagram source.
#[test]
fn find_offer_uses_ipv6_sd_endpoint() {
    let net = Arc::new(MulticastFake::new());
    let server = SdServer::with_transport(&quiet_sd_config(), net.clone());
    assert!(server.initialize());
    let mut svc = ServiceInstance::new(0x1234, 0x0001, 1, 0);
    svc.ttl_seconds = 30;
    assert!(server.offer_service(&svc, b"192.0.2.40:30509", b"", &[]));

    let mut find = find_1234();
    find.set_num_opts1(0);
    let mut sd_msg = SdMessage::new();
    sd_msg.set_reboot(true);
    sd_msg.set_unicast(true);
    assert!(sd_msg.add_entry(find));
    assert!(sd_msg.add_option(ipv6_sd_endpoint_option(30491)));

    let sender = Endpoint::new(b"2001:db8::9", 41000);
    let listener = net.listener();
    assert!(listener.is_some());
    listener.unwrap().on_message_received(sd_notification(sd_msg, 1), &sender);

    let destinations = net.destinations();
    let to_option = destinations
        .iter()
        .any(|dest| dest.get_address() == IPV6_TEXT_2001_DB8_10 && dest.get_port() == 30491);
    let to_source = destinations.iter().any(|dest| {
        dest.get_address() == sender.get_address() && dest.get_port() == sender.get_port()
    });
    assert!(to_option);
    assert!(!to_source);

    let v4_net = Arc::new(MulticastFake::new());
    let v4_server = SdServer::with_transport(&quiet_sd_config(), v4_net.clone());
    assert!(v4_server.initialize());
    assert!(v4_server.offer_service(&svc, b"192.0.2.40:30509", b"", &[]));
    let mut v4_msg = SdMessage::new();
    v4_msg.set_reboot(true);
    v4_msg.set_unicast(true);
    assert!(v4_msg.add_entry(find_1234()));
    assert!(v4_msg.add_option(ipv6_sd_endpoint_option(30491)));
    let v4_sender = Endpoint::new(b"192.0.2.8", 40001);
    v4_net.listener().unwrap().on_message_received(sd_notification(v4_msg, 1), &v4_sender);
    let v4_destinations = v4_net.destinations();
    let v4_to_source = v4_destinations.iter().any(|dest| {
        dest.get_address() == v4_sender.get_address() && dest.get_port() == v4_sender.get_port()
    });
    let v4_to_option = v4_destinations.iter().any(|dest| dest.get_port() == 30491);
    assert!(v4_to_source);
    assert!(!v4_to_option);
    server.shutdown();
    v4_server.shutdown();
}

/// TC_SD_026_REBOOT. Tests REQ_SD_123, feat_req_someipsd_1100, feat_req_someipsd_1113.
///
/// 0x26 selects the reboot channel and does not replace the service endpoint.
#[test]
fn ipv6_sd_endpoint_selects_reboot_channel() {
    let net = Arc::new(MulticastFake::new());
    let client = SdClient::with_transport(&quiet_sd_config(), net.clone());
    assert!(client.initialize());
    let unavailable = Arc::new(AtomicI32::new(0));
    let counter = unavailable.clone();
    assert!(client.subscribe_service(
        0x1234,
        ignore_instance(),
        Some(Arc::new(move |_: &ServiceInstance| {
            counter.fetch_add(1, Ordering::SeqCst);
        })),
    ));

    let (offer, service_ep) = offer_192_0_2_40(1, 2);
    let mut sd_msg = SdMessage::new();
    sd_msg.set_reboot(true);
    sd_msg.set_unicast(true);
    assert!(sd_msg.add_entry(offer));
    assert!(sd_msg.add_option(ipv6_sd_endpoint_option(30491)));
    assert!(sd_msg.add_option(service_ep));

    let listener = net.listener();
    assert!(listener.is_some());
    let listener = listener.unwrap();
    listener.on_message_received(sd_notification(sd_msg, 1), &Endpoint::new(b"2001:db8::1", 41000));

    let available = client.get_available_services(0x1234);
    assert_eq!(available.len(), 1);
    assert_eq!(available[0].ip_address, b"192.0.2.40");
    assert_eq!(available[0].port, 30509);
    assert_eq!(unavailable.load(Ordering::SeqCst), 0);

    assert!(client.subscribe_eventgroup(0x1234, 0x0001, 0x0001));
    let destinations = net.destinations();
    assert!(!destinations.is_empty());
    assert_eq!(destinations.last().unwrap().get_address(), IPV6_TEXT_2001_DB8_10);
    assert_eq!(destinations.last().unwrap().get_port(), 30491);

    let (reboot_offer, service_again) = offer_192_0_2_40(1, 2);
    let mut reboot_msg = SdMessage::new();
    reboot_msg.set_reboot(true);
    reboot_msg.set_unicast(true);
    assert!(reboot_msg.add_entry(reboot_offer));
    assert!(reboot_msg.add_option(ipv6_sd_endpoint_option(30491)));
    assert!(reboot_msg.add_option(service_again));
    listener
        .on_message_received(sd_notification(reboot_msg, 1), &Endpoint::new(b"2001:db8::2", 41001));
    assert_eq!(unavailable.load(Ordering::SeqCst), 1);
    client.shutdown();
}

/// TC_SD_026_CANON. Tests REQ_SD_123.
///
/// A compressed source and the same address in 0x26 are one reboot channel.
#[test]
fn ipv6_sd_endpoint_canonical_reboot_channel() {
    let net = Arc::new(MulticastFake::new());
    let client = SdClient::with_transport(&quiet_sd_config(), net.clone());
    assert!(client.initialize());
    let unavailable = Arc::new(AtomicI32::new(0));
    let counter = unavailable.clone();
    assert!(client.subscribe_service(
        0x1234,
        ignore_instance(),
        Some(Arc::new(move |_: &ServiceInstance| {
            counter.fetch_add(1, Ordering::SeqCst);
        })),
    ));

    let (offer, service_ep) = offer_192_0_2_40(0, 0);
    let mut first = SdMessage::new();
    first.set_reboot(true);
    first.set_unicast(true);
    assert!(first.add_entry(offer));
    assert!(first.add_option(service_ep));
    let compressed = Endpoint::new(b"2001:db8::10", 30491);
    let listener = net.listener();
    assert!(listener.is_some());
    let listener = listener.unwrap();
    listener.on_message_received(sd_notification(first, 1), &compressed);
    assert_eq!(unavailable.load(Ordering::SeqCst), 0);

    let (reboot_offer, service_again) = offer_192_0_2_40(1, 0);
    let mut second = SdMessage::new();
    second.set_reboot(true);
    second.set_unicast(true);
    assert!(second.add_entry(reboot_offer));
    assert!(second.add_option(ipv6_sd_endpoint_option(30491)));
    assert!(second.add_option(service_again));
    listener.on_message_received(sd_notification(second, 1), &compressed);
    assert_eq!(unavailable.load(Ordering::SeqCst), 1);
    client.shutdown();
}

/// TC_SD_026_SESSION. Tests REQ_SD_123.
///
/// Compressed and expanded spellings of one IPv6 peer share a unicast session.
#[test]
fn ipv6_sd_endpoint_shares_unicast_session() {
    assert_eq!(canonical_ipv6_address(b"2001:db8::10"), IPV6_TEXT_2001_DB8_10);
    assert_eq!(canonical_ipv6_address(IPV6_TEXT_2001_DB8_10), IPV6_TEXT_2001_DB8_10);
    assert_eq!(canonical_ipv6_address(b"192.0.2.20"), b"192.0.2.20");

    let net = Arc::new(MulticastFake::new());
    let server = SdServer::with_transport(&quiet_sd_config(), net.clone());
    assert!(server.initialize());
    let mut svc = ServiceInstance::new(0x1234, 0x0001, 1, 0);
    svc.ttl_seconds = 30;
    assert!(server.offer_service(&svc, b"192.0.2.40:30509", b"", &[]));
    let before = net.messages().len();

    let mut first = SdMessage::new();
    first.set_reboot(true);
    first.set_unicast(true);
    assert!(first.add_entry(find_1234()));
    let sender = Endpoint::new(b"2001:db8::10", 30491);
    net.listener().unwrap().on_message_received(sd_notification(first, 1), &sender);

    let mut second = SdMessage::new();
    second.set_reboot(true);
    second.set_unicast(true);
    assert!(second.add_entry(find_1234()));
    assert!(second.add_option(ipv6_sd_endpoint_option(30491)));
    net.listener().unwrap().on_message_received(sd_notification(second, 2), &sender);

    let messages = net.messages();
    assert!(messages.len() >= before + 2);
    assert_eq!(messages[before].get_session_id(), 1);
    assert_eq!(messages[before + 1].get_session_id(), 2);
    server.shutdown();
}

/// TC_SD_024_SUB. Tests REQ_SD_1084, REQ_SD_343, feat_req_someipsd_1084,
/// feat_req_someipsd_1114.
///
/// Subscribe Ack uses the SD endpoint; the event endpoint is unchanged. An entry that
/// references 0x24 is NACKed to that SD endpoint.
#[test]
fn subscribe_ack_uses_ipv4_sd_endpoint_not_event_endpoint() {
    let _lock = test_lock();
    let server_port = get_unique_port();
    let source_port = get_unique_port();
    let sd_port = get_unique_port();
    let event_port = get_unique_port();

    let server_config = create_test_config(server_port, server_port);
    let server = SdServer::new(&server_config);
    assert!(server.initialize());
    let mut svc = ServiceInstance::new(0x1234, 0x0001, 1, 0);
    svc.ttl_seconds = 30;
    assert!(server.offer_service(&svc, b"127.0.0.1:30509", b"", &[0x0001]));

    let event_seen = Arc::new(Mutex::new(Endpoint::new(b"0.0.0.0", 0)));
    let event_slot = event_seen.clone();
    server.set_subscription_accepted_callback(Arc::new(
        move |_: u16, _: u16, _: u16, ep: &Endpoint, _: InitialDataDelivery| {
            *event_slot.lock().unwrap() = ep.clone();
        },
    ));

    let cfg = nonblocking_config();
    let source = udp_transport(source_port, &cfg);
    let sd_ep = udp_transport(sd_port, &cfg);
    let event_sink = udp_transport(event_port, &cfg);
    assert_eq!(source.start(), Result::SUCCESS);
    assert_eq!(sd_ep.start(), Result::SUCCESS);
    assert_eq!(event_sink.start(), Result::SUCCESS);

    let mut sub = EventGroupEntry::new(EntryType::SUBSCRIBE_EVENTGROUP);
    sub.set_service_id(0x1234);
    sub.set_instance_id(0x0001);
    sub.set_eventgroup_id(0x0001);
    sub.set_major_version(1);
    sub.set_ttl(1800);
    sub.set_index1(1);
    sub.set_num_opts1(1);
    let mut sd_opt = IPv4SdEndpointOption::new();
    sd_opt.set_ipv4_address_from_string(b"127.0.0.1");
    sd_opt.set_port(sd_port);
    sd_opt.set_protocol(0x11);
    let mut event_opt = IPv4EndpointOption::new();
    event_opt.set_ipv4_address_from_string(b"127.0.0.1");
    event_opt.set_port(event_port);
    event_opt.set_protocol(0x11);
    let mut sd_msg = SdMessage::new();
    sd_msg.set_reboot(true);
    sd_msg.set_unicast(true);
    assert!(sd_msg.add_entry(sub));
    assert!(sd_msg.add_option(sd_opt));
    assert!(sd_msg.add_option(event_opt));

    let server_ep = loopback(server_port);
    assert_eq!(source.send_message(&wrap_sd_message(sd_msg, 1), &server_ep), Result::SUCCESS);

    let mut ttl: u32 = 0;
    let mut service: u16 = 0;
    let at_sd = receive_sd_entry(&sd_ep, 0x07, &mut ttl, &mut service, ms(1500));
    let at_source = receive_sd_entry(&source, 0x07, &mut ttl, &mut service, ms(200));
    let at_event = receive_sd_entry(&event_sink, 0x07, &mut ttl, &mut service, ms(200));

    if !at_sd {
        let _ = source.stop();
        let _ = sd_ep.stop();
        let _ = event_sink.stop();
        server.shutdown();
        skip!("ACK not received (loopback may be unavailable)");
    }
    assert_eq!(service, 0x1234);
    assert!(ttl > 0);
    assert!(!at_source);
    assert!(!at_event);
    assert_eq!(event_seen.lock().unwrap().get_port(), event_port);

    let mut illegal = EventGroupEntry::new(EntryType::SUBSCRIBE_EVENTGROUP);
    illegal.set_service_id(0x1234);
    illegal.set_instance_id(0x0001);
    illegal.set_eventgroup_id(0x0001);
    illegal.set_major_version(1);
    illegal.set_ttl(1800);
    illegal.set_index1(0);
    illegal.set_num_opts1(1);
    let mut referenced = IPv4SdEndpointOption::new();
    referenced.set_ipv4_address_from_string(b"127.0.0.1");
    referenced.set_port(sd_port);
    referenced.set_protocol(0x11);
    let mut bad = SdMessage::new();
    bad.set_reboot(true);
    bad.set_unicast(true);
    assert!(bad.add_entry(illegal));
    assert!(bad.add_option(referenced));
    assert_eq!(source.send_message(&wrap_sd_message(bad, 2), &server_ep), Result::SUCCESS);

    let mut nack_ttl: u32 = 1;
    let nack_at_sd = receive_sd_entry(&sd_ep, 0x07, &mut nack_ttl, &mut service, ms(1500));
    let _ = source.stop();
    let _ = sd_ep.stop();
    let _ = event_sink.stop();
    server.shutdown();
    assert!(nack_at_sd);
    assert_eq!(nack_ttl, 0);
}

/// TC_SD_024_REBOOT. Tests REQ_SD_1084, REQ_SD_311, REQ_SD_343, feat_req_someipsd_1084.
///
/// Reboot detection and SubscribeEventgroup follow the advertised SD endpoint.
#[test]
fn reboot_and_subscribe_follow_ipv4_sd_endpoint() {
    let _lock = test_lock();
    let client_port = get_unique_port();
    let source_a = get_unique_port();
    let source_c = get_unique_port();
    let sd_b = get_unique_port();
    let sd_d = get_unique_port();

    let client_config = create_test_config(get_unique_port(), client_port);
    let client = SdClient::new(&client_config);
    assert!(client.initialize());

    let cfg = nonblocking_config();
    let peer_a = udp_transport(source_a, &cfg);
    let peer_c = udp_transport(source_c, &cfg);
    let endpoint_b = udp_transport(sd_b, &cfg);
    let endpoint_d = udp_transport(sd_d, &cfg);
    assert_eq!(peer_a.start(), Result::SUCCESS);
    assert_eq!(peer_c.start(), Result::SUCCESS);
    assert_eq!(endpoint_b.start(), Result::SUCCESS);
    assert_eq!(endpoint_d.start(), Result::SUCCESS);

    let make_offer = |sd_port: u16, session: u16| {
        let mut offer = ServiceEntry::new(EntryType::OFFER_SERVICE);
        offer.set_service_id(0x1234);
        offer.set_instance_id(0x0001);
        offer.set_major_version(1);
        offer.set_minor_version(0);
        offer.set_ttl(30);
        offer.set_index1(1);
        offer.set_num_opts1(1);
        let mut sd_opt = IPv4SdEndpointOption::new();
        sd_opt.set_ipv4_address_from_string(b"127.0.0.1");
        sd_opt.set_port(sd_port);
        sd_opt.set_protocol(0x11);
        let mut app = IPv4EndpointOption::new();
        app.set_ipv4_address_from_string(b"127.0.0.1");
        app.set_port(30509);
        app.set_protocol(0x11);
        let mut sd_msg = SdMessage::new();
        sd_msg.set_reboot(true);
        sd_msg.set_unicast(true);
        sd_msg.add_entry(offer);
        sd_msg.add_option(sd_opt);
        sd_msg.add_option(app);
        wrap_sd_message(sd_msg, session)
    };
    let stop_all = || {
        let _ = peer_a.stop();
        let _ = peer_c.stop();
        let _ = endpoint_b.stop();
        let _ = endpoint_d.stop();
        client.shutdown();
    };

    assert_eq!(peer_a.send_message(&make_offer(sd_b, 5), &loopback(client_port)), Result::SUCCESS);

    let mut services = Vec::new();
    let offer_seen = poll(50, || {
        services = client.get_available_services(0x1234);
        !services.is_empty()
    });
    if !offer_seen {
        stop_all();
        skip!("Offer not received (loopback may be unavailable)");
    }
    assert_eq!(services[0].port, 30509);

    assert!(client.subscribe_eventgroup(0x1234, 0x0001, 0x0001));
    let mut ttl: u32 = 0;
    let mut service: u16 = 0;
    let first_sub = receive_sd_entry(&endpoint_b, 0x06, &mut ttl, &mut service, ms(1500));
    if !first_sub {
        stop_all();
        skip!("Subscribe not received (loopback may be unavailable)");
    }
    assert!(ttl > 0);

    assert_eq!(peer_a.send_message(&make_offer(sd_d, 1), &loopback(client_port)), Result::SUCCESS);
    let sub_on_other = receive_sd_entry(&endpoint_d, 0x06, &mut ttl, &mut service, ms(300));
    let extra_on_b = receive_sd_entry(&endpoint_b, 0x06, &mut ttl, &mut service, ms(300));
    assert!(!sub_on_other);
    assert!(!extra_on_b);

    assert_eq!(peer_c.send_message(&make_offer(sd_b, 1), &loopback(client_port)), Result::SUCCESS);
    let resub = receive_sd_entry(&endpoint_b, 0x06, &mut ttl, &mut service, ms(1500));
    let at_source_c = receive_sd_entry(&peer_c, 0x06, &mut ttl, &mut service, ms(200));

    stop_all();

    assert!(resub);
    assert!(!at_source_c);
}

/// TC_SD_024_BUNDLE. Tests REQ_SD_1084, REQ_SD_311, feat_req_someipsd_764.
///
/// Two offers in one datagram share one reboot-channel update.
#[test]
fn bundled_offers_do_not_false_reboot() {
    let _lock = test_lock();
    let client_port = get_unique_port();
    let offerer_port = get_unique_port();
    let client_config = create_test_config(get_unique_port(), client_port);
    let client = SdClient::new(&client_config);
    assert!(client.initialize());

    let offerer = udp_transport(offerer_port, &nonblocking_config());
    assert_eq!(offerer.start(), Result::SUCCESS);

    let mut first = build_offer_service_message(0x1234, 0x0001, 30, b"127.0.0.1", 30509);
    first.set_request_id(RequestId::new(SOMEIP_SD_CLIENT_ID, 2));
    assert_eq!(offerer.send_message(&first, &loopback(client_port)), Result::SUCCESS);

    let offer_seen = poll(50, || !client.get_available_services(0x1234).is_empty());
    if !offer_seen {
        let _ = offerer.stop();
        client.shutdown();
        skip!("Offer not received (loopback may be unavailable)");
    }

    assert!(client.subscribe_eventgroup(0x1234, 0x0001, 0x0001));
    let mut ttl: u32 = 0;
    let mut service: u16 = 0;
    let subscribed = receive_sd_entry(&offerer, 0x06, &mut ttl, &mut service, ms(1500));
    if !subscribed {
        let _ = offerer.stop();
        client.shutdown();
        skip!("Subscribe not received (loopback may be unavailable)");
    }

    let mut again = ServiceEntry::new(EntryType::OFFER_SERVICE);
    again.set_service_id(0x1234);
    again.set_instance_id(0x0001);
    again.set_major_version(1);
    again.set_ttl(30);
    again.set_index1(0);
    again.set_num_opts1(1);
    let mut other = ServiceEntry::new(EntryType::OFFER_SERVICE);
    other.set_service_id(0x1234);
    other.set_instance_id(0x0002);
    other.set_major_version(1);
    other.set_ttl(30);
    other.set_index1(0);
    other.set_num_opts1(1);
    let mut option = IPv4EndpointOption::new();
    option.set_ipv4_address_from_string(b"127.0.0.1");
    option.set_port(30509);
    option.set_protocol(0x11);
    let mut bundled = SdMessage::new();
    bundled.set_reboot(true);
    bundled.set_unicast(true);
    assert!(bundled.add_entry(again));
    assert!(bundled.add_entry(other));
    assert!(bundled.add_option(option));
    let mut bundled_msg = sd_someip_message(3);
    bundled_msg.set_interface_version(SOMEIP_SD_INTERFACE_VERSION);
    bundled_msg.set_payload(bundled.serialize());
    assert_eq!(offerer.send_message(&bundled_msg, &loopback(client_port)), Result::SUCCESS);

    let replayed = receive_sd_entry(&offerer, 0x06, &mut ttl, &mut service, ms(400));
    let _ = offerer.stop();
    client.shutdown();
    assert!(!replayed);
}

const K_REBOOT_SERVICE_A: u16 = 0x1234;
const K_REBOOT_SERVICE_B: u16 = 0x2234;
const K_REBOOT_INSTANCE: u16 = 0x0001;
const K_REBOOT_EVENTGROUP: u16 = 0x0001;

#[derive(Default)]
struct ReplayedSubscribes {
    service_a: bool,
    service_b: bool,
    missing_initial: bool,
}

fn note_replayed_subscribe(sd_msg: &SdMessage, seen: &mut ReplayedSubscribes) {
    for entry_var in sd_msg.get_entries() {
        let Some(eg) = entry_var.as_event_group() else {
            continue;
        };
        if eg.get_type() != EntryType::SUBSCRIBE_EVENTGROUP || eg.get_ttl() == 0 {
            continue;
        }
        if !eg.get_initial_data_requested() {
            seen.missing_initial = true;
        }
        if eg.get_service_id() == K_REBOOT_SERVICE_A {
            seen.service_a = true;
        } else if eg.get_service_id() == K_REBOOT_SERVICE_B {
            seen.service_b = true;
        }
    }
}

fn poll_replayed_subscribes(
    offerer: &UdpTransport,
    seen: &mut ReplayedSubscribes,
    timeout: Duration,
) -> bool {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline && !(seen.service_a && seen.service_b) {
        let msg = offerer.receive_message();
        let Some(msg) = msg.filter(|msg| msg.get_service_id() == 0xFFFF) else {
            sleep(ms(10));
            continue;
        };
        let mut parsed = SdMessage::new();
        if !parsed.deserialize(msg.get_payload()) {
            continue;
        }
        note_replayed_subscribe(&parsed, seen);
    }
    seen.service_a && seen.service_b
}

fn wait_until_available(client: &SdClient, service_id: u16) -> bool {
    poll(50, || !client.get_available_services(service_id).is_empty())
}

fn wait_for_ttl(client: &SdClient, service_id: u16, ttl: u32) -> bool {
    poll(50, || {
        let services = client.get_available_services(service_id);
        !services.is_empty() && services[0].ttl_seconds == ttl
    })
}

fn wait_until_subscribed(client: &SdClient, service_id: u16) -> bool {
    poll(50, || {
        client.get_eventgroup_subscription_state(service_id, K_REBOOT_INSTANCE, K_REBOOT_EVENTGROUP)
            == SubscriptionState::SUBSCRIBED
    })
}

fn offer_at_session(service_id: u16, ttl: u32, session: u16) -> Message {
    let mut offer =
        build_offer_service_message(service_id, K_REBOOT_INSTANCE, ttl, b"127.0.0.1", 30509);
    offer.set_request_id(RequestId::new(SOMEIP_SD_CLIENT_ID, session));
    offer
}

/// Two services from one peer, with subscriptions active, before a reboot.
///
/// Returns false when loopback did not deliver the offers or subscriptions.
fn establish_two_peer_services(
    client: &SdClient,
    offerer: &UdpTransport,
    client_port: u16,
) -> bool {
    let client_ep = loopback(client_port);
    if offerer.send_message(&offer_at_session(K_REBOOT_SERVICE_A, 30, 4), &client_ep)
        != Result::SUCCESS
    {
        return false;
    }
    if !wait_until_available(client, K_REBOOT_SERVICE_A) {
        return false;
    }
    if offerer.send_message(&offer_at_session(K_REBOOT_SERVICE_B, 30, 5), &client_ep)
        != Result::SUCCESS
    {
        return false;
    }
    if !wait_until_available(client, K_REBOOT_SERVICE_B) {
        return false;
    }

    if !client.subscribe_eventgroup(K_REBOOT_SERVICE_A, K_REBOOT_INSTANCE, K_REBOOT_EVENTGROUP)
        || !client.subscribe_eventgroup(K_REBOOT_SERVICE_B, K_REBOOT_INSTANCE, K_REBOOT_EVENTGROUP)
    {
        return false;
    }
    let mut ttl: u32 = 0;
    let mut service: u16 = 0;
    if !receive_sd_entry(offerer, 0x06, &mut ttl, &mut service, ms(1500))
        || !receive_sd_entry(offerer, 0x06, &mut ttl, &mut service, ms(1500))
    {
        return false;
    }

    let mut ack_a = build_subscribe_ack_nack_message(
        K_REBOOT_SERVICE_A,
        K_REBOOT_INSTANCE,
        K_REBOOT_EVENTGROUP,
        1800,
    );
    ack_a.set_request_id(RequestId::new(SOMEIP_SD_CLIENT_ID, 6));
    let mut ack_b = build_subscribe_ack_nack_message(
        K_REBOOT_SERVICE_B,
        K_REBOOT_INSTANCE,
        K_REBOOT_EVENTGROUP,
        1800,
    );
    ack_b.set_request_id(RequestId::new(SOMEIP_SD_CLIENT_ID, 7));
    if offerer.send_message(&ack_a, &client_ep) != Result::SUCCESS
        || offerer.send_message(&ack_b, &client_ep) != Result::SUCCESS
    {
        return false;
    }
    wait_until_subscribed(client, K_REBOOT_SERVICE_A)
        && wait_until_subscribed(client, K_REBOOT_SERVICE_B)
}

/// A callback that counts: the C++ `[&dropped](const ServiceInstance&) { ... }`.
fn count_into(counter: &Arc<AtomicI32>) -> Option<ServiceAvailableCallback> {
    let counter = counter.clone();
    Some(Arc::new(move |_: &ServiceInstance| {
        counter.fetch_add(1, Ordering::SeqCst);
    }))
}

/// TC_SD_171_SPLIT. Tests REQ_SD_171, REQ_SD_311, feat_req_someipsd_764,
/// feat_req_someipsd_765, feat_req_someipsd_872.
///
/// Offers in separate datagrams: only the first post-reboot datagram looks like a
/// reboot, and both services are cleared and replayed.
#[test]
fn reboot_clears_every_service_across_separate_offers() {
    let _lock = test_lock();
    let client_port = get_unique_port();
    let offerer_port = get_unique_port();
    let client_config = create_test_config(get_unique_port(), client_port);
    let client = SdClient::new(&client_config);
    assert!(client.initialize());

    let dropped_a = Arc::new(AtomicI32::new(0));
    let dropped_b = Arc::new(AtomicI32::new(0));
    assert!(client.subscribe_service(
        K_REBOOT_SERVICE_A,
        ignore_instance(),
        count_into(&dropped_a)
    ));
    assert!(client.subscribe_service(
        K_REBOOT_SERVICE_B,
        ignore_instance(),
        count_into(&dropped_b)
    ));

    let offerer = udp_transport(offerer_port, &nonblocking_config());
    assert_eq!(offerer.start(), Result::SUCCESS);

    if !establish_two_peer_services(&client, &offerer, client_port) {
        let _ = offerer.stop();
        client.shutdown();
        skip!("Offers not received (loopback may be unavailable)");
    }

    // Session 1 after session 7 is a reboot. Service B is not in this datagram.
    let client_ep = loopback(client_port);
    assert_eq!(
        offerer.send_message(&offer_at_session(K_REBOOT_SERVICE_A, 45, 1), &client_ep),
        Result::SUCCESS
    );

    let mut replayed = ReplayedSubscribes::default();
    let both_replayed = poll_replayed_subscribes(&offerer, &mut replayed, ms(1500));

    let mut a_refreshed = false;
    let mut b_cleared = false;
    for _ in 0..50 {
        if a_refreshed && b_cleared {
            break;
        }
        let services_a = client.get_available_services(K_REBOOT_SERVICE_A);
        let services_b = client.get_available_services(K_REBOOT_SERVICE_B);
        a_refreshed = !services_a.is_empty() && services_a[0].ttl_seconds == 45;
        b_cleared = services_b.is_empty();
        if !(a_refreshed && b_cleared) {
            sleep(ms(20));
        }
    }

    // Session 2 is not another reboot: the counter already moved on the first datagram.
    assert_eq!(
        offerer.send_message(&offer_at_session(K_REBOOT_SERVICE_B, 15, 2), &client_ep),
        Result::SUCCESS
    );
    let b_back = wait_for_ttl(&client, K_REBOOT_SERVICE_B, 15);
    let mut ttl: u32 = 0;
    let mut service: u16 = 0;
    let extra = receive_sd_entry(&offerer, 0x06, &mut ttl, &mut service, ms(300));
    let state_a = client.get_eventgroup_subscription_state(
        K_REBOOT_SERVICE_A,
        K_REBOOT_INSTANCE,
        K_REBOOT_EVENTGROUP,
    );
    let state_b = client.get_eventgroup_subscription_state(
        K_REBOOT_SERVICE_B,
        K_REBOOT_INSTANCE,
        K_REBOOT_EVENTGROUP,
    );
    let drops_a = dropped_a.load(Ordering::SeqCst);
    let drops_b = dropped_b.load(Ordering::SeqCst);

    let _ = offerer.stop();
    client.shutdown();

    assert!(both_replayed);
    assert!(replayed.service_a);
    assert!(replayed.service_b);
    assert!(!replayed.missing_initial);
    assert!(a_refreshed);
    assert!(b_cleared);
    assert_eq!(drops_a, 1);
    assert_eq!(drops_b, 1);
    assert_eq!(state_a, SubscriptionState::PENDING_ACK);
    assert_eq!(state_b, SubscriptionState::PENDING_ACK);
    assert!(b_back);
    assert!(!extra);
}

/// TC_SD_171_ACK. Tests REQ_SD_171, REQ_SD_311, feat_req_someipsd_764,
/// feat_req_someipsd_765, feat_req_someipsd_872.
///
/// A SubscribeAck with no positive-TTL offer notices the reboot, and a later offer for
/// the other service arrives after the session moves.
#[test]
fn subscribe_ack_reboot_clears_peer_before_later_offer() {
    let _lock = test_lock();
    let client_port = get_unique_port();
    let offerer_port = get_unique_port();
    let client_config = create_test_config(get_unique_port(), client_port);
    let client = SdClient::new(&client_config);
    assert!(client.initialize());

    let dropped_a = Arc::new(AtomicI32::new(0));
    let dropped_b = Arc::new(AtomicI32::new(0));
    assert!(client.subscribe_service(
        K_REBOOT_SERVICE_A,
        ignore_instance(),
        count_into(&dropped_a)
    ));
    assert!(client.subscribe_service(
        K_REBOOT_SERVICE_B,
        ignore_instance(),
        count_into(&dropped_b)
    ));

    let offerer = udp_transport(offerer_port, &nonblocking_config());
    assert_eq!(offerer.start(), Result::SUCCESS);

    if !establish_two_peer_services(&client, &offerer, client_port) {
        let _ = offerer.stop();
        client.shutdown();
        skip!("Offers not received (loopback may be unavailable)");
    }

    // Session 1 after session 7 is a reboot, and this datagram has no Offer.
    let mut ack = build_subscribe_ack_nack_message(
        K_REBOOT_SERVICE_A,
        K_REBOOT_INSTANCE,
        K_REBOOT_EVENTGROUP,
        1800,
    );
    ack.set_request_id(RequestId::new(SOMEIP_SD_CLIENT_ID, 1));
    let client_ep = loopback(client_port);
    assert_eq!(offerer.send_message(&ack, &client_ep), Result::SUCCESS);

    let mut replayed = ReplayedSubscribes::default();
    let both_replayed = poll_replayed_subscribes(&offerer, &mut replayed, ms(1500));

    let both_cleared = poll(50, || {
        client.get_available_services(K_REBOOT_SERVICE_A).is_empty()
            && client.get_available_services(K_REBOOT_SERVICE_B).is_empty()
    });

    // Session 2 does not look like a reboot. Service B must already have been cleared.
    assert_eq!(
        offerer.send_message(&offer_at_session(K_REBOOT_SERVICE_B, 15, 2), &client_ep),
        Result::SUCCESS
    );
    let b_back = wait_for_ttl(&client, K_REBOOT_SERVICE_B, 15);
    let mut ttl: u32 = 0;
    let mut service: u16 = 0;
    let extra = receive_sd_entry(&offerer, 0x06, &mut ttl, &mut service, ms(300));
    let a_still_clear = client.get_available_services(K_REBOOT_SERVICE_A).is_empty();
    let drops_a = dropped_a.load(Ordering::SeqCst);
    let drops_b = dropped_b.load(Ordering::SeqCst);

    let _ = offerer.stop();
    client.shutdown();

    assert!(both_replayed);
    assert!(replayed.service_a);
    assert!(replayed.service_b);
    assert!(!replayed.missing_initial);
    assert!(both_cleared);
    assert_eq!(drops_a, 1);
    assert_eq!(drops_b, 1);
    assert!(a_still_clear);
    assert!(b_back);
    assert!(!extra);
}

/// TC_SD_171_INDEX. Tests REQ_SD_171, REQ_SD_1084, REQ_SD_311, feat_req_someipsd_764,
/// feat_req_someipsd_1084.
///
/// Replay still reaches the peer, then the endpoint index is released.
#[test]
fn reboot_releases_endpoint_index_after_replay() {
    let _lock = test_lock();
    let client_port = get_unique_port();
    let offerer_port = get_unique_port();
    let client_config = create_test_config(get_unique_port(), client_port);
    let client = SdClient::new(&client_config);
    assert!(client.initialize());

    let offerer = udp_transport(offerer_port, &nonblocking_config());
    assert_eq!(offerer.start(), Result::SUCCESS);

    let client_ep = loopback(client_port);
    assert_eq!(
        offerer.send_message(&offer_at_session(K_REBOOT_SERVICE_A, 30, 4), &client_ep),
        Result::SUCCESS
    );
    if !wait_until_available(&client, K_REBOOT_SERVICE_A) {
        let _ = offerer.stop();
        client.shutdown();
        skip!("Offer not received (loopback may be unavailable)");
    }

    assert!(client.subscribe_eventgroup(
        K_REBOOT_SERVICE_A,
        K_REBOOT_INSTANCE,
        K_REBOOT_EVENTGROUP
    ));
    let mut ttl: u32 = 0;
    let mut service: u16 = 0;
    if !receive_sd_entry(&offerer, 0x06, &mut ttl, &mut service, ms(1500)) {
        let _ = offerer.stop();
        client.shutdown();
        skip!("Subscribe not received (loopback may be unavailable)");
    }

    let mut ack = build_subscribe_ack_nack_message(
        K_REBOOT_SERVICE_A,
        K_REBOOT_INSTANCE,
        K_REBOOT_EVENTGROUP,
        1800,
    );
    ack.set_request_id(RequestId::new(SOMEIP_SD_CLIENT_ID, 1));
    assert_eq!(offerer.send_message(&ack, &client_ep), Result::SUCCESS);

    let mut replay_ttl: u32 = 0;
    let mut replay_service: u16 = 0;
    let replayed = receive_sd_entry(&offerer, 0x06, &mut replay_ttl, &mut replay_service, ms(1500));

    // The replay is sent before the endpoint index is erased. Service B's
    // offer is processed only after that datagram returns, so B becoming
    // available means the index release has finished. subscribe_eventgroup
    // on A then fails in lookup and does not send.
    assert_eq!(
        offerer.send_message(&offer_at_session(K_REBOOT_SERVICE_B, 15, 2), &client_ep),
        Result::SUCCESS
    );
    let b_back = wait_for_ttl(&client, K_REBOOT_SERVICE_B, 15);
    let index_released = b_back
        && !client.subscribe_eventgroup(K_REBOOT_SERVICE_A, K_REBOOT_INSTANCE, K_REBOOT_EVENTGROUP);
    let cleared = client.get_available_services(K_REBOOT_SERVICE_A).is_empty();
    let b_subscribed = index_released
        && client.subscribe_eventgroup(K_REBOOT_SERVICE_B, K_REBOOT_INSTANCE, K_REBOOT_EVENTGROUP);
    let mut b_ttl: u32 = 0;
    let mut b_service: u16 = 0;
    let b_wire =
        b_subscribed && receive_sd_entry(&offerer, 0x06, &mut b_ttl, &mut b_service, ms(1500));

    let _ = offerer.stop();
    client.shutdown();

    assert!(replayed);
    assert_eq!(replay_service, K_REBOOT_SERVICE_A);
    assert!(cleared);
    assert!(index_released);
    assert!(b_back);
    assert!(b_subscribed);
    assert!(b_wire);
    assert_eq!(b_service, K_REBOOT_SERVICE_B);
}

/// True when someip_enable_recv_dest can report the UDP destination address.
fn udp_destination_reporting_available() -> bool {
    let fd = net::udp_socket();
    if fd == net::SOMEIP_INVALID_SOCKET {
        return false;
    }
    let enabled = net::enable_recv_dest(fd);
    let _ = net::close_socket(fd);
    enabled == 0
}

/// TC_SD_1084_STREAM. Tests REQ_SD_1084, REQ_SD_311, feat_req_someipsd_1084.
///
/// Multicast and unicast session counters from one peer do not false-reboot.
#[test]
fn multicast_and_unicast_sessions_stay_independent() {
    let _lock = test_lock();
    // Without destination reporting, multicast reception is classified as
    // unicast and the two streams share one observation.
    if !udp_destination_reporting_available() {
        skip!(
            "Destination reporting is unavailable; multicast and unicast share one reboot \
             observation"
        );
    }

    {
        let server_port = get_unique_port();
        let probe_port = get_unique_port();
        let server_config = create_test_config(server_port, server_port);
        let server = SdServer::new(&server_config);
        assert!(server.initialize());
        let mut svc = ServiceInstance::new(0x1234, 0x0001, 1, 0);
        svc.ttl_seconds = 30;
        assert!(server.offer_service(&svc, b"127.0.0.1:30509", b"", &[0x0001]));

        let probe = udp_transport(probe_port, &sniff_config());
        assert_eq!(probe.start(), Result::SUCCESS);
        let subscribe_msg = build_subscribe_eventgroup_message(
            0x1234,
            0x0001,
            0x0001,
            1800,
            b"127.0.0.1",
            probe_port,
        );
        let mcast = Endpoint::with_protocol(
            &server_config.multicast_address,
            server_port,
            TransportProtocol::MULTICAST_UDP,
        );
        assert_eq!(probe.send_message(&subscribe_msg, &mcast), Result::SUCCESS);
        let mcast_acked = receive_sd_ack(&probe, ms(400)).is_some();
        let _ = probe.stop();
        server.shutdown();
        assert!(
            !mcast_acked,
            "Multicast Subscribe was acknowledged while destination reporting is available"
        );
    }

    let client_port = get_unique_port();
    let offerer_port = get_unique_port();
    let client_config = create_test_config(get_unique_port(), client_port);
    let client = SdClient::new(&client_config);
    assert!(client.initialize());

    let dropped = Arc::new(AtomicI32::new(0));
    assert!(client.subscribe_service(K_REBOOT_SERVICE_A, ignore_instance(), count_into(&dropped)));

    let offerer = udp_transport(offerer_port, &sniff_config());
    assert_eq!(offerer.start(), Result::SUCCESS);
    assert_eq!(offerer.join_multicast_group(&client_config.multicast_address), Result::SUCCESS);

    let client_unicast = loopback(client_port);
    let client_mcast = Endpoint::with_protocol(
        &client_config.multicast_address,
        client_port,
        TransportProtocol::MULTICAST_UDP,
    );

    assert_eq!(
        offerer.send_message(&offer_at_session(K_REBOOT_SERVICE_A, 30, 1), &client_mcast),
        Result::SUCCESS
    );
    if !wait_for_ttl(&client, K_REBOOT_SERVICE_A, 30) {
        let _ = offerer.stop();
        client.shutdown();
        skip!("Multicast offer not received (loopback may be unavailable)");
    }

    assert!(client.subscribe_eventgroup(
        K_REBOOT_SERVICE_A,
        K_REBOOT_INSTANCE,
        K_REBOOT_EVENTGROUP
    ));
    let mut ttl: u32 = 0;
    let mut service: u16 = 0;
    if !receive_sd_entry(&offerer, 0x06, &mut ttl, &mut service, ms(1500)) {
        let _ = offerer.stop();
        client.shutdown();
        skip!("Subscribe not received (loopback may be unavailable)");
    }

    let crosses_without_reboot = |dest: &Endpoint, session: u16, offer_ttl: u32| {
        assert_eq!(
            offerer.send_message(&offer_at_session(K_REBOOT_SERVICE_A, offer_ttl, session), dest),
            Result::SUCCESS
        );
        assert!(wait_for_ttl(&client, K_REBOOT_SERVICE_A, offer_ttl));
        let mut extra_ttl: u32 = 0;
        let mut extra_service: u16 = 0;
        let replayed =
            receive_sd_entry(&offerer, 0x06, &mut extra_ttl, &mut extra_service, ms(300));
        assert!(!replayed);
        assert_eq!(dropped.load(Ordering::SeqCst), 0);
    };

    // Both streams start at session 1. A shared record treats that repeat as a reboot.
    crosses_without_reboot(&client_unicast, 1, 45);
    crosses_without_reboot(&client_mcast, 2, 12);
    crosses_without_reboot(&client_unicast, 2, 15);

    let _ = offerer.stop();
    client.shutdown();
}

fn quiet_session_config(bind_port: u16) -> SdConfig {
    let mut config = SdConfig::default();
    config.unicast_address = b"127.0.0.1".to_vec();
    config.unicast_port = bind_port;
    config.multicast_address = b"239.255.255.251".to_vec();
    config.multicast_port = bind_port;
    config.has_initial_delay_override = true;
    config.initial_delay_override_ms = 0;
    config.repetition_base = ms(60000);
    config.repetition_max = ms(60000);
    config.cyclic_offer = ms(60000);
    config
}

fn join_sd_sniffer(sniffer: &UdpTransport, config: &SdConfig) -> bool {
    sniffer.join_multicast_group(&config.multicast_address) == Result::SUCCESS
}

fn make_find_message(service_id: u16) -> Message {
    let mut find_entry = ServiceEntry::new(EntryType::FIND_SERVICE);
    find_entry.set_service_id(service_id);
    find_entry.set_instance_id(0xFFFF);
    find_entry.set_major_version(0xFF);
    find_entry.set_minor_version(0xFFFF_FFFF);
    find_entry.set_ttl(3);

    let mut sd_message = SdMessage::new();
    sd_message.set_reboot(true);
    sd_message.set_unicast(true);
    sd_message.add_entry(find_entry);

    let mut someip_message = sd_someip_message(0x0001);
    someip_message.set_interface_version(SOMEIP_SD_INTERFACE_VERSION);
    someip_message.set_payload(sd_message.serialize());
    someip_message
}

/// TC_SD_SESSION_SHARED_WIRE. Tests REQ_SD_070, REQ_SD_071.
///
/// Client and server on two sockets share one multicast sequence and one unicast
/// sequence.
#[test]
fn shared_session_state_is_one_sequence() {
    let _lock = test_lock();
    let server_port = get_unique_port();
    let client_port = get_unique_port();
    let peer_port = get_unique_port();
    let server_config = quiet_session_config(server_port);
    let client_config = quiet_session_config(client_port);

    let sessions = Arc::new(SdSessionState::new());
    let server = SdServer::with_sessions(&server_config, sessions.clone());
    let client = SdClient::with_sessions(&client_config, sessions.clone());
    assert!(server.initialize());
    assert!(client.initialize());

    let sniff_cfg = sniff_config();
    let server_sniffer = udp_transport(server_port, &sniff_cfg);
    assert_eq!(server_sniffer.start(), Result::SUCCESS);
    let _ = join_sd_sniffer(&server_sniffer, &server_config);

    let mut offered = ServiceInstance::new(0x1234, 0x0001, 1, 0);
    offered.ttl_seconds = 30;
    assert!(server.offer_service(&offered, b"127.0.0.1:30509", b"", &[]));

    let got_offer = receive_sd_message(&server_sniffer, ms(2000));
    let _ = server_sniffer.stop();
    let Some(offer_msg) = got_offer else {
        server.shutdown();
        client.shutdown();
        skip!("Offer not received (loopback may be unavailable)");
    };
    assert_eq!(offer_msg.get_session_id(), 0x0001);
    assert!(offer_msg.get_reboot_flag());

    let client_sniffer = udp_transport(client_port, &sniff_cfg);
    assert_eq!(client_sniffer.start(), Result::SUCCESS);
    let _ = join_sd_sniffer(&client_sniffer, &client_config);
    assert!(client.find_service(0x9999, ignore_found(), ms(0)));

    let got_find = receive_sd_message(&client_sniffer, ms(2000));
    let _ = client_sniffer.stop();
    let Some(find_msg) = got_find else {
        server.shutdown();
        client.shutdown();
        skip!("Find not received (loopback may be unavailable)");
    };
    assert_eq!(find_msg.get_session_id(), 0x0002);

    let peer = udp_transport(peer_port, &nonblocking_config());
    assert_eq!(peer.start(), Result::SUCCESS);
    let peer_offer = build_offer_service_message(0x2222, 0x0001, 30, b"127.0.0.1", 30510);
    assert_eq!(peer.send_message(&peer_offer, &loopback(client_port)), Result::SUCCESS);

    let peer_offer_seen = poll(50, || !client.get_available_services(0x2222).is_empty());
    if !peer_offer_seen {
        let _ = peer.stop();
        server.shutdown();
        client.shutdown();
        skip!("Peer offer not received (loopback may be unavailable)");
    }

    assert!(client.subscribe_eventgroup(0x2222, 0x0001, 0x0001));
    let got_subscribe = receive_sd_message(&peer, ms(1500));
    let Some(subscribe_msg) = got_subscribe else {
        let _ = peer.stop();
        server.shutdown();
        client.shutdown();
        skip!("Subscribe not received (loopback may be unavailable)");
    };
    assert_eq!(subscribe_msg.get_session_id(), 0x0001);

    let find = make_find_message(0x1234);
    assert_eq!(peer.send_message(&find, &loopback(server_port)), Result::SUCCESS);
    let got_unicast = receive_sd_message(&peer, ms(1500));

    let _ = peer.stop();
    server.shutdown();
    client.shutdown();
    // Offer, Find, and Subscribe already arrived, so loopback is up. A missing
    // unicast offer is a server regression, not an environment skip.
    let Some(unicast_offer) = got_unicast else {
        panic!("Unicast offer not received");
    };
    assert_eq!(unicast_offer.get_session_id(), 0x0002);
    assert!(unicast_offer.get_reboot_flag());
}

/// TC_SD_SESSION_QUEUED_FIND. Tests REQ_SD_070, REQ_SD_071.
///
/// A Find held for the initial wait takes its session id when it is sent.
#[test]
fn queued_find_stamps_session_at_send() {
    let _lock = test_lock();
    let server_port = get_unique_port();
    let client_port = get_unique_port();
    let server_config = quiet_session_config(server_port);
    let mut client_config = quiet_session_config(client_port);
    client_config.initial_delay_override_ms = 2500;

    let sessions = Arc::new(SdSessionState::new());
    let client = SdClient::with_sessions(&client_config, sessions.clone());
    assert!(client.initialize());
    assert!(client.find_service(0x9999, ignore_found(), ms(0)));

    let sniff_cfg = sniff_config();
    let server_sniffer = udp_transport(server_port, &sniff_cfg);
    assert_eq!(server_sniffer.start(), Result::SUCCESS);
    let _ = join_sd_sniffer(&server_sniffer, &server_config);

    let server = SdServer::with_sessions(&server_config, sessions.clone());
    assert!(server.initialize());
    let mut offered = ServiceInstance::new(0x1234, 0x0001, 1, 0);
    offered.ttl_seconds = 30;
    assert!(server.offer_service(&offered, b"127.0.0.1:30509", b"", &[]));

    let got_offer = receive_sd_message(&server_sniffer, ms(2000));
    let _ = server_sniffer.stop();
    let Some(offer_msg) = got_offer else {
        server.shutdown();
        client.shutdown();
        skip!("Offer not received (loopback may be unavailable)");
    };
    assert_eq!(offer_msg.get_session_id(), 0x0001);

    let client_sniffer = udp_transport(client_port, &sniff_cfg);
    assert_eq!(client_sniffer.start(), Result::SUCCESS);
    let _ = join_sd_sniffer(&client_sniffer, &client_config);
    let got_find = receive_sd_message(&client_sniffer, ms(4000));
    let _ = client_sniffer.stop();
    server.shutdown();
    client.shutdown();
    let Some(find_msg) = got_find else {
        skip!("Find not received (loopback may be unavailable)");
    };
    assert_eq!(find_msg.get_session_id(), 0x0002);
    assert!(find_msg.get_reboot_flag());
}

/// TC_SD_SESSION_PRIVATE. Tests REQ_SD_070, REQ_SD_071.
///
/// Default constructors keep independent counters that each start at session 1.
#[test]
fn default_constructors_start_session_at_one() {
    let _lock = test_lock();
    let server_port = get_unique_port();
    let client_port = get_unique_port();
    let server_config = quiet_session_config(server_port);
    let client_config = quiet_session_config(client_port);

    let server = SdServer::new(&server_config);
    let client = SdClient::new(&client_config);
    assert!(server.initialize());
    assert!(client.initialize());

    let sniff_cfg = sniff_config();

    let server_sniffer = udp_transport(server_port, &sniff_cfg);
    assert_eq!(server_sniffer.start(), Result::SUCCESS);
    let _ = join_sd_sniffer(&server_sniffer, &server_config);
    let mut offered = ServiceInstance::new(0x1234, 0x0001, 1, 0);
    offered.ttl_seconds = 30;
    assert!(server.offer_service(&offered, b"127.0.0.1:30509", b"", &[]));
    let got_offer = receive_sd_message(&server_sniffer, ms(2000));
    let _ = server_sniffer.stop();

    let client_sniffer = udp_transport(client_port, &sniff_cfg);
    assert_eq!(client_sniffer.start(), Result::SUCCESS);
    let _ = join_sd_sniffer(&client_sniffer, &client_config);
    assert!(client.find_service(0x9999, ignore_found(), ms(0)));
    let got_find = receive_sd_message(&client_sniffer, ms(2000));
    let _ = client_sniffer.stop();

    server.shutdown();
    client.shutdown();
    let (Some(offer_msg), Some(find_msg)) = (got_offer, got_find) else {
        skip!("SD datagram not received (loopback may be unavailable)");
    };
    assert_eq!(offer_msg.get_session_id(), 0x0001);
    assert!(offer_msg.get_reboot_flag());
    assert_eq!(find_msg.get_session_id(), 0x0001);
    assert!(find_msg.get_reboot_flag());
}

fn subnet_sd_config() -> SdConfig {
    let mut config = SdConfig::default();
    config.has_initial_delay_override = true;
    config.initial_delay_override_ms = 600000;
    config.repetition_base = ms(600000);
    config.repetition_max = ms(600000);
    config.cyclic_offer = ms(600000);
    config.unicast_address = b"192.0.2.20".to_vec();
    config.sd_subnet_address = b"192.0.2.20".to_vec();
    config.sd_subnet_prefix = 24;
    config
}

fn deliver_sd(net: &MulticastFake, sd: SdMessage, sender: &Endpoint) {
    deliver_sd_bytes(net, sd.serialize(), sender);
}

fn deliver_sd_bytes(net: &MulticastFake, payload: ByteBuffer, sender: &Endpoint) {
    let mut someip_msg = sd_someip_message(0x0001);
    someip_msg.set_interface_version(SOMEIP_SD_INTERFACE_VERSION);
    someip_msg.set_payload(payload);
    let listener = net.listener().expect("SD listener is not ready");
    listener.on_message_received(Arc::new(someip_msg), sender);
}

fn offer_with_endpoint(service_id: u16, option_index: u8) -> SdMessage {
    let mut offer = ServiceEntry::new(EntryType::OFFER_SERVICE);
    offer.set_service_id(service_id);
    offer.set_instance_id(0x0001);
    offer.set_major_version(1);
    offer.set_ttl(30);
    offer.set_index1(option_index);
    offer.set_num_opts1(1);
    let mut message = SdMessage::new();
    message.set_reboot(true);
    message.set_unicast(true);
    assert!(message.add_entry(offer));
    message
}

fn ipv4_endpoint(address: &[u8]) -> IPv4EndpointOption {
    let mut option = IPv4EndpointOption::new();
    option.set_ipv4_address_from_string(address);
    option.set_port(30509);
    option.set_protocol(0x11);
    option
}

/// An Offer of 0x1234/0x0001, major 1, that references the option at `index1`.
fn offer_1234_at(index1: u8) -> ServiceEntry {
    let mut offer = ServiceEntry::new(EntryType::OFFER_SERVICE);
    offer.set_service_id(0x1234);
    offer.set_instance_id(0x0001);
    offer.set_major_version(1);
    offer.set_ttl(30);
    offer.set_index1(index1);
    offer.set_num_opts1(1);
    offer
}

/// A Subscribe to 0x1234/0x0001/0x0001, major 1, TTL 1800, that references the option
/// at `index1`.
fn subscribe_1234_at(index1: u8) -> EventGroupEntry {
    let mut subscribe = EventGroupEntry::new(EntryType::SUBSCRIBE_EVENTGROUP);
    subscribe.set_service_id(0x1234);
    subscribe.set_instance_id(0x0001);
    subscribe.set_eventgroup_id(0x0001);
    subscribe.set_major_version(1);
    subscribe.set_ttl(1800);
    subscribe.set_index1(index1);
    subscribe.set_num_opts1(1);
    subscribe
}

/// An SdMessage with the Reboot and Unicast flags set.
fn unicast_sd_message() -> SdMessage {
    let mut message = SdMessage::new();
    message.set_reboot(true);
    message.set_unicast(true);
    message
}

/// TC_SD_SUBNET. Tests REQ_SD_357, feat_req_someipsd_1135.
///
/// Prefix 0 accepts every address. A configured /24 keeps in-subnet endpoints and drops
/// entries that reference an outside address.
#[test]
fn sd_subnet_check() {
    let open = SdConfig::default();
    assert!(sd_address_in_configured_subnet(&open, b"198.51.100.9"));
    let mut slash24 = subnet_sd_config();
    assert!(sd_address_in_configured_subnet(&slash24, b"192.0.2.40"));
    assert!(!sd_address_in_configured_subnet(&slash24, b"198.51.100.9"));
    slash24.sd_subnet_prefix = 32;
    assert!(sd_address_in_configured_subnet(&slash24, b"192.0.2.20"));
    assert!(!sd_address_in_configured_subnet(&slash24, b"192.0.2.21"));

    let net = Arc::new(MulticastFake::new());
    let client = SdClient::with_transport(&subnet_sd_config(), net.clone());
    assert!(client.initialize());

    let mut outside = offer_with_endpoint(0x1235, 0);
    assert!(outside.add_option(ipv4_endpoint(b"198.51.100.9")));
    deliver_sd(&net, outside, &Endpoint::new(b"198.51.100.9", 40000));
    assert!(client.get_available_services(0x1235).is_empty());

    let mut mixed = unicast_sd_message();
    let good = offer_1234_at(0);
    let mut bad = offer_1234_at(1);
    bad.set_service_id(0x1235);
    assert!(mixed.add_entry(good));
    assert!(mixed.add_entry(bad));
    assert!(mixed.add_option(ipv4_endpoint(b"192.0.2.40")));
    assert!(mixed.add_option(ipv4_endpoint(b"198.51.100.9")));
    deliver_sd(&net, mixed, &Endpoint::new(b"192.0.2.8", 40000));

    let installed = client.get_available_services(0x1234);
    assert_eq!(installed.len(), 1);
    assert_eq!(installed[0].ip_address, b"192.0.2.40");
    assert!(client.get_available_services(0x1235).is_empty());
    client.shutdown();

    let open_net = Arc::new(MulticastFake::new());
    let mut unchecked = SdConfig::default();
    unchecked.has_initial_delay_override = true;
    unchecked.initial_delay_override_ms = 600000;
    unchecked.repetition_base = ms(600000);
    unchecked.repetition_max = ms(600000);
    unchecked.cyclic_offer = ms(600000);
    let open_client = SdClient::with_transport(&unchecked, open_net.clone());
    assert!(open_client.initialize());
    let mut any = offer_with_endpoint(0x1235, 0);
    assert!(any.add_option(ipv4_endpoint(b"198.51.100.9")));
    deliver_sd(&open_net, any, &Endpoint::new(b"198.51.100.9", 40000));
    assert_eq!(open_client.get_available_services(0x1235).len(), 1);
    open_client.shutdown();

    let server_net = Arc::new(MulticastFake::new());
    let server = SdServer::with_transport(&subnet_sd_config(), server_net.clone());
    assert!(server.initialize());
    let mut offered = ServiceInstance::new(0x1234, 0x0001, 1, 0);
    offered.ttl_seconds = 30;
    assert!(server.offer_service(&offered, b"192.0.2.20:30509", b"", &[0x0001]));
    let accepted = Arc::new(AtomicI32::new(0));
    let counter = accepted.clone();
    server.set_subscription_accepted_callback(Arc::new(
        move |_: u16, _: u16, _: u16, _: &Endpoint, _: InitialDataDelivery| {
            counter.fetch_add(1, Ordering::SeqCst);
        },
    ));

    let mut bad_subscribe = unicast_sd_message();
    assert!(bad_subscribe.add_entry(subscribe_1234_at(0)));
    assert!(bad_subscribe.add_option(ipv4_endpoint(b"198.51.100.9")));
    deliver_sd(&server_net, bad_subscribe, &Endpoint::new(b"198.51.100.8", 41000));
    assert_eq!(accepted.load(Ordering::SeqCst), 0);
    assert!(server_net.messages().is_empty());

    let mut good_subscribe = unicast_sd_message();
    assert!(good_subscribe.add_entry(subscribe_1234_at(0)));
    let mut in_subnet = ipv4_endpoint(b"192.0.2.40");
    in_subnet.set_port(30510);
    assert!(good_subscribe.add_option(in_subnet));
    deliver_sd(&server_net, good_subscribe, &Endpoint::new(b"192.0.2.10", 40000));
    assert_eq!(accepted.load(Ordering::SeqCst), 1);
    assert_eq!(server_net.messages().len(), 1);
    server.shutdown();
}

/// TC_SD_SUBNET_SD_ENDPOINT. Tests REQ_SD_357.
///
/// An in-subnet IPv4 SD endpoint still selects the reply address. An off-subnet one is
/// ignored and the datagram source is used.
#[test]
fn sd_subnet_check_accepts_in_subnet_sd_endpoint() {
    let net = Arc::new(MulticastFake::new());
    let server = SdServer::with_transport(&subnet_sd_config(), net.clone());
    assert!(server.initialize());
    let mut offered = ServiceInstance::new(0x1234, 0x0001, 1, 0);
    offered.ttl_seconds = 30;
    assert!(server.offer_service(&offered, b"192.0.2.20:30509", b"", &[]));

    let find_with_sd_endpoint = |address: &[u8]| {
        let mut sd_endpoint = IPv4SdEndpointOption::new();
        sd_endpoint.set_ipv4_address_from_string(address);
        sd_endpoint.set_port(40001);
        sd_endpoint.set_protocol(0x11);
        let mut find = ServiceEntry::new(EntryType::FIND_SERVICE);
        find.set_service_id(0x1234);
        find.set_instance_id(0x0001);
        find.set_major_version(1);
        find.set_ttl(3);
        let mut message = unicast_sd_message();
        assert!(message.add_option(sd_endpoint));
        assert!(message.add_entry(find));
        message
    };

    let sender = Endpoint::new(b"198.51.100.8", 41000);
    deliver_sd(&net, find_with_sd_endpoint(b"192.0.2.40"), &sender);
    let destinations = net.destinations();
    assert!(!destinations.is_empty());
    assert_eq!(destinations.last().unwrap().get_address(), b"192.0.2.40");
    assert_eq!(destinations.last().unwrap().get_port(), 40001);

    deliver_sd(&net, find_with_sd_endpoint(b"198.51.100.9"), &sender);
    let destinations = net.destinations();
    assert_eq!(destinations.last().unwrap().get_address(), b"198.51.100.8");
    assert_eq!(destinations.last().unwrap().get_port(), 41000);
    server.shutdown();
}

/// The serialized message with an unknown 6-byte option (type 0x99) put before the
/// first option. The message holds one entry.
fn prepend_unknown_option(serialized: &[u8]) -> ByteBuffer {
    let options_len_offset = 1 + 3 + 4 + 16;
    let options_start = options_len_offset + 4;
    let mut modified = serialized[..options_start].to_vec();
    modified.extend_from_slice(&[0x00, 0x03, 0x99, 0x00, 0xAA, 0xBB]);
    modified.extend_from_slice(&serialized[options_start..]);
    let new_options_len = (modified.len() - options_start) as u32;
    modified[options_len_offset..options_start].copy_from_slice(&new_options_len.to_be_bytes());
    modified
}

/// TC_SD_SUBNET_WIRE. Tests REQ_SD_357.
///
/// A skipped option does not shift the subnet check, and an IPv6 endpoint does not make
/// an in-subnet IPv4 endpoint look outside.
#[test]
fn sd_subnet_check_uses_wire_index_and_ignores_ipv6() {
    let config = subnet_sd_config();

    let mut off_subnet = unicast_sd_message();
    assert!(off_subnet.add_entry(offer_1234_at(1)));
    assert!(off_subnet.add_option(ipv4_endpoint(b"198.51.100.9")));
    let mut parsed_off = SdMessage::new();
    assert!(parsed_off.deserialize(&prepend_unknown_option(&off_subnet.serialize())));
    let off_entry = parsed_off.get_entries()[0].as_entry();
    assert!(parsed_off.entry_references_endpoint_outside_subnet(off_entry, &config));

    let mut only_unknown = unicast_sd_message();
    assert!(only_unknown.add_entry(offer_1234_at(0)));
    assert!(only_unknown.add_option(ipv4_endpoint(b"198.51.100.9")));
    let mut parsed_unknown = SdMessage::new();
    assert!(parsed_unknown.deserialize(&prepend_unknown_option(&only_unknown.serialize())));
    let unknown_entry = parsed_unknown.get_entries()[0].as_entry();
    assert!(!parsed_unknown.entry_references_endpoint_outside_subnet(unknown_entry, &config));

    let mut ipv6 = IPv6EndpointOption::new();
    let mut addr = [0_u8; 16];
    addr[0] = 0x20;
    addr[1] = 0x01;
    addr[15] = 0x01;
    ipv6.set_ipv6_address(&addr);
    ipv6.set_protocol(0x11);
    ipv6.set_port(30509);
    let mut both = offer_1234_at(0);
    both.set_num_opts1(2);
    let mut mixed = unicast_sd_message();
    assert!(mixed.add_entry(both));
    assert!(mixed.add_option(ipv6));
    assert!(mixed.add_option(ipv4_endpoint(b"192.0.2.40")));
    let mut parsed_mixed = SdMessage::new();
    assert!(parsed_mixed.deserialize(&mixed.serialize()));
    let mixed_entry = parsed_mixed.get_entries()[0].as_entry();
    assert!(!parsed_mixed.entry_references_endpoint_outside_subnet(mixed_entry, &config));

    let net = Arc::new(MulticastFake::new());
    let client = SdClient::with_transport(&config, net.clone());
    assert!(client.initialize());
    deliver_sd_bytes(
        &net,
        prepend_unknown_option(&off_subnet.serialize()),
        &Endpoint::new(b"198.51.100.9", 40000),
    );
    assert!(client.get_available_services(0x1234).is_empty());
    client.shutdown();
}

/// TC_SD_SUBNET_WIRE_CONSUME. Tests REQ_SD_357.
///
/// A skipped option must not make consumers install a later endpoint. Wire index 1 is
/// the in-subnet address; storage index 1 is not.
#[test]
fn sd_subnet_check_consumes_wire_index() {
    let config = subnet_sd_config();

    let mut offer_msg = unicast_sd_message();
    assert!(offer_msg.add_entry(offer_1234_at(1)));
    assert!(offer_msg.add_option(ipv4_endpoint(b"192.0.2.40")));
    let mut shifted = ipv4_endpoint(b"198.51.100.9");
    shifted.set_port(30511);
    assert!(offer_msg.add_option(shifted));
    let offer_wire = prepend_unknown_option(&offer_msg.serialize());

    let mut parsed = SdMessage::new();
    assert!(parsed.deserialize(&offer_wire));
    let entry = parsed.get_entries()[0].as_entry();
    assert!(!parsed.entry_references_endpoint_outside_subnet(entry, &config));
    let Some(SdOptionStorage::IPv4Endpoint(selected_ep)) = parsed.option_at_wire_index(1) else {
        panic!("wire index 1 is not an IPv4 endpoint");
    };
    assert_eq!(selected_ep.get_ipv4_address_string(), b"192.0.2.40");
    assert!(parsed.get_options().len() >= 2);
    let SdOptionStorage::IPv4Endpoint(stored_later) = &parsed.get_options()[1] else {
        panic!("storage index 1 is not an IPv4 endpoint");
    };
    assert_eq!(stored_later.get_ipv4_address_string(), b"198.51.100.9");

    let net = Arc::new(MulticastFake::new());
    let client = SdClient::with_transport(&config, net.clone());
    assert!(client.initialize());
    deliver_sd_bytes(&net, offer_wire, &Endpoint::new(b"198.51.100.8", 40000));
    let installed = client.get_available_services(0x1234);
    assert_eq!(installed.len(), 1);
    assert_eq!(installed[0].ip_address, b"192.0.2.40");
    assert_eq!(installed[0].port, 30509);
    client.shutdown();

    let server_net = Arc::new(MulticastFake::new());
    let server = SdServer::with_transport(&config, server_net.clone());
    assert!(server.initialize());
    let mut offered = ServiceInstance::new(0x1234, 0x0001, 1, 0);
    offered.ttl_seconds = 30;
    assert!(server.offer_service(&offered, b"192.0.2.20:30509", b"", &[0x0001]));
    let accepted = Arc::new(Mutex::new((0, Endpoint::default())));
    let record = accepted.clone();
    server.set_subscription_accepted_callback(Arc::new(
        move |_: u16, _: u16, _: u16, endpoint: &Endpoint, _: InitialDataDelivery| {
            let mut record = record.lock().unwrap();
            record.0 += 1;
            record.1 = endpoint.clone();
        },
    ));

    let mut subscribe_msg = unicast_sd_message();
    assert!(subscribe_msg.add_entry(subscribe_1234_at(1)));
    let mut in_subnet = ipv4_endpoint(b"192.0.2.40");
    in_subnet.set_port(30510);
    assert!(subscribe_msg.add_option(in_subnet));
    assert!(subscribe_msg.add_option(ipv4_endpoint(b"198.51.100.9")));
    deliver_sd_bytes(
        &server_net,
        prepend_unknown_option(&subscribe_msg.serialize()),
        &Endpoint::new(b"192.0.2.10", 40000),
    );
    let (count, accepted_endpoint) = accepted.lock().unwrap().clone();
    assert_eq!(count, 1);
    assert_eq!(accepted_endpoint.get_address(), b"192.0.2.40");
    assert_eq!(accepted_endpoint.get_port(), 30510);
    server.shutdown();
}

/// TC_SD_SUBNET_PAST_255. Tests REQ_SD_357.
///
/// An option run that starts at index 255 still checks the next option.
///
/// The C++ skips when its option storage cannot hold 257 options, which only the static
/// backend's cannot.
#[test]
fn sd_subnet_check_rejects_run_past_index255() {
    let config = subnet_sd_config();
    let mut offer = offer_1234_at(255);
    offer.set_num_opts1(2);
    let mut message = unicast_sd_message();
    assert!(message.add_entry(offer));
    for _ in 0..256 {
        assert!(message.add_option(ConfigurationOption::new()));
    }
    assert!(message.add_option(ipv4_endpoint(b"198.51.100.9")));

    let mut parsed = SdMessage::new();
    assert!(parsed.deserialize(&message.serialize()));
    let entry = parsed.get_entries()[0].as_entry();
    assert_eq!(entry.get_index1(), 255);
    assert_eq!(entry.get_num_opts1(), 2);
    assert!(parsed.entry_references_endpoint_outside_subnet(entry, &config));

    let net = Arc::new(MulticastFake::new());
    let client = SdClient::with_transport(&config, net.clone());
    assert!(client.initialize());
    deliver_sd(&net, message, &Endpoint::new(b"198.51.100.9", 40000));
    assert!(client.get_available_services(0x1234).is_empty());
    client.shutdown();
}

fn offer_with_endpoint_in_second_run(service_id: u16, address: &[u8]) -> ByteBuffer {
    let mut offer = offer_1234_at(0);
    offer.set_service_id(service_id);
    offer.set_index2(1);
    offer.set_num_opts2(1);
    let mut message = unicast_sd_message();
    assert!(message.add_entry(offer));
    assert!(message.add_option(ipv4_endpoint(address)));
    prepend_unknown_option(&message.serialize())
}

/// TC_SD_SUBNET_SECOND_RUN. Tests REQ_SD_240, REQ_SD_241, REQ_SD_357.
///
/// An unknown option in run 1 does not hide an endpoint that lives in run 2. An
/// off-subnet endpoint in run 2 is still rejected.
#[test]
fn sd_subnet_check_endpoint_in_second_run() {
    let config = subnet_sd_config();
    let in_subnet = offer_with_endpoint_in_second_run(0x1234, b"192.0.2.40");
    let mut parsed_in = SdMessage::new();
    assert!(parsed_in.deserialize(&in_subnet));
    let in_entry = parsed_in.get_entries()[0].as_entry();
    assert_eq!(in_entry.get_index1(), 0);
    assert_eq!(in_entry.get_num_opts1(), 1);
    assert_eq!(in_entry.get_index2(), 1);
    assert_eq!(in_entry.get_num_opts2(), 1);
    assert!(parsed_in.option_at_wire_index(0).is_none());
    let Some(SdOptionStorage::IPv4Endpoint(selected_ep)) = parsed_in.option_at_wire_index(1) else {
        panic!("wire index 1 is not an IPv4 endpoint");
    };
    assert_eq!(selected_ep.get_ipv4_address_string(), b"192.0.2.40");
    assert_eq!(selected_ep.get_port(), 30509);
    assert!(!parsed_in.entry_references_endpoint_outside_subnet(in_entry, &config));

    let outside = offer_with_endpoint_in_second_run(0x1235, b"198.51.100.9");
    let mut parsed_out = SdMessage::new();
    assert!(parsed_out.deserialize(&outside));
    let out_entry = parsed_out.get_entries()[0].as_entry();
    assert!(parsed_out.entry_references_endpoint_outside_subnet(out_entry, &config));

    let net = Arc::new(MulticastFake::new());
    let client = SdClient::with_transport(&config, net.clone());
    assert!(client.initialize());
    deliver_sd_bytes(&net, in_subnet, &Endpoint::new(b"192.0.2.8", 40000));
    let installed = client.get_available_services(0x1234);
    assert_eq!(installed.len(), 1);
    assert_eq!(installed[0].ip_address, b"192.0.2.40");
    assert_eq!(installed[0].port, 30509);

    deliver_sd_bytes(&net, outside, &Endpoint::new(b"198.51.100.9", 40000));
    assert!(client.get_available_services(0x1235).is_empty());
    let still_installed = client.get_available_services(0x1234);
    assert_eq!(still_installed.len(), 1);
    assert_eq!(still_installed[0].ip_address, b"192.0.2.40");
    assert_eq!(still_installed[0].port, 30509);
    client.shutdown();
}
