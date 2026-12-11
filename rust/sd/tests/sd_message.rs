// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0
//
// Ported from tests/test_sd.cpp, Copyright (c) 2025 Vinicius Tadeu Zein.

//! Service Discovery unit tests: the cases of tests/test_sd.cpp that use neither
//! `SdClient`, `SdServer` nor `EventPublisher`. Those that do are in `sd.rs`.
//!
//! The types, the entries and the options, the `SdMessage` codec, the session counters
//! and the timing helpers. Every such case of the C++ fixture `SdTest` has a counterpart
//! here, under the same name in snake case. Where the C++ has a branch for
//! `SOMEIP_STATIC_ALLOC`, the other one is ported: the static backend is not.
//!
//! GoogleTest's `EXPECT_*` goes on after a failure and `ASSERT_*` does not; both are
//! `assert!` here, so a case stops at its first failure.
//!
//! The fixture tests REQ_ARCH_001, REQ_ARCH_002, REQ_SD_001 to REQ_SD_007, REQ_SD_010 to
//! REQ_SD_014, REQ_SD_020 to REQ_SD_026, REQ_SD_030 to REQ_SD_035, REQ_SD_040 to
//! REQ_SD_046, REQ_SD_050 to REQ_SD_056, REQ_SD_060 to REQ_SD_077, REQ_SD_080 to
//! REQ_SD_084, REQ_SD_090 to REQ_SD_094, REQ_SD_100 to REQ_SD_103, REQ_SD_001_E01,
//! REQ_SD_010_E01, REQ_SD_020_E01, REQ_SD_020_E02, REQ_SD_021_E01, REQ_SD_022_E01,
//! REQ_SD_040_E01, REQ_SD_041_E01, REQ_SD_050_E01, REQ_SD_052_E01, REQ_SD_060_E01,
//! REQ_SD_061_E01, REQ_SD_062_E01, REQ_SD_064_E01, REQ_SD_075_E01, REQ_SD_110 to
//! REQ_SD_127, REQ_SD_130, REQ_SD_131, REQ_SD_132, REQ_SD_140, REQ_SD_141, REQ_SD_142,
//! REQ_SD_150, REQ_SD_151, REQ_SD_152, REQ_SD_160, REQ_SD_161, REQ_SD_170, REQ_SD_171,
//! REQ_SD_180, REQ_SD_200a, REQ_SD_200b, REQ_SD_200c, REQ_SD_201, REQ_SD_202, REQ_SD_210,
//! REQ_SD_211, REQ_SD_212, REQ_SD_220 to REQ_SD_223, REQ_SD_230 to REQ_SD_236, REQ_SD_240
//! to REQ_SD_243, REQ_SD_250, REQ_SD_251, REQ_SD_260, REQ_SD_261, REQ_SD_270 to
//! REQ_SD_274, REQ_SD_280 to REQ_SD_283, REQ_SD_290 to REQ_SD_293, REQ_SD_300 to
//! REQ_SD_303, REQ_SD_310, REQ_SD_311, REQ_SD_312, REQ_SD_320, REQ_SD_330, REQ_SD_331,
//! REQ_SD_340 to REQ_SD_356, REQ_COMPAT_030, REQ_SD_001_E02, REQ_SD_010_E02,
//! REQ_SD_030_E01, REQ_SD_044_E01, REQ_SD_060_E02, REQ_SD_070_E01, REQ_SD_080_E01,
//! REQ_SD_083_E01, REQ_SD_113_E01, REQ_SD_115_E01, REQ_SD_115_E02, REQ_SD_116_E01,
//! REQ_SD_116_E02, REQ_SD_119_E01, REQ_SD_120_E01, REQ_SD_123_E01, REQ_SD_134_E01,
//! REQ_SD_222_E01, feat_req_someipsd_100, feat_req_someipsd_200, feat_req_someipsd_300,
//! feat_req_someipsd_613, feat_req_someipsd_818, REQ_SD_818.

// A config is default-constructed and then assigned field by field, as the C++ does.
#![allow(clippy::field_reassign_with_default)]

use core::sync::atomic::{AtomicI32, Ordering};
use core::time::Duration;
use std::thread;

use opensomeip_platform::buffer_pool::ByteBuffer;
use opensomeip_sd::{
    ConfigurationOption, EntryType, EventGroupEntry, EventGroupSubscription, IPv4EndpointOption,
    IPv4MulticastOption, IPv4SdEndpointOption, IPv6EndpointOption, IPv6MulticastOption,
    IPv6SdEndpointOption, OptionType, SdConfig, SdEntry, SdMessage, SdOption, SdOptionStorage,
    SdResult, SdSessionIdCounter, SdSessionState, ServiceEntry, ServiceInstance, SubscriptionState,
    apply_sd_tx_flags, pick_initial_wait_ms, sd_reboot_detected, sd_repetition_interval,
    sd_repetition_phase_done,
};

/// The C++ `std::get_if<IPv4EndpointOption>`, for an option that must be one.
fn ipv4_endpoint_option(option: &SdOptionStorage) -> &IPv4EndpointOption {
    match option {
        SdOptionStorage::IPv4Endpoint(option) => option,
        other => panic!("not an IPv4 endpoint option: {other:?}"),
    }
}

/// TC_SD_001: REQ_SD_001, REQ_SD_002.
/// Test SD entry type values.
#[test]
fn entry_types() {
    assert_eq!(EntryType::FIND_SERVICE.0, 0x00);
    assert_eq!(EntryType::OFFER_SERVICE.0, 0x01);
    assert_eq!(EntryType::SUBSCRIBE_EVENTGROUP.0, 0x06);
    assert_eq!(EntryType::SUBSCRIBE_EVENTGROUP_ACK.0, 0x07);
}

/// TC_SD_002: REQ_SD_060, REQ_SD_061, REQ_SD_062.
/// Test SD option type values.
#[test]
fn option_types() {
    assert_eq!(OptionType::IPV4_ENDPOINT.0, 0x04);
    assert_eq!(OptionType::IPV4_MULTICAST.0, 0x14);
    assert_eq!(OptionType::IPV4_SD_ENDPOINT.0, 0x24);
    assert_eq!(OptionType::IPV6_SD_ENDPOINT.0, 0x26);
}

/// TC_SD_003: REQ_SD_010, REQ_SD_011, REQ_SD_012.
/// Test service instance structure.
#[test]
fn instance() {
    let instance = ServiceInstance::new(0x1234, 0x5678, 1, 0);

    assert_eq!(instance.service_id, 0x1234);
    assert_eq!(instance.instance_id, 0x5678);
    assert_eq!(instance.major_version, 1);
    assert_eq!(instance.minor_version, 0);
    assert_eq!(instance.ip_address, b"");
    assert_eq!(instance.port, 0);
    assert_eq!(instance.protocol, 0x11); // Default UDP protocol
    assert_eq!(instance.ttl_seconds, 0);
}

/// TC_SD_004: REQ_SD_060, REQ_SD_063, REQ_SD_064, REQ_SD_065.
/// Test IPv4 endpoint option serialization.
#[test]
fn ipv4_endpoint_option_serialization() {
    let mut option = IPv4EndpointOption::new();
    option.set_ipv4_address_from_string(b"192.168.1.100");
    option.set_port(30509);
    option.set_protocol(0x11); // UDP

    let data = option.serialize();

    // Total: Length(2) + Type(1) + Reserved(1) + IPv4(4) + Reserved(1) + Proto(1) + Port(2) = 12
    assert_eq!(data.len(), 12);

    // Length = 0x0009 per spec (covers all except Length and Type fields)
    assert_eq!(data[0], 0x00);
    assert_eq!(data[1], 0x09);

    // Type = 0x04
    assert_eq!(data[2], 0x04);

    // Reserved
    assert_eq!(data[3], 0x00);

    // IPv4 address in network byte order: 192.168.1.100 = C0 A8 01 64
    assert_eq!(data[4], 0xC0); // 192
    assert_eq!(data[5], 0xA8); // 168
    assert_eq!(data[6], 0x01); // 1
    assert_eq!(data[7], 0x64); // 100

    // Reserved
    assert_eq!(data[8], 0x00);

    // Protocol
    assert_eq!(data[9], 0x11);

    // Port 30509 in NBO = 0x772D
    assert_eq!(data[10], 0x77);
    assert_eq!(data[11], 0x2D);
}

/// TC_SD_005: REQ_SD_060, REQ_SD_063, REQ_SD_064, REQ_SD_065.
/// Test IPv4 endpoint option deserialization.
#[test]
fn ipv4_endpoint_option_deserialization() {
    let mut option = IPv4EndpointOption::new();
    option.set_ipv4_address_from_string(b"192.168.1.100");
    option.set_port(30509);
    option.set_protocol(0x11); // UDP

    let data = option.serialize();
    let mut deserialized_option = IPv4EndpointOption::new();
    let mut offset = 0_usize;
    let success = deserialized_option.deserialize(&data, &mut offset);

    assert!(success);
    assert_eq!(deserialized_option.get_ipv4_address_string(), b"192.168.1.100");
    assert_eq!(deserialized_option.get_port(), 30509);
    assert_eq!(deserialized_option.get_protocol(), 0x11);
}

/// TC_SD_IPV6_EP_001: REQ_SD_067, REQ_SD_068, REQ_SD_069, REQ_SD_070, REQ_SD_233,
/// feat_req_someipsd_140, feat_req_someipsd_163, feat_req_someipsd_164.
/// IPv6 Endpoint Option (Type 0x06) round-trip with spec offsets.
#[test]
fn ipv6_endpoint_option_round_trip() {
    let mut option = IPv6EndpointOption::new();
    let mut addr = [0_u8; 16];
    addr[0] = 0x20;
    addr[1] = 0x01;
    addr[2] = 0x0d;
    addr[3] = 0xb8;
    addr[15] = 0x01;
    option.set_ipv6_address(&addr);
    option.set_protocol(0x11);
    option.set_port(30509);

    let data = option.serialize();
    assert_eq!(data.len(), 24);
    assert_eq!(data[0], 0x00);
    assert_eq!(data[1], 0x15); // Length 21
    assert_eq!(data[2], 0x06); // Type
    assert_eq!(data[3], 0x00); // Reserved
    assert_eq!(data[4], 0x20);
    assert_eq!(data[19], 0x01);
    assert_eq!(data[20], 0x00); // reserved before L4
    assert_eq!(data[21], 0x11); // L4 protocol (byte 21 from option start)
    assert_eq!(data[22], 0x77); // port 30509 = 0x772D
    assert_eq!(data[23], 0x2D);

    let mut decoded = IPv6EndpointOption::new();
    let mut offset = 0_usize;
    assert!(decoded.deserialize(&data, &mut offset));
    assert_eq!(offset, data.len());
    assert_eq!(decoded.get_type(), OptionType::IPV6_ENDPOINT);
    assert_eq!(decoded.get_protocol(), 0x11);
    assert_eq!(decoded.get_port(), 30509);
    assert_eq!(decoded.get_ipv6_address(), &addr);
}

/// TC_SD_IPV6_MC_001: REQ_SD_074, REQ_SD_235, feat_req_someipsd_737,
/// feat_req_someipsd_738, feat_req_someipsd_739, feat_req_someipsd_750.
/// IPv6 Multicast Option (Type 0x16) round-trip.
#[test]
fn ipv6_multicast_option_round_trip() {
    let mut option = IPv6MulticastOption::new();
    let mut addr = [0_u8; 16];
    addr[0] = 0xff;
    addr[1] = 0x02;
    addr[15] = 0x01;
    option.set_ipv6_address(&addr);
    option.set_protocol(0x11);
    option.set_port(30490);

    let data = option.serialize();
    assert_eq!(data.len(), 24);
    assert_eq!(data[1], 0x15);
    assert_eq!(data[2], 0x16);

    let mut decoded = IPv6MulticastOption::new();
    let mut offset = 0_usize;
    assert!(decoded.deserialize(&data, &mut offset));
    assert_eq!(decoded.get_type(), OptionType::IPV6_MULTICAST);
    assert_eq!(decoded.get_protocol(), 0x11);
    assert_eq!(decoded.get_port(), 30490);
    assert_eq!(decoded.get_ipv6_address(), &addr);
}

/// TC_SD_IPV6_MSG_001: REQ_SD_067, REQ_SD_074, REQ_SD_233, REQ_SD_235.
/// SdMessage keeps Types 0x06 and 0x16 instead of skipping them.
#[test]
fn sd_message_preserves_ipv6_options() {
    let mut message = SdMessage::new();
    let mut entry = ServiceEntry::new(EntryType::OFFER_SERVICE);
    entry.set_service_id(0x1234);
    entry.set_index1(0);
    entry.set_num_opts1(2);
    assert!(message.add_entry(entry));

    let mut ep = IPv6EndpointOption::new();
    let mut ep_addr = [0_u8; 16];
    ep_addr[15] = 0x01;
    ep.set_ipv6_address(&ep_addr);
    ep.set_protocol(0x11);
    ep.set_port(30509);
    assert!(message.add_option(ep));

    let mut mc = IPv6MulticastOption::new();
    let mut mc_addr = [0_u8; 16];
    mc_addr[0] = 0xff;
    mc.set_ipv6_address(&mc_addr);
    mc.set_protocol(0x11);
    mc.set_port(30490);
    assert!(message.add_option(mc));

    let wire = message.serialize();
    let mut decoded = SdMessage::new();
    assert!(decoded.deserialize(&wire));
    assert_eq!(decoded.get_options().len(), 2);
    assert!(matches!(decoded.get_options()[0], SdOptionStorage::IPv6Endpoint(_)));
    assert!(matches!(decoded.get_options()[1], SdOptionStorage::IPv6Multicast(_)));
}

#[test]
fn config() {
    let config = SdConfig::default();

    assert_eq!(config.multicast_address, b"239.255.255.251");
    assert_eq!(config.multicast_port, 30490);
    assert_eq!(config.unicast_address, b"127.0.0.1");
    assert_eq!(config.unicast_port, 0);
    assert_eq!(config.initial_delay, Duration::from_millis(100));
    assert_eq!(config.initial_delay_min, Duration::from_millis(0));
    assert_eq!(config.initial_delay_max, Duration::from_millis(100));
    assert_eq!(config.repetition_base, Duration::from_millis(2000));
    assert_eq!(config.cyclic_offer, Duration::from_millis(30000));
}

/// TC_SD_006: REQ_SD_020, REQ_SD_021, REQ_SD_022, REQ_SD_023.
/// Test service entry structure.
#[test]
fn service_entry() {
    let mut entry = ServiceEntry::new(EntryType::OFFER_SERVICE);

    entry.set_service_id(0x1234);
    entry.set_instance_id(0x5678);
    entry.set_major_version(1);
    entry.set_ttl(3600);

    assert_eq!(entry.get_type(), EntryType::OFFER_SERVICE);
    assert_eq!(entry.get_service_id(), 0x1234);
    assert_eq!(entry.get_instance_id(), 0x5678);
    assert_eq!(entry.get_major_version(), 1);
    assert_eq!(entry.get_ttl(), 3600);
}

/// TC_SD_007: REQ_SD_050, REQ_SD_051, REQ_SD_052, REQ_SD_053, REQ_SD_054.
/// Test event group entry structure.
#[test]
fn event_group_entry() {
    let mut entry = EventGroupEntry::new(EntryType::SUBSCRIBE_EVENTGROUP);

    entry.set_service_id(0x1234);
    entry.set_instance_id(0x5678);
    entry.set_eventgroup_id(0x0001);
    entry.set_major_version(1);
    entry.set_ttl(1800);

    assert_eq!(entry.get_type(), EntryType::SUBSCRIBE_EVENTGROUP);
    assert_eq!(entry.get_service_id(), 0x1234);
    assert_eq!(entry.get_instance_id(), 0x5678);
    assert_eq!(entry.get_eventgroup_id(), 0x0001);
    assert_eq!(entry.get_major_version(), 1);
    assert_eq!(entry.get_ttl(), 1800);
}

/// TC_SD_008: REQ_SD_060, REQ_SD_063, REQ_SD_064.
/// Test endpoint option structure.
#[test]
fn endpoint_option() {
    let mut option = IPv4EndpointOption::new();

    option.set_protocol(0x06); // TCP
    option.set_ipv4_address(0xC0A8_0101); // 192.168.1.1
    option.set_port(30500);

    assert_eq!(option.get_type(), OptionType::IPV4_ENDPOINT);
    assert_eq!(option.get_protocol(), 0x06);
    assert_eq!(option.get_ipv4_address(), 0xC0A8_0101);
    assert_eq!(option.get_port(), 30500);
}

/// TC_SD_009: REQ_SD_073.
/// Test IPv4 multicast option structure.
#[test]
fn multicast_option() {
    let mut option = IPv4MulticastOption::new();

    option.set_ipv4_address(0xEFFF_FFFB); // 239.255.255.251
    option.set_port(30490);

    assert_eq!(option.get_type(), OptionType::IPV4_MULTICAST);
    assert_eq!(option.get_ipv4_address(), 0xEFFF_FFFB);
    assert_eq!(option.get_port(), 30490);
}

/// TC_SD_010: REQ_SD_003, REQ_SD_004, REQ_SD_005, REQ_SD_006, REQ_SD_007.
/// Test SD message structure and flags.
#[test]
fn sd_message() {
    let mut message = SdMessage::new();

    assert_eq!(message.get_flags(), 0);
    assert_eq!(message.get_reserved(), 0);
    assert!(!message.is_reboot());
    assert!(!message.is_unicast());

    // Test flag setters
    message.set_reboot(true);
    message.set_unicast(true);

    assert!(message.is_reboot());
    assert!(message.is_unicast());
    assert_eq!(message.get_flags(), 0xC0); // 11000000
}

#[test]
fn sd_message_entries() {
    let mut message = SdMessage::new();

    // Add service entry
    let mut service_entry = ServiceEntry::new(EntryType::OFFER_SERVICE);
    service_entry.set_service_id(0x1234);
    message.add_entry(service_entry);

    assert_eq!(message.get_entries().len(), 1);
    assert_eq!(message.get_entries()[0].as_entry().get_type(), EntryType::OFFER_SERVICE);

    // Add event group entry
    let mut event_entry = EventGroupEntry::new(EntryType::SUBSCRIBE_EVENTGROUP);
    event_entry.set_service_id(0x1234);
    event_entry.set_eventgroup_id(0x0001);
    message.add_entry(event_entry);

    assert_eq!(message.get_entries().len(), 2);
}

#[test]
fn sd_message_options() {
    let mut message = SdMessage::new();

    // Add IPv4 endpoint option
    let mut endpoint_option = IPv4EndpointOption::new();
    endpoint_option.set_ipv4_address(0x7F00_0001); // 127.0.0.1
    endpoint_option.set_port(30500);
    message.add_option(endpoint_option);

    assert_eq!(message.get_options().len(), 1);
    assert_eq!(message.get_options()[0].as_option().get_type(), OptionType::IPV4_ENDPOINT);

    // Add IPv4 multicast option
    let mut multicast_option = IPv4MulticastOption::new();
    multicast_option.set_ipv4_address(0xEFFF_FFFB); // 239.255.255.251
    multicast_option.set_port(30490);
    message.add_option(multicast_option);

    assert_eq!(message.get_options().len(), 2);
}

#[test]
fn subscription() {
    let subscription = EventGroupSubscription::new(0x1234, 0x0001, 0x0001);

    assert_eq!(subscription.service_id, 0x1234);
    assert_eq!(subscription.instance_id, 0x0001);
    assert_eq!(subscription.eventgroup_id, 0x0001);
    assert_eq!(subscription.state, SubscriptionState::REQUESTED);
}

/// Test field initialization safety.
#[test]
fn field_initialization_safety() {
    // Test that all SD message fields are properly initialized
    // This prevents indeterminate values on the wire if constructors change

    // Test ServiceEntry initialization
    let service_entry = ServiceEntry::default();
    assert_eq!(service_entry.get_type(), EntryType::FIND_SERVICE);
    assert_eq!(service_entry.get_ttl(), 0);
    assert_eq!(service_entry.get_index1(), 0);
    assert_eq!(service_entry.get_index2(), 0);
    assert_eq!(service_entry.get_service_id(), 0);
    assert_eq!(service_entry.get_instance_id(), 0);
    assert_eq!(service_entry.get_major_version(), 0);
    assert_eq!(service_entry.get_minor_version(), 0);

    // Test SdMessage initialization
    let message = SdMessage::default();
    assert_eq!(message.get_flags(), 0);
    assert_eq!(message.get_reserved(), 0);
    assert!(message.get_entries().is_empty());
    assert!(message.get_options().is_empty());

    // Test IPv4EndpointOption initialization
    let option = IPv4EndpointOption::default();
    assert_eq!(option.get_type(), OptionType::IPV4_ENDPOINT);
    assert_eq!(option.get_length(), 0);
    assert_eq!(option.get_protocol(), 0);
    assert_eq!(option.get_ipv4_address(), 0);
    assert_eq!(option.get_port(), 0);
}

/// Test result codes.
#[test]
fn sd_results() {
    assert_eq!(SdResult::SUCCESS as i32, 0);
    assert_eq!(SdResult::SERVICE_NOT_FOUND as i32, 1);
    assert_eq!(SdResult::SERVICE_ALREADY_EXISTS as i32, 2);
    assert_eq!(SdResult::NETWORK_ERROR as i32, 3);
    assert_eq!(SdResult::TIMEOUT as i32, 4);
    assert_eq!(SdResult::INVALID_PARAMETERS as i32, 5);
}

// ============================================================================
// Interop / Wire-Format Compliance Tests (Issue #238)
// ============================================================================

/// TC_SD_INTEROP_001: feat_req_someipsd_129.
/// Verify serialized IPv4 Endpoint Option length field is 0x0009 per spec.
///
/// The spec says: "Length field shall cover all bytes of the option except the length
/// field and type field." For IPv4 Endpoint Option that is
/// Reserved(1) + IPv4(4) + Reserved(1) + L4-Proto(1) + Port(2) = 9.
#[test]
fn ipv4_endpoint_option_serializes_length9() {
    let mut option = IPv4EndpointOption::new();
    option.set_ipv4_address_from_string(b"192.168.1.100");
    option.set_port(30509);
    option.set_protocol(0x11);

    let data = option.serialize();
    assert_eq!(data.len(), 12);

    assert_eq!(data[0], 0x00, "Length MSB");
    assert_eq!(data[1], 0x09, "Length LSB — spec mandates 0x0009");
}

/// TC_SD_INTEROP_002: feat_req_someipsd_129.
/// Verify IPv4 address is serialized in network byte order (MSB first).
///
/// For 192.168.1.100 the wire bytes shall be C0 A8 01 64.
#[test]
fn ipv4_endpoint_option_serializes_address_nbo() {
    let mut option = IPv4EndpointOption::new();
    option.set_ipv4_address_from_string(b"192.168.1.100");
    option.set_port(30509);
    option.set_protocol(0x11);

    let data = option.serialize();
    assert!(data.len() >= 8);

    assert_eq!(data[4], 0xC0, "192");
    assert_eq!(data[5], 0xA8, "168");
    assert_eq!(data[6], 0x01, "1");
    assert_eq!(data[7], 0x64, "100");
}

/// TC_SD_INTEROP_003: feat_req_someipsd_129.
/// Deserializing a spec-compliant (length=9) IPv4 Endpoint Option must succeed. This
/// reproduces the vsomeip interop failure from issue #238: opensomeip's bounds check
/// rejected length=9 packets.
#[test]
fn ipv4_endpoint_option_deserializes_spec_compliant_packet() {
    // Hand-crafted spec-compliant IPv4 Endpoint Option for 10.0.3.1:30509/UDP
    #[rustfmt::skip]
    let wire: ByteBuffer = vec![
        0x00, 0x09,              // Length = 9 (spec-correct)
        0x04,                    // Type = IPv4 Endpoint
        0x00,                    // Reserved
        0x0A, 0x00, 0x03, 0x01,  // IPv4 = 10.0.3.1 (NBO)
        0x00,                    // Reserved
        0x11,                    // UDP
        0x77, 0x2D,              // Port = 30509 (NBO)
    ];

    let mut option = IPv4EndpointOption::new();
    let mut offset = 0_usize;
    assert!(
        option.deserialize(&wire, &mut offset),
        "Spec-compliant packet with length=9 must be accepted"
    );

    assert_eq!(option.get_ipv4_address_string(), b"10.0.3.1");
    assert_eq!(option.get_port(), 30509);
    assert_eq!(option.get_protocol(), 0x11);
    assert_eq!(offset, 12);
}

/// TC_SD_INTEROP_004: feat_req_someipsd_129.
/// Full round-trip: serialize then deserialize must preserve all fields and produce
/// spec-compliant wire format.
#[test]
fn ipv4_endpoint_option_spec_compliant_round_trip() {
    let mut original = IPv4EndpointOption::new();
    original.set_ipv4_address_from_string(b"172.16.254.1");
    original.set_port(443);
    original.set_protocol(0x06); // TCP

    let wire = original.serialize();

    // Verify spec-compliant length
    assert_eq!(wire[0], 0x00);
    assert_eq!(wire[1], 0x09);

    // Verify NBO address: 172.16.254.1 = AC 10 FE 01
    assert_eq!(wire[4], 0xAC);
    assert_eq!(wire[5], 0x10);
    assert_eq!(wire[6], 0xFE);
    assert_eq!(wire[7], 0x01);

    let mut deserialized = IPv4EndpointOption::new();
    let mut offset = 0_usize;
    assert!(deserialized.deserialize(&wire, &mut offset));

    assert_eq!(deserialized.get_ipv4_address_string(), b"172.16.254.1");
    assert_eq!(deserialized.get_port(), 443);
    assert_eq!(deserialized.get_protocol(), 0x06);
}

/// TC_SD_INTEROP_005: feat_req_someipsd_129.
/// End-to-end interop test using the exact scenario from issue #238: vsomeip server at
/// 10.10.10.20:30510/UDP sends a spec-compliant OfferService with an
/// IPv4EndpointOption. opensomeip must parse the option and recover the correct address
/// and port.
///
/// Previously, opensomeip would either reject the packet (bug 1: length=9 bounds check)
/// or decode the address as 20.10.10.10 (bug 2: byte order).
#[test]
fn vsomeip_interop_scenario() {
    // Exact wire bytes that vsomeip sends for server at 10.10.10.20:30510/UDP
    // per AUTOSAR SOME/IP-SD wire format
    #[rustfmt::skip]
    let vsomeip_wire: ByteBuffer = vec![
        0x00, 0x09,              // Length = 9 (AUTOSAR-compliant)
        0x04,                    // Type = IPv4 Endpoint (0x04)
        0x00,                    // Reserved
        0x0A, 0x0A, 0x0A, 0x14,  // IPv4 = 10.10.10.20 in NBO
        0x00,                    // Reserved
        0x11,                    // L4-Proto = UDP (0x11)
        0x77, 0x2E,              // Port = 30510 in NBO (0x772E)
    ];

    let mut option = IPv4EndpointOption::new();
    let mut offset = 0_usize;

    // Bug 1 fix: must not reject length=9 packets
    assert!(
        option.deserialize(&vsomeip_wire, &mut offset),
        "vsomeip OfferService with length=9 must be accepted (bug 1 fix)"
    );

    // Bug 2 fix: must decode address as 10.10.10.20, not 20.10.10.10
    assert_eq!(
        option.get_ipv4_address_string(),
        b"10.10.10.20",
        "Address must be decoded correctly from NBO wire bytes (bug 2 fix)"
    );

    assert_eq!(option.get_port(), 30510, "Port must be decoded correctly without double-swap");

    assert_eq!(option.get_protocol(), 0x11);
    assert_eq!(offset, 12);

    // Also verify that opensomeip's serialized output matches what vsomeip
    // would expect (bidirectional interop)
    let mut outgoing = IPv4EndpointOption::new();
    outgoing.set_ipv4_address_from_string(b"10.10.10.20");
    outgoing.set_port(30510);
    outgoing.set_protocol(0x11);

    let serialized = outgoing.serialize();
    assert_eq!(serialized.len(), 12);

    // Must produce identical wire bytes as vsomeip
    assert_eq!(
        serialized, vsomeip_wire,
        "opensomeip must produce spec-compliant wire bytes identical to vsomeip"
    );
}

// ============================================================================
// SD Message Serialization Tests
// ============================================================================

#[test]
fn service_entry_serialization() {
    let mut original = ServiceEntry::new(EntryType::OFFER_SERVICE);
    original.set_service_id(0x1234);
    original.set_instance_id(0x5678);
    original.set_major_version(1);
    original.set_minor_version(42);
    original.set_ttl(3600);

    let serialized = original.serialize();
    // Current implementation produces some bytes
    assert!(!serialized.is_empty());
}

#[test]
fn event_group_entry_serialization() {
    let mut original = EventGroupEntry::new(EntryType::SUBSCRIBE_EVENTGROUP);
    original.set_service_id(0xABCD);
    original.set_instance_id(0x0001);
    original.set_eventgroup_id(0x0010);
    original.set_major_version(2);
    original.set_ttl(1800);

    let serialized = original.serialize();
    assert!(!serialized.is_empty());
}

#[test]
fn ipv4_multicast_option_serialization() {
    let mut original = IPv4MulticastOption::new();
    original.set_ipv4_address(0xEFFF_FFFB); // 239.255.255.251
    original.set_port(30490);

    let serialized = original.serialize();
    assert!(!serialized.is_empty());
}

#[test]
fn sd_message_serialization() {
    let mut original = SdMessage::new();
    original.set_reboot(true);
    original.set_unicast(false);

    let mut entry = ServiceEntry::new(EntryType::OFFER_SERVICE);
    entry.set_service_id(0x1234);
    entry.set_instance_id(0x5678);
    entry.set_major_version(1);
    entry.set_ttl(30);
    original.add_entry(entry);

    let mut option = IPv4EndpointOption::new();
    option.set_ipv4_address_from_string(b"192.168.1.100");
    option.set_port(30509);
    option.set_protocol(0x11);
    original.add_option(option);

    let serialized = original.serialize();
    assert!(!serialized.is_empty());

    // Verify flags are set correctly in first byte
    assert_eq!(serialized[0] & 0x80, 0x80); // Reboot flag
}

// ============================================================================
// SD Helper Function Tests
// ============================================================================

#[test]
fn ipv4_address_conversion() {
    let mut option = IPv4EndpointOption::new();

    // Test various IP addresses
    let test_addresses: [&[u8]; 5] =
        [b"0.0.0.0", b"127.0.0.1", b"192.168.1.100", b"10.0.0.1", b"255.255.255.255"];

    for addr in test_addresses {
        option.set_ipv4_address_from_string(addr);
        assert_eq!(
            option.get_ipv4_address_string(),
            addr,
            "Round-trip failed for: {}",
            addr.escape_ascii()
        );
    }
}

#[test]
fn port_conversion() {
    let mut option = IPv4EndpointOption::new();

    // Test various ports
    let test_ports: Vec<u16> = vec![0, 1, 80, 443, 30490, 30509, 65535];

    for port in test_ports {
        option.set_port(port);
        assert_eq!(option.get_port(), port, "Round-trip failed for port: {port}");
    }
}

// ============================================================================
// SD Deserialization Error Handling Tests
// ============================================================================

/// TC_SD_DESER_001: REQ_SD_001_E01, REQ_SD_010_E01.
/// Test SdMessage deserialization with empty buffer.
#[test]
fn deserialize_empty_buffer() {
    let mut msg = SdMessage::new();
    let empty = ByteBuffer::new();
    assert!(!msg.deserialize(&empty));
}

/// TC_SD_DESER_002: REQ_SD_001_E01, REQ_SD_020_E01.
/// Test SdMessage deserialization with truncated header.
#[test]
fn deserialize_truncated_header() {
    let mut msg = SdMessage::new();
    let short_data: ByteBuffer = vec![0x00, 0x01, 0x02];
    assert!(!msg.deserialize(&short_data));
}

/// TC_SD_DESER_003: REQ_SD_020_E02, REQ_SD_021_E01.
/// Test SdMessage deserialization with invalid length field.
#[test]
fn deserialize_invalid_length() {
    let mut msg = SdMessage::new();
    // 8 bytes of header but length field claims more data than available
    #[rustfmt::skip]
    let data: ByteBuffer = vec![
        0x00, 0x00, 0x00, 0x00,  // flags + reserved
        0x00, 0x00, 0x01, 0x00,  // entries length = 256 (but no data follows)
    ];
    assert!(!msg.deserialize(&data));
}

/// TC_SD_DESER_004: REQ_SD_022_E01, REQ_SD_040_E01.
/// Test ServiceEntry deserialization with insufficient data.
#[test]
fn service_entry_deserialize_truncated() {
    let mut entry = ServiceEntry::default();
    let short_data: ByteBuffer = vec![0x00, 0x01, 0x02];
    let mut offset = 0_usize;
    assert!(!entry.deserialize(&short_data, &mut offset));
}

/// TC_SD_DESER_005: REQ_SD_041_E01, REQ_SD_050_E01.
/// Test EventGroupEntry deserialization with insufficient data.
#[test]
fn event_group_entry_deserialize_truncated() {
    let mut entry = EventGroupEntry::default();
    let short_data: ByteBuffer = vec![0x00, 0x01, 0x02];
    let mut offset = 0_usize;
    assert!(!entry.deserialize(&short_data, &mut offset));
}

/// TC_SD_DESER_006: REQ_SD_052_E01, REQ_SD_060_E01.
/// Test IPv4EndpointOption deserialization with insufficient data.
#[test]
fn ipv4_endpoint_option_deserialize_truncated() {
    let mut option = IPv4EndpointOption::new();
    let short_data: ByteBuffer = vec![0x00, 0x01];
    let mut offset = 0_usize;
    assert!(!option.deserialize(&short_data, &mut offset));
}

/// TC_SD_DESER_007: REQ_SD_061_E01, REQ_SD_062_E01.
/// Test IPv4MulticastOption deserialization with insufficient data.
#[test]
fn multicast_option_deserialize_truncated() {
    let mut option = IPv4MulticastOption::new();
    let short_data: ByteBuffer = vec![0x00];
    let mut offset = 0_usize;
    assert!(!option.deserialize(&short_data, &mut offset));
}

/// TC_SD_DESER_008: REQ_SD_064_E01, REQ_SD_075_E01.
/// Test IPv4EndpointOption with invalid address.
#[test]
fn ipv4_endpoint_invalid_address() {
    let mut option = IPv4EndpointOption::new();

    option.set_ipv4_address_from_string(b"invalid");
    assert_eq!(option.get_ipv4_address(), 0);

    option.set_ipv4_address_from_string(b"256.1.1.1");
    assert_eq!(option.get_ipv4_address(), 0);
}

/// TC_SD_E01: REQ_SD_001_E01, REQ_SD_001_E02.
/// Test SD message with invalid header.
#[test]
fn invalid_sd_message_header() {
    #[rustfmt::skip]
    let raw_sd_msg: ByteBuffer = vec![
        0xFF, 0xFF, 0x81, 0x00,
        0x00, 0x00, 0x00, 0x08,
        0x00, 0x00, 0x00, 0x00,
        0x01, 0x01, 0x00, 0x00,
        0x00, 0x00, 0x00, 0x00,
        0x00, 0x00, 0x00, 0x00,
        0x00, 0x00, 0x00, 0x00,
    ];

    let mut sd_msg = SdMessage::new();
    let result = sd_msg.deserialize(&raw_sd_msg);
    assert!(!result, "Invalid SD message should fail deserialization");
}

/// TC_SD_E02: REQ_SD_010_E01, REQ_SD_010_E02.
/// Test SD with truncated entries array.
#[test]
fn truncated_entries_array() {
    #[rustfmt::skip]
    let truncated: ByteBuffer = vec![
        0xC0, 0x00, 0x00, 0x00,
        0x00, 0x00, 0x00, 0x20,
        0x01, 0x00, 0x00,
    ];

    let mut sd_msg = SdMessage::new();
    let result = sd_msg.deserialize(&truncated);
    assert!(!result, "Truncated entries should fail");
}

/// TC_SD_E03: REQ_SD_030_E01.
/// Test SD offer with zero TTL (StopOffer).
#[test]
fn stop_offer_zero_ttl() {
    let mut entry = ServiceEntry::new(EntryType::OFFER_SERVICE);
    entry.set_service_id(0x1234);
    entry.set_instance_id(0x0001);
    entry.set_major_version(1);
    entry.set_ttl(0);

    assert_eq!(entry.get_ttl(), 0, "TTL=0 indicates StopOffer");
    assert_eq!(entry.get_type(), EntryType::OFFER_SERVICE);
}

/// TC_SD_E04: REQ_SD_050_E01.
/// Test SD FindService with wildcard instance.
#[test]
fn find_service_wildcard() {
    let mut find_entry = ServiceEntry::new(EntryType::FIND_SERVICE);
    find_entry.set_service_id(0x1234);
    find_entry.set_instance_id(0xFFFF);
    find_entry.set_major_version(0xFF);
    find_entry.set_ttl(3);

    assert_eq!(find_entry.get_instance_id(), 0xFFFF);
    assert_eq!(find_entry.get_major_version(), 0xFF);
}

/// TC_SD_E05: REQ_SD_060_E01, REQ_SD_060_E02.
/// Test SD option with invalid length.
#[test]
fn invalid_option_length() {
    #[rustfmt::skip]
    let invalid_option: ByteBuffer = vec![
        0xFF, 0xFF,
        0x04,
        0x00,
        0x00, 0x00, 0x00, 0x00,
        0x00,
        0x11,
        0x00, 0x00,
    ];

    let mut option = IPv4EndpointOption::new();
    let mut offset = 0_usize;
    let result = option.deserialize(&invalid_option, &mut offset);
    assert!(!result, "Invalid option length should fail");
}

/// TC_SD_E07: REQ_SD_080_E01.
/// Test SD message with empty entries array.
#[test]
fn empty_entries_array() {
    let mut sd_msg = SdMessage::new();
    sd_msg.set_flags(0xC0);
    assert_eq!(sd_msg.get_entries().len(), 0);

    let serialized = sd_msg.serialize();
    assert!(!serialized.is_empty());

    let mut deserialized = SdMessage::new();
    let result = deserialized.deserialize(&serialized);
    assert!(result, "Empty entries array is valid");
    assert_eq!(deserialized.get_entries().len(), 0);
}

/// TC_SD_E08: REQ_SD_083_E01.
/// Test SD subscription with TTL overflow.
#[test]
fn subscription_max_ttl() {
    let mut entry = EventGroupEntry::new(EntryType::SUBSCRIBE_EVENTGROUP);
    entry.set_service_id(0x1234);
    entry.set_instance_id(0x0001);
    entry.set_eventgroup_id(0x0001);
    entry.set_ttl(0xFF_FFFF);

    assert_eq!(entry.get_ttl(), 0xFF_FFFF, "Max TTL (24-bit) should be accepted");
}

/// TC_SD_E10: REQ_SD_116_E01, REQ_SD_116_E02.
/// Test SD with malformed option index.
#[test]
fn malformed_option_index() {
    let mut entry = ServiceEntry::new(EntryType::OFFER_SERVICE);
    entry.set_service_id(0x1234);
    entry.set_instance_id(0x0001);
    entry.set_index1(0xFF);
    entry.set_index2(0x0F);

    assert_eq!(entry.get_index1(), 0xFF);
    assert_eq!(entry.get_index2(), 0x0F);
}

/// TC_SD_E11: REQ_SD_119_E01.
/// Test SD with unsupported entry type.
#[test]
fn unsupported_entry_type() {
    // Build a minimal 16-byte SD entry with an unknown type (0xFF)
    let mut unknown_type_data: ByteBuffer = vec![0x00; 16];
    unknown_type_data[0] = 0xFF; // type byte

    let mut entry = ServiceEntry::new(EntryType::FIND_SERVICE);
    let mut offset = 0_usize;
    let ok = entry.deserialize(&unknown_type_data, &mut offset);
    // Deserialization of an unknown type should fail or produce a mismatched type
    if ok {
        assert_ne!(entry.get_type(), EntryType::FIND_SERVICE);
        assert_ne!(entry.get_type(), EntryType::OFFER_SERVICE);
    }
    // Otherwise deserialize correctly rejected unknown entry type
}

// =============================================================================
// Regression tests for spec-compliance bugs
// =============================================================================

/// TC_SD_REG_001.
/// ServiceEntry minor_version must be full 32-bit per SOME/IP-SD spec.
///
/// Regression: minor_version_ was uint8_t, truncating values > 255. Bytes 12-15 of a
/// ServiceEntry carry the 32-bit Minor Version.
#[test]
fn service_entry_minor_version32_bit() {
    let mut entry = ServiceEntry::new(EntryType::OFFER_SERVICE);
    entry.set_service_id(0x1234);
    entry.set_instance_id(0x5678);
    entry.set_major_version(1);
    entry.set_minor_version(0x0001_0002);
    entry.set_ttl(3600);

    let serialized = entry.serialize();
    assert_eq!(serialized.len(), 16);

    // Bytes 12-15 must carry the full 32-bit minor version in big-endian
    assert_eq!(serialized[12], 0x00);
    assert_eq!(serialized[13], 0x01);
    assert_eq!(serialized[14], 0x00);
    assert_eq!(serialized[15], 0x02);

    // Round-trip
    let mut deserialized = ServiceEntry::default();
    let mut offset = 0_usize;
    assert!(deserialized.deserialize(&serialized, &mut offset));
    assert_eq!(deserialized.get_minor_version(), 0x0001_0002);
}

/// TC_SD_REG_002.
/// ServiceEntry minor version 0xFFFFFFFF round-trips correctly.
#[test]
fn service_entry_minor_version_max() {
    let mut entry = ServiceEntry::new(EntryType::OFFER_SERVICE);
    entry.set_service_id(0x1111);
    entry.set_instance_id(0x2222);
    entry.set_major_version(2);
    entry.set_minor_version(0xFFFF_FFFF);
    entry.set_ttl(100);

    let serialized = entry.serialize();
    let mut deserialized = ServiceEntry::default();
    let mut offset = 0_usize;
    assert!(deserialized.deserialize(&serialized, &mut offset));
    assert_eq!(deserialized.get_minor_version(), 0xFFFF_FFFF);
}

/// TC_SD_REG_003.
/// ConfigurationOption length field must include the reserved byte.
///
/// Regression: length was set to config_string_.size(), but per SOME/IP-SD spec the
/// Length field counts everything after Length(2) and Type(1), which includes
/// Reserved(1) + config_data.
#[test]
fn configuration_option_length_includes_reserved() {
    let mut opt = ConfigurationOption::new();
    opt.set_configuration_string(b"test=value");

    let serialized = opt.serialize();
    assert!(serialized.len() >= 4);

    // Length field (bytes 0-1) must be 1 + strlen("test=value") = 11
    let length = (u16::from(serialized[0]) << 8) | u16::from(serialized[1]);
    assert_eq!(length, 1 + 10, "Length must include the reserved byte");

    // Total option size = Length(2) + Type(1) + length_value
    assert_eq!(serialized.len(), 3 + usize::from(length));

    // Round-trip
    let mut deserialized = ConfigurationOption::new();
    let mut offset = 0_usize;
    assert!(deserialized.deserialize(&serialized, &mut offset));
    assert_eq!(deserialized.get_configuration_string(), b"test=value");
}

/// TC_SD_REG_004.
/// ConfigurationOption interop: accept length that includes reserved byte.
///
/// Simulates a spec-compliant external stack that sets
/// length = 1 (reserved) + config_data_len.
#[test]
fn configuration_option_interop_deserialize() {
    // Hand-craft a spec-compliant Configuration Option:
    // Length(2) = 0x0006 (1 reserved + 5 bytes "hello")
    // Type(1)  = 0x01 (CONFIGURATION)
    // Reserved(1) = 0x00
    // Data(5)  = "hello"
    #[rustfmt::skip]
    let wire: ByteBuffer = vec![
        0x00, 0x06,  // Length = 6 (reserved + "hello")
        0x01,        // Type = CONFIGURATION
        0x00,        // Reserved
        b'h', b'e', b'l', b'l', b'o',
    ];

    let mut opt = ConfigurationOption::new();
    let mut offset = 0_usize;
    assert!(opt.deserialize(&wire, &mut offset));
    assert_eq!(opt.get_configuration_string(), b"hello");
    assert_eq!(offset, wire.len());
}

/// TC_SD_REG_005.
/// Unknown option types must be skipped with correct byte count.
///
/// Regression: unknown options were skipped with offset += 4 + length instead of
/// 3 + length, eating 1 extra byte from the next option.
#[test]
fn unknown_option_skip_correct_bytes() {
    let mut sd_msg = SdMessage::new();
    sd_msg.set_flags(0xC0);

    let mut entry = ServiceEntry::new(EntryType::OFFER_SERVICE);
    entry.set_service_id(0x1234);
    entry.set_instance_id(0x0001);
    entry.set_major_version(1);
    entry.set_ttl(3600);
    entry.set_index1(0);
    entry.set_num_opts1(2);
    sd_msg.add_entry(entry);

    let mut ep_opt = IPv4EndpointOption::new();
    ep_opt.set_ipv4_address_from_string(b"192.168.1.100");
    ep_opt.set_protocol(0x11);
    ep_opt.set_port(30501);
    sd_msg.add_option(ep_opt);

    let serialized = sd_msg.serialize();

    // Insert an unknown option (type 0x99) BEFORE the IPv4 endpoint option
    // in the options array. Find the options start.
    // Layout: flags(1) + reserved(3) + entries_len(4) + entries(16) +
    //         options_len(4) + options(...)
    let options_len_offset: usize = 1 + 3 + 4 + 16;
    let options_start: usize = options_len_offset + 4;

    // Build a new message with an unknown option followed by the IPv4 endpoint
    let mut modified = ByteBuffer::new();
    modified.extend_from_slice(&serialized[..options_start]);

    // Unknown option: Length=0x0003 (reserved + 2 data bytes), Type=0x99, Reserved=0x00,
    // Data=0xAA 0xBB
    let unknown_opt: ByteBuffer = vec![0x00, 0x03, 0x99, 0x00, 0xAA, 0xBB];
    modified.extend_from_slice(&unknown_opt);

    // Append the original IPv4 endpoint option
    modified.extend_from_slice(&serialized[options_start..]);

    // Update options array length
    let new_options_len = (modified.len() - options_start) as u32;
    modified[options_len_offset] = ((new_options_len >> 24) & 0xFF) as u8;
    modified[options_len_offset + 1] = ((new_options_len >> 16) & 0xFF) as u8;
    modified[options_len_offset + 2] = ((new_options_len >> 8) & 0xFF) as u8;
    modified[options_len_offset + 3] = (new_options_len & 0xFF) as u8;

    let mut deserialized = SdMessage::new();
    assert!(
        deserialized.deserialize(&modified),
        "Must parse message with unknown option followed by known option"
    );

    // The unknown option should be skipped; the IPv4 endpoint should be parsed
    assert!(!deserialized.get_options().is_empty());
    let ipv4_opt = ipv4_endpoint_option(&deserialized.get_options()[0]);
    assert_eq!(ipv4_opt.get_port(), 30501);
    assert_eq!(ipv4_opt.get_protocol(), 0x11);
}

/// TC_SD_REG_006.
/// Full SD message with 32-bit minor version round-trips.
#[test]
fn full_message_minor_version32_bit_round_trip() {
    let mut sd_msg = SdMessage::new();
    sd_msg.set_flags(0xC0);

    let mut entry = ServiceEntry::new(EntryType::OFFER_SERVICE);
    entry.set_service_id(0xABCD);
    entry.set_instance_id(0x0001);
    entry.set_major_version(3);
    entry.set_minor_version(0x0002_0003);
    entry.set_ttl(7200);
    sd_msg.add_entry(entry);

    let mut opt = IPv4EndpointOption::new();
    opt.set_ipv4_address_from_string(b"10.0.0.1");
    opt.set_protocol(0x06);
    opt.set_port(8080);
    sd_msg.add_option(opt);

    let serialized = sd_msg.serialize();

    let mut deserialized = SdMessage::new();
    assert!(deserialized.deserialize(&serialized));
    assert_eq!(deserialized.get_entries().len(), 1);

    let de = deserialized.get_entries()[0].as_service();
    assert!(de.is_some());
    let de = de.unwrap();
    assert_eq!(de.get_minor_version(), 0x0002_0003);
    assert_eq!(de.get_major_version(), 3);
    assert_eq!(de.get_service_id(), 0xABCD);
}

/// Regression: SdServer::send_service_offer did not call set_minor_version, and
/// SdClient::handle_service_offer hardcoded minor_version = 0. This test verifies that
/// ServiceInstance.minor_version is correctly propagated into the wire-format
/// ServiceEntry and recovered on the client side by constructing the SD message the
/// same way the public path does.
#[test]
fn minor_version_preserved_through_offer_path() {
    let expected_minor: u32 = 0x0003_0007;

    // Construct the SD message as SdServer::send_service_offer would
    let mut entry = ServiceEntry::new(EntryType::OFFER_SERVICE);
    entry.set_service_id(0xBEEF);
    entry.set_instance_id(0x0001);
    entry.set_major_version(2);
    entry.set_minor_version(expected_minor);
    entry.set_ttl(3600);
    entry.set_index1(0);
    entry.set_num_opts1(1);

    let mut sd_msg = SdMessage::new();
    sd_msg.set_flags(0xC0);
    sd_msg.add_entry(entry);

    let mut opt = IPv4EndpointOption::new();
    opt.set_ipv4_address_from_string(b"10.0.0.1");
    opt.set_protocol(0x11);
    opt.set_port(30509);
    sd_msg.add_option(opt);

    // Serialize → wire → deserialize (client path)
    let wire = sd_msg.serialize();
    let mut received = SdMessage::new();
    assert!(received.deserialize(&wire));
    assert_eq!(received.get_entries().len(), 1);

    // Simulate what SdClient::handle_service_offer now does
    let svc = received.get_entries()[0].as_service();
    assert!(svc.is_some());
    let svc = svc.unwrap();

    let mut instance = ServiceInstance::default();
    instance.service_id = svc.get_service_id();
    instance.instance_id = svc.get_instance_id();
    instance.major_version = svc.get_major_version();
    instance.minor_version = svc.get_minor_version();
    instance.ttl_seconds = svc.get_ttl();

    assert_eq!(instance.service_id, 0xBEEF);
    assert_eq!(instance.major_version, 2);
    assert_eq!(
        instance.minor_version, expected_minor,
        "minor_version must survive the OfferService wire path"
    );
    assert_eq!(instance.ttl_seconds, 3600);
}

/// TC_SD_E12: REQ_SD_120_E01.
/// Test SD with zero-length options array.
///
/// In the C++ file this comment stands above the regression tests, away from the case.
#[test]
fn zero_length_options() {
    let mut sd_msg = SdMessage::new();
    sd_msg.set_flags(0xC0);

    let mut entry = ServiceEntry::new(EntryType::FIND_SERVICE);
    entry.set_service_id(0x1234);
    entry.set_instance_id(0xFFFF);
    entry.set_major_version(0xFF);
    entry.set_ttl(3);
    sd_msg.add_entry(entry);

    assert_eq!(sd_msg.get_options().len(), 0, "No options added");

    let serialized = sd_msg.serialize();
    assert!(!serialized.is_empty(), "Serialized message with entries and zero options");

    let mut deserialized = SdMessage::new();
    let result = deserialized.deserialize(&serialized);
    assert!(result, "Zero-options message should round-trip");
    assert_eq!(deserialized.get_options().len(), 0, "Options array should be empty");
    assert_eq!(deserialized.get_entries().len(), 1, "Should have one entry");

    let de = deserialized.get_entries()[0].as_service();
    assert!(de.is_some());
    let de = de.unwrap();
    assert_eq!(de.get_service_id(), 0x1234);
    assert_eq!(de.get_instance_id(), 0xFFFF);
    assert_eq!(de.get_major_version(), 0xFF);
    assert_eq!(de.get_ttl(), 3);
}

// ============================================================================
// SD Session ID Counter Tests (Issue #253)
// ============================================================================

/// TC_SD_SESSION_001: REQ_SD_070, REQ_SD_071.
/// First session ID value is 0x0001.
#[test]
fn session_id_starts_at_one() {
    let mut counter = SdSessionIdCounter::new();
    assert_eq!(counter.next(), 0x0001);
}

/// TC_SD_SESSION_002: REQ_SD_070, REQ_SD_071.
/// Session IDs increment sequentially.
#[test]
fn session_id_increments() {
    let mut counter = SdSessionIdCounter::new();
    assert_eq!(counter.next(), 0x0001);
    assert_eq!(counter.next(), 0x0002);
    assert_eq!(counter.next(), 0x0003);
}

/// TC_SD_SESSION_003: REQ_SD_070, REQ_SD_071.
/// Session ID wraps from 0xFFFF to 0x0001, never emitting 0x0000.
#[test]
fn session_id_wrap_around_skips_zero() {
    let mut counter = SdSessionIdCounter::new();
    // Advance to near wrap-around point
    for _ in 1..0xFFFF_u32 {
        counter.next();
    }
    assert_eq!(counter.next(), 0xFFFF);
    assert_eq!(counter.next(), 0x0001, "Must wrap to 0x0001, never 0x0000");
}

/// TC_SD_SESSION_004: REQ_SD_070, REQ_SD_071.
/// Per-peer unicast session IDs are isolated.
#[test]
fn unicast_session_ids_isolated_per_peer() {
    let mut peer_a = SdSessionIdCounter::new();
    let mut peer_b = SdSessionIdCounter::new();
    assert_eq!(peer_a.next(), 0x0001);
    assert_eq!(peer_a.next(), 0x0002);
    assert_eq!(peer_b.next(), 0x0001, "Peer B should start at 1 independently");

    assert_eq!(peer_a.next(), 0x0003);
    assert_eq!(peer_b.next(), 0x0002);
}

/// TC_SD_SESSION_SHARED: REQ_SD_070, REQ_SD_071.
/// One SdSessionState sequences multicast and per-peer unicast, and wraps like the
/// counter.
#[test]
fn shared_session_state_sequences_and_wraps() {
    let shared = SdSessionState::new();
    let other = SdSessionState::new();
    let mut message = SdMessage::new();

    assert_eq!(shared.stamp_multicast(&mut message), 0x0001);
    assert!(message.get_reboot_flag());
    assert_eq!(other.stamp_multicast(&mut message), 0x0001);
    assert!(message.get_reboot_flag());
    assert_eq!(shared.stamp_multicast(&mut message), 0x0002);

    assert_eq!(shared.stamp_unicast(&mut message, b"10.0.0.1"), 0x0001);
    assert!(message.get_reboot_flag());
    assert_eq!(shared.stamp_unicast(&mut message, b"10.0.0.1"), 0x0002);
    assert_eq!(shared.stamp_unicast(&mut message, b"10.0.0.2"), 0x0001);
    assert_eq!(other.stamp_unicast(&mut message, b"10.0.0.1"), 0x0001);

    let wrapping = SdSessionState::new();
    for _ in 1..0xFFFF_u32 {
        let _ = wrapping.stamp_multicast(&mut message);
    }
    assert_eq!(wrapping.stamp_multicast(&mut message), 0xFFFF);
    assert!(message.get_reboot_flag());
    assert_eq!(wrapping.stamp_multicast(&mut message), 0x0001);
    assert!(!message.get_reboot_flag());
}

/// TC_SD_SESSION_SHARED_ORDER: REQ_SD_070, REQ_SD_071.
/// commit holds one sequence until the datagram is submitted.
///
/// The C++ threads write the ids they got through references; here each thread returns
/// its id when it is joined. The publisher is also handed the message, which the C++
/// one is not.
#[test]
fn shared_commit_keeps_transmit_order() {
    let shared = SdSessionState::new();
    let phase = AtomicI32::new(0);

    let (first_id, second_id) = thread::scope(|scope| {
        let held = scope.spawn(|| {
            let mut message = SdMessage::new();
            shared.commit_multicast(&mut message, |_, _| {
                phase.store(1, Ordering::SeqCst);
                while phase.load(Ordering::SeqCst) == 1 {
                    thread::yield_now();
                }
                true
            })
        });

        while phase.load(Ordering::SeqCst) == 0 {
            thread::yield_now();
        }
        thread::sleep(Duration::from_millis(20));
        assert_eq!(phase.load(Ordering::SeqCst), 1);

        let waiting = scope.spawn(|| {
            let mut message = SdMessage::new();
            shared.commit_multicast(&mut message, |_, _| {
                assert_eq!(phase.load(Ordering::SeqCst), 2);
                true
            })
        });

        thread::sleep(Duration::from_millis(20));
        assert_eq!(phase.load(Ordering::SeqCst), 1);
        phase.store(2, Ordering::SeqCst);
        (held.join().unwrap(), waiting.join().unwrap())
    });
    assert_eq!(first_id, 0x0001);
    assert_eq!(second_id, 0x0002);
}

/// TC_SD_SESSION_005: REQ_SD_070, REQ_SD_071.
/// SdMessage session_id tracking field round-trips.
#[test]
fn sd_message_session_id_accessor() {
    let mut msg = SdMessage::new();
    assert_eq!(msg.get_session_id(), 0);
    msg.set_session_id(42);
    assert_eq!(msg.get_session_id(), 42);
}

/// TC_SD_ADD_ENTRY_RETURNS_BOOL: REQ_SD_030_E01.
/// add_entry/add_option return false when container is at capacity.
#[test]
fn add_entry_returns_bool() {
    let mut message = SdMessage::new();

    let mut entry = ServiceEntry::new(EntryType::OFFER_SERVICE);
    entry.set_service_id(0x1234);
    assert!(message.add_entry(entry));

    let mut option = IPv4EndpointOption::new();
    option.set_ipv4_address(0x7F00_0001);
    option.set_port(30500);
    assert!(message.add_option(option));
}

/// TC_SD_COUNTER_001: REQ_SD_060.
/// EventGroupEntry reserved+counter round-trip on bytes 12-13.
#[test]
fn event_group_entry_counter_round_trip() {
    let mut original = EventGroupEntry::new(EntryType::SUBSCRIBE_EVENTGROUP);
    original.set_service_id(0x1234);
    original.set_instance_id(0x0001);
    original.set_eventgroup_id(0x0002);
    original.set_major_version(1);
    original.set_ttl(1800);
    original.set_reserved_12bit(0xABC);
    original.set_counter(0x0D);

    let data = original.serialize();
    assert_eq!(data.len(), 16);
    assert_eq!(data[12], 0xAB);
    assert_eq!(data[13], 0xCD);

    let mut decoded = EventGroupEntry::default();
    let mut offset = 0_usize;
    assert!(decoded.deserialize(&data, &mut offset));
    assert_eq!(decoded.get_reserved_12bit(), 0xABC);
    assert_eq!(decoded.get_counter(), 0x0D);
    assert_eq!(decoded.get_eventgroup_id(), 0x0002);
}

/// TC_SD_UNKNOWN_ENTRY_001: REQ_SD_200A.
/// Unknown 16-byte entry types are skipped; following Offer is kept.
// The payload is pushed byte by byte, as the C++ builds it.
#[allow(clippy::vec_init_then_push)]
#[test]
fn unknown_entry_type_does_not_drop_offer() {
    let mut offer = ServiceEntry::new(EntryType::OFFER_SERVICE);
    offer.set_service_id(0xBEEF);
    offer.set_instance_id(0x0001);
    offer.set_major_version(1);
    offer.set_minor_version(2);
    offer.set_ttl(30);
    let offer_bytes = offer.serialize();

    let mut payload = ByteBuffer::new();
    payload.push(0xC0);
    payload.push(0);
    payload.push(0);
    payload.push(0);
    payload.push(0);
    payload.push(0);
    payload.push(0);
    payload.push(32);
    payload.extend_from_slice(&offer_bytes);
    for i in 0..16 {
        payload.push(if i == 0 { 0x02 } else { 0x00 });
    }
    payload.push(0);
    payload.push(0);
    payload.push(0);
    payload.push(0);

    let mut msg = SdMessage::new();
    assert!(msg.deserialize(&payload));
    assert_eq!(msg.get_entries().len(), 1);
    let se = msg.get_entries()[0].as_service();
    assert!(se.is_some());
    let se = se.unwrap();
    assert_eq!(se.get_service_id(), 0xBEEF);
    assert_eq!(se.get_ttl(), 30);
}

/// TC_SD_SESSION_REBOOT_001: REQ_SD_070, REQ_SD_071.
/// Reboot flag is true until session wrap 0xFFFF -> 0x0001.
#[test]
fn sd_session_reboot_clears_on_wrap() {
    let mut counter = SdSessionIdCounter::starting_at(0xFFFE);
    assert!(counter.reboot_flag());
    assert_eq!(counter.next(), 0xFFFE);
    assert!(counter.reboot_flag());
    assert_eq!(counter.next(), 0xFFFF);
    assert!(!counter.reboot_flag());
    assert_eq!(counter.next(), 0x0001);
    assert!(!counter.reboot_flag());
}

/// TC_SD_FLAGS_001: REQ_SD_013.
/// Prepared SD TX sets Unicast=1 and Reboot from the session counter.
#[test]
fn sd_message_unicast_flag_default_on_prepared_tx() {
    let mut msg = SdMessage::new();
    let counter = SdSessionIdCounter::new();
    apply_sd_tx_flags(&mut msg, &counter);
    assert!(msg.is_unicast());
    assert!(msg.is_reboot());
    let data = msg.serialize();
    assert!(!data.is_empty());
    assert_eq!(data[0] & 0xC0, 0xC0);

    let mut wrapped = SdSessionIdCounter::starting_at(0xFFFF);
    assert!(wrapped.reboot_flag());
    wrapped.next();
    let mut after_wrap = SdMessage::new();
    apply_sd_tx_flags(&mut after_wrap, &wrapped);
    assert!(after_wrap.is_unicast());
    assert!(!after_wrap.is_reboot());
}

/// TC_SD_INITIAL_WAIT_001: REQ_SD_180.
/// Initial wait override is exact; random picks stay in [min, max].
#[test]
fn initial_wait_override_and_range() {
    let mut override_cfg = SdConfig::default();
    override_cfg.has_initial_delay_override = true;
    override_cfg.initial_delay_override_ms = 42;
    assert_eq!(pick_initial_wait_ms(&override_cfg), 42);

    let mut ranged = SdConfig::default();
    ranged.initial_delay_min = Duration::from_millis(10);
    ranged.initial_delay_max = Duration::from_millis(20);
    ranged.initial_delay = Duration::from_millis(20);
    for _ in 0..20 {
        let v: u32 = pick_initial_wait_ms(&ranged);
        assert!(v >= 10);
        assert!(v <= 20);
    }

    let mut legacy_zero = SdConfig::default();
    legacy_zero.initial_delay = Duration::from_millis(0);
    assert_eq!(pick_initial_wait_ms(&legacy_zero), 0);

    // Override still wins when the configured range would overflow a uint32 span.
    let mut override_full = SdConfig::default();
    override_full.has_initial_delay_override = true;
    override_full.initial_delay_override_ms = 7;
    override_full.initial_delay_min = Duration::from_millis(0);
    override_full.initial_delay_max = Duration::from_millis(0xFFFF_FFFF);
    override_full.initial_delay = override_full.initial_delay_max;
    assert_eq!(pick_initial_wait_ms(&override_full), 7);

    // Legacy initial_delay replaces max before the span is drawn.
    let mut legacy_alias = SdConfig::default();
    legacy_alias.initial_delay_min = Duration::from_millis(15);
    legacy_alias.initial_delay_max = Duration::from_millis(0xFFFF_FFFF);
    legacy_alias.initial_delay = Duration::from_millis(15);
    assert_eq!(pick_initial_wait_ms(&legacy_alias), 15);

    // min 0 and max UINT32_MAX is the inclusive width that used to wrap to 0.
    let mut full_span = SdConfig::default();
    full_span.initial_delay_min = Duration::from_millis(0);
    full_span.initial_delay_max = Duration::from_millis(0xFFFF_FFFF);
    full_span.initial_delay = full_span.initial_delay_max;
    let drawn = u64::from(pick_initial_wait_ms(&full_span));
    assert!(drawn < 0x1_0000_0000);

    // Top-of-uint32 range: span fits in uint32_t and asserts real bounds.
    let mut top_span = SdConfig::default();
    top_span.initial_delay_min = Duration::from_millis(0xFFFF_FFF5); // UINT32_MAX - 10
    top_span.initial_delay_max = Duration::from_millis(0xFFFF_FFFF); // UINT32_MAX
    top_span.initial_delay = top_span.initial_delay_max;
    for _ in 0..20 {
        let v: u32 = pick_initial_wait_ms(&top_span);
        assert!(v >= 0xFFFF_FFF5); // UINT32_MAX - 10
        assert!(u64::from(v) <= 0xFFFF_FFFF); // UINT32_MAX
    }
}

/// TC_SD_REPETITION_INTERVAL_001: REQ_SD_111, REQ_SD_112.
/// Repetition delays follow base * 2^n until the cyclic interval.
#[test]
fn repetition_interval_exponential_then_cyclic() {
    let mut cfg = SdConfig::default();
    cfg.repetition_base = Duration::from_millis(10);
    cfg.repetition_multiplier = 2;
    cfg.repetition_max = Duration::from_millis(10000);
    cfg.cyclic_offer = Duration::from_millis(80);

    assert_eq!(sd_repetition_interval(&cfg, 0), Duration::from_millis(10));
    assert_eq!(sd_repetition_interval(&cfg, 1), Duration::from_millis(20));
    assert_eq!(sd_repetition_interval(&cfg, 2), Duration::from_millis(40));
    assert_eq!(sd_repetition_interval(&cfg, 3), Duration::from_millis(80));
    assert!(!sd_repetition_phase_done(&cfg, 0));
    assert!(!sd_repetition_phase_done(&cfg, 2));
    assert!(sd_repetition_phase_done(&cfg, 3));
}

/// TC_SD_1194_FLAG: REQ_SD_331, feat_req_someipsd_1187, feat_req_someipsd_322.
/// Serialization keeps 0x20 and the Initial Data Requested bit, and clears reserved
/// flags.
#[test]
fn explicit_initial_data_flag_round_trip() {
    let mut message = SdMessage::new();
    message.set_flags(0xFF);
    let mut data = message.serialize();
    assert!(!data.is_empty());
    assert_eq!(data[0], 0xE0);

    message.set_explicit_initial_data_control(false);
    message.set_reboot(true);
    message.set_unicast(true);
    data = message.serialize();
    assert_eq!(data[0], 0xC0);
    assert!(!message.explicit_initial_data_control());

    let mut parsed = SdMessage::new();
    assert!(parsed.deserialize(&data));
    assert!(!parsed.explicit_initial_data_control());
    message.set_explicit_initial_data_control(true);
    data = message.serialize();
    assert!(parsed.deserialize(&data));
    assert!(parsed.explicit_initial_data_control());

    let mut entry = EventGroupEntry::new(EntryType::SUBSCRIBE_EVENTGROUP);
    entry.set_initial_data_requested(true);
    entry.set_counter(0x03);
    let bytes = entry.serialize();
    assert_eq!(bytes.len(), 16);
    assert_eq!(bytes[13] & 0x80, 0x80);
    assert_eq!(bytes[13] & 0x0F, 0x03);

    let mut decoded = EventGroupEntry::default();
    let mut offset = 0_usize;
    assert!(decoded.deserialize(&bytes, &mut offset));
    assert!(decoded.get_initial_data_requested());
    assert_eq!(decoded.get_counter(), 0x03);
    decoded.set_initial_data_requested(false);
    assert!(!decoded.get_initial_data_requested());
    assert_eq!(decoded.get_counter(), 0x03);
    assert_eq!(decoded.get_reserved_12bit() & 0x0008, 0);
}

/// TC_SD_024_WIRE: REQ_SD_122, REQ_SD_236, feat_req_someipsd_1085,
/// feat_req_someipsd_1086, feat_req_someipsd_1087.
/// IPv4 SD Endpoint Option uses type 0x24 and the IPv4 endpoint layout.
#[test]
fn ipv4_sd_endpoint_option_round_trip() {
    let mut option = IPv4SdEndpointOption::new();
    option.set_ipv4_address_from_string(b"192.0.2.10");
    option.set_port(40000);
    option.set_protocol(0x11);

    let data = option.serialize();
    assert_eq!(data.len(), 12);
    assert_eq!(data[0], 0x00);
    assert_eq!(data[1], 0x09);
    assert_eq!(data[2], 0x24);
    assert_eq!(data[3], 0x00);
    assert_eq!(data[4], 192);
    assert_eq!(data[5], 0);
    assert_eq!(data[6], 2);
    assert_eq!(data[7], 10);
    assert_eq!(data[8], 0x00);
    assert_eq!(data[9], 0x11);
    assert_eq!(data[10], 0x9C);
    assert_eq!(data[11], 0x40);

    let mut decoded = IPv4SdEndpointOption::new();
    let mut offset = 0_usize;
    assert!(decoded.deserialize(&data, &mut offset));
    assert_eq!(decoded.get_type(), OptionType::IPV4_SD_ENDPOINT);
    assert_eq!(decoded.get_ipv4_address_string(), b"192.0.2.10");
    assert_eq!(decoded.get_port(), 40000);
    assert_eq!(decoded.get_protocol(), 0x11);
    assert_eq!(offset, data.len());
}

/// TC_SD_024_BADLEN: REQ_SD_236.
/// A 0x24 option whose Length is not 0x0009 is rejected.
#[test]
fn ipv4_sd_endpoint_option_rejects_malformed_length() {
    #[rustfmt::skip]
    let data: ByteBuffer = vec![
        0xC0, 0x00, 0x00, 0x00,
        0x00, 0x00, 0x00, 0x00,
        0x00, 0x00, 0x00, 0x04,
        0x00, 0x08, 0x24, 0x00,
    ];
    let mut message = SdMessage::new();
    assert!(!message.deserialize(&data));
}

/// TC_SD_024_TRUNC: REQ_SD_236.
/// A 0x24 option truncated before its address and port is rejected.
#[test]
fn ipv4_sd_endpoint_option_rejects_truncation() {
    #[rustfmt::skip]
    let data: ByteBuffer = vec![
        0xC0, 0x00, 0x00, 0x00,
        0x00, 0x00, 0x00, 0x00,
        0x00, 0x00, 0x00, 0x04,
        0x00, 0x09, 0x24, 0x00,
    ];
    let mut message = SdMessage::new();
    assert!(!message.deserialize(&data));
}

/// TC_SD_024_PLACE: REQ_SD_343, feat_req_someipsd_1151, feat_req_someipsd_1152,
/// feat_req_someipsd_1114.
/// Only a first-position 0x24 is the SD endpoint, and entries must not reference it.
#[test]
fn ipv4_sd_endpoint_placement_and_entry_reference() {
    let mut endpoint = IPv4EndpointOption::new();
    endpoint.set_ipv4_address_from_string(b"192.0.2.20");
    endpoint.set_port(30509);
    endpoint.set_protocol(0x11);

    let mut second = IPv4SdEndpointOption::new();
    second.set_ipv4_address_from_string(b"192.0.2.30");
    second.set_port(30490);
    second.set_protocol(0x11);

    let mut not_first = SdMessage::new();
    let mut offer = ServiceEntry::new(EntryType::OFFER_SERVICE);
    offer.set_service_id(0x1234);
    offer.set_instance_id(0x0001);
    offer.set_ttl(3);
    offer.set_index1(0);
    offer.set_num_opts1(1);
    assert!(not_first.add_entry(offer));
    assert!(not_first.add_option(endpoint));
    assert!(not_first.add_option(second));
    let encoded = not_first.serialize();
    let mut parsed_not_first = SdMessage::new();
    assert!(parsed_not_first.deserialize(&encoded));
    assert!(parsed_not_first.ipv4_sd_endpoint().is_none());
    assert!(!parsed_not_first.entry_references_ipv4_sd_endpoint(
        parsed_not_first.get_entries().first().unwrap().as_entry()
    ));

    let mut first = IPv4SdEndpointOption::new();
    first.set_ipv4_address_from_string(b"192.0.2.40");
    first.set_port(35555);
    first.set_protocol(0x11);
    let mut ignored = IPv4SdEndpointOption::new();
    ignored.set_ipv4_address_from_string(b"192.0.2.50");
    ignored.set_port(35556);
    ignored.set_protocol(0x11);

    let mut two = SdMessage::new();
    let mut find = ServiceEntry::new(EntryType::FIND_SERVICE);
    find.set_service_id(0x1234);
    find.set_instance_id(0x0001);
    find.set_ttl(3);
    find.set_index1(0);
    find.set_num_opts1(1);
    assert!(two.add_entry(find));
    assert!(two.add_option(first));
    assert!(two.add_option(ignored));
    let mut parsed_two = SdMessage::new();
    assert!(parsed_two.deserialize(&two.serialize()));
    let sd_endpoint = parsed_two.ipv4_sd_endpoint();
    assert!(sd_endpoint.is_some());
    let (address, port) = sd_endpoint.unwrap();
    assert_eq!(address, b"192.0.2.40");
    assert_eq!(port, 35555);
    assert!(
        parsed_two.entry_references_ipv4_sd_endpoint(
            parsed_two.get_entries().first().unwrap().as_entry()
        )
    );

    let mut unreferenced = ServiceEntry::new(EntryType::FIND_SERVICE);
    unreferenced.set_service_id(0x1234);
    unreferenced.set_instance_id(0x0001);
    unreferenced.set_ttl(3);
    unreferenced.set_num_opts1(0);
    let mut clean = SdMessage::new();
    assert!(clean.add_entry(unreferenced));
    let mut only = IPv4SdEndpointOption::new();
    only.set_ipv4_address_from_string(b"192.0.2.40");
    only.set_port(35555);
    only.set_protocol(0x11);
    assert!(clean.add_option(only));
    assert!(
        !clean.entry_references_ipv4_sd_endpoint(clean.get_entries().first().unwrap().as_entry())
    );

    assert!(!sd_reboot_detected(false, false, 1, true, 1));
    assert!(sd_reboot_detected(true, false, 5, true, 1));
    assert!(sd_reboot_detected(true, true, 5, true, 5));
    assert!(sd_reboot_detected(true, true, 5, true, 1));
    assert!(!sd_reboot_detected(true, true, 1, true, 2));
    assert!(!sd_reboot_detected(true, true, 5, false, 1));
}

/// TC_SD_024_SKIP: REQ_SD_343, feat_req_someipsd_1151, feat_req_someipsd_1114.
/// An unsupported option ahead of 0x24 keeps 0x24 from being first.
#[test]
fn ipv4_sd_endpoint_after_skipped_option_is_not_first() {
    let mut sd_opt = IPv4SdEndpointOption::new();
    sd_opt.set_ipv4_address_from_string(b"192.0.2.10");
    sd_opt.set_port(40000);
    sd_opt.set_protocol(0x11);

    let mut offer = ServiceEntry::new(EntryType::OFFER_SERVICE);
    offer.set_service_id(0x1234);
    offer.set_instance_id(0x0001);
    offer.set_major_version(1);
    offer.set_ttl(3);
    offer.set_index1(1);
    offer.set_num_opts1(1);

    let mut built = SdMessage::new();
    built.set_reboot(true);
    built.set_unicast(true);
    assert!(built.add_entry(offer));
    assert!(built.add_option(sd_opt));
    let mut encoded = built.serialize();
    const OPTIONS_LEN_OFFSET: usize = 24;
    const OPTIONS_START: usize = 28;
    assert!(encoded.len() > OPTIONS_START);
    let unknown: ByteBuffer = vec![0x00, 0x01, 0x99, 0x00];
    encoded.splice(OPTIONS_START..OPTIONS_START, unknown.iter().copied());
    let options_len = (u32::from(encoded[OPTIONS_LEN_OFFSET]) << 24)
        | (u32::from(encoded[OPTIONS_LEN_OFFSET + 1]) << 16)
        | (u32::from(encoded[OPTIONS_LEN_OFFSET + 2]) << 8)
        | u32::from(encoded[OPTIONS_LEN_OFFSET + 3]);
    let grown = options_len + unknown.len() as u32;
    encoded[OPTIONS_LEN_OFFSET] = ((grown >> 24) & 0xFF) as u8;
    encoded[OPTIONS_LEN_OFFSET + 1] = ((grown >> 16) & 0xFF) as u8;
    encoded[OPTIONS_LEN_OFFSET + 2] = ((grown >> 8) & 0xFF) as u8;
    encoded[OPTIONS_LEN_OFFSET + 3] = (grown & 0xFF) as u8;

    let mut parsed = SdMessage::new();
    assert!(parsed.deserialize(&encoded));
    assert!(parsed.ipv4_sd_endpoint().is_none());
    assert!(!parsed.get_entries().is_empty());
    assert!(
        parsed.entry_references_ipv4_sd_endpoint(parsed.get_entries().first().unwrap().as_entry())
    );
}

/// TC_SD_024_INDEX16: REQ_SD_343. Satisfies feat_req_someipsd_1114.
/// An entry that names a 0x24 past the first 16 options is still a forbidden reference.
#[test]
fn ipv4_sd_endpoint_reference_past_sixteenth_option() {
    let mut offer = ServiceEntry::new(EntryType::OFFER_SERVICE);
    offer.set_service_id(0x1234);
    offer.set_instance_id(0x0001);
    offer.set_major_version(1);
    offer.set_ttl(3);
    offer.set_index1(16);
    offer.set_num_opts1(1);

    let mut built = SdMessage::new();
    built.set_reboot(true);
    built.set_unicast(true);
    assert!(built.add_entry(offer));
    for _ in 0..17_u8 {
        let mut sd_opt = IPv4SdEndpointOption::new();
        sd_opt.set_ipv4_address_from_string(b"192.0.2.10");
        sd_opt.set_port(40000);
        sd_opt.set_protocol(0x11);
        assert!(built.add_option(sd_opt));
    }

    let mut parsed = SdMessage::new();
    assert!(parsed.deserialize(&built.serialize()));
    assert!(!parsed.get_entries().is_empty());
    assert!(
        parsed.entry_references_ipv4_sd_endpoint(parsed.get_entries().first().unwrap().as_entry())
    );
}

/// TC_SD_024_MCAST: REQ_SD_343, REQ_SD_1084.
/// A multicast address in the first 0x24 does not replace the datagram source.
#[test]
fn ipv4_sd_endpoint_rejects_multicast_address() {
    let mut sd_opt = IPv4SdEndpointOption::new();
    sd_opt.set_ipv4_address_from_string(b"239.1.2.3");
    sd_opt.set_port(30490);
    sd_opt.set_protocol(0x11);

    let mut offer = ServiceEntry::new(EntryType::OFFER_SERVICE);
    offer.set_service_id(0x1234);
    offer.set_instance_id(0x0001);
    offer.set_major_version(1);
    offer.set_ttl(3);

    let mut built = SdMessage::new();
    built.set_reboot(true);
    built.set_unicast(true);
    assert!(built.add_entry(offer));
    assert!(built.add_option(sd_opt));

    let mut parsed = SdMessage::new();
    assert!(parsed.deserialize(&built.serialize()));
    assert!(parsed.ipv4_sd_endpoint().is_none());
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

/// TC_SD_026_WIRE: REQ_SD_123, feat_req_someipsd_1101.
/// IPv6 SD Endpoint Option uses type 0x26 and the IPv6 endpoint layout.
#[test]
fn ipv6_sd_endpoint_option_round_trip() {
    let option = ipv6_sd_endpoint_option(30491);

    let data = option.serialize();
    assert_eq!(data.len(), 24);
    assert_eq!(data[0], 0x00);
    assert_eq!(data[1], 0x15);
    assert_eq!(data[2], 0x26);
    assert_eq!(data[3], 0x00);
    assert_eq!(data[4], 0x20);
    assert_eq!(data[5], 0x01);
    assert_eq!(data[19], 0x10);
    assert_eq!(data[20], 0x00);
    assert_eq!(data[21], 0x11);
    assert_eq!(data[22], 0x77);
    assert_eq!(data[23], 0x1B);

    let mut decoded = IPv6SdEndpointOption::new();
    let mut offset = 0;
    assert!(decoded.deserialize(&data, &mut offset));
    assert_eq!(decoded.get_type(), OptionType::IPV6_SD_ENDPOINT);
    assert_eq!(decoded.get_ipv6_address_string(), IPV6_TEXT_2001_DB8_10);
    assert_eq!(decoded.get_port(), 30491);
    assert_eq!(decoded.get_protocol(), 0x11);
    assert_eq!(offset, data.len());
}

/// TC_SD_026_BADLEN: REQ_SD_123.
/// A 0x26 option whose Length is not 0x0015 is rejected.
#[test]
fn ipv6_sd_endpoint_option_rejects_malformed_length() {
    let valid = ipv6_sd_endpoint_option(30491).serialize();
    assert_eq!(valid.len(), 24);
    let mut wrong = valid.clone();
    wrong[1] = 0x14;

    let mut data = vec![0_u8; 12];
    data[0] = 0xC0;
    data[11] = wrong.len() as u8;
    data.extend_from_slice(&wrong);
    let mut wrong_length = SdMessage::new();
    assert!(!wrong_length.deserialize(&data));

    let mut declared_short = vec![0_u8; 12];
    declared_short[0] = 0xC0;
    declared_short[11] = 4;
    declared_short.extend_from_slice(&valid);
    let mut past_array = SdMessage::new();
    assert!(!past_array.deserialize(&declared_short));
}

/// TC_SD_026_TRUNC: REQ_SD_123.
/// A 0x26 option truncated before its address and port is rejected.
#[test]
fn ipv6_sd_endpoint_option_rejects_truncation() {
    let data = [
        0xC0, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x04, 0x00, 0x15, 0x26,
        0x00,
    ];
    let mut message = SdMessage::new();
    assert!(!message.deserialize(&data));
}

/// TC_SD_026_PLACE: REQ_SD_123, feat_req_someipsd_1100, feat_req_someipsd_1113,
/// feat_req_someipsd_1153, feat_req_someipsd_1154.
/// Only a first-position usable 0x26 is the SD endpoint.
#[test]
fn ipv6_sd_endpoint_placement_and_rejection() {
    let mut endpoint = IPv6EndpointOption::new();
    endpoint.set_ipv6_address(&ipv6_bytes_2001_db8_10());
    endpoint.set_port(30509);
    endpoint.set_protocol(0x11);
    let later = ipv6_sd_endpoint_option(30491);

    let mut not_first = SdMessage::new();
    let mut offer = ServiceEntry::new(EntryType::OFFER_SERVICE);
    offer.set_service_id(0x1234);
    offer.set_instance_id(0x0001);
    offer.set_ttl(3);
    offer.set_index1(0);
    offer.set_num_opts1(1);
    assert!(not_first.add_entry(offer));
    assert!(not_first.add_option(endpoint));
    assert!(not_first.add_option(later));
    let mut parsed_not_first = SdMessage::new();
    assert!(parsed_not_first.deserialize(&not_first.serialize()));
    assert!(parsed_not_first.ipv6_sd_endpoint().is_none());

    let first = ipv6_sd_endpoint_option(30491);
    let ignored = ipv6_sd_endpoint_option(30492);
    let mut two = SdMessage::new();
    let mut find = ServiceEntry::new(EntryType::FIND_SERVICE);
    find.set_service_id(0x1234);
    find.set_instance_id(0x0001);
    find.set_ttl(3);
    find.set_index1(0);
    find.set_num_opts1(1);
    assert!(two.add_entry(find));
    assert!(two.add_option(first));
    assert!(two.add_option(ignored));
    let mut parsed_two = SdMessage::new();
    assert!(parsed_two.deserialize(&two.serialize()));
    let (address, port) = parsed_two.ipv6_sd_endpoint().expect("first 0x26");
    assert_eq!(address, IPV6_TEXT_2001_DB8_10);
    assert_eq!(port, 30491);
    assert!(parsed_two.entry_references_ipv6_sd_endpoint(parsed_two.get_entries()[0].as_entry()));

    let mut multicast = IPv6SdEndpointOption::new();
    let mut multicast_address = [0_u8; 16];
    multicast_address[0] = 0xFF;
    multicast_address[1] = 0x02;
    multicast_address[15] = 0x01;
    multicast.set_ipv6_address(&multicast_address);
    multicast.set_port(30490);
    multicast.set_protocol(0x11);
    let mut multicast_msg = SdMessage::new();
    assert!(multicast_msg.add_option(multicast));
    let mut parsed_multicast = SdMessage::new();
    assert!(parsed_multicast.deserialize(&multicast_msg.serialize()));
    assert!(parsed_multicast.ipv6_sd_endpoint().is_none());

    let mut unspecified = IPv6SdEndpointOption::new();
    unspecified.set_port(30490);
    unspecified.set_protocol(0x11);
    let mut unspecified_msg = SdMessage::new();
    assert!(unspecified_msg.add_option(unspecified));
    let mut parsed_unspecified = SdMessage::new();
    assert!(parsed_unspecified.deserialize(&unspecified_msg.serialize()));
    assert!(parsed_unspecified.ipv6_sd_endpoint().is_none());

    let mut tcp = ipv6_sd_endpoint_option(30490);
    tcp.set_protocol(0x06);
    let mut tcp_msg = SdMessage::new();
    assert!(tcp_msg.add_option(tcp));
    let mut parsed_tcp = SdMessage::new();
    assert!(parsed_tcp.deserialize(&tcp_msg.serialize()));
    assert!(parsed_tcp.ipv6_sd_endpoint().is_none());
}

/// TC_SD_026_PAST_255: REQ_SD_123.
/// A run that starts at index 255 still sees a 0x26 in the next position.
///
/// The C++ skips when its option storage cannot hold 257 options, which only the
/// static backend's cannot.
#[test]
fn ipv6_sd_endpoint_run_past_index255() {
    let mut subscribe = EventGroupEntry::new(EntryType::SUBSCRIBE_EVENTGROUP);
    subscribe.set_service_id(0x1234);
    subscribe.set_instance_id(0x0001);
    subscribe.set_eventgroup_id(0x0001);
    subscribe.set_ttl(3);
    subscribe.set_index1(0);
    subscribe.set_num_opts1(1);
    subscribe.set_index2(255);
    subscribe.set_num_opts2(2);
    let mut message = SdMessage::new();
    message.set_reboot(true);
    assert!(message.add_entry(subscribe));
    let mut endpoint = IPv4EndpointOption::new();
    endpoint.set_ipv4_address_from_string(b"192.0.2.40");
    endpoint.set_port(30509);
    endpoint.set_protocol(0x11);
    assert!(message.add_option(endpoint));
    for _ in 1..256 {
        assert!(message.add_option(ConfigurationOption::new()));
    }
    assert!(message.add_option(ipv6_sd_endpoint_option(30491)));

    let mut parsed = SdMessage::new();
    assert!(parsed.deserialize(&message.serialize()));
    assert!(parsed.entry_references_ipv6_sd_endpoint(parsed.get_entries()[0].as_entry()));
}
