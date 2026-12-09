// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// tests/test_e2e.cpp. Every case there has a counterpart here. Two checks take another
// shape, as a slice has no null pointer: HugeByteAlignedOffsetIsNotImplemented passes
// set_e2e_unprotected_prefix() a null pointer with a size above the cap, and here passes
// a slice of that size; FixedSizeProfile::validate refuses a null e2e_header_bytes(), and
// here refuses a slice too short to hold the bytes it reads.
//
// The profile registry and the basic profile's counters are one per process, and
// GoogleTest runs the cases one after another, so every test here holds TEST_LOCK.

// A binding is default-constructed and then assigned field by field, as the C++ does.
#![allow(clippy::field_reassign_with_default)]

extern crate std;

use alloc::boxed::Box;
use alloc::sync::Arc;
use alloc::vec;
use alloc::vec::Vec;
use std::sync::{Mutex, MutexGuard};

use opensomeip_common::Result;
use opensomeip_someip::{Message, MessageId, MessageType, RequestId, ReturnCode};

use crate::e2e_crc::{
    calculate_crc, calculate_crc8_sae_j1850, calculate_crc16_itu_x25, calculate_crc32,
};
use crate::{
    E2EConfig, E2EHeader, E2EParseOptions, E2EProfile, E2EProfileRegistry, E2EProtection,
    E2EReceiveBinding, E2EReceivePolicy, E2EReceiveStatus, E2EReceiveTable, MAX_E2E_HEADER_SIZE,
    MAX_E2E_PREFIX_SIZE, MAX_E2E_RECEIVE_BINDINGS, check_e2e_layout, e2e_header_wire_index,
    initialize_basic_profile, receive_if_e2e_protected,
};

static TEST_LOCK: Mutex<()> = Mutex::new(());

/// The C++ fixture `E2ETest`: `set_up` is its SetUp and `Drop` its TearDown. It holds
/// `TEST_LOCK` for the length of a test.
struct E2ETest {
    _lock: MutexGuard<'static, ()>,
}

impl E2ETest {
    fn set_up() -> Self {
        let lock = TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        // Initialize basic profile (reference implementation)
        initialize_basic_profile();
        Self { _lock: lock }
    }
}

impl Drop for E2ETest {
    fn drop(&mut self) {
        // Cleanup if needed
    }
}

/// The C++ `Message(MessageId, RequestId)`, whose other arguments default to a request
/// and E_OK.
fn message(service: u16, method: u16, client: u16, session: u16) -> Message {
    Message::with_ids(
        MessageId::new(service, method),
        RequestId::new(client, session),
        MessageType::REQUEST,
        ReturnCode::E_OK,
    )
}

/// TC_E2E_001: REQ_E2E_PLUGIN_005, feat_req_someip_102, feat_req_someip_103.
/// Test E2E header serialization/deserialization.
#[test]
fn header_serialization() {
    let _fixture = E2ETest::set_up();
    let header = E2EHeader::new(0x12345678, 0xABCDEF00, 0x1234, 0x5678);

    let serialized = header.serialize();
    assert_eq!(serialized.len(), E2EHeader::get_header_size());

    let mut deserialized = E2EHeader::default();
    assert!(deserialized.deserialize(&serialized, 0));

    assert_eq!(deserialized.crc, header.crc);
    assert_eq!(deserialized.counter, header.counter);
    assert_eq!(deserialized.data_id, header.data_id);
    assert_eq!(deserialized.freshness_value, header.freshness_value);
}

/// TC_E2E_002: REQ_E2E_PLUGIN_004. Test CRC calculation - SAE-J1850.
#[test]
fn crc8_sae_j1850() {
    let _fixture = E2ETest::set_up();
    let data: Vec<u8> = vec![0x01, 0x02, 0x03, 0x04];
    let crc = calculate_crc8_sae_j1850(&data);

    // CRC should be non-zero for non-empty data
    assert_ne!(crc, 0);

    // Test with empty data
    let empty: Vec<u8> = Vec::new();
    let crc_empty = calculate_crc8_sae_j1850(&empty);
    assert_eq!(crc_empty, 0xFF); // SAE-J1850 init value
}

/// TC_E2E_003: REQ_E2E_PLUGIN_004. Test CRC calculation - ITU-T X.25.
#[test]
fn crc16_itu_x25() {
    let _fixture = E2ETest::set_up();
    let data: Vec<u8> = vec![0x01, 0x02, 0x03, 0x04];
    let crc = calculate_crc16_itu_x25(&data);

    // CRC should be non-zero for non-empty data
    assert_ne!(crc, 0);

    // Test with empty data
    let empty: Vec<u8> = Vec::new();
    let crc_empty = calculate_crc16_itu_x25(&empty);
    assert_eq!(crc_empty, 0xFFFF); // ITU-T X.25 init value
}

// Test CRC calculation - CRC32
#[test]
fn crc32() {
    let _fixture = E2ETest::set_up();
    let data: Vec<u8> = vec![0x01, 0x02, 0x03, 0x04];
    let crc = calculate_crc32(&data);

    // CRC should be non-zero for non-empty data
    assert_ne!(crc, 0);
}

// Test profile registry
#[test]
fn profile_registry() {
    let _fixture = E2ETest::set_up();
    let registry = E2EProfileRegistry::instance();

    // Default profile should be registered
    let default_profile = registry.get_default_profile();
    assert!(default_profile.is_some());
    let default_profile = default_profile.unwrap();
    assert_eq!(default_profile.get_profile_id(), 0);
    assert_eq!(default_profile.get_profile_name(), b"basic".to_vec());
}

// Test E2E protection - protect message
#[test]
fn protect_message() {
    let _fixture = E2ETest::set_up();
    let protection = E2EProtection::new();
    let mut msg = message(0x1234, 0x5678, 0x9ABC, 0xDEF0);
    msg.set_payload(vec![0x01, 0x02, 0x03, 0x04]);

    let mut config = E2EConfig::new(0x1234);
    config.enable_crc = true;
    config.enable_counter = true;
    config.enable_freshness = true;
    config.crc_type = 1; // ITU-T X.25

    let result = protection.protect(&mut msg, &config);
    assert_eq!(result, Result::SUCCESS);
    assert!(msg.has_e2e_header());

    let header_opt = msg.get_e2e_header();
    assert!(header_opt.is_some());
    let header = header_opt.unwrap();
    assert_eq!(header.data_id, 0x1234);
    assert_ne!(header.crc, 0);
    assert_ne!(header.counter, 0);
}

// Test E2E protection - validate message
#[test]
fn validate_message() {
    let _fixture = E2ETest::set_up();
    let protection = E2EProtection::new();
    let mut msg = message(0x1234, 0x5678, 0x9ABC, 0xDEF0);
    msg.set_payload(vec![0x01, 0x02, 0x03, 0x04]);

    let mut config = E2EConfig::new(0x1234);
    config.enable_crc = true;
    config.enable_counter = true;
    config.enable_freshness = true;
    config.crc_type = 1; // ITU-T X.25

    // Protect message
    let mut result = protection.protect(&mut msg, &config);
    assert_eq!(result, Result::SUCCESS);

    // Validate message
    result = protection.validate(&msg, &config);
    assert_eq!(result, Result::SUCCESS);
}

// Test E2E protection - invalid CRC
#[test]
fn invalid_crc() {
    let _fixture = E2ETest::set_up();
    let protection = E2EProtection::new();
    let mut msg = message(0x1234, 0x5678, 0x9ABC, 0xDEF0);
    msg.set_payload(vec![0x01, 0x02, 0x03, 0x04]);

    let mut config = E2EConfig::new(0x1234);
    config.enable_crc = true;
    config.enable_counter = false;
    config.enable_freshness = false;
    config.crc_type = 1; // ITU-T X.25

    // Protect message
    let mut result = protection.protect(&mut msg, &config);
    assert_eq!(result, Result::SUCCESS);

    // Corrupt the CRC
    let header_opt = msg.get_e2e_header();
    assert!(header_opt.is_some());
    let mut corrupted_header = header_opt.unwrap();
    corrupted_header.crc = 0xDEADBEEF;
    msg.set_e2e_header(&corrupted_header);

    // Validation should fail
    result = protection.validate(&msg, &config);
    assert_ne!(result, Result::SUCCESS);
}

// Test E2E protection - wrong data ID
#[test]
fn wrong_data_id() {
    let _fixture = E2ETest::set_up();
    let protection = E2EProtection::new();
    let mut msg = message(0x1234, 0x5678, 0x9ABC, 0xDEF0);
    msg.set_payload(vec![0x01, 0x02, 0x03, 0x04]);

    let mut config = E2EConfig::new(0x1234);
    config.enable_crc = true;
    config.enable_counter = false;
    config.enable_freshness = false;

    // Protect message
    let mut result = protection.protect(&mut msg, &config);
    assert_eq!(result, Result::SUCCESS);

    // Validate with wrong data ID
    let mut wrong_config = E2EConfig::new(0x5678);
    wrong_config.enable_crc = true;
    result = protection.validate(&msg, &wrong_config);
    assert_ne!(result, Result::SUCCESS);
}

// Test message serialization with E2E header
#[test]
fn message_serialization_with_e2e() {
    let _fixture = E2ETest::set_up();
    let mut msg = message(0x1234, 0x5678, 0x9ABC, 0xDEF0);
    msg.set_payload(vec![0x01, 0x02, 0x03, 0x04]);

    let header = E2EHeader::new(0x12345678, 0xABCDEF00, 0x1234, 0x5678);
    msg.set_e2e_header(&header);

    // Serialize
    let serialized = msg.serialize();

    // Deserialize — receiver knows this message carries E2E protection
    let mut deserialized = Message::new();
    assert!(deserialized.deserialize(&serialized, /* expect_e2e= */ true));

    // Check E2E header
    assert!(deserialized.has_e2e_header());
    let header_opt = deserialized.get_e2e_header();
    assert!(header_opt.is_some());
    let decoded = header_opt.unwrap();
    assert_eq!(decoded.crc, header.crc);
    assert_eq!(decoded.counter, header.counter);
    assert_eq!(decoded.data_id, header.data_id);
    assert_eq!(decoded.freshness_value, header.freshness_value);
}

// Test message without E2E header
#[test]
fn message_without_e2e() {
    let _fixture = E2ETest::set_up();
    let mut msg = message(0x1234, 0x5678, 0x9ABC, 0xDEF0);
    msg.set_payload(vec![0x01, 0x02, 0x03, 0x04]);

    assert!(!msg.has_e2e_header());

    let protection = E2EProtection::new();
    assert!(!protection.has_e2e_protection(&msg));
}

// ============================================================================
// E2E CRC — MC/DC and edge cases
//
// calculate_crc has a switch on crc_type:
//   case 0 → SAE-J1850 (8-bit)
//   case 1 → ITU-T X.25 (16-bit)
//   case 2 → CRC32
//   default → 0
// And a guard: if (offset + length > data.size()) return 0
// ============================================================================

/// TC_E2E_CRC_001: REQ_E2E_PLUGIN_004. calculate_crc: out-of-bounds range returns 0.
#[test]
fn crc_out_of_bounds_range() {
    let _fixture = E2ETest::set_up();
    let data: Vec<u8> = vec![0x01, 0x02, 0x03, 0x04];
    let crc = calculate_crc(&data, 2, 5, 0); // offset+length=7 > size=4
    assert!(crc.is_none());
}

/// TC_E2E_CRC_001b: REQ_E2E_PLUGIN_004. calculate_crc: size_t overflow in offset+length
/// is caught.
#[test]
fn crc_overflow_guard() {
    let _fixture = E2ETest::set_up();
    let data: Vec<u8> = vec![0x01, 0x02, 0x03, 0x04];
    let crc = calculate_crc(&data, usize::MAX, 1, 0);
    assert!(crc.is_none());
}

/// TC_E2E_CRC_002: REQ_E2E_PLUGIN_004. calculate_crc: all CRC type branches produce
/// correct dispatch.
#[test]
fn crc_all_type_branches() {
    let _fixture = E2ETest::set_up();
    let data: Vec<u8> = vec![0x01, 0x02, 0x03, 0x04];

    let crc8 = calculate_crc(&data, 0, 4, 0);
    let crc16 = calculate_crc(&data, 0, 4, 1);
    let crc32 = calculate_crc(&data, 0, 4, 2);
    let unk = calculate_crc(&data, 0, 4, 255);

    assert!(crc8.is_some());
    assert!(crc16.is_some());
    assert!(crc32.is_some());
    assert_eq!(crc8.unwrap(), u32::from(calculate_crc8_sae_j1850(&data)));
    assert_eq!(crc16.unwrap(), u32::from(calculate_crc16_itu_x25(&data)));
    assert_eq!(crc32.unwrap(), calculate_crc32(&data));
    assert!(unk.is_none());
}

/// TC_E2E_CRC_003: REQ_E2E_PLUGIN_004. CRC-8 SAE-J1850: deterministic for same input.
#[test]
fn crc8_deterministic() {
    let _fixture = E2ETest::set_up();
    let data: Vec<u8> = vec![0x01, 0x02, 0x03, 0x04];

    let crc_a = calculate_crc8_sae_j1850(&data);
    let crc_b = calculate_crc8_sae_j1850(&data);

    assert_eq!(crc_a, crc_b);
}

/// TC_E2E_CRC_004: REQ_E2E_PLUGIN_004. CRC-16 ITU-T X.25: single-byte input.
#[test]
fn crc16_single_byte() {
    let _fixture = E2ETest::set_up();
    let data: Vec<u8> = vec![0x42];
    let crc = calculate_crc16_itu_x25(&data);
    assert_ne!(crc, 0);
    assert_ne!(crc, 0xFFFF);
}

/// TC_E2E_CRC_005: REQ_E2E_PLUGIN_004. Each CRC type produces a non-zero result for a
/// known payload.
///
/// The payload {0xDE, 0xAD, 0xBE, 0xEF} was verified to produce non-zero results for all
/// three CRC algorithms (SAE-J1850, ITU-T X.25, CRC-32).
#[test]
fn crc_all_types_non_zero_for_known_payload() {
    let _fixture = E2ETest::set_up();
    let data: Vec<u8> = vec![0xDE, 0xAD, 0xBE, 0xEF];

    assert_ne!(calculate_crc8_sae_j1850(&data), 0);
    assert_ne!(calculate_crc16_itu_x25(&data), 0);
    assert_ne!(calculate_crc32(&data), 0);
}

/// TC_E2E_CRC_006: REQ_E2E_PLUGIN_004. calculate_crc with sub-range of data.
#[test]
fn crc_sub_range() {
    let _fixture = E2ETest::set_up();
    let data: Vec<u8> = vec![0xAA, 0xBB, 0xCC, 0xDD, 0xEE, 0xFF];

    let crc_sub = calculate_crc(&data, 2, 2, 0);
    let sub: Vec<u8> = vec![0xCC, 0xDD];
    let crc_direct = u32::from(calculate_crc8_sae_j1850(&sub));
    assert!(crc_sub.is_some());
    assert_eq!(crc_sub.unwrap(), crc_direct);
}

// ============================================================================
// E2E Header deserialization edge cases
// ============================================================================

/// TC_E2E_HDR_001: REQ_E2E_PLUGIN_005. Deserialization fails when buffer is too short.
#[test]
fn header_deserialize_buffer_too_short() {
    let _fixture = E2ETest::set_up();
    let mut header = E2EHeader::default();
    let short_buf: Vec<u8> = vec![0x00; 8];
    assert!(!header.deserialize(&short_buf, 0));
}

/// TC_E2E_HDR_002: REQ_E2E_PLUGIN_005. Deserialization with non-zero offset.
#[test]
fn header_deserialize_with_offset() {
    let _fixture = E2ETest::set_up();
    let original = E2EHeader::new(0xAABBCCDD, 0x11223344, 0x5566, 0x7788);
    let serialized = original.serialize();

    // Prefix with garbage, use offset to skip it
    let mut padded: Vec<u8> = vec![0xFF, 0xFF, 0xFF, 0xFF];
    padded.extend_from_slice(&serialized);

    let mut deserialized = E2EHeader::default();
    assert!(deserialized.deserialize(&padded, 4));
    assert_eq!(deserialized.crc, original.crc);
    assert_eq!(deserialized.counter, original.counter);
    assert_eq!(deserialized.data_id, original.data_id);
    assert_eq!(deserialized.freshness_value, original.freshness_value);
}

/// TC_E2E_HDR_003: REQ_E2E_PLUGIN_005. Deserialization fails when offset puts header past
/// end of buffer.
#[test]
fn header_deserialize_offset_past_end() {
    let _fixture = E2ETest::set_up();
    let mut header = E2EHeader::default();
    let buf: Vec<u8> = vec![0x00; 12];
    assert!(!header.deserialize(&buf, 8)); // offset 8 + header 12 = 20 > 12
}

/// TC_E2E_HDR_004: REQ_E2E_PLUGIN_005. Header is_valid always returns true (profile-level
/// validation).
#[test]
fn header_is_valid() {
    let _fixture = E2ETest::set_up();
    let header = E2EHeader::default();
    assert!(header.is_valid());

    let header2 = E2EHeader::new(0, 0, 0, 0);
    assert!(header2.is_valid());

    let header3 = E2EHeader::new(0xFFFFFFFF, 0xFFFFFFFF, 0xFFFF, 0xFFFF);
    assert!(header3.is_valid());
}

/// TC_E2E_HDR_005: REQ_E2E_PLUGIN_005. Header size is exactly 12 bytes.
#[test]
fn header_size() {
    let _fixture = E2ETest::set_up();
    assert_eq!(E2EHeader::get_header_size(), 12);
}

/// TC_E2E_HDR_006: REQ_E2E_PLUGIN_005. Serialization round-trip preserves all field
/// boundary values.
#[test]
fn header_round_trip_boundary_values() {
    let _fixture = E2ETest::set_up();
    let zero = E2EHeader::new(0, 0, 0, 0);
    let max_vals = E2EHeader::new(0xFFFFFFFF, 0xFFFFFFFF, 0xFFFF, 0xFFFF);

    let ser_zero = zero.serialize();
    let ser_max = max_vals.serialize();
    assert_eq!(ser_zero.len(), 12);
    assert_eq!(ser_max.len(), 12);

    let mut deser_zero = E2EHeader::default();
    let mut deser_max = E2EHeader::default();
    assert!(deser_zero.deserialize(&ser_zero, 0));
    assert!(deser_max.deserialize(&ser_max, 0));

    assert_eq!(deser_zero.crc, 0);
    assert_eq!(deser_zero.counter, 0);
    assert_eq!(deser_zero.data_id, 0);
    assert_eq!(deser_zero.freshness_value, 0);

    assert_eq!(deser_max.crc, 0xFFFFFFFF);
    assert_eq!(deser_max.counter, 0xFFFFFFFF);
    assert_eq!(deser_max.data_id, 0xFFFF);
    assert_eq!(deser_max.freshness_value, 0xFFFF);
}

// ============================================================================
// E2E Protection — MC/DC for counter validation
//
// BasicE2EProfile::validate has these decisions for counter:
//   D1: last_counter == 0  (first message)
//   D2: header.counter >= 1 && header.counter <= max_counter_value
//   D3: header.counter == last_counter  (same message)
//   D4: header.counter > last_counter  (monotonic increase)
//   D5: last_counter > max_counter_value - 10  (near rollover)
//   D6: header.counter >= 1 && header.counter <= 10  (valid rollover)
//
// And for CRC type masking:
//   crc_type == 0 → mask 0xFF
//   crc_type == 1 → mask 0xFFFF
//   else → 32-bit compare
// ============================================================================

/// TC_E2E_MCDC_001: REQ_E2E_PLUGIN_001, REQ_E2E_PLUGIN_004. E2E protect/validate with CRC
/// type 0 (SAE-J1850, 8-bit).
#[test]
fn protect_validate_crc_type0() {
    let _fixture = E2ETest::set_up();
    let protection = E2EProtection::new();
    let mut msg = message(0x1234, 0x5678, 0x9ABC, 0xDEF0);
    msg.set_payload(vec![0x01, 0x02, 0x03, 0x04]);

    let mut config = E2EConfig::new(0xAAAA);
    config.enable_crc = true;
    config.enable_counter = false;
    config.enable_freshness = false;
    config.crc_type = 0; // SAE-J1850

    assert_eq!(protection.protect(&mut msg, &config), Result::SUCCESS);
    assert_eq!(protection.validate(&msg, &config), Result::SUCCESS);
}

/// TC_E2E_MCDC_002: REQ_E2E_PLUGIN_001, REQ_E2E_PLUGIN_004. E2E protect/validate with CRC
/// type 2 (CRC-32).
#[test]
fn protect_validate_crc_type2() {
    let _fixture = E2ETest::set_up();
    let protection = E2EProtection::new();
    let mut msg = message(0x1234, 0x5678, 0x9ABC, 0xDEF0);
    msg.set_payload(vec![0x01, 0x02, 0x03, 0x04]);

    let mut config = E2EConfig::new(0xBBBB);
    config.enable_crc = true;
    config.enable_counter = false;
    config.enable_freshness = false;
    config.crc_type = 2; // CRC-32

    assert_eq!(protection.protect(&mut msg, &config), Result::SUCCESS);
    assert_eq!(protection.validate(&msg, &config), Result::SUCCESS);
}

/// TC_E2E_MCDC_003: REQ_E2E_PLUGIN_001. MC/DC: counter only, no CRC, no freshness —
/// isolate counter logic.
///
/// D1: first message (last_counter==0) → counter_valid depends on D2
/// D2: header.counter >= 1 && header.counter <= max → accept
#[test]
fn counter_only_first_message_valid_counter() {
    let _fixture = E2ETest::set_up();
    let protection = E2EProtection::new();
    let mut msg = message(0x1234, 0x5678, 0x9ABC, 0xDEF0);
    msg.set_payload(vec![0x01, 0x02]);

    let mut config = E2EConfig::new(0x1111);
    config.enable_crc = false;
    config.enable_counter = true;
    config.enable_freshness = false;
    config.max_counter_value = 100;

    assert_eq!(protection.protect(&mut msg, &config), Result::SUCCESS);
    assert_eq!(protection.validate(&msg, &config), Result::SUCCESS);
}

/// TC_E2E_MCDC_004: REQ_E2E_PLUGIN_001. MC/DC: monotonically increasing counters are
/// accepted (D4 path).
#[test]
fn counter_only_monotonic_increase() {
    let _fixture = E2ETest::set_up();
    let protection = E2EProtection::new();

    let mut config = E2EConfig::new(0x2222);
    config.enable_crc = false;
    config.enable_counter = true;
    config.enable_freshness = false;
    config.max_counter_value = 1000;

    for i in 0..5 {
        let mut msg = message(0x1234, 0x5678, 0x9ABC, 0xDEF0);
        msg.set_payload(vec![0x01, 0x02]);

        assert_eq!(protection.protect(&mut msg, &config), Result::SUCCESS);
        assert_eq!(
            protection.validate(&msg, &config),
            Result::SUCCESS,
            "Message {i} should validate with increasing counter"
        );
    }
}

/// TC_E2E_MCDC_005: REQ_E2E_PLUGIN_001. MC/DC for enable_crc=F, enable_counter=F,
/// enable_freshness=F. All feature guards are false → only data_id checked.
#[test]
fn all_features_disabled() {
    let _fixture = E2ETest::set_up();
    let protection = E2EProtection::new();
    let mut msg = message(0x1234, 0x5678, 0x9ABC, 0xDEF0);
    msg.set_payload(vec![0x01, 0x02]);

    let mut config = E2EConfig::new(0x3333);
    config.enable_crc = false;
    config.enable_counter = false;
    config.enable_freshness = false;

    assert_eq!(protection.protect(&mut msg, &config), Result::SUCCESS);
    assert_eq!(protection.validate(&msg, &config), Result::SUCCESS);
}

/// TC_E2E_MCDC_006: REQ_E2E_PLUGIN_001. MC/DC: validate fails when no E2E header is
/// present.
#[test]
fn validate_no_header() {
    let _fixture = E2ETest::set_up();
    let protection = E2EProtection::new();
    let mut msg = message(0x1234, 0x5678, 0x9ABC, 0xDEF0);
    msg.set_payload(vec![0x01, 0x02]);

    let mut config = E2EConfig::new(0x4444);
    config.enable_crc = false;
    config.enable_counter = false;
    config.enable_freshness = false;

    let result = protection.validate(&msg, &config);
    assert_eq!(result, Result::INVALID_ARGUMENT);
}

/// TC_E2E_MCDC_007: REQ_E2E_PLUGIN_001. MC/DC: CRC corruption with 8-bit CRC type — masked
/// comparison.
#[test]
fn crc_type0_corruption() {
    let _fixture = E2ETest::set_up();
    let protection = E2EProtection::new();
    let mut msg = message(0x1234, 0x5678, 0x9ABC, 0xDEF0);
    msg.set_payload(vec![0x01, 0x02, 0x03, 0x04]);

    let mut config = E2EConfig::new(0x5555);
    config.enable_crc = true;
    config.enable_counter = false;
    config.enable_freshness = false;
    config.crc_type = 0;

    assert_eq!(protection.protect(&mut msg, &config), Result::SUCCESS);

    let header_opt = msg.get_e2e_header();
    assert!(header_opt.is_some());
    let mut header = header_opt.unwrap();
    header.crc ^= 0x01; // Flip one bit in the 8-bit CRC
    msg.set_e2e_header(&header);

    assert_eq!(protection.validate(&msg, &config), Result::INVALID_ARGUMENT);
}

/// TC_E2E_MCDC_008: REQ_E2E_PLUGIN_001. extract_header returns the E2E header when
/// present.
#[test]
fn extract_header() {
    let _fixture = E2ETest::set_up();
    let protection = E2EProtection::new();
    let mut msg = message(0x1234, 0x5678, 0x9ABC, 0xDEF0);
    msg.set_payload(vec![0x01, 0x02]);

    let mut config = E2EConfig::new(0x6666);
    config.enable_crc = true;
    config.enable_counter = true;
    config.enable_freshness = true;

    assert_eq!(protection.protect(&mut msg, &config), Result::SUCCESS);

    let extracted = protection.extract_header(&msg);
    assert!(extracted.is_some());
    let extracted = extracted.unwrap();
    assert_eq!(extracted.data_id, 0x6666);
    assert_ne!(extracted.counter, 0);
}

/// TC_E2E_MCDC_009: REQ_E2E_PLUGIN_001. extract_header returns empty when no E2E header.
#[test]
fn extract_header_no_header() {
    let _fixture = E2ETest::set_up();
    let protection = E2EProtection::new();
    let mut msg = message(0x1234, 0x5678, 0x9ABC, 0xDEF0);
    msg.set_payload(vec![0x01, 0x02]);

    let extracted = protection.extract_header(&msg);
    assert!(extracted.is_none());
}

/// TC_E2E_MCDC_010: REQ_E2E_PLUGIN_004. Profile registry: default profile has expected
/// identity.
#[test]
fn profile_registry_default_profile() {
    let _fixture = E2ETest::set_up();
    let registry = E2EProfileRegistry::instance();
    let profile = registry.get_default_profile();

    assert!(profile.is_some());
    let profile = profile.unwrap();
    assert_eq!(profile.get_profile_id(), 0);
    assert_eq!(profile.get_profile_name(), b"basic".to_vec());
    assert_eq!(profile.get_header_size(), E2EHeader::get_header_size());
}

/// TC_E2E_MCDC_011: REQ_E2E_PLUGIN_004. Profile lookup by name matches lookup by ID.
#[test]
fn profile_registry_lookup_by_name() {
    let _fixture = E2ETest::set_up();
    let registry = E2EProfileRegistry::instance();
    let by_id = registry.get_profile(0);
    let by_name = registry.get_profile_by_name(b"basic");

    assert!(by_id.is_some());
    assert!(by_name.is_some());
    assert!(Arc::ptr_eq(&by_id.unwrap(), &by_name.unwrap()));
}

/// TC_E2E_MCDC_012: REQ_E2E_PLUGIN_004. Profile lookup returns nullptr for unknown
/// profile.
#[test]
fn profile_registry_unknown_profile() {
    let _fixture = E2ETest::set_up();
    let registry = E2EProfileRegistry::instance();
    assert!(registry.get_profile(999).is_none());
    assert!(registry.get_profile_by_name(b"nonexistent").is_none());
}

// =============================================================================
// Regression tests for spec-compliance bugs
// =============================================================================

/// TC_E2E_REG_001. E2EConfig default profile_name must match BasicE2EProfile's name.
///
/// Regression: E2EConfig defaulted profile_name to "standard" but the registered basic
/// profile reports its name as "basic", causing name-based lookup to silently fail.
#[test]
fn default_config_profile_name_matches_registered() {
    let _fixture = E2ETest::set_up();
    let config = E2EConfig::default();
    assert_eq!(
        config.profile_name,
        b"basic".to_vec(),
        "Default profile_name must match BasicE2EProfile::get_profile_name()"
    );

    let registry = E2EProfileRegistry::instance();
    let profile = registry.get_profile_by_name(&config.profile_name);
    assert!(profile.is_some(), "Default profile_name must resolve to a registered profile");
}

/// TC_E2E_REG_002. E2E protect + validate via name-based profile lookup.
///
/// Sets profile_id to a value not in the registry so that the ID lookup fails and the
/// name-based fallback is exercised. This ensures the default profile_name ("basic")
/// actually resolves to the registered BasicE2EProfile.
#[test]
fn protect_validate_via_name_lookup() {
    let _fixture = E2ETest::set_up();
    let mut msg = message(0x1234, 0x5678, 0x0001, 0x0001);
    msg.set_payload(vec![0x01, 0x02, 0x03, 0x04]);

    let mut config = E2EConfig::new(0x1234);
    config.profile_id = 9999; // Force ID lookup to fail

    let protection = E2EProtection::new();

    let mut result = protection.protect(&mut msg, &config);
    assert_eq!(
        result,
        Result::SUCCESS,
        "Name-based lookup for \"basic\" must succeed when ID lookup fails"
    );
    assert!(msg.has_e2e_header());

    let wire = msg.serialize();
    let mut received = Message::new();
    assert!(received.deserialize(&wire, true));

    result = protection.validate(&received, &config);
    assert_eq!(result, Result::SUCCESS);
}

/// TC_E2E_REG_003. E2E header ser/des preserves all fields across serialize→deserialize.
#[test]
fn header_fields_preserved_across_wire() {
    let _fixture = E2ETest::set_up();
    let header = E2EHeader::new(0xDEADBEEF, 42, 0x1234, 0x5678);
    let wire = header.serialize();
    assert_eq!(wire.len(), E2EHeader::get_header_size());

    let mut decoded = E2EHeader::default();
    assert!(decoded.deserialize(&wire, 0));
    assert_eq!(decoded.crc, 0xDEADBEEF);
    assert_eq!(decoded.counter, 42);
    assert_eq!(decoded.data_id, 0x1234);
    assert_eq!(decoded.freshness_value, 0x5678);
}

/// TC_E2E_OFFSET_001: REQ_E2E_PLUGIN_005, feat_req_someip_102. Default offset is 64 bits
/// from the Length-covered region.
#[test]
fn default_config_offset_is64_bits() {
    let _fixture = E2ETest::set_up();
    let config = E2EConfig::default();
    assert_eq!(config.offset_bits, E2EConfig::DEFAULT_OFFSET_BITS);
    assert_eq!(E2EConfig::DEFAULT_OFFSET_BITS, 64);
}

/// TC_E2E_OFFSET_001b: REQ_E2E_PLUGIN_005, feat_req_someip_102. Default 64-bit offset
/// places the E2E header immediately after Return Code.
#[test]
fn default_offset_places_header_after_return_code() {
    let _fixture = E2ETest::set_up();
    let protection = E2EProtection::new();
    let mut msg = message(0x1234, 0x5678, 0x0001, 0x0001);
    msg.set_payload(vec![0xAA, 0xBB]);

    let config = E2EConfig::new(0x1234);
    assert_eq!(protection.protect(&mut msg, &config), Result::SUCCESS);

    let wire = msg.serialize();
    let someip_header_size = Message::get_header_size();
    let e2e_header_size = E2EHeader::get_header_size();
    assert!(wire.len() >= someip_header_size + e2e_header_size + 2);

    let mut header = E2EHeader::default();
    assert!(header.deserialize(&wire, someip_header_size));
    assert_eq!(header.data_id, 0x1234);
    assert_eq!(wire[someip_header_size + e2e_header_size], 0xAA);
    assert_eq!(wire[someip_header_size + e2e_header_size + 1], 0xBB);
}

/// TC_E2E_OFFSET_002: REQ_E2E_PLUGIN_005, feat_req_someip_102. Offset that overlaps the
/// SOME/IP header or is not byte-aligned is INVALID_ARGUMENT.
#[test]
fn protect_and_validate_reject_illegal_offset() {
    let _fixture = E2ETest::set_up();
    let protection = E2EProtection::new();
    let mut msg = message(0x1234, 0x5678, 0x0001, 0x0001);
    msg.set_payload(vec![0x01, 0x02, 0x03, 0x04]);

    let good = E2EConfig::new(0x1234);
    assert_eq!(protection.protect(&mut msg, &good), Result::SUCCESS);

    let mut overlap = E2EConfig::new(0x1234);
    overlap.offset_bits = 8; // former unused default (bytes); overlaps Request ID
    assert_eq!(protection.protect(&mut msg, &overlap), Result::INVALID_ARGUMENT);
    assert_eq!(protection.validate(&msg, &overlap), Result::INVALID_ARGUMENT);

    let mut unaligned = E2EConfig::new(0x1234);
    unaligned.offset_bits = 72; // 9 bytes; not a multiple of 8
    assert_eq!(protection.protect(&mut msg, &unaligned), Result::INVALID_ARGUMENT);
    assert_eq!(protection.validate(&msg, &unaligned), Result::INVALID_ARGUMENT);

    assert_eq!(protection.validate(&msg, &good), Result::SUCCESS);
    assert!(msg.has_e2e_header());
}

struct OversizedHeaderProfile;

impl E2EProfile for OversizedHeaderProfile {
    fn protect(&self, _msg: &mut Message, _config: &E2EConfig) -> Result {
        Result::SUCCESS
    }
    fn validate(&self, _msg: &Message, _config: &E2EConfig) -> Result {
        Result::SUCCESS
    }
    fn get_header_size(&self) -> usize {
        MAX_E2E_HEADER_SIZE + 1
    }
    fn get_profile_name(&self) -> Vec<u8> {
        b"oversized".to_vec()
    }
    fn get_profile_id(&self) -> u32 {
        0xE2E0FF01
    }
}

struct FixedSizeProfile {
    header_size: usize,
    id: u32,
    name: Vec<u8>,
}

impl FixedSizeProfile {
    fn new(header_size: usize, id: u32, name: &str) -> Self {
        Self { header_size, id, name: name.as_bytes().to_vec() }
    }
}

impl E2EProfile for FixedSizeProfile {
    fn protect(&self, msg: &mut Message, config: &E2EConfig) -> Result {
        let expected_prefix = match check_e2e_layout(config.offset_bits, self.header_size) {
            Ok(expected_prefix) => expected_prefix,
            Err(layout) => return layout,
        };
        if msg.e2e_unprotected_prefix_size() != expected_prefix {
            return Result::INVALID_ARGUMENT;
        }
        let mut raw = [0_u8; MAX_E2E_HEADER_SIZE];
        raw[0] = 0xA5;
        raw[1] = (config.data_id & 0xFF) as u8;
        for (i, byte) in raw.iter_mut().enumerate().take(self.header_size).skip(2) {
            *byte = i as u8;
        }
        let prefix = msg.e2e_unprotected_prefix().to_vec();
        msg.set_e2e_profile_bytes(config.offset_bits, &raw[..self.header_size], &prefix)
    }

    fn validate(&self, msg: &Message, config: &E2EConfig) -> Result {
        if msg.e2e_header_size() != self.header_size || msg.e2e_offset_bits() != config.offset_bits
        {
            return Result::INVALID_ARGUMENT;
        }
        let bytes = msg.e2e_header_bytes();
        if bytes.len() < 2 || bytes[0] != 0xA5 || bytes[1] != (config.data_id & 0xFF) as u8 {
            return Result::INVALID_ARGUMENT;
        }
        Result::SUCCESS
    }

    fn get_header_size(&self) -> usize {
        self.header_size
    }
    fn get_profile_name(&self) -> Vec<u8> {
        self.name.clone()
    }
    fn get_profile_id(&self) -> u32 {
        self.id
    }
}

/// TC_E2E_OFFSET_003: REQ_E2E_PLUGIN_005, feat_req_someip_103. A profile header larger
/// than SOMEIP_MAX_E2E_HEADER_SIZE returns NOT_IMPLEMENTED.
#[test]
fn protect_and_validate_reject_non_standard_header_size() {
    let _fixture = E2ETest::set_up();
    const K_PROFILE_ID: u32 = 0xE2E0FF01;
    let registry = E2EProfileRegistry::instance();
    registry.unregister_profile(K_PROFILE_ID);
    assert!(registry.register_profile(Box::new(OversizedHeaderProfile)));

    let protection = E2EProtection::new();
    let mut msg = message(0x1234, 0x5678, 0x0001, 0x0001);
    msg.set_payload(vec![0x01]);

    let mut config = E2EConfig::new(0x1234);
    config.profile_id = K_PROFILE_ID;
    config.profile_name = b"oversized".to_vec();

    assert_eq!(protection.protect(&mut msg, &config), Result::NOT_IMPLEMENTED);
    assert_eq!(protection.validate(&msg, &config), Result::NOT_IMPLEMENTED);

    let mut by_name = E2EConfig::new(0x1234);
    by_name.profile_name = b"oversized".to_vec();
    assert_eq!(protection.protect(&mut msg, &by_name), Result::NOT_IMPLEMENTED);
    assert_eq!(protection.validate(&msg, &by_name), Result::NOT_IMPLEMENTED);

    // Unregistered ID must still fall through to a registered name. Exclusive
    // ID-or-name lookup would skip "oversized" and silently protect with the
    // default 12-byte profile instead.
    let mut unregistered_id = E2EConfig::new(0x1234);
    unregistered_id.profile_id = 9999;
    unregistered_id.profile_name = b"oversized".to_vec();
    assert_eq!(protection.protect(&mut msg, &unregistered_id), Result::NOT_IMPLEMENTED);
    assert_eq!(protection.validate(&msg, &unregistered_id), Result::NOT_IMPLEMENTED);

    assert!(registry.unregister_profile(K_PROFILE_ID));
}

/// TC_E2E_RX_001: REQ_E2E_RECEIVE_001. Receive bindings are bounded and the default layout
/// is stripped before delivery.
#[test]
fn receive_table_rejects_capacity_and_strips_default_header() {
    let _fixture = E2ETest::set_up();
    let mut table = E2EReceiveTable::new();
    let mut bad = E2EReceiveBinding::default();
    bad.service_id = 0;
    bad.method_id = 1;
    assert_eq!(table.add(&bad), Result::INVALID_ARGUMENT);

    let mut binding = E2EReceiveBinding::default();
    binding.service_id = 0x1234;
    binding.method_id = 0x0007;
    binding.data_id = 0x0100;
    binding.policy = E2EReceivePolicy::STACK_MANAGED;
    binding.enable_freshness = false;
    for i in 0..MAX_E2E_RECEIVE_BINDINGS {
        binding.method_id = (i + 1) as u16;
        assert_eq!(table.add(&binding), Result::SUCCESS);
    }
    binding.method_id = 0x00FF;
    assert_eq!(table.add(&binding), Result::RESOURCE_EXHAUSTED);

    let mut one = E2EReceiveTable::new();
    binding.method_id = 0x0007;
    binding.data_id = 0x0100;
    assert_eq!(one.add(&binding), Result::SUCCESS);
    assert_eq!(one.add(&binding), Result::INVALID_ARGUMENT);

    let mut original = Message::with_ids(
        MessageId::new(0x1234, 0x0007),
        RequestId::new(0x0001, 0x0001),
        MessageType::REQUEST,
        ReturnCode::E_OK,
    );
    let payload: Vec<u8> = vec![0x11, 0x22, 0x33];
    original.set_payload(payload.clone());
    let mut config = E2EConfig::new(0x0100);
    config.enable_freshness = false;
    let protection = E2EProtection::new();
    assert_eq!(protection.protect(&mut original, &config), Result::SUCCESS);
    let mut wire = original.serialize();

    let mut received = Message::new();
    let mut outcome = receive_if_e2e_protected(&one, &wire, &mut received);
    assert_eq!(outcome.status, E2EReceiveStatus::ACCEPTED);
    assert_eq!(*received.get_payload(), payload);
    assert!(received.has_e2e_header());
    assert!(received.get_e2e_header().is_some());
    assert_eq!(protection.validate(&received, &config), Result::SUCCESS);

    let last = wire.len() - 1;
    wire[last] ^= 0xFF;
    let mut corrupted = Message::new();
    outcome = receive_if_e2e_protected(&one, &wire, &mut corrupted);
    assert_eq!(outcome.status, E2EReceiveStatus::REJECTED);
    assert!(outcome.integrity_failure);
    assert_eq!(outcome.result, Result::INVALID_ARGUMENT);

    let mut app = E2EReceiveTable::new();
    binding.policy = E2EReceivePolicy::APPLICATION_MANAGED;
    assert_eq!(app.add(&binding), Result::SUCCESS);
    let mut app_wire = original.serialize();
    let last = app_wire.len() - 1;
    app_wire[last] ^= 0xFF;
    let mut app_msg = Message::new();
    outcome = receive_if_e2e_protected(&app, &app_wire, &mut app_msg);
    assert_eq!(outcome.status, E2EReceiveStatus::ACCEPTED);
    assert_eq!(app_msg.get_payload().len(), payload.len());
    assert!(app_msg.has_e2e_header());
    assert_eq!(protection.validate(&app_msg, &config), Result::INVALID_ARGUMENT);
}

/// TC_E2E_RX_002: REQ_E2E_RECEIVE_001. Stack-managed receive uses the binding counter
/// limit, not the E2EConfig default.
#[test]
fn receive_binding_uses_counter_limit() {
    let _fixture = E2ETest::set_up();
    const DATA_ID: u16 = 0xBEEF;
    let mut sender = E2EConfig::new(DATA_ID);
    sender.max_counter_value = 20;
    sender.enable_freshness = false;
    let protection = E2EProtection::new();
    let mut wire: Vec<u8> = Vec::new();
    for i in 0..15_u16 {
        let mut msg = Message::with_ids(
            MessageId::new(0x1234, 0x0009),
            RequestId::new(0x0001, i),
            MessageType::REQUEST,
            ReturnCode::E_OK,
        );
        msg.set_payload(vec![0x01]);
        assert_eq!(protection.protect(&mut msg, &sender), Result::SUCCESS);
        wire = msg.serialize();
    }
    assert!(E2EProfileRegistry::instance().unregister_profile(0));

    let mut tight = E2EReceiveBinding::default();
    tight.service_id = 0x1234;
    tight.method_id = 0x0009;
    tight.data_id = DATA_ID;
    tight.max_counter_value = 10;
    tight.freshness_timeout_ms = 50;
    tight.enable_freshness = false;
    let mut tight_table = E2EReceiveTable::new();
    assert_eq!(tight_table.add(&tight), Result::SUCCESS);
    let mut rejected = Message::new();
    let mut outcome = receive_if_e2e_protected(&tight_table, &wire, &mut rejected);
    assert_eq!(outcome.status, E2EReceiveStatus::REJECTED);
    assert!(outcome.integrity_failure);
    assert_eq!(outcome.result, Result::INVALID_ARGUMENT);

    let mut wide = tight;
    wide.max_counter_value = 20;
    let mut wide_table = E2EReceiveTable::new();
    assert_eq!(wide_table.add(&wide), Result::SUCCESS);
    let mut accepted = Message::new();
    outcome = receive_if_e2e_protected(&wide_table, &wire, &mut accepted);
    assert_eq!(outcome.status, E2EReceiveStatus::ACCEPTED);
}

/// TC_E2E_OFFSET_004: REQ_E2E_PLUGIN_005, REQ_MSG_011, feat_req_someip_77,
/// feat_req_someip_102. Byte-aligned Offset 128 places the header at wire byte 24 and
/// keeps the prefix out of the payload.
#[test]
fn non_default_byte_aligned_offset_round_trip() {
    let _fixture = E2ETest::set_up();
    const K_OFFSET_BITS: u32 = 128; // 8 bytes after Return Code
    let prefix: [u8; 8] = [0x10, 0x11, 0x12, 0x13, 0x14, 0x15, 0x16, 0x17];

    let protection = E2EProtection::new();
    let mut msg = message(0x1234, 0x5678, 0x0001, 0x0001);
    msg.set_payload(vec![0xAA, 0xBB]);
    assert_eq!(msg.set_e2e_unprotected_prefix(K_OFFSET_BITS, &prefix), Result::SUCCESS);
    // The C++ passes the message's own prefix pointer back in; a copy is what the borrow
    // rules allow here.
    let own_prefix = msg.e2e_unprotected_prefix().to_vec();
    assert_eq!(msg.set_e2e_unprotected_prefix(K_OFFSET_BITS, &own_prefix), Result::SUCCESS);
    assert_eq!(msg.e2e_unprotected_prefix(), prefix);

    let mut config = E2EConfig::new(0x1234);
    config.offset_bits = K_OFFSET_BITS;
    assert_eq!(protection.protect(&mut msg, &config), Result::SUCCESS);
    assert!(msg.has_e2e_header());
    assert_eq!(msg.e2e_offset_bits(), K_OFFSET_BITS);
    assert_eq!(msg.get_payload().len(), 2);
    assert_eq!(msg.get_payload()[0], 0xAA);
    assert_eq!(msg.e2e_unprotected_prefix_size(), 8);
    assert_eq!(msg.e2e_unprotected_prefix(), prefix);

    let expected_length: u32 = 8 + 8 + E2EHeader::get_header_size() as u32 + 2;
    assert_eq!(msg.get_length(), expected_length);

    let wire = msg.serialize();
    let header_index = e2e_header_wire_index(K_OFFSET_BITS);
    assert_eq!(header_index, 24);
    assert_eq!(wire.len(), 8 + expected_length as usize);
    assert_eq!(wire[4], ((expected_length >> 24) & 0xFF) as u8);
    assert_eq!(wire[7], (expected_length & 0xFF) as u8);
    assert_eq!(wire[16..16 + prefix.len()], prefix);

    let mut on_wire = E2EHeader::default();
    assert!(on_wire.deserialize(&wire, header_index));
    assert_eq!(on_wire.data_id, 0x1234);
    assert_eq!(wire[header_index + E2EHeader::get_header_size()], 0xAA);
    assert_eq!(wire[header_index + E2EHeader::get_header_size() + 1], 0xBB);

    let options = E2EParseOptions {
        present: true,
        offset_bits: K_OFFSET_BITS,
        header_size: E2EHeader::get_header_size(),
    };
    let mut decoded = Message::new();
    assert_eq!(decoded.try_deserialize_with(&wire, &options), Result::SUCCESS);
    assert_eq!(decoded.get_payload().len(), 2);
    assert_eq!(decoded.get_payload()[0], 0xAA);
    assert_eq!(decoded.e2e_unprotected_prefix_size(), 8);
    assert!(decoded.get_e2e_header().is_some());
    assert_eq!(decoded.get_e2e_header().unwrap().data_id, 0x1234);
    assert_eq!(protection.validate(&decoded, &config), Result::SUCCESS);

    let copy = decoded.clone();
    assert_eq!(copy.get_payload().len(), 2);
    assert_eq!(copy.e2e_offset_bits(), K_OFFSET_BITS);

    // expect_e2e alone is the default layout and must not be used to guess Offset.
    let mut default_layout = Message::new();
    assert_eq!(default_layout.try_deserialize(&wire, /* expect_e2e= */ true), Result::SUCCESS);
    assert_ne!(default_layout.get_payload().len(), 2);
}

/// TC_E2E_OFFSET_005: REQ_E2E_PLUGIN_005, feat_req_someip_102. A byte-aligned Offset whose
/// prefix exceeds the static cap is NOT_IMPLEMENTED.
#[test]
fn huge_byte_aligned_offset_is_not_implemented() {
    let _fixture = E2ETest::set_up();
    let protection = E2EProtection::new();
    let mut msg = message(0x1234, 0x5678, 0x0001, 0x0001);
    msg.set_payload(vec![0x01]);

    let mut config = E2EConfig::new(0x1234);
    config.offset_bits = E2EConfig::DEFAULT_OFFSET_BITS + ((MAX_E2E_PREFIX_SIZE + 1) * 8) as u32;
    assert_eq!(protection.protect(&mut msg, &config), Result::NOT_IMPLEMENTED);
    assert_eq!(protection.validate(&msg, &config), Result::NOT_IMPLEMENTED);
    assert_eq!(
        msg.set_e2e_unprotected_prefix(config.offset_bits, &[0; MAX_E2E_PREFIX_SIZE + 1]),
        Result::NOT_IMPLEMENTED
    );
    assert!(!msg.has_e2e_header());
}

/// TC_E2E_OFFSET_006: REQ_E2E_PLUGIN_005, REQ_MSG_011, feat_req_someip_77,
/// feat_req_someip_103. A mock profile whose header is not 12 bytes round-trips without
/// entering the payload.
#[test]
fn non_twelve_byte_profile_round_trip() {
    let _fixture = E2ETest::set_up();
    const K_PROFILE_ID: u32 = 0xE2E00008;
    const K_HEADER_SIZE: usize = 8;
    let registry = E2EProfileRegistry::instance();
    registry.unregister_profile(K_PROFILE_ID);
    assert!(registry.register_profile(Box::new(FixedSizeProfile::new(
        K_HEADER_SIZE,
        K_PROFILE_ID,
        "fixed8"
    ))));

    let protection = E2EProtection::new();
    let mut msg = message(0x1234, 0x0001, 0x0001, 0x0002);
    msg.set_payload(vec![0x01, 0x02, 0x03]);

    let mut config = E2EConfig::new(0x00AB);
    config.profile_id = K_PROFILE_ID;
    config.profile_name = b"fixed8".to_vec();
    assert_eq!(protection.protect(&mut msg, &config), Result::SUCCESS);
    assert!(msg.has_e2e_header());
    assert_eq!(msg.e2e_header_size(), K_HEADER_SIZE);
    assert!(msg.get_e2e_header().is_none());
    assert_eq!(msg.get_payload().len(), 3);
    assert_eq!(msg.get_payload()[0], 0x01);
    assert_eq!(msg.e2e_header_bytes()[0], 0xA5);

    let expected_length: u32 = 8 + K_HEADER_SIZE as u32 + 3;
    assert_eq!(msg.get_length(), expected_length);

    let wire = msg.serialize();
    assert_eq!(wire.len(), 16 + K_HEADER_SIZE + 3);
    assert_eq!(wire[16], 0xA5);
    assert_eq!(wire[16 + K_HEADER_SIZE], 0x01);

    let options = E2EParseOptions {
        present: true,
        offset_bits: E2EConfig::DEFAULT_OFFSET_BITS,
        header_size: K_HEADER_SIZE,
    };
    let mut decoded = Message::new();
    assert_eq!(decoded.try_deserialize_with(&wire, &options), Result::SUCCESS);
    assert_eq!(decoded.get_payload().len(), 3);
    assert_eq!(decoded.get_payload()[0], 0x01);
    assert_eq!(decoded.get_payload()[2], 0x03);
    assert!(decoded.get_e2e_header().is_none());
    assert_eq!(protection.validate(&decoded, &config), Result::SUCCESS);

    let mut wrong_id = config.clone();
    wrong_id.data_id = 0x00FF;
    assert_eq!(protection.validate(&decoded, &wrong_id), Result::INVALID_ARGUMENT);

    assert!(registry.unregister_profile(K_PROFILE_ID));
}

/// TC_E2E_OFFSET_007: REQ_E2E_PLUGIN_005. No registered profile still wins over an illegal
/// Offset.
#[test]
fn missing_profile_beats_illegal_offset() {
    let _fixture = E2ETest::set_up();
    let registry = E2EProfileRegistry::instance();
    assert!(registry.unregister_profile(0));

    let protection = E2EProtection::new();
    let mut msg = message(0x1234, 0x0001, 0x0001, 0x0001);
    let mut config = E2EConfig::new(0x1234);
    config.offset_bits = 8;
    config.profile_name.clear();
    assert_eq!(protection.protect(&mut msg, &config), Result::NOT_INITIALIZED);
    assert_eq!(protection.validate(&msg, &config), Result::NOT_INITIALIZED);

    initialize_basic_profile();
}
