// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0
//
// Ported from include/e2e/e2e_profiles/standard_profile.h and
// src/e2e/e2e_profiles/standard_profile.cpp, Copyright (c) 2025 Vinicius Tadeu Zein.

//! The basic E2E profile, ported from `e2e/e2e_profiles/standard_profile.h` and
//! `src/e2e/e2e_profiles/standard_profile.cpp`.

use alloc::boxed::Box;
use alloc::collections::BTreeMap;

use opensomeip_common::Result;
use opensomeip_platform::buffer_pool::ByteBuffer;
use opensomeip_platform::containers::String;
use opensomeip_platform::thread::Locked;
use opensomeip_platform::time::steady_millis;
use opensomeip_someip::Message;

use crate::e2e_config::E2EConfig;
use crate::e2e_crc::calculate_crc;
use crate::e2e_header::E2EHeader;
use crate::e2e_layout::check_e2e_layout;
use crate::e2e_profile::E2EProfile;
use crate::e2e_profile_registry::E2EProfileRegistry;

/// CRC input for the basic profile: SOME/IP header fields and application payload. The
/// unprotected prefix and the E2E header itself are omitted. `length_field` is the
/// on-wire Length, which does include both.
fn build_basic_crc_input(msg: &Message, length_field: u32) -> ByteBuffer {
    let mut crc_data = ByteBuffer::with_capacity(16 + msg.get_payload().len());
    crc_data.extend_from_slice(&msg.get_message_id().to_uint32().to_be_bytes());
    crc_data.extend_from_slice(&length_field.to_be_bytes());
    crc_data.extend_from_slice(&msg.get_request_id().to_uint32().to_be_bytes());
    crc_data.push(msg.get_protocol_version());
    crc_data.push(msg.get_interface_version());
    crc_data.push(msg.get_message_type().0);
    crc_data.push(msg.get_return_code().0);
    crc_data.extend_from_slice(msg.get_payload());
    crc_data
}

/// The low 16 bits of the steady clock's milliseconds: the freshness value.
fn current_freshness() -> u16 {
    (steady_millis() & 0xFFFF) as u16
}

/// Basic E2E protection profile.
///
/// A simple reference implementation of E2E protection using publicly available
/// standards. This profile provides basic E2E protection mechanisms for testing and
/// development.
///
/// IMPORTANT: This is NOT an industry standard E2E profile and should not be used for
/// production safety-critical applications without proper validation.
///
/// Implements basic E2E protection using:
/// - CRC: SAE-J1850 (8-bit) or ITU-T X.25 (16-bit) or CRC32
/// - Counter: Sequence validation based on functional safety concepts
/// - Data ID: Message identification
/// - Freshness: Stale data detection based on functional safety concepts
///
/// For production use in AUTOSAR environments, implement AUTOSAR E2E profiles (P01, P02,
/// P04, P05, P06, P07, P11) as external plugins.
///
/// Satisfies feat_req_someip_102, feat_req_someip_103.
struct BasicE2EProfile {
    counters: Locked<BTreeMap<u16, u32>>,
    freshness_values: Locked<BTreeMap<u16, u16>>,
}

impl BasicE2EProfile {
    const fn new() -> Self {
        Self {
            counters: Locked::new(BTreeMap::new()),
            freshness_values: Locked::new(BTreeMap::new()),
        }
    }
}

impl E2EProfile for BasicE2EProfile {
    /// Implements REQ_E2E_PLUGIN_001, REQ_E2E_PLUGIN_004.
    fn protect(&self, msg: &mut Message, config: &E2EConfig) -> Result {
        let expected_prefix = match check_e2e_layout(config.offset_bits, self.get_header_size()) {
            Ok(expected_prefix) => expected_prefix,
            Err(layout) => return layout,
        };
        if msg.e2e_unprotected_prefix_size() != expected_prefix
            || (expected_prefix > 0 && msg.e2e_offset_bits() != config.offset_bits)
        {
            return Result::INVALID_ARGUMENT;
        }

        // CRC covers Message ID, Length, Request ID, Protocol Version, Interface
        // Version, Message Type, Return Code, and application payload. The unprotected
        // prefix and the E2E header are not covered. Length still counts the prefix and
        // the header (feat_req_someip_77).
        let mut crc = 0;
        let wire_length =
            (8 + expected_prefix + self.get_header_size() + msg.get_payload().len()) as u32;
        if config.enable_crc {
            let crc_data = build_basic_crc_input(msg, wire_length);
            let Some(crc_result) = calculate_crc(&crc_data, 0, crc_data.len(), config.crc_type)
            else {
                return Result::INVALID_ARGUMENT;
            };
            crc = crc_result;
        }

        // Update counter (per data ID)
        let mut counter = 0;
        if config.enable_counter {
            let mut counters = self.counters.lock();
            let last_counter = counters.entry(config.data_id).or_insert(0);
            *last_counter = last_counter.wrapping_add(1);
            if *last_counter > config.max_counter_value {
                *last_counter = 1; // Rollover
            }
            counter = *last_counter;
        }

        // Update freshness value (per data ID)
        let mut freshness = 0;
        if config.enable_freshness {
            let mut freshness_values = self.freshness_values.lock();
            freshness = current_freshness();
            freshness_values.insert(config.data_id, freshness);
        }

        // Create E2E header and place it at config.offset_bits.
        let header = E2EHeader::new(crc, counter, config.data_id, freshness);
        let mut raw = [0_u8; E2EHeader::get_header_size()];
        header.write_to(&mut raw);
        let prefix = msg.e2e_unprotected_prefix().to_vec();
        msg.set_e2e_profile_bytes(config.offset_bits, &raw, &prefix)
    }

    /// Implements REQ_E2E_PLUGIN_001, REQ_E2E_PLUGIN_004.
    fn validate(&self, msg: &Message, config: &E2EConfig) -> Result {
        let expected_prefix = match check_e2e_layout(config.offset_bits, self.get_header_size()) {
            Ok(expected_prefix) => expected_prefix,
            Err(layout) => return layout,
        };
        let Some(header) = msg.get_e2e_header() else {
            return Result::INVALID_ARGUMENT;
        };
        if msg.e2e_header_size() != self.get_header_size()
            || msg.e2e_offset_bits() != config.offset_bits
            || msg.e2e_unprotected_prefix_size() != expected_prefix
        {
            return Result::INVALID_ARGUMENT;
        }

        // Validate data ID
        if header.data_id != config.data_id {
            return Result::INVALID_ARGUMENT;
        }

        // Validate CRC
        if config.enable_crc {
            let crc_data = build_basic_crc_input(msg, msg.get_length());
            let Some(mut expected_crc) =
                calculate_crc(&crc_data, 0, crc_data.len(), config.crc_type)
            else {
                return Result::INVALID_ARGUMENT;
            };
            let mut received_crc = header.crc;

            if config.crc_type == 0 {
                // 8-bit
                received_crc &= 0xFF;
                expected_crc &= 0xFF;
            } else if config.crc_type == 1 {
                // 16-bit
                received_crc &= 0xFFFF;
                expected_crc &= 0xFFFF;
            }

            if received_crc != expected_crc {
                return Result::INVALID_ARGUMENT; // CRC mismatch
            }
        }

        // Validate counter (sequence check, per data ID)
        if config.enable_counter {
            let mut counters = self.counters.lock();
            let last_counter = counters.entry(config.data_id).or_insert(0);
            // The C++ computes `max_counter_value - 10` unsigned, which wraps for a
            // maximum below 10.
            let near_rollover = *last_counter > config.max_counter_value.wrapping_sub(10);

            // protect() and validate() share the counters; after protect() bumps the
            // counter to N the immediate validate() will see header.counter ==
            // last_counter. Equality is therefore a valid state, not a replay.
            let counter_valid = if *last_counter == 0 {
                // First message - accept any counter >= 1
                header.counter >= 1 && header.counter <= config.max_counter_value
            } else if header.counter >= *last_counter {
                true
            } else if near_rollover {
                // header.counter < last_counter, near rollover - allow wrap-around
                // (counter wraps from max to 1). Anything else is a replay.
                header.counter >= 1 && header.counter <= 10
            } else {
                // Not near rollover - counter went backwards (replay)
                false
            };

            if !counter_valid {
                return Result::INVALID_ARGUMENT; // Invalid counter sequence
            }

            // Update last_counter to the received counter (for next validation). Only
            // update if counter is higher (or rollover case)
            if header.counter > *last_counter || (near_rollover && header.counter <= 10) {
                *last_counter = header.counter;
            }
        }

        // Validate freshness (per data ID)
        if config.enable_freshness {
            let current_freshness = current_freshness();

            // Calculate freshness difference (handle wrap-around). Since we're using
            // 16-bit values, the difference modulo 65536 is how much time passed.
            let freshness_diff = current_freshness.wrapping_sub(header.freshness_value);

            // Convert timeout to 16-bit units (approximately). Since we're storing lower
            // 16 bits of milliseconds, we compare against timeout_ms directly (assuming
            // timeout < 65535 ms)
            let timeout_units = config.freshness_timeout_ms.min(0xFFFF) as u16;

            if freshness_diff > timeout_units && freshness_diff < (0xFFFF - timeout_units) {
                // If difference is large and not due to wrap-around, it's stale
                return Result::TIMEOUT; // Stale data
            }
        }

        Result::SUCCESS
    }

    fn get_header_size(&self) -> usize {
        E2EHeader::get_header_size() // 12 bytes
    }

    fn get_profile_name(&self) -> String {
        b"basic".to_vec()
    }

    fn get_profile_id(&self) -> u32 {
        0 // Default profile ID
    }
}

/// Initialize and register the basic E2E profile.
///
/// This function registers the basic E2E protection profile, a simple reference
/// implementation using publicly available standards (SAE-J1850, ITU-T X.25).
///
/// IMPORTANT: This is NOT an industry standard E2E profile. It provides basic E2E
/// protection mechanisms for testing and development purposes only.
///
/// For production use in AUTOSAR environments, implement AUTOSAR E2E profiles (P01, P02,
/// P04, P05, P06, P07, P11) as external plugins due to licensing restrictions.
///
/// Should be called during library initialization.
pub fn initialize_basic_profile() {
    E2EProfileRegistry::instance().register_profile(Box::new(BasicE2EProfile::new()));
}
