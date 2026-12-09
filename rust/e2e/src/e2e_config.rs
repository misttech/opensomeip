// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0
//
// Ported from include/e2e/e2e_config.h, Copyright (c) 2025 Vinicius Tadeu Zein.

//! E2E protection configuration, ported from `e2e/e2e_config.h`.

use opensomeip_platform::containers::String;

/// E2E protection configuration.
///
/// Configuration for End-to-End protection of SOME/IP messages. Based on ISO 26262
/// functional safety concepts and public standards.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct E2EConfig {
    /// Profile identifier (0 = basic profile, others for plugins).
    pub profile_id: u32,
    /// Profile name (e.g., "standard", "autosar_c", etc.).
    pub profile_name: String,
    /// Data ID for identifying the protected data.
    pub data_id: u16,
    /// Spec Offset of the E2E header, stored in bits.
    ///
    /// Open SOME/IP feat_req_someip_102 names this field Offset and measures it in bits
    /// from the start of the Length-covered region (Request ID). Default 64 bits (8
    /// bytes) places the header immediately after Return Code (wire byte 16).
    ///
    /// Byte-aligned values of at least 64 are placed by Message: the header starts at
    /// wire byte 8 + offset_bits/8, and the bytes between Return Code and that index are
    /// an unprotected prefix (not application payload). offset_bits < 64 or a
    /// non-multiple of 8 is `Result::INVALID_ARGUMENT`. A prefix larger than
    /// `SOMEIP_MAX_E2E_PREFIX_SIZE` is `Result::NOT_IMPLEMENTED`.
    pub offset_bits: u32,
    /// Enable CRC calculation.
    pub enable_crc: bool,
    /// Enable counter mechanism for replay detection.
    pub enable_counter: bool,
    /// Enable freshness value for stale data detection.
    pub enable_freshness: bool,
    /// Maximum counter value before rollover.
    pub max_counter_value: u32,
    /// Freshness timeout in milliseconds.
    pub freshness_timeout_ms: u32,
    /// CRC type: 0 = SAE-J1850 (8-bit), 1 = ITU-T X.25 (16-bit), 2 = CRC32.
    pub crc_type: u8,
}

impl E2EConfig {
    /// The Offset of a header that follows Return Code at once.
    pub const DEFAULT_OFFSET_BITS: u32 = opensomeip_someip::e2e::DEFAULT_OFFSET_BITS;

    /// Constructor with data ID.
    pub fn new(data_id: u16) -> Self {
        Self { data_id, ..Self::default() }
    }
}

impl Default for E2EConfig {
    fn default() -> Self {
        Self {
            profile_id: 0,
            profile_name: b"basic".to_vec(),
            data_id: 0,
            offset_bits: Self::DEFAULT_OFFSET_BITS,
            enable_crc: true,
            enable_counter: true,
            enable_freshness: true,
            max_counter_value: 0xFFFF_FFFF,
            freshness_timeout_ms: 1000,
            crc_type: 1, // Default to 16-bit ITU-T X.25
        }
    }
}
