// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0
//
// Ported from include/e2e/e2e_header.h and src/e2e/e2e_header.cpp,
// Copyright (c) 2025 Vinicius Tadeu Zein.

//! The E2E protection header, ported from `e2e/e2e_header.h` and
//! `src/e2e/e2e_header.cpp`.

use opensomeip_platform::buffer_pool::ByteBuffer;

/// E2E protection header structure.
///
/// The shipped basic profile is this 12-byte layout (CRC, counter, Data ID, freshness).
/// Message also stores arbitrary profile bytes up to `SOMEIP_MAX_E2E_HEADER_SIZE`;
/// `get_e2e_header()` returns this struct only when the stored header is exactly 12
/// bytes. Placement is `E2EConfig::offset_bits`, not a field of this struct
/// (feat_req_someip_102 / feat_req_someip_103).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct E2EHeader {
    /// CRC value for data integrity checking. Uses SAE-J1850 (8-bit) or ITU-T X.25
    /// (16-bit) or CRC32.
    pub crc: u32,
    /// Sequence counter for replay detection. Based on ISO 26262 functional safety
    /// concepts.
    pub counter: u32,
    /// Data ID for identifying the protected data.
    pub data_id: u16,
    /// Freshness value for stale data detection. Based on ISO 26262 functional safety
    /// concepts.
    pub freshness_value: u16,
}

impl E2EHeader {
    /// Constructor with values.
    pub const fn new(crc: u32, counter: u32, data_id: u16, freshness_value: u16) -> Self {
        Self { crc, counter, data_id, freshness_value }
    }

    /// Get the size of the header in bytes (standard format: 12 bytes).
    pub const fn get_header_size() -> usize {
        12
    }

    /// Serialize header to byte vector (big-endian).
    pub fn serialize(&self) -> ByteBuffer {
        let mut data: ByteBuffer = alloc::vec![0; Self::get_header_size()];
        self.write_to(&mut data);
        data
    }

    /// Write the 12-byte header to `out` (big-endian).
    ///
    /// `out` holds at least `get_header_size()` bytes. No-op if it is shorter, as the
    /// C++ is for a null pointer.
    ///
    /// Implements REQ_E2E_PLUGIN_005. Satisfies feat_req_someip_102,
    /// feat_req_someip_103.
    pub fn write_to(&self, out: &mut [u8]) {
        let Some(out) = out.get_mut(..Self::get_header_size()) else {
            return;
        };
        out[0..4].copy_from_slice(&self.crc.to_be_bytes());
        out[4..8].copy_from_slice(&self.counter.to_be_bytes());
        out[8..10].copy_from_slice(&self.data_id.to_be_bytes());
        out[10..12].copy_from_slice(&self.freshness_value.to_be_bytes());
    }

    /// Read a 12-byte header from raw bytes (big-endian).
    ///
    /// Returns false if `data` is shorter than `get_header_size()`.
    pub fn read_from(&mut self, data: &[u8]) -> bool {
        let Some(data) = data.get(..Self::get_header_size()) else {
            return false;
        };
        self.crc = u32::from_be_bytes([data[0], data[1], data[2], data[3]]);
        self.counter = u32::from_be_bytes([data[4], data[5], data[6], data[7]]);
        self.data_id = u16::from_be_bytes([data[8], data[9]]);
        self.freshness_value = u16::from_be_bytes([data[10], data[11]]);
        true
    }

    /// Deserialize header from byte vector (big-endian), from `offset` into `data`.
    ///
    /// Returns true if successful, false otherwise.
    ///
    /// Implements REQ_E2E_PLUGIN_005. Satisfies feat_req_someip_102,
    /// feat_req_someip_103.
    pub fn deserialize(&mut self, data: &[u8], offset: usize) -> bool {
        let header_size = Self::get_header_size();
        if header_size > data.len() || offset > data.len() - header_size {
            return false;
        }
        self.read_from(&data[offset..])
    }

    /// Check if header is valid.
    pub const fn is_valid(&self) -> bool {
        // Basic validation - all fields can be any value
        // Specific validation is done by the profile
        true
    }
}

// The C++ tests the header through tests/test_e2e.cpp, which comes with the e2e crate.
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_header_is_twelve_big_endian_bytes() {
        let header = E2EHeader::new(0x1122_3344, 0x5566_7788, 0x99AA, 0xBBCC);
        let wire = header.serialize();
        assert_eq!(wire, [0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xAA, 0xBB, 0xCC]);
        let mut decoded = E2EHeader::default();
        assert!(decoded.deserialize(&wire, 0));
        assert_eq!(decoded, header);
        assert!(decoded.is_valid());
    }

    #[test]
    fn a_short_buffer_is_refused_and_not_written() {
        let header = E2EHeader::new(1, 2, 3, 4);
        let mut short = [0xEE_u8; 11];
        header.write_to(&mut short);
        assert_eq!(short, [0xEE; 11]);
        let mut decoded = E2EHeader::default();
        assert!(!decoded.read_from(&short));
        assert!(!decoded.deserialize(&[0; 12], 1));
        assert!(decoded.deserialize(&[0; 13], 1));
    }
}
