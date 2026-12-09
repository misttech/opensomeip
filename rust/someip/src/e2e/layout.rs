// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0
//
// Ported from include/e2e/e2e_layout.h, Copyright (c) 2025 Vinicius Tadeu Zein.

//! Where an E2E header sits in a message, ported from `e2e/e2e_layout.h`.

use opensomeip_common::Result;

use super::header::E2EHeader;
use super::limits::{SOMEIP_MAX_E2E_HEADER_SIZE, SOMEIP_MAX_E2E_PREFIX_SIZE};

/// The most profile header bytes a message stores.
pub const MAX_E2E_HEADER_SIZE: usize = SOMEIP_MAX_E2E_HEADER_SIZE;
/// The most unprotected prefix bytes a message stores.
pub const MAX_E2E_PREFIX_SIZE: usize = SOMEIP_MAX_E2E_PREFIX_SIZE;

const _: () = assert!(
    MAX_E2E_HEADER_SIZE >= E2EHeader::get_header_size(),
    "SOMEIP_MAX_E2E_HEADER_SIZE must fit the 12-byte basic profile"
);
const _: () = assert!(MAX_E2E_HEADER_SIZE <= 256, "SOMEIP_MAX_E2E_HEADER_SIZE is bounded");
const _: () = assert!(MAX_E2E_PREFIX_SIZE <= 256, "SOMEIP_MAX_E2E_PREFIX_SIZE is bounded");

/// The Offset of an E2E header that follows Return Code at once, in bits from the
/// Request ID: the C++ `E2EConfig::DEFAULT_OFFSET_BITS`.
pub const DEFAULT_OFFSET_BITS: u32 = 64;

/// How a receiver locates an E2E header.
///
/// Offset and header size are configuration, not wire fields. `present == false` is the
/// historical `expect_e2e == false` path. `present == true` with the defaults matches
/// `expect_e2e == true` (Offset 64 bits, 12-byte header).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct E2EParseOptions {
    /// Whether the message carries an E2E header.
    pub present: bool,
    /// Where the header starts, in bits from the Request ID.
    pub offset_bits: u32,
    /// How many bytes the header takes.
    pub header_size: usize,
}

impl Default for E2EParseOptions {
    fn default() -> Self {
        Self {
            present: false,
            offset_bits: DEFAULT_OFFSET_BITS,
            header_size: E2EHeader::get_header_size(),
        }
    }
}

/// Wire index of the first E2E header byte.
///
/// Request ID is at byte 8. Offset is measured in bits from that byte. Default 64 bits →
/// index 16 (immediately after Return Code).
pub const fn e2e_header_wire_index(offset_bits: u32) -> usize {
    8 + (offset_bits as usize) / 8
}

/// Accept a byte-aligned layout Message can store.
///
/// Returns the bytes between Return Code and the E2E header, zero when `offset_bits` is
/// 64. Fails with `INVALID_ARGUMENT` if Offset overlaps the SOME/IP header
/// (`offset_bits < 64`) or is not a multiple of 8, or if `header_size` is 0, and with
/// `NOT_IMPLEMENTED` if the prefix or header exceeds the compile-time cap.
///
/// The C++ returns the prefix through an out-parameter, set to zero on failure.
///
/// Implements REQ_E2E_PLUGIN_005. Satisfies feat_req_someip_102, feat_req_someip_103.
pub const fn check_e2e_layout(
    offset_bits: u32,
    header_size: usize,
) -> core::result::Result<usize, Result> {
    if offset_bits < DEFAULT_OFFSET_BITS || !offset_bits.is_multiple_of(8) {
        return Err(Result::INVALID_ARGUMENT);
    }
    let prefix = ((offset_bits - DEFAULT_OFFSET_BITS) / 8) as usize;
    if prefix > MAX_E2E_PREFIX_SIZE {
        return Err(Result::NOT_IMPLEMENTED);
    }
    if header_size == 0 {
        return Err(Result::INVALID_ARGUMENT);
    }
    if header_size > MAX_E2E_HEADER_SIZE {
        return Err(Result::NOT_IMPLEMENTED);
    }
    Ok(prefix)
}

// The C++ tests the layout through tests/test_e2e.cpp, which comes with the e2e crate.
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_default_layout_has_no_prefix() {
        assert_eq!(check_e2e_layout(64, 12), Ok(0));
        assert_eq!(e2e_header_wire_index(64), 16);
        assert_eq!(check_e2e_layout(128, 12), Ok(8));
        assert_eq!(e2e_header_wire_index(128), 24);
    }

    #[test]
    fn a_layout_a_message_cannot_store_is_refused() {
        assert_eq!(check_e2e_layout(56, 12), Err(Result::INVALID_ARGUMENT));
        assert_eq!(check_e2e_layout(68, 12), Err(Result::INVALID_ARGUMENT));
        assert_eq!(check_e2e_layout(64, 0), Err(Result::INVALID_ARGUMENT));
        assert_eq!(check_e2e_layout(64 + 8 * 65, 12), Err(Result::NOT_IMPLEMENTED));
        assert_eq!(check_e2e_layout(64, 65), Err(Result::NOT_IMPLEMENTED));
        assert_eq!(check_e2e_layout(64 + 8 * 64, 64), Ok(64));
    }
}
