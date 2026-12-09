// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0
//
// Ported from include/e2e/e2e_crc.h and src/e2e/e2e_crc.cpp,
// Copyright (c) 2025 Vinicius Tadeu Zein.

//! CRC calculation utilities using publicly available standards, ported from
//! `e2e/e2e_crc.h` and `src/e2e/e2e_crc.cpp`.
//!
//! - SAE-J1850: 8-bit CRC (automotive standard)
//! - ITU-T X.25 / CCITT: 16-bit CRC (telecommunications standard)
//! - CRC32: Standard 32-bit CRC (ISO 3309 / IEEE 802.3)
//!
//! The C++ namespace is `e2ecrc`, with `E2ECRC` as its older name.
//!
//! Satisfies feat_req_someip_102.

// SAE-J1850 CRC-8 polynomial: 0x1D (x^8 + x^4 + x^3 + x^2 + 1)
const SAE_J1850_POLY: u32 = 0x1D;
const SAE_J1850_INIT: u32 = 0xFF;

/// Calculate 8-bit CRC using SAE-J1850 algorithm.
///
/// SAE-J1850 is a publicly documented automotive standard. This implementation uses the
/// standard CRC-8 algorithm.
///
/// Implements REQ_E2E_PLUGIN_004.
pub fn calculate_crc8_sae_j1850(data: &[u8]) -> u8 {
    let mut crc_reg = SAE_J1850_INIT;
    for &byte in data {
        crc_reg ^= u32::from(byte);
        for _ in 0..8 {
            crc_reg = if crc_reg & 0x80 != 0 {
                ((crc_reg << 1) ^ SAE_J1850_POLY) & 0xFF
            } else {
                (crc_reg << 1) & 0xFF
            };
        }
    }
    crc_reg as u8
}

// ITU-T X.25 / CCITT CRC-16 polynomial: 0x1021 (x^16 + x^12 + x^5 + 1)
const ITU_X25_POLY: u32 = 0x1021;
const ITU_X25_INIT: u32 = 0xFFFF;

/// Calculate 16-bit CRC using ITU-T X.25 / CCITT algorithm.
///
/// ITU-T Recommendation X.25 (formerly CCITT) is a publicly documented international
/// telecommunications standard. This implementation uses the CCITT polynomial (0x1021).
pub fn calculate_crc16_itu_x25(data: &[u8]) -> u16 {
    let mut crc_reg = ITU_X25_INIT;
    for &byte in data {
        crc_reg ^= u32::from(byte) << 8;
        for _ in 0..8 {
            crc_reg = if crc_reg & 0x8000 != 0 {
                ((crc_reg << 1) ^ ITU_X25_POLY) & 0xFFFF
            } else {
                (crc_reg << 1) & 0xFFFF
            };
        }
    }
    crc_reg as u16
}

// CRC-32 polynomial: 0x04C11DB7 (IEEE 802.3)
const CRC32_POLY: u32 = 0x04C1_1DB7;
const CRC32_INIT: u32 = 0xFFFF_FFFF;

/// The C++ builds this table on first use; here the compiler does.
const CRC32_TABLE: [u32; 256] = {
    let mut table = [0_u32; 256];
    let mut i = 0;
    while i < 256 {
        let mut crc = (i as u32) << 24;
        let mut j = 0;
        while j < 8 {
            crc = if crc & 0x8000_0000 != 0 { (crc << 1) ^ CRC32_POLY } else { crc << 1 };
            j += 1;
        }
        table[i] = crc;
        i += 1;
    }
    table
};

/// Calculate 32-bit CRC using standard CRC32 algorithm.
///
/// Uses the standard CRC-32 polynomial (0x04C11DB7).
pub fn calculate_crc32(data: &[u8]) -> u32 {
    let mut crc = CRC32_INIT;
    for &byte in data {
        let index = ((crc >> 24) ^ u32::from(byte)) & 0xFF;
        crc = (crc << 8) ^ CRC32_TABLE[index as usize];
    }
    crc
}

/// Calculate CRC for a specific range of data: `length` bytes from `offset`.
///
/// `crc_type` is 0 = SAE-J1850 (8-bit), 1 = ITU-T X.25 (16-bit), 2 = CRC32; the value's
/// size depends on it. `None` for a range outside `data` or another `crc_type`.
pub fn calculate_crc(data: &[u8], offset: usize, length: usize, crc_type: u8) -> Option<u32> {
    let slice = data.get(offset..offset.checked_add(length)?)?;
    match crc_type {
        0 => Some(u32::from(calculate_crc8_sae_j1850(slice))), // SAE-J1850 (8-bit)
        1 => Some(u32::from(calculate_crc16_itu_x25(slice))),  // ITU-T X.25 (16-bit)
        2 => Some(calculate_crc32(slice)),                     // CRC32
        _ => None,
    }
}
