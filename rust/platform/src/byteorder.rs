// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0
//
// Ported from include/platform/byteorder.h and its backends' byteorder_impl.h,
// Copyright (c) 2025 Vinicius Tadeu Zein.

//! Portable byte-order conversion, ported from `platform/byteorder.h`.
//!
//! The C++ takes these from each backend (`htons` and its kin, `sys_cpu_to_be16` on
//! Zephyr). The language provides them here, so every backend shares one definition.

/// Host to network byte order, 16 bits. Implements REQ_PAL_BYTE_HTONS.
#[inline]
pub const fn someip_htons(value: u16) -> u16 {
    value.to_be()
}

/// Network to host byte order, 16 bits. Implements REQ_PAL_BYTE_NTOHS.
#[inline]
pub const fn someip_ntohs(value: u16) -> u16 {
    u16::from_be(value)
}

/// Host to network byte order, 32 bits. Implements REQ_PAL_BYTE_HTONL.
#[inline]
pub const fn someip_htonl(value: u32) -> u32 {
    value.to_be()
}

/// Network to host byte order, 32 bits. Implements REQ_PAL_BYTE_NTOHL.
#[inline]
pub const fn someip_ntohl(value: u32) -> u32 {
    u32::from_be(value)
}

// tests/test_platform_threading.cpp, section 12 (ByteOrderTest).
#[cfg(test)]
mod tests {
    use super::*;

    /// TC_PAL_BYTEORDER_001: REQ_PAL_BYTE_HTONS, REQ_PAL_BYTE_NTOHS.
    #[test]
    fn round_trip_16() {
        let host_val: u16 = 0x1234;
        let net_val = someip_htons(host_val);
        let back = someip_ntohs(net_val);
        assert_eq!(back, host_val, "htons/ntohs roundtrip must preserve value");
    }

    /// TC_PAL_BYTEORDER_001: REQ_PAL_BYTE_HTONL, REQ_PAL_BYTE_NTOHL.
    #[test]
    fn round_trip_32() {
        let host_val: u32 = 0x1234_5678;
        let net_val = someip_htonl(host_val);
        let back = someip_ntohl(net_val);
        assert_eq!(back, host_val, "htonl/ntohl roundtrip must preserve value");
    }

    /// TC_PAL_BYTEORDER_002: verify network byte order is big-endian.
    #[test]
    fn network_is_big_endian() {
        let bytes16 = someip_htons(0x0102).to_ne_bytes();
        assert_eq!(bytes16, [0x01, 0x02]);

        let bytes32 = someip_htonl(0x0102_0304).to_ne_bytes();
        assert_eq!(bytes32, [0x01, 0x02, 0x03, 0x04]);
    }
}
