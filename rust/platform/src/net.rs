// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0
//
// Ported from include/platform/net.h, Copyright (c) 2025 Vinicius Tadeu Zein.

//! Portable sockets, ported from `platform/net.h`.
//!
//! The C++ wraps each BSD socket call in a `someip_*` function taking the C structures.
//! The functions here have the same names without the prefix and the same return values
//! (a negative result is a failure, and [`socket_errno`] says which), but take Rust
//! types, so the code above this crate has no `unsafe`.

pub use crate::host::net::*;

/// An IPv4 address and port.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct SockAddrIn {
    /// The address, in network byte order: the C `in_addr.s_addr`.
    pub addr: u32,
    /// The port, in host byte order.
    pub port: u16,
}

/// The address `inet_addr` gives for text that is no address: the C `INADDR_NONE`. It is
/// also what "255.255.255.255" gives, as in C.
pub const INADDR_NONE: u32 = 0xFFFF_FFFF;

/// The address of every interface: the C `INADDR_ANY`.
pub const INADDR_ANY: u32 = 0;

/// The dotted text of an IPv4 address in network byte order: `inet_ntop(AF_INET, ...)`.
pub fn inet_ntop(addr: u32) -> alloc::vec::Vec<u8> {
    use alloc::string::ToString;

    let octets = addr.to_ne_bytes();
    let mut text = alloc::vec::Vec::with_capacity(15);
    for (i, octet) in octets.iter().enumerate() {
        if i > 0 {
            text.push(b'.');
        }
        text.extend_from_slice(octet.to_string().as_bytes());
    }
    text
}
