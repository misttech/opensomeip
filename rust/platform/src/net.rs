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

pub use crate::backend::net::*;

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

/// The address strict dotted-decimal text names, in network byte order, or `None`:
/// `inet_pton(AF_INET, ...)`. It takes four decimal numbers up to 255, with no leading
/// zeros and nothing else, where `inet_addr` takes more forms.
pub fn inet_pton(text: &[u8]) -> Option<u32> {
    let mut octets = [0_u8; 4];
    let mut parts = text.split(|c| *c == b'.');
    for octet in &mut octets {
        let part = parts.next()?;
        if part.is_empty() || part.len() > 3 || !part.iter().all(u8::is_ascii_digit) {
            return None;
        }
        if part.len() > 1 && part[0] == b'0' {
            return None;
        }
        let value = part.iter().fold(0_u32, |value, digit| value * 10 + u32::from(digit - b'0'));
        *octet = u8::try_from(value).ok()?;
    }
    if parts.next().is_some() {
        return None;
    }
    Some(u32::from_ne_bytes(octets))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn inet_pton_takes_strict_dotted_decimal_only() {
        assert_eq!(inet_pton(b"192.168.1.100").map(u32::to_ne_bytes), Some([192, 168, 1, 100]));
        assert_eq!(inet_pton(b"0.0.0.0"), Some(0));
        assert_eq!(inet_pton(b"255.255.255.255"), Some(0xFFFF_FFFF));
        for text in [
            &b""[..],
            b"1.2.3",
            b"1.2.3.4.5",
            b"1.2.3.",
            b".1.2.3",
            b"1..2.3",
            b"256.1.1.1",
            b"01.2.3.4",
            b"1.2.3.4 ",
            b"a.b.c.d",
            b"1.2.3.0x4",
            b"1234.1.1.1",
        ] {
            assert_eq!(inet_pton(text), None, "{:?}", core::str::from_utf8(text));
        }
        assert_eq!(inet_ntop(inet_pton(b"10.0.2.15").unwrap()), b"10.0.2.15");
    }
}
