// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0
//
// Ported from include/transport/endpoint.h and src/transport/endpoint.cpp,
// Copyright (c) 2025 Vinicius Tadeu Zein.

//! The network endpoint, ported from `transport/endpoint.h` and
//! `src/transport/endpoint.cpp`.

use core::cmp::Ordering;
use core::fmt;

use opensomeip_platform::containers::String;

/// Transport protocol types.
#[allow(non_camel_case_types, clippy::upper_case_acronyms)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(u8)]
pub enum TransportProtocol {
    /// UDP to one host.
    #[default]
    UDP,
    /// TCP.
    TCP,
    /// UDP to a multicast group.
    MULTICAST_UDP,
}

/// Network endpoint representation.
///
/// This class represents a network endpoint (IP address + port) for SOME/IP
/// communication. The address is text, as bytes.
///
/// The C++ `operator<` orders by protocol, then address, then port; so does `Ord` here.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
pub struct Endpoint {
    address: String,
    port: u16,
    protocol: TransportProtocol,
}

impl Endpoint {
    /// Unresolved endpoint.
    ///
    /// Default construction is not a remote application destination and not a local
    /// bind. The address is empty and the port is 0, so `is_valid()` is false. Ephemeral
    /// local binds use an explicit address with port 0, for example
    /// `Endpoint::new(b"0.0.0.0", 0)` or `Endpoint::new(b"127.0.0.1", 0)`.
    ///
    /// Implements REQ_TRANSPORT_006, REQ_TRANSPORT_014.
    pub const fn unresolved() -> Self {
        Self { address: String::new(), port: 0, protocol: TransportProtocol::UDP }
    }

    /// Constructor with address (IPv4 or IPv6) and port, for UDP.
    pub fn new(address: &[u8], port: u16) -> Self {
        Self::with_protocol(address, port, TransportProtocol::UDP)
    }

    /// Constructor with address (IPv4 or IPv6), port and transport protocol.
    pub fn with_protocol(address: &[u8], port: u16, protocol: TransportProtocol) -> Self {
        Self { address: address.to_vec(), port, protocol }
    }

    // Accessors

    /// The address.
    pub fn get_address(&self) -> &String {
        &self.address
    }
    /// Sets the address.
    pub fn set_address(&mut self, address: &[u8]) {
        self.address = address.to_vec();
    }
    /// The port.
    pub fn get_port(&self) -> u16 {
        self.port
    }
    /// Sets the port.
    pub fn set_port(&mut self, port: u16) {
        self.port = port;
    }
    /// The protocol.
    pub fn get_protocol(&self) -> TransportProtocol {
        self.protocol
    }
    /// Sets the protocol.
    pub fn set_protocol(&mut self, protocol: TransportProtocol) {
        self.protocol = protocol;
    }

    // Utility methods

    /// Whether the address is an IPv4 or IPv6 address. Any port is valid.
    pub fn is_valid(&self) -> bool {
        is_valid_ipv4(&self.address) || is_valid_ipv6(&self.address)
    }

    /// Whether the address is an IPv4 multicast address.
    pub fn is_multicast(&self) -> bool {
        is_multicast_ipv4(&self.address)
    }

    /// Whether the address is an IPv4 address.
    pub fn is_ipv4(&self) -> bool {
        is_valid_ipv4(&self.address)
    }

    /// Whether the address is an IPv6 address.
    pub fn is_ipv6(&self) -> bool {
        is_valid_ipv6(&self.address)
    }
}

/// The C++ `to_string()`: `udp://address:port`, with `tcp` or `multicast` for the other
/// protocols.
impl fmt::Display for Endpoint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self.protocol {
            TransportProtocol::UDP => "udp://",
            TransportProtocol::TCP => "tcp://",
            TransportProtocol::MULTICAST_UDP => "multicast://",
        })?;
        for chunk in self.address.utf8_chunks() {
            f.write_str(chunk.valid())?;
            if !chunk.invalid().is_empty() {
                f.write_str("\u{FFFD}")?;
            }
        }
        write!(f, ":{}", self.port)
    }
}

impl PartialOrd for Endpoint {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Endpoint {
    fn cmp(&self, other: &Self) -> Ordering {
        self.protocol
            .cmp(&other.protocol)
            .then_with(|| self.address.cmp(&other.address))
            .then_with(|| self.port.cmp(&other.port))
    }
}

// Predefined endpoints.
// SOMEIP_SD_MULTICAST_ENDPOINT is the SOME/IP-SD multicast destination (port 30490).
// SOMEIP_DEFAULT_UDP_ENDPOINT and SOMEIP_DEFAULT_TCP_ENDPOINT are unresolved application
// endpoints: empty address, port 0, not a remote destination, and not the SD port. They
// are not a substitute application port. An ephemeral local bind is an explicit address
// with port 0.

/// The SOME/IP-SD multicast destination. The C++ has it as a constant object; an
/// address owns its bytes here, so it is made on request.
pub fn someip_sd_multicast_endpoint() -> Endpoint {
    Endpoint::with_protocol(b"239.255.255.251", 30490, TransportProtocol::MULTICAST_UDP)
}

/// The unresolved UDP application endpoint.
pub const SOMEIP_DEFAULT_UDP_ENDPOINT: Endpoint = Endpoint::unresolved();

/// The unresolved TCP application endpoint.
pub const SOMEIP_DEFAULT_TCP_ENDPOINT: Endpoint =
    Endpoint { address: String::new(), port: 0, protocol: TransportProtocol::TCP };

fn is_valid_ipv4(address: &[u8]) -> bool {
    if address.is_empty() || address.len() > 15 {
        return false;
    }

    let mut octets = 0;
    let mut pos = 0;

    while pos < address.len() && octets < 4 {
        if !address[pos].is_ascii_digit() {
            return false;
        }

        let start = pos;
        while pos < address.len() && address[pos].is_ascii_digit() {
            pos += 1;
        }

        let digit_len = pos - start;
        if digit_len == 0 || digit_len > 3 {
            return false;
        }

        let val =
            address[start..pos].iter().fold(0_u32, |val, digit| val * 10 + u32::from(digit - b'0'));
        if val > 255 {
            return false;
        }

        // Reject leading zeros (e.g., "01.02.03.04")
        if digit_len > 1 && address[start] == b'0' {
            return false;
        }

        octets += 1;

        if octets < 4 {
            if pos >= address.len() || address[pos] != b'.' {
                return false;
            }
            pos += 1;
        }
    }

    octets == 4 && pos == address.len()
}

/// Where `needle` first starts in `haystack` at or after `from`: `std::string::find`.
fn find(haystack: &[u8], needle: &[u8], from: usize) -> Option<usize> {
    let tail = haystack.get(from..)?;
    tail.windows(needle.len()).position(|window| window == needle).map(|at| at + from)
}

fn is_valid_ipv6(address: &[u8]) -> bool {
    if address.is_empty() || address.len() > 39 {
        return false;
    }

    if address.iter().any(|c| !c.is_ascii_hexdigit() && *c != b':') {
        return false;
    }

    let double_colon = find(address, b"::", 0);
    if let Some(double_colon) = double_colon
        && find(address, b"::", double_colon + 2).is_some()
    {
        return false;
    }

    let first = address[0];
    let last = address[address.len() - 1];
    match double_colon {
        None => {
            if first == b':' || last == b':' {
                return false;
            }
        }
        Some(double_colon) => {
            // Leading ':' is only valid as part of "::" (address starts with "::")
            if first == b':' && double_colon != 0 {
                return false;
            }
            // Trailing ':' is only valid as part of "::" (address ends with "::")
            if last == b':' && !address.ends_with(b"::") {
                return false;
            }
        }
    }

    // Reject ":::" by checking for three consecutive colons
    if find(address, b":::", 0).is_some() {
        return false;
    }

    let mut groups = 0;
    let mut pos = 0;
    let mut compression_used = false;

    while pos <= address.len() {
        let next = find(address, b":", pos).unwrap_or(address.len());

        let len = next - pos;
        if len > 0 {
            if len > 4 {
                return false;
            }
            groups += 1;
        } else if let Some(double_colon) = double_colon {
            // Allow a single "::" compression sequence (two adjacent colons). When "::"
            // appears mid-string, the first ':' is consumed as a group separator, so the
            // empty token may land at double_colon+1.
            if !compression_used && (pos == double_colon || pos == double_colon + 1) {
                compression_used = true;
            } else if compression_used && pos == double_colon + 1 {
                // Second ':' from the same "::" token; valid, nothing to count.
            } else if pos > 0 && next < address.len() {
                return false;
            }
        } else if pos > 0 && next < address.len() {
            return false;
        }

        if next == address.len() {
            break;
        }
        pos = next + 1;
    }

    if double_colon.is_some() {
        // "::" can compress one or more 16-bit groups, including all 8 groups.
        return groups <= 7;
    }
    groups == 8
}

fn is_multicast_ipv4(address: &[u8]) -> bool {
    if !is_valid_ipv4(address) {
        return false;
    }

    // Extract first octet
    let first_octet = address
        .iter()
        .take_while(|c| **c != b'.')
        .fold(0_u32, |val, digit| val * 10 + u32::from(digit - b'0'));

    // IPv4 multicast range: 224.0.0.0 to 239.255.255.255
    (224..=239).contains(&first_octet)
}
