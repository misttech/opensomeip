// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// tests/test_endpoint.cpp. Every case there has a counterpart here. The Endpoint::Hash
// functor has no counterpart: the three Hash cases hash with the standard hasher through
// Endpoint's Hash. The two self-assignment cases cannot assign an object to itself, as
// Rust has no assignment operator to guard: CopyAssignmentSelfAssignment assigns a clone
// of the endpoint to it, and MoveAssignmentSelfAssignment moves the endpoint out and back.
//
// Endpoint unit tests with MC/DC coverage for address validation logic.
//
// MC/DC (Modified Condition/Decision Coverage) requires that each boolean sub-condition in
// a compound decision independently affects the outcome. Tests below are structured so
// that each condition in multi-condition predicates is toggled while holding others
// constant.
//
// Tests REQ_TRANSPORT_006, REQ_TRANSPORT_014.

extern crate std;

use std::collections::HashSet;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::string::ToString;

use crate::{
    Endpoint, SOMEIP_DEFAULT_TCP_ENDPOINT, SOMEIP_DEFAULT_UDP_ENDPOINT, TransportProtocol,
    someip_sd_multicast_endpoint,
};

/// What the C++ `Endpoint::Hash` functor gives: the endpoint's hash.
fn hasher(endpoint: &Endpoint) -> u64 {
    let mut state = DefaultHasher::new();
    endpoint.hash(&mut state);
    state.finish()
}

// ============================================================================
// Construction & accessors
// ============================================================================

#[test]
fn default_constructor() {
    let ep = Endpoint::default();
    assert!(ep.get_address().is_empty());
    assert_eq!(ep.get_port(), 0);
    assert_ne!(ep.get_port(), 30490);
    assert_eq!(ep.get_protocol(), TransportProtocol::UDP);
    assert!(!ep.is_valid());
}

#[test]
fn port_zero_with_explicit_address_remains_valid() {
    let any = Endpoint::with_protocol(b"0.0.0.0", 0, TransportProtocol::UDP);
    assert!(any.is_valid());
    assert_eq!(any.get_port(), 0);

    let loopback = Endpoint::with_protocol(b"127.0.0.1", 0, TransportProtocol::TCP);
    assert!(loopback.is_valid());
    assert_eq!(loopback.get_port(), 0);
}

#[test]
fn parameterized_constructor() {
    let ep = Endpoint::with_protocol(b"192.168.1.1", 5000, TransportProtocol::TCP);
    assert_eq!(ep.get_address(), b"192.168.1.1");
    assert_eq!(ep.get_port(), 5000);
    assert_eq!(ep.get_protocol(), TransportProtocol::TCP);
}

#[test]
fn default_protocol_is_udp() {
    let ep = Endpoint::new(b"10.0.0.1", 1234);
    assert_eq!(ep.get_protocol(), TransportProtocol::UDP);
}

#[test]
fn copy_constructor() {
    let original = Endpoint::with_protocol(b"10.0.0.1", 8080, TransportProtocol::TCP);
    let copy = original.clone();

    assert_eq!(copy.get_address(), original.get_address());
    assert_eq!(copy.get_port(), original.get_port());
    assert_eq!(copy.get_protocol(), original.get_protocol());
}

#[test]
fn move_constructor() {
    let original = Endpoint::with_protocol(b"10.0.0.1", 8080, TransportProtocol::TCP);
    let moved = original;

    assert_eq!(moved.get_address(), b"10.0.0.1");
    assert_eq!(moved.get_port(), 8080);
    assert_eq!(moved.get_protocol(), TransportProtocol::TCP);
}

#[test]
fn copy_assignment() {
    let a = Endpoint::with_protocol(b"10.0.0.1", 1111, TransportProtocol::TCP);
    let mut b = Endpoint::with_protocol(b"192.168.0.1", 2222, TransportProtocol::UDP);

    b.clone_from(&a);
    assert_eq!(b.get_address(), b"10.0.0.1");
    assert_eq!(b.get_port(), 1111);
    assert_eq!(b.get_protocol(), TransportProtocol::TCP);
}

#[test]
fn copy_assignment_self_assignment() {
    let mut a = Endpoint::with_protocol(b"10.0.0.1", 1111, TransportProtocol::TCP);
    let copy = a.clone();
    a.clone_from(&copy);
    assert_eq!(a.get_address(), b"10.0.0.1");
    assert_eq!(a.get_port(), 1111);
}

// b's first value is never read, as in the C++.
#[test]
#[allow(unused_assignments)]
fn move_assignment() {
    let a = Endpoint::with_protocol(b"10.0.0.1", 1111, TransportProtocol::TCP);
    let mut b = Endpoint::default();

    b = a;
    assert_eq!(b.get_address(), b"10.0.0.1");
    assert_eq!(b.get_port(), 1111);
    assert_eq!(b.get_protocol(), TransportProtocol::TCP);
}

#[test]
#[allow(clippy::almost_swapped)] // moving out and back is the nearest to a self-move
fn move_assignment_self_assignment() {
    let mut a = Endpoint::with_protocol(b"10.0.0.1", 1111, TransportProtocol::TCP);
    let moved = a;
    a = moved;
    assert_eq!(a.get_port(), 1111);
}

#[test]
fn setters() {
    let mut ep = Endpoint::default();
    ep.set_address(b"192.168.0.1");
    ep.set_port(9999);
    ep.set_protocol(TransportProtocol::MULTICAST_UDP);

    assert_eq!(ep.get_address(), b"192.168.0.1");
    assert_eq!(ep.get_port(), 9999);
    assert_eq!(ep.get_protocol(), TransportProtocol::MULTICAST_UDP);
}

// ============================================================================
// IPv4 validation — MC/DC
//
// is_valid_ipv4 has these compound decisions:
//   D1: address.empty() || address.size() > 15
//   D2: digit_len == 0 || digit_len > 3
//   D3: val < 0 || val > 255          (val < 0 unreachable with atoi on digits)
//   D4: digit_len > 1 && address[start] == '0'
//   D5: octets == 4 && pos == address.size()
// ============================================================================

#[test]
fn ipv4_valid_basic_addresses() {
    assert!(Endpoint::new(b"0.0.0.0", 1).is_valid());
    assert!(Endpoint::new(b"255.255.255.255", 1).is_valid());
    assert!(Endpoint::new(b"127.0.0.1", 1).is_valid());
    assert!(Endpoint::new(b"192.168.1.100", 1).is_valid());
    assert!(Endpoint::new(b"1.2.3.4", 1).is_valid());
}

// D1: address.empty()=T  →  return false
#[test]
fn ipv4_mcdc_d1_empty_address() {
    let ep = Endpoint::new(b"", 1);
    assert!(!ep.is_valid());
    assert!(!ep.is_ipv4());
}

// D1: address.size()>15=T, empty=F  →  return false
#[test]
fn ipv4_mcdc_d1_too_long() {
    let ep = Endpoint::new(b"1234.1234.1234.12", 1); // 17 chars
    assert!(!ep.is_valid());
    assert!(!ep.is_ipv4());
}

// D1: both F  →  continue
#[test]
fn ipv4_mcdc_d1_normal_length() {
    assert!(Endpoint::new(b"1.2.3.4", 1).is_ipv4());
}

// D2: digit_len==0=T  →  consecutive dots "1..2.3"
#[test]
fn ipv4_mcdc_d2_empty_octet() {
    assert!(!Endpoint::new(b"1..2.3", 1).is_ipv4());
}

// D2: digit_len>3=T, digit_len==0=F  →  4-digit octet
#[test]
fn ipv4_mcdc_d2_four_digit_octet() {
    assert!(!Endpoint::new(b"1234.0.0.1", 1).is_ipv4());
}

// D2: both F  →  valid digit count (1-3)
#[test]
fn ipv4_mcdc_d2_valid_digit_len() {
    assert!(Endpoint::new(b"10.20.30.40", 1).is_ipv4());
}

// D3: val > 255  →  e.g. "256.0.0.1"
#[test]
fn ipv4_mcdc_d3_octet_too_large() {
    assert!(!Endpoint::new(b"256.0.0.1", 1).is_ipv4());
    assert!(!Endpoint::new(b"0.0.0.999", 1).is_ipv4());
}

// D3: val in range  →  valid
#[test]
fn ipv4_mcdc_d3_boundary_octets() {
    assert!(Endpoint::new(b"0.0.0.0", 1).is_ipv4());
    assert!(Endpoint::new(b"255.255.255.255", 1).is_ipv4());
}

// D4: digit_len>1=T && address[start]=='0'=T  →  leading zero rejected
#[test]
fn ipv4_mcdc_d4_leading_zero() {
    assert!(!Endpoint::new(b"01.2.3.4", 1).is_ipv4());
    assert!(!Endpoint::new(b"1.02.3.4", 1).is_ipv4());
    assert!(!Endpoint::new(b"1.2.03.4", 1).is_ipv4());
    assert!(!Endpoint::new(b"1.2.3.04", 1).is_ipv4());
}

// D4: digit_len>1=T && address[start]=='0'=F  →  multi-digit, no leading zero
#[test]
fn ipv4_mcdc_d4_multi_digit_no_leading_zero() {
    assert!(Endpoint::new(b"12.34.56.78", 1).is_ipv4());
}

// D4: digit_len>1=F  →  single digit, condition short-circuits
#[test]
fn ipv4_mcdc_d4_single_digit() {
    assert!(Endpoint::new(b"1.2.3.4", 1).is_ipv4());
}

// D5: octets!=4  →  too few octets
#[test]
fn ipv4_mcdc_d5_too_few_octets() {
    assert!(!Endpoint::new(b"1.2.3", 1).is_ipv4());
    assert!(!Endpoint::new(b"1.2", 1).is_ipv4());
    assert!(!Endpoint::new(b"1", 1).is_ipv4());
}

// D5: octets==4 but trailing chars
#[test]
fn ipv4_mcdc_d5_trailing_characters() {
    assert!(!Endpoint::new(b"1.2.3.4.", 1).is_ipv4());
    assert!(!Endpoint::new(b"1.2.3.4.5", 1).is_ipv4());
}

// D5: octets==4 && pos==size  →  valid
#[test]
fn ipv4_mcdc_d5_exact_four_octets() {
    assert!(Endpoint::new(b"1.2.3.4", 1).is_ipv4());
}

#[test]
fn ipv4_non_digit_character() {
    assert!(!Endpoint::new(b"1.2.a.4", 1).is_ipv4());
    assert!(!Endpoint::new(b"abc.def.ghi.jkl", 1).is_ipv4());
}

// ============================================================================
// IPv6 validation — MC/DC
//
// is_valid_ipv6 key decisions:
//   D1: address.empty() || address.size() > 39
//   D2: !isxdigit(c) && c != ':'
//   D3: double-colon count > 1
//   D4: no "::" and leading/trailing ':'
//   D5: ":::" present
//   D6: group len > 4
//   D7: with "::" → groups <= 7; without → groups == 8
// ============================================================================

#[test]
fn ipv6_valid_full_address() {
    assert!(Endpoint::new(b"2001:0db8:85a3:0000:0000:8a2e:0370:7334", 1).is_valid());
    assert!(Endpoint::new(b"2001:db8:85a3:0:0:8a2e:370:7334", 1).is_valid());
}

#[test]
fn ipv6_valid_loopback() {
    assert!(Endpoint::new(b"::1", 1).is_valid());
    assert!(Endpoint::new(b"::1", 1).is_ipv6());
}

#[test]
fn ipv6_valid_all_zeros() {
    assert!(Endpoint::new(b"::", 1).is_ipv6());
}

// D1: empty  →  false
#[test]
fn ipv6_mcdc_d1_empty() {
    let ep = Endpoint::new(b"", 1);
    assert!(!ep.is_ipv6());
}

// D1: too long (>39 chars)  →  false
#[test]
fn ipv6_mcdc_d1_too_long() {
    // 40 chars: "2001:0db8:85a3:0000:0000:8a2e:0370:73341"
    let ep = Endpoint::new(b"2001:0db8:85a3:0000:0000:8a2e:0370:73341", 1);
    assert!(!ep.is_ipv6());
}

// D2: non-hex, non-colon character  →  false
#[test]
fn ipv6_mcdc_d2_invalid_char() {
    assert!(!Endpoint::new(b"2001:db8:85a3::8a2e:370:xyz1", 1).is_ipv6());
    assert!(!Endpoint::new(b"2001:db8:85a3::8a2e:370:733g", 1).is_ipv6());
}

// D2: valid chars (hex digits + colons only)
#[test]
fn ipv6_mcdc_d2_all_valid_chars() {
    assert!(Endpoint::new(b"abcd:ef01:2345:6789:ABCD:EF01:2345:6789", 1).is_ipv6());
}

// D3: two "::" sequences  →  false
#[test]
fn ipv6_mcdc_d3_multiple_double_colons() {
    assert!(!Endpoint::new(b"2001::db8::1", 1).is_ipv6());
}

// D4: no "::" but leading ':'
#[test]
fn ipv6_mcdc_d4_leading_colon_no_compression() {
    assert!(!Endpoint::new(b":2001:db8:85a3:0:0:8a2e:370:7334", 1).is_ipv6());
}

// D4: no "::" but trailing ':'
#[test]
fn ipv6_mcdc_d4_trailing_colon_no_compression() {
    assert!(!Endpoint::new(b"2001:db8:85a3:0:0:8a2e:370:7334:", 1).is_ipv6());
}

// D5: triple colon ":::"
#[test]
fn ipv6_mcdc_d5_triple_colon() {
    assert!(!Endpoint::new(b"2001:::db8:85a3:0:0:8a2e:370", 1).is_ipv6());
}

// D6: group with >4 hex digits
#[test]
fn ipv6_mcdc_d6_group_too_long() {
    assert!(!Endpoint::new(b"20011:db8:85a3:0:0:8a2e:370:7334", 1).is_ipv6());
}

// D7: without "::" → needs exactly 8 groups
#[test]
fn ipv6_mcdc_d7_too_few_groups_no_compression() {
    assert!(!Endpoint::new(b"2001:db8:85a3:0:0:8a2e:370", 1).is_ipv6()); // 7 groups
}

#[test]
fn ipv6_mcdc_d7_too_many_groups_no_compression() {
    assert!(!Endpoint::new(b"2001:db8:85a3:0:0:8a2e:370:7334:1", 1).is_ipv6()); // 9 groups
}

// D7: with "::" → groups <= 7 is valid
#[test]
fn ipv6_mcdc_d7_compression_valid() {
    assert!(Endpoint::new(b"2001:db8::1", 1).is_ipv6()); // 3 groups + ::
    assert!(Endpoint::new(b"fe80::1", 1).is_ipv6()); // 2 groups + ::
    assert!(Endpoint::new(b"::ffff:192:168", 1).is_ipv6()); // 3 groups + ::
}

// D7: with "::" but 8+ groups → invalid (too many groups even with compression)
#[test]
fn ipv6_mcdc_d7_compression_too_many_groups() {
    assert!(!Endpoint::new(b"1:2:3:4:5:6:7::8", 1).is_ipv6()); // 8 groups + ::
}

// Regression: leading/trailing ':' that is NOT part of "::"
#[test]
fn ipv6_regression_leading_colon_not_part_of_compression() {
    assert!(!Endpoint::new(b":1::", 1).is_ipv6());
    assert!(!Endpoint::new(b":1:2:3:4:5::", 1).is_ipv6());
}

#[test]
fn ipv6_regression_trailing_colon_not_part_of_compression() {
    assert!(!Endpoint::new(b"1::2:", 1).is_ipv6());
    assert!(!Endpoint::new(b"::1:", 1).is_ipv6());
}

// ============================================================================
// is_valid() — MC/DC for the top-level disjunction
//
//   is_valid() = is_valid_ipv4(addr) || is_valid_ipv6(addr)
//   MC/DC requires:
//     ipv4=T ⇒ result=T  (regardless of ipv6)
//     ipv4=F, ipv6=T ⇒ result=T
//     ipv4=F, ipv6=F ⇒ result=F
// ============================================================================

#[test]
fn is_valid_mcdc_ipv4_true() {
    assert!(Endpoint::new(b"10.0.0.1", 1).is_valid());
}

#[test]
fn is_valid_mcdc_ipv4_false_ipv6_true() {
    assert!(Endpoint::new(b"::1", 1).is_valid());
}

#[test]
fn is_valid_mcdc_both_false() {
    assert!(!Endpoint::new(b"not-an-ip", 1).is_valid());
    assert!(!Endpoint::new(b"", 1).is_valid());
    assert!(!Endpoint::new(b"999.999.999.999", 1).is_valid());
}

// ============================================================================
// Multicast detection
// ============================================================================

#[test]
fn multicast_valid_range() {
    assert!(Endpoint::new(b"224.0.0.0", 1).is_multicast());
    assert!(Endpoint::new(b"224.0.0.1", 1).is_multicast());
    assert!(Endpoint::new(b"239.255.255.255", 1).is_multicast());
    assert!(Endpoint::new(b"232.1.2.3", 1).is_multicast());
}

#[test]
fn multicast_below_range() {
    assert!(!Endpoint::new(b"223.255.255.255", 1).is_multicast());
    assert!(!Endpoint::new(b"192.168.1.1", 1).is_multicast());
}

#[test]
fn multicast_above_range() {
    assert!(!Endpoint::new(b"240.0.0.1", 1).is_multicast());
    assert!(!Endpoint::new(b"255.255.255.255", 1).is_multicast());
}

#[test]
fn multicast_invalid_address_is_not_multicast() {
    assert!(!Endpoint::new(b"not-an-ip", 1).is_multicast());
    assert!(!Endpoint::new(b"::1", 1).is_multicast());
}

// ============================================================================
// to_string
// ============================================================================

#[test]
fn to_string_udp() {
    let ep = Endpoint::with_protocol(b"192.168.1.1", 30490, TransportProtocol::UDP);
    assert_eq!(ep.to_string(), "udp://192.168.1.1:30490");
}

#[test]
fn to_string_tcp() {
    let ep = Endpoint::with_protocol(b"10.0.0.1", 5000, TransportProtocol::TCP);
    assert_eq!(ep.to_string(), "tcp://10.0.0.1:5000");
}

#[test]
fn to_string_multicast() {
    let ep = Endpoint::with_protocol(b"239.1.2.3", 30490, TransportProtocol::MULTICAST_UDP);
    assert_eq!(ep.to_string(), "multicast://239.1.2.3:30490");
}

// ============================================================================
// Comparison operators
// ============================================================================

#[test]
#[allow(clippy::nonminimal_bool)] // the operator under test is the one written
fn equality_operator() {
    let a = Endpoint::with_protocol(b"10.0.0.1", 5000, TransportProtocol::UDP);
    let b = Endpoint::with_protocol(b"10.0.0.1", 5000, TransportProtocol::UDP);
    let c = Endpoint::with_protocol(b"10.0.0.2", 5000, TransportProtocol::UDP);
    let d = Endpoint::with_protocol(b"10.0.0.1", 5001, TransportProtocol::UDP);
    let e = Endpoint::with_protocol(b"10.0.0.1", 5000, TransportProtocol::TCP);

    assert!(a == b);
    assert!(!(a == c)); // different address
    assert!(!(a == d)); // different port
    assert!(!(a == e)); // different protocol
}

#[test]
#[allow(clippy::nonminimal_bool)] // the operator under test is the one written
fn inequality_operator() {
    let a = Endpoint::with_protocol(b"10.0.0.1", 5000, TransportProtocol::UDP);
    let b = Endpoint::with_protocol(b"10.0.0.1", 5000, TransportProtocol::UDP);
    let c = Endpoint::with_protocol(b"10.0.0.2", 5000, TransportProtocol::UDP);

    assert!(!(a != b));
    assert!(a != c);
}

#[test]
#[allow(clippy::nonminimal_bool)] // the operator under test is the one written
fn less_than_operator_protocol_ordering() {
    let udp = Endpoint::with_protocol(b"10.0.0.1", 5000, TransportProtocol::UDP);
    let tcp = Endpoint::with_protocol(b"10.0.0.1", 5000, TransportProtocol::TCP);
    let mcast = Endpoint::with_protocol(b"10.0.0.1", 5000, TransportProtocol::MULTICAST_UDP);

    assert!(udp < tcp);
    assert!(tcp < mcast);
    assert!(!(mcast < udp));
}

#[test]
#[allow(clippy::nonminimal_bool)] // the operator under test is the one written
fn less_than_operator_address_ordering() {
    let a = Endpoint::with_protocol(b"10.0.0.1", 5000, TransportProtocol::UDP);
    let b = Endpoint::with_protocol(b"10.0.0.2", 5000, TransportProtocol::UDP);

    assert!(a < b);
    assert!(!(b < a));
}

#[test]
#[allow(clippy::nonminimal_bool)] // the operator under test is the one written
fn less_than_operator_port_ordering() {
    let a = Endpoint::with_protocol(b"10.0.0.1", 5000, TransportProtocol::UDP);
    let b = Endpoint::with_protocol(b"10.0.0.1", 5001, TransportProtocol::UDP);

    assert!(a < b);
    assert!(!(b < a));
}

// ============================================================================
// Hash function
// ============================================================================

#[test]
fn hash_same_endpoints_same_hash() {
    let a = Endpoint::with_protocol(b"10.0.0.1", 5000, TransportProtocol::UDP);
    let b = Endpoint::with_protocol(b"10.0.0.1", 5000, TransportProtocol::UDP);

    assert_eq!(hasher(&a), hasher(&b));
}

#[test]
#[allow(clippy::eq_op)] // hashing the same endpoint twice is the test
fn hash_consistent_for_same_endpoint() {
    let a = Endpoint::with_protocol(b"10.0.0.1", 5000, TransportProtocol::UDP);
    let b = Endpoint::with_protocol(b"10.0.0.2", 5000, TransportProtocol::UDP);

    assert_eq!(hasher(&a), hasher(&a));
    assert_eq!(hasher(&b), hasher(&b));
}

#[test]
fn hash_usable_in_unordered_set() {
    let mut endpoints = HashSet::new();

    endpoints.insert(Endpoint::with_protocol(b"10.0.0.1", 5000, TransportProtocol::UDP));
    endpoints.insert(Endpoint::with_protocol(b"10.0.0.1", 5000, TransportProtocol::UDP));
    endpoints.insert(Endpoint::with_protocol(b"10.0.0.2", 5000, TransportProtocol::UDP));

    assert_eq!(endpoints.len(), 2);
}

// ============================================================================
// Predefined endpoints
// ============================================================================

#[test]
fn predefined_endpoints() {
    assert_eq!(someip_sd_multicast_endpoint().get_address(), b"239.255.255.251");
    assert_eq!(someip_sd_multicast_endpoint().get_port(), 30490);
    assert_eq!(someip_sd_multicast_endpoint().get_protocol(), TransportProtocol::MULTICAST_UDP);
    assert!(someip_sd_multicast_endpoint().is_multicast());
    assert!(someip_sd_multicast_endpoint().is_valid());

    assert!(SOMEIP_DEFAULT_UDP_ENDPOINT.get_address().is_empty());
    assert_eq!(SOMEIP_DEFAULT_UDP_ENDPOINT.get_port(), 0);
    assert_ne!(SOMEIP_DEFAULT_UDP_ENDPOINT.get_port(), someip_sd_multicast_endpoint().get_port());
    assert_eq!(SOMEIP_DEFAULT_UDP_ENDPOINT.get_protocol(), TransportProtocol::UDP);
    assert!(!SOMEIP_DEFAULT_UDP_ENDPOINT.is_valid());

    assert!(SOMEIP_DEFAULT_TCP_ENDPOINT.get_address().is_empty());
    assert_eq!(SOMEIP_DEFAULT_TCP_ENDPOINT.get_port(), 0);
    assert_ne!(SOMEIP_DEFAULT_TCP_ENDPOINT.get_port(), someip_sd_multicast_endpoint().get_port());
    assert_eq!(SOMEIP_DEFAULT_TCP_ENDPOINT.get_protocol(), TransportProtocol::TCP);
    assert!(!SOMEIP_DEFAULT_TCP_ENDPOINT.is_valid());
}

// ============================================================================
// IPv4 edge cases
// ============================================================================

#[test]
fn ipv4_single_zero_octet() {
    assert!(Endpoint::new(b"0.0.0.0", 1).is_ipv4());
}

#[test]
fn ipv4_max_length_valid() {
    assert!(Endpoint::new(b"255.255.255.255", 1).is_ipv4()); // 15 chars exactly
}

#[test]
fn ipv4_dot_only() {
    assert!(!Endpoint::new(b"...", 1).is_ipv4());
}

#[test]
fn ipv4_starts_with_dot() {
    assert!(!Endpoint::new(b".1.2.3", 1).is_ipv4());
}

#[test]
fn ipv4_ends_with_dot() {
    assert!(!Endpoint::new(b"1.2.3.", 1).is_ipv4());
}

// ============================================================================
// IPv6 edge cases
// ============================================================================

#[test]
fn ipv6_single_group() {
    assert!(!Endpoint::new(b"2001", 1).is_ipv6());
}

#[test]
fn ipv6_compression_at_start() {
    assert!(Endpoint::new(b"::1:2:3:4:5:6", 1).is_ipv6()); // 6 groups + ::
}

#[test]
fn ipv6_compression_at_end() {
    assert!(Endpoint::new(b"1:2:3:4:5:6::", 1).is_ipv6()); // 6 groups + ::
}

#[test]
fn ipv6_compression_in_middle() {
    assert!(Endpoint::new(b"1:2::5:6:7:8", 1).is_ipv6()); // 6 groups + ::
}

#[test]
fn ipv6_max_groups_with_compression() {
    assert!(Endpoint::new(b"1:2:3:4:5:6::7", 1).is_ipv6()); // 7 groups + :: = ok
}

// ============================================================================
// is_ipv4 / is_ipv6 mutual exclusivity
// ============================================================================

#[test]
fn ipv4_is_not_ipv6() {
    let ep = Endpoint::new(b"192.168.1.1", 1);
    assert!(ep.is_ipv4());
    assert!(!ep.is_ipv6());
}

#[test]
fn ipv6_is_not_ipv4() {
    let ep = Endpoint::new(b"::1", 1);
    assert!(!ep.is_ipv4());
    assert!(ep.is_ipv6());
}
