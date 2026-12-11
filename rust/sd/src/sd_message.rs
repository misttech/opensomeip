// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0
//
// Ported from include/sd/sd_message.h and src/sd/sd_message.cpp,
// Copyright (c) 2025 Vinicius Tadeu Zein.

//! The Service Discovery message, its entries and its options, ported from
//! `sd/sd_message.h` and `src/sd/sd_message.cpp`.
//!
//! The C++ has a base class for entries and one for options, with the kinds derived
//! from them and held in a `std::variant`. Here each base is a trait, each kind a
//! struct, and each variant an enum.
//!
//! Satisfies feat_req_someipsd_300, feat_req_someipsd_301.

use core::ops::{Deref, DerefMut};

use opensomeip_platform::buffer_pool::ByteBuffer;
use opensomeip_platform::console;
use opensomeip_platform::containers::{String, Vector};
use opensomeip_platform::net;

use crate::sd_types::{
    EntryType, OptionType, SdConfig, SdSessionIdCounter, sd_address_in_configured_subnet,
};

/// What every entry starts with: the fields of the C++ `SdEntry` base class.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SdEntryHeader {
    entry_type: EntryType,
    index1: u8,
    index2: u8,
    num_opts1: u8,
    num_opts2: u8,
    ttl: u32,
}

impl SdEntryHeader {
    const fn new(entry_type: EntryType) -> Self {
        Self { entry_type, index1: 0, index2: 0, num_opts1: 0, num_opts2: 0, ttl: 0 }
    }

    /// The sixteen bytes of an entry, with the fields of the kind left zero.
    ///
    /// Implements REQ_ARCH_001, REQ_SD_001, REQ_SD_002, REQ_SD_003, REQ_SD_004,
    /// REQ_SD_005, REQ_SD_006, REQ_SD_007, REQ_SD_010, REQ_SD_011, REQ_SD_012,
    /// REQ_SD_013, REQ_SD_014, REQ_SD_020, REQ_SD_021, REQ_SD_022, REQ_SD_023,
    /// REQ_SD_024, REQ_SD_025, REQ_SD_026, REQ_SD_030, REQ_SD_031, REQ_SD_032,
    /// REQ_SD_033, REQ_SD_034, REQ_SD_035.
    fn serialize(&self) -> ByteBuffer {
        // SD entry is exactly 16 bytes per SOME/IP-SD spec
        let mut data = alloc::vec![0_u8; 16];
        data[0] = self.entry_type.0; // Byte 0: Type
        data[1] = self.index1; // Byte 1: Index 1st options run
        data[2] = self.index2; // Byte 2: Index 2nd options run
        // Byte 3: #Opt1 (upper 4 bits) | #Opt2 (lower 4 bits)
        data[3] = (self.num_opts1 << 4) | (self.num_opts2 & 0x0F);
        // Bytes 4-8: Service ID, Instance ID, Major Version — the kind writes them
        // Bytes 9-11: TTL (24-bit)
        data[9..12].copy_from_slice(&self.ttl.to_be_bytes()[1..]);
        // Bytes 12-15: Minor Version or EventGroup fields — the kind writes them
        data
    }

    /// Reads bytes 0-3 of an entry. Bytes 4-15 are the kind's.
    ///
    /// Implements REQ_SD_001_E01, REQ_SD_001_E02, REQ_SD_010_E01, REQ_SD_010_E02,
    /// REQ_SD_020_E01, REQ_SD_020_E02, REQ_SD_021_E01, REQ_SD_022_E01.
    fn deserialize(&mut self, data: &[u8], offset: &mut usize) -> bool {
        let Some(entry) = offset.checked_add(16).and_then(|end| data.get(*offset..end)) else {
            return false;
        };
        self.entry_type = EntryType(entry[0]);
        self.index1 = entry[1];
        self.index2 = entry[2];
        self.num_opts1 = (entry[3] >> 4) & 0x0F;
        self.num_opts2 = entry[3] & 0x0F;
        *offset += 4;
        true
    }
}

/// An SD entry: the C++ `SdEntry` base class.
///
/// Implements REQ_SD_200A, REQ_SD_200B, REQ_SD_200C.
pub trait SdEntry {
    /// The fields every entry has.
    fn header(&self) -> &SdEntryHeader;
    /// The fields every entry has, to change them.
    fn header_mut(&mut self) -> &mut SdEntryHeader;

    /// The entry's sixteen bytes.
    fn serialize(&self) -> ByteBuffer;
    /// Reads the entry from `data` at `offset`, which moves past it.
    fn deserialize(&mut self, data: &[u8], offset: &mut usize) -> bool;

    /// The entry's type.
    fn get_type(&self) -> EntryType {
        self.header().entry_type
    }
    /// The entry's time to live, in seconds.
    fn get_ttl(&self) -> u32 {
        self.header().ttl
    }
    /// Sets the time to live.
    fn set_ttl(&mut self, ttl: u32) {
        self.header_mut().ttl = ttl;
    }
    /// Where the entry's first run of options starts.
    fn get_index1(&self) -> u8 {
        self.header().index1
    }
    /// Sets where the first run of options starts.
    fn set_index1(&mut self, index: u8) {
        self.header_mut().index1 = index;
    }
    /// How many options the first run has.
    fn get_num_opts1(&self) -> u8 {
        self.header().num_opts1
    }
    /// Sets how many options the first run has.
    fn set_num_opts1(&mut self, n: u8) {
        self.header_mut().num_opts1 = n;
    }
    /// Where the entry's second run of options starts.
    fn get_index2(&self) -> u8 {
        self.header().index2
    }
    /// Sets where the second run of options starts.
    fn set_index2(&mut self, index: u8) {
        self.header_mut().index2 = index;
    }
    /// How many options the second run has.
    fn get_num_opts2(&self) -> u8 {
        self.header().num_opts2
    }
    /// Sets how many options the second run has.
    fn set_num_opts2(&mut self, n: u8) {
        self.header_mut().num_opts2 = n;
    }
}

/// A service entry: Find, Offer or Stop Offer. Implements REQ_SD_200B.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ServiceEntry {
    header: SdEntryHeader,
    service_id: u16,
    instance_id: u16,
    major_version: u8,
    minor_version: u32,
}

impl Default for ServiceEntry {
    fn default() -> Self {
        Self::new(EntryType::FIND_SERVICE)
    }
}

impl ServiceEntry {
    /// An entry of a type, with every other field zero.
    pub const fn new(entry_type: EntryType) -> Self {
        Self {
            header: SdEntryHeader::new(entry_type),
            service_id: 0,
            instance_id: 0,
            major_version: 0,
            minor_version: 0,
        }
    }

    /// The service.
    pub fn get_service_id(&self) -> u16 {
        self.service_id
    }
    /// Sets the service.
    pub fn set_service_id(&mut self, id: u16) {
        self.service_id = id;
    }
    /// The instance.
    pub fn get_instance_id(&self) -> u16 {
        self.instance_id
    }
    /// Sets the instance.
    pub fn set_instance_id(&mut self, id: u16) {
        self.instance_id = id;
    }
    /// The major version.
    pub fn get_major_version(&self) -> u8 {
        self.major_version
    }
    /// Sets the major version.
    pub fn set_major_version(&mut self, version: u8) {
        self.major_version = version;
    }
    /// The minor version.
    pub fn get_minor_version(&self) -> u32 {
        self.minor_version
    }
    /// Sets the minor version.
    pub fn set_minor_version(&mut self, version: u32) {
        self.minor_version = version;
    }
}

impl SdEntry for ServiceEntry {
    fn header(&self) -> &SdEntryHeader {
        &self.header
    }
    fn header_mut(&mut self) -> &mut SdEntryHeader {
        &mut self.header
    }

    /// Implements REQ_SD_040, REQ_SD_041, REQ_SD_042, REQ_SD_043, REQ_SD_044,
    /// REQ_SD_045, REQ_SD_046, REQ_SD_050, REQ_SD_051, REQ_SD_052, REQ_SD_053,
    /// REQ_SD_054, REQ_SD_055, REQ_SD_056.
    fn serialize(&self) -> ByteBuffer {
        let mut data = self.header.serialize();
        data[4..6].copy_from_slice(&self.service_id.to_be_bytes()); // Bytes 4-5: Service ID
        data[6..8].copy_from_slice(&self.instance_id.to_be_bytes()); // Bytes 6-7: Instance ID
        data[8] = self.major_version; // Byte 8: Major Version
        // Bytes 12-15: Minor Version (32-bit per SOME/IP-SD spec)
        data[12..16].copy_from_slice(&self.minor_version.to_be_bytes());
        data
    }

    /// Implements REQ_SD_040_E01, REQ_SD_041_E01, REQ_SD_044_E01, REQ_SD_050_E01,
    /// REQ_SD_052_E01.
    fn deserialize(&mut self, data: &[u8], offset: &mut usize) -> bool {
        if !self.header.deserialize(data, offset) {
            return false;
        }
        // The header consumed bytes 0-3; the entry's other twelve bytes follow.
        let Some(d) = data.get(*offset..*offset + 12) else {
            return false;
        };
        self.service_id = u16::from_be_bytes([d[0], d[1]]);
        self.instance_id = u16::from_be_bytes([d[2], d[3]]);
        self.major_version = d[4];
        self.header.ttl = u32::from_be_bytes([0, d[5], d[6], d[7]]);
        self.minor_version = u32::from_be_bytes([d[8], d[9], d[10], d[11]]);
        *offset += 12;
        true
    }
}

/// Event Group Entry (Subscribe/Unsubscribe Event Group).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EventGroupEntry {
    header: SdEntryHeader,
    service_id: u16,
    instance_id: u16,
    eventgroup_id: u16,
    major_version: u8,
    reserved_12bit: u16,
    counter: u8,
}

impl Default for EventGroupEntry {
    fn default() -> Self {
        Self::new(EntryType::SUBSCRIBE_EVENTGROUP)
    }
}

impl EventGroupEntry {
    /// An entry of a type, with every other field zero.
    pub const fn new(entry_type: EntryType) -> Self {
        Self {
            header: SdEntryHeader::new(entry_type),
            service_id: 0,
            instance_id: 0,
            eventgroup_id: 0,
            major_version: 0,
            reserved_12bit: 0,
            counter: 0,
        }
    }

    /// The service.
    pub fn get_service_id(&self) -> u16 {
        self.service_id
    }
    /// Sets the service.
    pub fn set_service_id(&mut self, id: u16) {
        self.service_id = id;
    }
    /// The instance.
    pub fn get_instance_id(&self) -> u16 {
        self.instance_id
    }
    /// Sets the instance.
    pub fn set_instance_id(&mut self, id: u16) {
        self.instance_id = id;
    }
    /// The eventgroup.
    pub fn get_eventgroup_id(&self) -> u16 {
        self.eventgroup_id
    }
    /// Sets the eventgroup.
    pub fn set_eventgroup_id(&mut self, id: u16) {
        self.eventgroup_id = id;
    }
    /// The major version.
    pub fn get_major_version(&self) -> u8 {
        self.major_version
    }
    /// Sets the major version.
    pub fn set_major_version(&mut self, version: u8) {
        self.major_version = version;
    }
    /// The twelve reserved bits.
    pub fn get_reserved_12bit(&self) -> u16 {
        self.reserved_12bit
    }
    /// Sets the twelve reserved bits.
    pub fn set_reserved_12bit(&mut self, reserved: u16) {
        self.reserved_12bit = reserved & 0x0FFF;
    }
    /// Initial Data Requested flag (bit 3 of the 12-bit reserved field, wire bit 7 of
    /// byte 13).
    pub fn get_initial_data_requested(&self) -> bool {
        self.reserved_12bit & 0x0008 != 0
    }
    /// Sets the Initial Data Requested flag.
    pub fn set_initial_data_requested(&mut self, requested: bool) {
        let cleared = self.reserved_12bit & !0x0008;
        self.reserved_12bit = if requested { cleared | 0x0008 } else { cleared };
    }
    /// The four-bit counter.
    pub fn get_counter(&self) -> u8 {
        self.counter
    }
    /// Sets the four-bit counter.
    pub fn set_counter(&mut self, counter: u8) {
        self.counter = counter & 0x0F;
    }
}

impl SdEntry for EventGroupEntry {
    fn header(&self) -> &SdEntryHeader {
        &self.header
    }
    fn header_mut(&mut self) -> &mut SdEntryHeader {
        &mut self.header
    }

    /// Implements REQ_SD_060, REQ_SD_061, REQ_SD_062, REQ_SD_063, REQ_SD_064,
    /// REQ_SD_065, REQ_SD_066, REQ_SD_071, REQ_SD_072, REQ_SD_073, REQ_SD_075,
    /// REQ_SD_076, REQ_SD_077.
    fn serialize(&self) -> ByteBuffer {
        let mut data = self.header.serialize();
        data[4..6].copy_from_slice(&self.service_id.to_be_bytes()); // Bytes 4-5: Service ID
        data[6..8].copy_from_slice(&self.instance_id.to_be_bytes()); // Bytes 6-7: Instance ID
        data[8] = self.major_version; // Byte 8: Major Version
        // Bytes 12-13: reserved (12 bit) + counter (4 bit), big-endian
        let packed = ((self.reserved_12bit & 0x0FFF) << 4) | u16::from(self.counter & 0x0F);
        data[12..14].copy_from_slice(&packed.to_be_bytes());
        // Bytes 14-15: EventGroup ID
        data[14..16].copy_from_slice(&self.eventgroup_id.to_be_bytes());
        data
    }

    /// Implements REQ_SD_060_E01, REQ_SD_060_E02, REQ_SD_061_E01, REQ_SD_062_E01,
    /// REQ_SD_064_E01, REQ_SD_070_E01, REQ_SD_075_E01.
    fn deserialize(&mut self, data: &[u8], offset: &mut usize) -> bool {
        if !self.header.deserialize(data, offset) {
            return false;
        }
        let Some(d) = data.get(*offset..*offset + 12) else {
            return false;
        };
        self.service_id = u16::from_be_bytes([d[0], d[1]]);
        self.instance_id = u16::from_be_bytes([d[2], d[3]]);
        self.major_version = d[4];
        self.header.ttl = u32::from_be_bytes([0, d[5], d[6], d[7]]);
        let packed = u16::from_be_bytes([d[8], d[9]]);
        self.reserved_12bit = (packed >> 4) & 0x0FFF;
        self.counter = (packed & 0x0F) as u8;
        self.eventgroup_id = u16::from_be_bytes([d[10], d[11]]);
        *offset += 12;
        true
    }
}

/// What every option starts with: the fields of the C++ `SdOption` base class.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SdOptionHeader {
    option_type: OptionType,
    length: u16,
}

impl SdOptionHeader {
    const fn new(option_type: OptionType) -> Self {
        Self { option_type, length: 0 }
    }

    /// The four bytes an option starts with, the Length as `length`.
    fn serialize(&self, length: u16) -> ByteBuffer {
        let mut data = ByteBuffer::new();
        data.extend_from_slice(&length.to_be_bytes()); // Length (2 bytes)
        data.push(self.option_type.0); // Type (1 byte)
        data.push(0); // Reserved (1 byte)
        data
    }

    fn deserialize(&mut self, data: &[u8], offset: &mut usize) -> bool {
        let Some(d) = offset.checked_add(4).and_then(|end| data.get(*offset..end)) else {
            return false;
        };
        self.length = u16::from_be_bytes([d[0], d[1]]);
        self.option_type = OptionType(d[2]);
        // d[3] is the reserved byte
        *offset += 4;
        true
    }
}

/// SD Option base class.
pub trait SdOption {
    /// The fields every option has.
    fn option_header(&self) -> &SdOptionHeader;

    /// The option's bytes.
    fn serialize(&self) -> ByteBuffer;
    /// Reads the option from `data` at `offset`, which moves past it.
    fn deserialize(&mut self, data: &[u8], offset: &mut usize) -> bool;

    /// The option's type.
    fn get_type(&self) -> OptionType {
        self.option_header().option_type
    }
    /// The Length the option was read with.
    fn get_length(&self) -> u16 {
        self.option_header().length
    }
}

/// The address `inet_pton` reads from dotted text, in network byte order, or zero if
/// the text is no address, as the C++ setters leave it.
fn ipv4_from_string(ip_address: &[u8]) -> u32 {
    net::inet_pton(ip_address).unwrap_or(0)
}

/// Tells the console of an option whose address is none or all ones. The C++ writes
/// this to `std::cout`, and goes on.
fn warn_invalid_address(what: &str, ipv4_address: u32) {
    // Only 0.0.0.0 and 255.255.255.255 come here, so every octet is the same.
    let octet: &[u8] = if ipv4_address == 0 { b"0" } else { b"255" };
    console::write(b"Warning: Invalid IP address in ");
    console::write(what.as_bytes());
    console::write(b" option: ");
    for i in 0..4 {
        if i > 0 {
            console::write(b".");
        }
        console::write(octet);
    }
    console::write(b"\n");
}

/// The eight bytes an IPv4 option carries after its header, read from the wire: the
/// address in network byte order, the protocol and the port.
fn read_ipv4_option_tail(
    header: &SdOptionHeader,
    data: &[u8],
    offset: &mut usize,
    what: &str,
) -> Option<(u32, u8, u16)> {
    if header.length != 9 {
        return None;
    }
    let d = data.get(*offset..offset.checked_add(8)?)?;
    // IPv4 Address (4 wire bytes in NBO)
    let ipv4_address = u32::from_ne_bytes([d[0], d[1], d[2], d[3]]);
    // Validate IP address (REQ_SD_064_E01). Continue processing despite invalid address
    if ipv4_address == 0 || ipv4_address == 0xFFFF_FFFF {
        warn_invalid_address(what, ipv4_address);
    }
    // d[4] is the reserved byte
    let protocol = d[5];
    let port = u16::from_be_bytes([d[6], d[7]]);
    *offset += 8;
    Some((ipv4_address, protocol, port))
}

/// An IPv4 option's bytes: the header with Length 9, the address, a reserved byte, the
/// protocol and the port.
fn serialize_ipv4_option(
    header: &SdOptionHeader,
    ipv4_address: u32,
    protocol: u8,
    port: u16,
) -> ByteBuffer {
    // Length covers everything except Length(2) and Type(1) fields:
    // Reserved(1) + IPv4(4) + Reserved(1) + Proto(1) + Port(2) = 9
    let mut data = header.serialize(9);
    // IPv4 Address (4 bytes, network byte order on the wire, as it is held)
    data.extend_from_slice(&ipv4_address.to_ne_bytes());
    data.push(0); // Reserved (1 byte)
    data.push(protocol); // Protocol (1 byte)
    data.extend_from_slice(&port.to_be_bytes()); // Port (2 bytes)
    data
}

/// IPv4 Endpoint Option.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct IPv4EndpointOption {
    header: SdOptionHeader,
    protocol: u8,
    ipv4_address: u32,
    port: u16,
}

impl Default for IPv4EndpointOption {
    fn default() -> Self {
        Self::new()
    }
}

impl IPv4EndpointOption {
    /// An option with no address yet.
    pub const fn new() -> Self {
        Self {
            header: SdOptionHeader::new(OptionType::IPV4_ENDPOINT),
            protocol: 0,
            ipv4_address: 0,
            port: 0,
        }
    }

    /// The transport protocol: 0x11 for UDP, 0x06 for TCP.
    pub fn get_protocol(&self) -> u8 {
        self.protocol
    }
    /// Sets the transport protocol.
    pub fn set_protocol(&mut self, protocol: u8) {
        self.protocol = protocol;
    }
    /// The address, in network byte order.
    pub fn get_ipv4_address(&self) -> u32 {
        self.ipv4_address
    }
    /// Sets the address, in network byte order.
    pub fn set_ipv4_address(&mut self, address: u32) {
        self.ipv4_address = address;
    }
    /// The port.
    pub fn get_port(&self) -> u16 {
        self.port
    }
    /// Sets the port.
    pub fn set_port(&mut self, port: u16) {
        self.port = port;
    }
    /// Sets the address from dotted text, or to zero if the text is no address.
    pub fn set_ipv4_address_from_string(&mut self, ip_address: &[u8]) {
        self.ipv4_address = ipv4_from_string(ip_address);
    }
    /// The address as dotted text.
    pub fn get_ipv4_address_string(&self) -> String {
        net::inet_ntop(self.ipv4_address)
    }
}

impl SdOption for IPv4EndpointOption {
    fn option_header(&self) -> &SdOptionHeader {
        &self.header
    }

    /// Implements REQ_SD_120.
    fn serialize(&self) -> ByteBuffer {
        serialize_ipv4_option(&self.header, self.ipv4_address, self.protocol, self.port)
    }

    /// Implements REQ_SD_064_E01.
    fn deserialize(&mut self, data: &[u8], offset: &mut usize) -> bool {
        if !self.header.deserialize(data, offset) {
            return false;
        }
        let Some((ipv4_address, protocol, port)) =
            read_ipv4_option_tail(&self.header, data, offset, "endpoint")
        else {
            return false;
        };
        (self.ipv4_address, self.protocol, self.port) = (ipv4_address, protocol, port);
        true
    }
}

/// IPv4 SD Endpoint Option (Type 0x24, Length 0x0009).
///
/// Same wire layout as IPv4 Endpoint Option. The type marks the sender's SD endpoint,
/// which is not an application/event endpoint and is not referenced by entries.
///
/// The C++ derives it from IPv4EndpointOption; here it holds one and gives its methods.
///
/// Implements REQ_SD_122, REQ_SD_236. Satisfies feat_req_someipsd_1085,
/// feat_req_someipsd_1086, feat_req_someipsd_1087.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct IPv4SdEndpointOption(IPv4EndpointOption);

impl Default for IPv4SdEndpointOption {
    fn default() -> Self {
        Self::new()
    }
}

impl IPv4SdEndpointOption {
    /// An option with no address yet.
    pub const fn new() -> Self {
        let mut option = IPv4EndpointOption::new();
        option.header.option_type = OptionType::IPV4_SD_ENDPOINT;
        Self(option)
    }
}

impl Deref for IPv4SdEndpointOption {
    type Target = IPv4EndpointOption;

    fn deref(&self) -> &IPv4EndpointOption {
        &self.0
    }
}

impl DerefMut for IPv4SdEndpointOption {
    fn deref_mut(&mut self) -> &mut IPv4EndpointOption {
        &mut self.0
    }
}

impl SdOption for IPv4SdEndpointOption {
    fn option_header(&self) -> &SdOptionHeader {
        &self.0.header
    }
    fn serialize(&self) -> ByteBuffer {
        self.0.serialize()
    }
    fn deserialize(&mut self, data: &[u8], offset: &mut usize) -> bool {
        self.0.deserialize(data, offset)
    }
}

/// IPv4 Multicast Option.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct IPv4MulticastOption {
    header: SdOptionHeader,
    ipv4_address: u32,
    protocol: u8,
    port: u16,
}

impl Default for IPv4MulticastOption {
    fn default() -> Self {
        Self::new()
    }
}

impl IPv4MulticastOption {
    /// A UDP option with no address yet.
    pub const fn new() -> Self {
        Self {
            header: SdOptionHeader::new(OptionType::IPV4_MULTICAST),
            ipv4_address: 0,
            protocol: 0x11,
            port: 0,
        }
    }

    /// The group's address, in network byte order.
    pub fn get_ipv4_address(&self) -> u32 {
        self.ipv4_address
    }
    /// Sets the group's address, in network byte order.
    pub fn set_ipv4_address(&mut self, address: u32) {
        self.ipv4_address = address;
    }
    /// The transport protocol.
    pub fn get_protocol(&self) -> u8 {
        self.protocol
    }
    /// Sets the transport protocol.
    pub fn set_protocol(&mut self, protocol: u8) {
        self.protocol = protocol;
    }
    /// The port.
    pub fn get_port(&self) -> u16 {
        self.port
    }
    /// Sets the port.
    pub fn set_port(&mut self, port: u16) {
        self.port = port;
    }
    /// Sets the address from dotted text, or to zero if the text is no address.
    pub fn set_ipv4_address_from_string(&mut self, ip_address: &[u8]) {
        self.ipv4_address = ipv4_from_string(ip_address);
    }
    /// The address as dotted text.
    pub fn get_ipv4_address_string(&self) -> String {
        net::inet_ntop(self.ipv4_address)
    }
}

impl SdOption for IPv4MulticastOption {
    fn option_header(&self) -> &SdOptionHeader {
        &self.header
    }

    /// Implements REQ_SD_132, REQ_SD_160.
    fn serialize(&self) -> ByteBuffer {
        serialize_ipv4_option(&self.header, self.ipv4_address, self.protocol, self.port)
    }

    /// Implements REQ_SD_064_E01.
    fn deserialize(&mut self, data: &[u8], offset: &mut usize) -> bool {
        if !self.header.deserialize(data, offset) {
            return false;
        }
        let Some((ipv4_address, protocol, port)) =
            read_ipv4_option_tail(&self.header, data, offset, "multicast")
        else {
            return false;
        };
        (self.ipv4_address, self.protocol, self.port) = (ipv4_address, protocol, port);
        true
    }
}

const IPV6_OPTION_LENGTH: u16 = 0x0015;
const IPV6_ADDRESS_BYTES: usize = 16;
/// address + reserved + proto + port
const IPV6_OPTION_TAIL_BYTES: usize = 20;

fn serialize_ipv6_option(
    header: &SdOptionHeader,
    address: &[u8; 16],
    protocol: u8,
    port: u16,
) -> ByteBuffer {
    let mut data = header.serialize(IPV6_OPTION_LENGTH);
    data.extend_from_slice(address);
    data.push(0); // reserved
    data.push(protocol);
    data.extend_from_slice(&port.to_be_bytes());
    data
}

fn read_ipv6_option_tail(
    header: &SdOptionHeader,
    data: &[u8],
    offset: &mut usize,
) -> Option<([u8; 16], u8, u16)> {
    if header.length != IPV6_OPTION_LENGTH {
        return None;
    }
    let d = data.get(*offset..offset.checked_add(IPV6_OPTION_TAIL_BYTES)?)?;
    let mut address = [0_u8; IPV6_ADDRESS_BYTES];
    address.copy_from_slice(&d[..IPV6_ADDRESS_BYTES]);
    // d[16] is the reserved byte
    let protocol = d[17];
    let port = u16::from_be_bytes([d[18], d[19]]);
    *offset += IPV6_OPTION_TAIL_BYTES;
    Some((address, protocol, port))
}

/// Uncompressed 8-hextet form; codecs do not require AF_INET6.
fn format_ipv6_address(address: &[u8; 16]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut text = String::with_capacity(39);
    for (group, pair) in address.chunks_exact(2).enumerate() {
        if group > 0 {
            text.push(b':');
        }
        for byte in pair {
            text.push(HEX[usize::from(byte >> 4)]);
            text.push(HEX[usize::from(byte & 0x0F)]);
        }
    }
    text
}

macro_rules! ipv6_option {
    ($(#[$doc:meta])* $name:ident, $option_type:expr, $protocol:expr) => {
        $(#[$doc])*
        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        pub struct $name {
            header: SdOptionHeader,
            ipv6_address: [u8; 16],
            protocol: u8,
            port: u16,
        }

        impl Default for $name {
            fn default() -> Self {
                Self::new()
            }
        }

        impl $name {
            /// An option with no address yet.
            pub const fn new() -> Self {
                Self {
                    header: SdOptionHeader::new($option_type),
                    ipv6_address: [0; 16],
                    protocol: $protocol,
                    port: 0,
                }
            }

            /// The transport protocol.
            pub fn get_protocol(&self) -> u8 {
                self.protocol
            }
            /// Sets the transport protocol.
            pub fn set_protocol(&mut self, protocol: u8) {
                self.protocol = protocol;
            }
            /// The address.
            pub fn get_ipv6_address(&self) -> &[u8; 16] {
                &self.ipv6_address
            }
            /// Sets the address.
            pub fn set_ipv6_address(&mut self, address: &[u8; 16]) {
                self.ipv6_address = *address;
            }
            /// The port.
            pub fn get_port(&self) -> u16 {
                self.port
            }
            /// Sets the port.
            pub fn set_port(&mut self, port: u16) {
                self.port = port;
            }
            /// The address as eight groups of four hex digits.
            pub fn get_ipv6_address_string(&self) -> String {
                format_ipv6_address(&self.ipv6_address)
            }
        }

        impl SdOption for $name {
            fn option_header(&self) -> &SdOptionHeader {
                &self.header
            }

            fn serialize(&self) -> ByteBuffer {
                serialize_ipv6_option(&self.header, &self.ipv6_address, self.protocol, self.port)
            }

            fn deserialize(&mut self, data: &[u8], offset: &mut usize) -> bool {
                if !self.header.deserialize(data, offset) {
                    return false;
                }
                let Some((address, protocol, port)) =
                    read_ipv6_option_tail(&self.header, data, offset)
                else {
                    return false;
                };
                (self.ipv6_address, self.protocol, self.port) = (address, protocol, port);
                true
            }
        }
    };
}

ipv6_option! {
    /// IPv6 Endpoint Option (Type 0x06, Length 0x0015).
    ///
    /// Implements REQ_SD_067, REQ_SD_068, REQ_SD_069, REQ_SD_070, REQ_SD_233. Satisfies
    /// feat_req_someipsd_140, feat_req_someipsd_163, feat_req_someipsd_164.
    IPv6EndpointOption, OptionType::IPV6_ENDPOINT, 0
}

ipv6_option! {
    /// IPv6 SD Endpoint Option (Type 0x26, Length 0x0015).
    ///
    /// Same wire layout as the IPv6 Endpoint Option. The type marks the sender's SD
    /// socket. It is not an application or event endpoint, and entries must not
    /// reference it. The C++ derives it from IPv6EndpointOption; here the same macro
    /// gives it the same methods.
    ///
    /// Implements REQ_SD_123. Satisfies feat_req_someipsd_1101.
    IPv6SdEndpointOption, OptionType::IPV6_SD_ENDPOINT, 0
}

ipv6_option! {
    /// IPv6 Multicast Option (Type 0x16, Length 0x0015, UDP only).
    ///
    /// Implements REQ_SD_074, REQ_SD_235. Satisfies feat_req_someipsd_737,
    /// feat_req_someipsd_738, feat_req_someipsd_739, feat_req_someipsd_750.
    IPv6MulticastOption, OptionType::IPV6_MULTICAST, 0x11
}

/// Configuration option for SD messages.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConfigurationOption {
    header: SdOptionHeader,
    config_string: String,
}

impl Default for ConfigurationOption {
    fn default() -> Self {
        Self::new()
    }
}

impl ConfigurationOption {
    /// An option with an empty configuration string.
    pub const fn new() -> Self {
        Self {
            header: SdOptionHeader::new(OptionType::CONFIGURATION),
            config_string: String::new(),
        }
    }

    /// The configuration string.
    pub fn get_configuration_string(&self) -> &String {
        &self.config_string
    }
    /// Sets the configuration string.
    pub fn set_configuration_string(&mut self, config: &[u8]) {
        self.config_string = config.to_vec();
    }
}

impl SdOption for ConfigurationOption {
    fn option_header(&self) -> &SdOptionHeader {
        &self.header
    }

    /// Implements REQ_SD_071, REQ_SD_072, REQ_SD_243.
    fn serialize(&self) -> ByteBuffer {
        // Length covers everything after Length(2) and Type(1) fields:
        // Reserved(1) + config_string = 1 + config_string.size()
        let mut data = self.header.serialize((1 + self.config_string.len()) as u16);
        data.extend_from_slice(&self.config_string);
        data
    }

    /// Implements REQ_SD_236, REQ_SD_243.
    fn deserialize(&mut self, data: &[u8], offset: &mut usize) -> bool {
        if !self.header.deserialize(data, offset) {
            return false;
        }

        // The length includes the Reserved byte (already consumed with the header). The
        // actual config string length is length - 1.
        if self.header.length < 1 {
            return false;
        }
        let config_len = usize::from(self.header.length - 1);
        let Some(config) = data.get(*offset..*offset + config_len) else {
            return false;
        };

        // Extract configuration string
        self.config_string = config.to_vec();
        *offset += config_len;
        true
    }
}

/// An entry of either kind: the C++ `std::variant<ServiceEntry, EventGroupEntry>`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SdEntryStorage {
    /// A service entry.
    Service(ServiceEntry),
    /// An eventgroup entry.
    EventGroup(EventGroupEntry),
}

impl SdEntryStorage {
    /// The entry, whatever its kind: the C++ `get_entry_ptr`.
    pub fn as_entry(&self) -> &dyn SdEntry {
        match self {
            SdEntryStorage::Service(entry) => entry,
            SdEntryStorage::EventGroup(entry) => entry,
        }
    }

    /// The entry, whatever its kind, to change it.
    pub fn as_entry_mut(&mut self) -> &mut dyn SdEntry {
        match self {
            SdEntryStorage::Service(entry) => entry,
            SdEntryStorage::EventGroup(entry) => entry,
        }
    }

    /// The service entry, if that is the kind: the C++ `std::get_if<ServiceEntry>`.
    pub fn as_service(&self) -> Option<&ServiceEntry> {
        match self {
            SdEntryStorage::Service(entry) => Some(entry),
            SdEntryStorage::EventGroup(_) => None,
        }
    }

    /// The eventgroup entry, if that is the kind.
    pub fn as_event_group(&self) -> Option<&EventGroupEntry> {
        match self {
            SdEntryStorage::EventGroup(entry) => Some(entry),
            SdEntryStorage::Service(_) => None,
        }
    }
}

impl From<ServiceEntry> for SdEntryStorage {
    fn from(entry: ServiceEntry) -> Self {
        SdEntryStorage::Service(entry)
    }
}

impl From<EventGroupEntry> for SdEntryStorage {
    fn from(entry: EventGroupEntry) -> Self {
        SdEntryStorage::EventGroup(entry)
    }
}

/// An option of any kind: the C++ `std::variant` of the seven options.
#[derive(Clone, Debug, PartialEq, Eq)]
#[allow(missing_docs)]
pub enum SdOptionStorage {
    Configuration(ConfigurationOption),
    IPv4Endpoint(IPv4EndpointOption),
    IPv4SdEndpoint(IPv4SdEndpointOption),
    IPv4Multicast(IPv4MulticastOption),
    IPv6Endpoint(IPv6EndpointOption),
    IPv6SdEndpoint(IPv6SdEndpointOption),
    IPv6Multicast(IPv6MulticastOption),
}

impl SdOptionStorage {
    /// The option, whatever its kind: the C++ `get_option_ptr`.
    pub fn as_option(&self) -> &dyn SdOption {
        match self {
            SdOptionStorage::Configuration(option) => option,
            SdOptionStorage::IPv4Endpoint(option) => option,
            SdOptionStorage::IPv4SdEndpoint(option) => option,
            SdOptionStorage::IPv4Multicast(option) => option,
            SdOptionStorage::IPv6Endpoint(option) => option,
            SdOptionStorage::IPv6SdEndpoint(option) => option,
            SdOptionStorage::IPv6Multicast(option) => option,
        }
    }
}

macro_rules! option_from {
    ($($kind:ident($option:ty),)*) => {
        $(impl From<$option> for SdOptionStorage {
            fn from(option: $option) -> Self {
                SdOptionStorage::$kind(option)
            }
        })*
    };
}

option_from! {
    Configuration(ConfigurationOption),
    IPv4Endpoint(IPv4EndpointOption),
    IPv4SdEndpoint(IPv4SdEndpointOption),
    IPv4Multicast(IPv4MulticastOption),
    IPv6Endpoint(IPv6EndpointOption),
    IPv6SdEndpoint(IPv6SdEndpointOption),
    IPv6Multicast(IPv6MulticastOption),
}

/// A Service Discovery message: the payload of a SOME/IP message to service 0xFFFF,
/// method 0x8100.
///
/// Implements REQ_SD_200A, REQ_SD_200C, REQ_MSG_113.
#[derive(Clone, Debug)]
pub struct SdMessage {
    flags: u8,
    reserved: u32,
    session_id: u16,
    /// True after deserialize has recorded option wire indexes.
    option_wire_index_valid: bool,
    /// True when wire index 0 was an IPv4 SD Endpoint Option.
    ipv4_sd_endpoint_wire_first: bool,
    /// Wire indexes of type 0x24 options. An entry index is 8 bits, so every index
    /// fits.
    ipv4_sd_endpoint_wire_bits: [u64; 4],
    /// True when wire index 0 was an IPv6 SD Endpoint Option.
    ipv6_sd_endpoint_wire_first: bool,
    /// Wire indexes of type 0x26 options. A run is an 8-bit index plus a 4-bit count,
    /// so it can reach index 269.
    ipv6_sd_endpoint_wire_bits: [u64; 5],
    /// Wire index of each stored option. Unknown options are absent.
    option_wire_indices: Vector<u16>,
    entries: Vector<SdEntryStorage>,
    options: Vector<SdOptionStorage>,
}

impl Default for SdMessage {
    fn default() -> Self {
        Self::new()
    }
}

impl SdMessage {
    /// A message with no entries and no options.
    pub const fn new() -> Self {
        Self {
            flags: 0,
            reserved: 0,
            session_id: 0,
            option_wire_index_valid: false,
            ipv4_sd_endpoint_wire_first: false,
            ipv4_sd_endpoint_wire_bits: [0; 4],
            ipv6_sd_endpoint_wire_first: false,
            ipv6_sd_endpoint_wire_bits: [0; 5],
            option_wire_indices: Vector::new(),
            entries: Vector::new(),
            options: Vector::new(),
        }
    }

    /// The flags byte.
    pub fn get_flags(&self) -> u8 {
        self.flags
    }
    /// Sets the flags byte.
    pub fn set_flags(&mut self, flags: u8) {
        self.flags = flags;
    }

    /// The 24 reserved bits.
    pub fn get_reserved(&self) -> u32 {
        self.reserved
    }
    /// Sets the 24 reserved bits.
    pub fn set_reserved(&mut self, reserved: u32) {
        self.reserved = reserved;
    }

    /// The entries.
    pub fn get_entries(&self) -> &Vector<SdEntryStorage> {
        &self.entries
    }
    /// Adds an entry. The C++ returns false if the entry vector is full, which only
    /// the static backend's can be.
    pub fn add_entry(&mut self, entry: impl Into<SdEntryStorage>) -> bool {
        self.entries.push(entry.into());
        true
    }

    /// The options.
    pub fn get_options(&self) -> &Vector<SdOptionStorage> {
        &self.options
    }
    /// Adds an option. The C++ returns false if the option vector is full, which only
    /// the static backend's can be.
    pub fn add_option(&mut self, option: impl Into<SdOptionStorage>) -> bool {
        self.options.push(option.into());
        true
    }

    /// The message's bytes.
    ///
    /// Implements REQ_SD_200A, REQ_SD_200B, REQ_SD_200C, REQ_SD_201, REQ_SD_202,
    /// REQ_SD_261, REQ_SD_282, REQ_SD_291, REQ_SD_301, REQ_SD_302, REQ_SD_303,
    /// REQ_SD_320, REQ_SD_331. Satisfies feat_req_someipsd_1187,
    /// feat_req_someipsd_1188.
    pub fn serialize(&self) -> ByteBuffer {
        let mut data = ByteBuffer::new();

        // Flags: keep Reboot, Unicast, and Explicit Initial Data Control. Reserved bits
        // 4-0 stay clear (REQ_SD_013).
        data.push(self.flags & 0xE0);

        // Reserved (3 bytes)
        data.extend_from_slice(&self.reserved.to_be_bytes()[1..]);

        // Length of Entries Array (4 bytes) - placeholder
        let entries_len_offset = data.len();
        data.extend_from_slice(&[0; 4]);

        // Entries Array
        let entries_start = data.len();
        for entry in &self.entries {
            data.extend_from_slice(&entry.as_entry().serialize());
        }
        let entries_length = (data.len() - entries_start) as u32;

        // Back-fill Length of Entries Array
        data[entries_len_offset..entries_len_offset + 4]
            .copy_from_slice(&entries_length.to_be_bytes());

        // Length of Options Array (4 bytes) - placeholder
        let options_len_offset = data.len();
        data.extend_from_slice(&[0; 4]);

        // Options Array
        let options_start = data.len();
        for option in &self.options {
            data.extend_from_slice(&option.as_option().serialize());
        }
        let options_length = (data.len() - options_start) as u32;

        // Back-fill Length of Options Array
        data[options_len_offset..options_len_offset + 4]
            .copy_from_slice(&options_length.to_be_bytes());

        data
    }

    /// Reads a message. Entries and options read are added to those the message
    /// holds, as in the C++.
    ///
    /// Implements REQ_SD_030_E01, REQ_SD_200A, REQ_SD_200B, REQ_SD_200C, REQ_SD_201,
    /// REQ_SD_202, REQ_SD_261, REQ_SD_282, REQ_SD_291, REQ_SD_301, REQ_SD_302,
    /// REQ_SD_303, REQ_SD_320.
    pub fn deserialize(&mut self, data: &[u8]) -> bool {
        self.option_wire_index_valid = false;
        self.ipv4_sd_endpoint_wire_first = false;
        self.ipv4_sd_endpoint_wire_bits = [0; 4];
        self.ipv6_sd_endpoint_wire_first = false;
        self.ipv6_sd_endpoint_wire_bits = [0; 5];
        self.option_wire_indices.clear();

        if data.len() < 12 {
            return false;
        }

        let word =
            |at: usize| u32::from_be_bytes([data[at], data[at + 1], data[at + 2], data[at + 3]]);

        // Flags (1 byte) + Reserved (3 bytes)
        self.flags = data[0];
        self.reserved = word(0) & 0x00FF_FFFF;
        let mut offset = 4;

        // Length of Entries Array (4 bytes)
        let entries_length = word(offset) as usize;
        offset += 4;

        if entries_length > data.len() - offset {
            return false;
        }

        if !entries_length.is_multiple_of(16) {
            return false;
        }

        // Parse entries (each entry is exactly 16 bytes)
        let entries_end = offset + entries_length;
        while offset + 16 <= entries_end {
            match data[offset] {
                0x00 | 0x01 => {
                    let mut entry = ServiceEntry::default();
                    if !entry.deserialize(data, &mut offset) {
                        return false;
                    }
                    self.entries.push(entry.into());
                }
                0x06 | 0x07 => {
                    let mut entry = EventGroupEntry::default();
                    if !entry.deserialize(data, &mut offset) {
                        return false;
                    }
                    self.entries.push(entry.into());
                }
                // Unknown entry types are skipped (16-byte entries) without failing the
                // whole message. Known types that fail deserialize still fail.
                _ => offset += 16,
            }
        }

        // Length of Options Array (4 bytes)
        if offset + 4 > data.len() {
            return true; // no options section present
        }

        let options_length = word(offset) as usize;
        offset += 4;

        if options_length > data.len() - offset {
            return false;
        }

        // Parse options. Wire index counts every option, including ones that are
        // skipped, so a later 0x24 is not treated as the first option.
        self.option_wire_index_valid = true;
        let options_end = offset + options_length;
        let mut wire_index: u16 = 0;
        while offset < options_end {
            if offset + 4 > data.len() {
                return false;
            }

            // Options start with length(2) + type(1) + reserved(1). Peek at the type
            // byte (offset + 2) to determine the option kind.
            let option: Option<SdOptionStorage> = match OptionType(data[offset + 2]) {
                OptionType::CONFIGURATION => read_option::<ConfigurationOption>(data, &mut offset),
                OptionType::IPV4_ENDPOINT => read_option::<IPv4EndpointOption>(data, &mut offset),
                OptionType::IPV4_SD_ENDPOINT => {
                    let option = read_option::<IPv4SdEndpointOption>(data, &mut offset);
                    if option.is_some() {
                        if wire_index == 0 {
                            self.ipv4_sd_endpoint_wire_first = true;
                        }
                        if wire_index <= 0xFF {
                            self.ipv4_sd_endpoint_wire_bits[usize::from(wire_index / 64)] |=
                                1 << (wire_index % 64);
                        }
                    }
                    option
                }
                OptionType::IPV4_MULTICAST => read_option::<IPv4MulticastOption>(data, &mut offset),
                OptionType::IPV6_ENDPOINT => read_option::<IPv6EndpointOption>(data, &mut offset),
                OptionType::IPV6_MULTICAST => read_option::<IPv6MulticastOption>(data, &mut offset),
                OptionType::IPV6_SD_ENDPOINT => {
                    let declared =
                        usize::from(u16::from_be_bytes([data[offset], data[offset + 1]]));
                    // Length, type, and the declared body must lie inside the options
                    // array.
                    if offset + 3 + declared > options_end {
                        return false;
                    }
                    let option = read_option::<IPv6SdEndpointOption>(data, &mut offset);
                    if option.is_some() {
                        if wire_index == 0 {
                            self.ipv6_sd_endpoint_wire_first = true;
                        }
                        if wire_index < IPV6_SD_ENDPOINT_WIRE_BITS {
                            self.ipv6_sd_endpoint_wire_bits[usize::from(wire_index / 64)] |=
                                1 << (wire_index % 64);
                        }
                    }
                    option
                }
                _ => {
                    // Total option size = Length(2) + Type(1) + length_value where
                    // length_value includes Reserved(1) + option-specific data
                    let option_len =
                        usize::from(u16::from_be_bytes([data[offset], data[offset + 1]]));
                    if offset + 3 + option_len > options_end {
                        return false;
                    }
                    offset += 3 + option_len;
                    self.note_option_wire_index(wire_index);
                    wire_index = wire_index.saturating_add(1);
                    continue;
                }
            };
            let Some(option) = option else {
                return false;
            };
            self.options.push(option);
            self.note_option_wire_index(wire_index);
            wire_index = wire_index.saturating_add(1);
        }

        true
    }

    // Helper methods

    /// Whether the Reboot flag is set.
    pub fn is_reboot(&self) -> bool {
        self.flags & 0x80 != 0
    }
    /// Whether the Unicast flag is set.
    pub fn is_unicast(&self) -> bool {
        self.flags & 0x40 != 0
    }
    /// Explicit Initial Data Control Flag (third-highest SD header bit, 0x20).
    pub fn explicit_initial_data_control(&self) -> bool {
        self.flags & 0x20 != 0
    }

    /// The session ID the message was sent or will be sent with.
    pub fn get_session_id(&self) -> u16 {
        self.session_id
    }
    /// Sets the session ID.
    pub fn set_session_id(&mut self, id: u16) {
        self.session_id = id;
    }
    /// Whether the Reboot flag is set.
    pub fn get_reboot_flag(&self) -> bool {
        self.is_reboot()
    }

    fn set_flag(&mut self, flag: u8, on: bool) {
        self.flags = if on { self.flags | flag } else { self.flags & !flag };
    }

    /// Sets the Reboot flag.
    pub fn set_reboot(&mut self, reboot: bool) {
        self.set_flag(0x80, reboot);
    }
    /// Sets the Unicast flag.
    pub fn set_unicast(&mut self, unicast: bool) {
        self.set_flag(0x40, unicast);
    }
    /// Sets the Explicit Initial Data Control flag.
    pub fn set_explicit_initial_data_control(&mut self, enabled: bool) {
        self.set_flag(0x20, enabled);
    }

    /// First-on-the-wire IPv4 SD Endpoint Option, if it can be used: its address and
    /// port.
    ///
    /// Wire position is the option array index before unsupported options are skipped.
    /// A later 0x24 is ignored. UDP, a non-zero port, and a unicast address are
    /// required; multicast, broadcast, and the unspecified address do not replace the
    /// datagram source.
    ///
    /// Implements REQ_SD_236, REQ_SD_343. Satisfies feat_req_someipsd_1151,
    /// feat_req_someipsd_1152.
    pub fn ipv4_sd_endpoint(&self) -> Option<(String, u16)> {
        // Only a type 0x24 at wire index 0 can replace the datagram source.
        if !self.ipv4_sd_endpoint_wire_first {
            return None;
        }
        let option = self.options.iter().find_map(|stored| match stored {
            SdOptionStorage::IPv4SdEndpoint(option) => Some(option),
            _ => None,
        })?;
        // SD rides UDP. A non-UDP, empty, multicast, or broadcast endpoint does not
        // replace the datagram source.
        if option.get_protocol() != 0x11 || option.get_port() == 0 {
            return None;
        }
        let raw = option.get_ipv4_address();
        let first_octet = raw.to_ne_bytes()[0];
        if raw == 0 || raw == 0xFFFF_FFFF || (224..=239).contains(&first_octet) {
            return None;
        }
        let address = option.get_ipv4_address_string();
        (!address.is_empty()).then(|| (address, option.get_port()))
    }

    /// True when an entry option run includes an IPv4 SD Endpoint Option.
    ///
    /// Implements REQ_SD_343. Satisfies feat_req_someipsd_1114.
    pub fn entry_references_ipv4_sd_endpoint(&self, entry: &dyn SdEntry) -> bool {
        let runs = [
            (entry.get_index1(), entry.get_num_opts1()),
            (entry.get_index2(), entry.get_num_opts2()),
        ];
        let positions =
            |(index, count): (u8, u8)| (0..usize::from(count)).map(move |i| usize::from(index) + i);
        if self.option_wire_index_valid {
            let bits = &self.ipv4_sd_endpoint_wire_bits;
            return runs.into_iter().any(|run| {
                positions(run)
                    .filter(|pos| *pos <= 0xFF)
                    .any(|pos| bits[pos / 64] & (1 << (pos % 64)) != 0)
            });
        }
        // A run that reaches past the options ends there; the other run is still looked at.
        runs.into_iter().any(|run| {
            positions(run)
                .map_while(|pos| self.options.get(pos))
                .any(|option| matches!(option, SdOptionStorage::IPv4SdEndpoint(_)))
        })
    }

    /// Records `wire_index` for the option deserialize stored last, if it has none yet.
    fn note_option_wire_index(&mut self, wire_index: u16) {
        if self.options.len() > self.option_wire_indices.len() {
            self.option_wire_indices.push(wire_index);
        }
    }

    /// Stored option referenced by a wire index.
    ///
    /// After deserialize, `wire` counts every option on the wire, including ones that
    /// were not stored. A message that was not deserialized uses the storage position.
    /// `None` when that index has no stored option.
    pub fn option_at_wire_index(&self, wire: usize) -> Option<&SdOptionStorage> {
        if self.option_wire_index_valid {
            return self
                .option_wire_indices
                .iter()
                .zip(&self.options)
                .find(|(index, _)| usize::from(**index) == wire)
                .map(|(_, option)| option);
        }
        self.options.get(wire)
    }

    /// True when a referenced endpoint or SD endpoint is outside the subnet.
    ///
    /// Prefix 0 never matches. Only IPv4 endpoint and IPv4 SD endpoint options are
    /// checked. The entry index is the wire index, and a run is checked through its
    /// last position, including indexes above 255.
    ///
    /// Implements REQ_SD_357.
    pub fn entry_references_endpoint_outside_subnet(
        &self,
        entry: &dyn SdEntry,
        config: &SdConfig,
    ) -> bool {
        if config.sd_subnet_prefix == 0 {
            return false;
        }
        let run_outside = |index: u8, count: u8| {
            (0..usize::from(count)).any(|i| {
                let address = match self.option_at_wire_index(usize::from(index) + i) {
                    Some(SdOptionStorage::IPv4Endpoint(endpoint)) => {
                        endpoint.get_ipv4_address_string()
                    }
                    Some(SdOptionStorage::IPv4SdEndpoint(sd_endpoint)) => {
                        sd_endpoint.get_ipv4_address_string()
                    }
                    _ => return false,
                };
                !sd_address_in_configured_subnet(config, &address)
            })
        };
        run_outside(entry.get_index1(), entry.get_num_opts1())
            || run_outside(entry.get_index2(), entry.get_num_opts2())
    }

    /// First-on-the-wire IPv6 SD Endpoint Option, if it can be used: its address and
    /// port.
    ///
    /// Wire position is the option array index before unsupported options are skipped.
    /// A later 0x26 is ignored. UDP, a non-zero port, and a unicast address are
    /// required. The unspecified address and multicast do not replace the datagram
    /// source.
    ///
    /// Implements REQ_SD_123. Satisfies feat_req_someipsd_1100, feat_req_someipsd_1153,
    /// feat_req_someipsd_1154.
    pub fn ipv6_sd_endpoint(&self) -> Option<(String, u16)> {
        // Only a type 0x26 at wire index 0 can replace the datagram source.
        if !self.ipv6_sd_endpoint_wire_first {
            return None;
        }
        let option = self.options.iter().find_map(|stored| match stored {
            SdOptionStorage::IPv6SdEndpoint(option) => Some(option),
            _ => None,
        })?;
        // SD rides UDP. A non-UDP, empty, unspecified, or multicast endpoint does not
        // replace the datagram source.
        if option.get_protocol() != 0x11 || option.get_port() == 0 {
            return None;
        }
        let raw = option.get_ipv6_address();
        if raw.iter().all(|byte| *byte == 0) || raw[0] == 0xFF {
            return None;
        }
        let address = option.get_ipv6_address_string();
        (!address.is_empty()).then(|| (address, option.get_port()))
    }

    /// True when an entry option run includes an IPv6 SD Endpoint Option.
    ///
    /// Implements REQ_SD_123. Satisfies feat_req_someipsd_1113.
    pub fn entry_references_ipv6_sd_endpoint(&self, entry: &dyn SdEntry) -> bool {
        let runs = [
            (entry.get_index1(), entry.get_num_opts1()),
            (entry.get_index2(), entry.get_num_opts2()),
        ];
        let positions =
            |(index, count): (u8, u8)| (0..usize::from(count)).map(move |i| usize::from(index) + i);
        if self.option_wire_index_valid {
            let bits = &self.ipv6_sd_endpoint_wire_bits;
            return runs.into_iter().any(|run| {
                positions(run)
                    .filter(|pos| *pos < usize::from(IPV6_SD_ENDPOINT_WIRE_BITS))
                    .any(|pos| bits[pos / 64] & (1 << (pos % 64)) != 0)
            });
        }
        // A run that reaches past the options ends there; the other run is still looked at.
        runs.into_iter().any(|run| {
            positions(run)
                .map_while(|pos| self.options.get(pos))
                .any(|option| matches!(option, SdOptionStorage::IPv6SdEndpoint(_)))
        })
    }
}

/// The wire indexes `ipv6_sd_endpoint_wire_bits` records: an 8-bit index plus a 4-bit
/// count reaches 269.
const IPV6_SD_ENDPOINT_WIRE_BITS: u16 = 270;

fn hex_value(c: u8) -> Option<u8> {
    match c {
        b'0'..=b'9' => Some(c - b'0'),
        b'a'..=b'f' => Some(c - b'a' + 10),
        b'A'..=b'F' => Some(c - b'A' + 10),
        _ => None,
    }
}

/// The 16 bytes of IPv6 text, compressed or not. The text ends at its first NUL, as
/// the C++ reads a C string.
fn parse_ipv6_text(text: &[u8]) -> Option<[u8; 16]> {
    // The byte at `i`, or NUL past the end.
    let at = |i: usize| text.get(i).copied().unwrap_or(0);
    if at(0) == 0 {
        return None;
    }
    let mut groups = [0_u16; 8];
    let mut count = 0;
    let mut compress: Option<usize> = None;
    let mut p = 0;
    if at(0) == b':' {
        if at(1) != b':' {
            return None;
        }
        compress = Some(0);
        p = 2;
        if at(p) == 0 {
            return Some([0; 16]);
        }
    }
    while at(p) != 0 {
        if count >= groups.len() || hex_value(at(p)).is_none() {
            return None;
        }
        let mut value: u16 = 0;
        let mut digits = 0;
        while digits < 4
            && let Some(digit) = hex_value(at(p))
        {
            value = (value << 4) | u16::from(digit);
            digits += 1;
            p += 1;
        }
        if hex_value(at(p)).is_some() {
            return None;
        }
        groups[count] = value;
        count += 1;
        if at(p) == 0 {
            break;
        }
        if at(p) != b':' {
            return None;
        }
        p += 1;
        if at(p) == b':' {
            if compress.is_some() {
                return None;
            }
            compress = Some(count);
            p += 1;
        } else if at(p) == 0 {
            return None;
        }
    }
    match compress {
        None if count != groups.len() => return None,
        None => {}
        Some(_) if count >= groups.len() => return None,
        Some(head) => {
            let tail = count - head;
            let mut expanded = [0_u16; 8];
            expanded[..head].copy_from_slice(&groups[..head]);
            expanded[groups.len() - tail..].copy_from_slice(&groups[head..count]);
            groups = expanded;
        }
    }
    let mut out = [0_u8; 16];
    for (pair, group) in out.chunks_exact_mut(2).zip(groups) {
        pair.copy_from_slice(&group.to_be_bytes());
    }
    Some(out)
}

/// Expanded IPv6 text for one address.
///
/// Compressed and expanded spellings of the same address return the same eight-hextet
/// string. Text that is not an IPv6 address is returned unchanged.
pub fn canonical_ipv6_address(text: &[u8]) -> String {
    match parse_ipv6_text(text) {
        Some(raw) => format_ipv6_address(&raw),
        None => text.to_vec(),
    }
}

/// Reads an option of one kind at `offset`.
fn read_option<T>(data: &[u8], offset: &mut usize) -> Option<SdOptionStorage>
where
    T: SdOption + Default + Into<SdOptionStorage>,
{
    let mut option = T::default();
    option.deserialize(data, offset).then(|| option.into())
}

/// Stamp Unicast Flag=1 and Reboot Flag from the session counter.
///
/// Call this before `SdSessionIdCounter::next()` so the 0xFFFF datagram still carries
/// Reboot=1; the subsequent wrap clears `reboot_flag()` for later TX.
pub fn apply_sd_tx_flags(message: &mut SdMessage, counter: &SdSessionIdCounter) {
    message.set_unicast(true);
    message.set_reboot(counter.reboot_flag());
    // Advertise explicit initial-data control only because client and server both
    // implement the feature. Reserved flag bits stay clear on serialize.
    message.set_explicit_initial_data_control(true);
}

/// Reboot detection for one SD communication channel.
///
/// A channel is the resolved SD endpoint (IPv4 SD Endpoint Option when it is usable,
/// otherwise the datagram source), not the outer address alone. Multicast and unicast
/// reception on that endpoint are separate streams.
///
/// Implements REQ_SD_1084, REQ_SD_343. Satisfies feat_req_someipsd_1084,
/// feat_req_someipsd_764.
pub fn sd_reboot_detected(
    have_previous: bool,
    previous_reboot: bool,
    previous_session: u16,
    incoming_reboot: bool,
    incoming_session: u16,
) -> bool {
    if !have_previous {
        return false;
    }
    if !previous_reboot && incoming_reboot {
        return true;
    }
    previous_reboot && incoming_reboot && previous_session >= incoming_session
}

// Type aliases for convenience

/// An entry as a message holds it.
pub type SdEntryPtr = SdEntryStorage;
/// An option as a message holds it.
pub type SdOptionPtr = SdOptionStorage;
