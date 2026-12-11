// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0
//
// Ported from include/someip/message.h and src/someip/message.cpp,
// Copyright (c) 2025 Vinicius Tadeu Zein.

//! The SOME/IP message, ported from `someip/message.h` and `src/someip/message.cpp`.
//!
//! Satisfies feat_req_someip_538, feat_req_someip_539, feat_req_someip_540,
//! feat_req_someip_541, feat_req_someip_45, feat_req_someip_60, feat_req_someip_67,
//! feat_req_someip_83, feat_req_someip_100, feat_req_someip_101, feat_req_someip_103,
//! feat_req_someip_278.

use alloc::sync::Arc;
use core::fmt;

use opensomeip_common::Result;
use opensomeip_platform::buffer_pool::ByteBuffer;
use opensomeip_platform::time::{Instant, steady_now};

use crate::e2e::{
    DEFAULT_OFFSET_BITS, E2EHeader, E2EParseOptions, MAX_E2E_HEADER_SIZE, MAX_E2E_PREFIX_SIZE,
    check_e2e_layout, e2e_header_wire_index,
};
use crate::payload_view::PayloadView;
use crate::types::{
    self, MessageId, MessageType, RequestId, ReturnCode, SOMEIP_INTERFACE_VERSION,
    SOMEIP_PROTOCOL_VERSION, SOMEIP_SD_INTERFACE_VERSION, SOMEIP_SD_METHOD_ID,
    SOMEIP_SD_SERVICE_ID, without_tp_flag,
};

/// A message shared between its users: the C++ `std::shared_ptr<Message>` of the
/// dynamic backend.
pub type MessagePtr = Arc<Message>;

const HEADER_SIZE: usize = 16;
const MIN_MESSAGE_SIZE: usize = HEADER_SIZE;
// Length is a 32-bit count of bytes from Request ID through the end, so the
// payload itself may exceed one UDP datagram. SOME/IP-TP and TCP apply their own
// configured ceilings. The static backend's SOMEIP_MAX_TCP_PAYLOAD_SIZE is not
// ported (PORTING.md rule 4).
const MAX_TCP_PAYLOAD_SIZE: usize = 0xFFFF_FFFF - 8;

/// SOME/IP message structure.
///
/// This class represents a complete SOME/IP message including header and payload. It
/// provides serialization/deserialization capabilities and safety checks.
///
/// `Clone` is the C++ copy constructor. A Rust move leaves nothing behind to inspect;
/// [`take`](Self::take) is the C++ move, which leaves the source invalid.
#[derive(Clone, Debug)]
pub struct Message {
    // Header fields (16 bytes total)
    message_id: MessageId,     // 4 bytes
    length: u32,               // 4 bytes (includes 8-byte header)
    request_id: RequestId,     // 4 bytes
    protocol_version: u8,      // 1 byte
    interface_version: u8,     // 1 byte
    message_type: MessageType, // 1 byte
    return_code: ReturnCode,   // 1 byte

    // Payload
    payload: ByteBuffer,

    // E2E region. Header size 0 means no header. Prefix bytes are the unprotected gap
    // after Return Code and are emitted only with a header.
    e2e_offset_bits: u32,
    e2e_header_size: usize,
    e2e_prefix_size: usize,
    e2e_header_bytes: [u8; MAX_E2E_HEADER_SIZE],
    e2e_prefix_bytes: [u8; MAX_E2E_PREFIX_SIZE],

    // Metadata
    timestamp: Instant,
}

impl Default for Message {
    fn default() -> Self {
        Self::new()
    }
}

impl Message {
    /// Constructor for creating a new message: initializes it with default values.
    ///
    /// Implements REQ_MSG_071, REQ_MSG_071_E01, REQ_MSG_071_E02.
    pub fn new() -> Self {
        Self {
            message_id: MessageId::default(),
            length: 8, // Length from client_id to end (no payload)
            request_id: RequestId::default(),
            protocol_version: SOMEIP_PROTOCOL_VERSION,
            interface_version: SOMEIP_INTERFACE_VERSION,
            message_type: MessageType::REQUEST,
            return_code: ReturnCode::E_OK,
            payload: ByteBuffer::new(),
            e2e_offset_bits: DEFAULT_OFFSET_BITS,
            e2e_header_size: 0,
            e2e_prefix_size: 0,
            e2e_header_bytes: [0; MAX_E2E_HEADER_SIZE],
            e2e_prefix_bytes: [0; MAX_E2E_PREFIX_SIZE],
            timestamp: steady_now(),
        }
    }

    /// Constructor for creating a message with specific IDs.
    pub fn with_ids(
        message_id: MessageId,
        request_id: RequestId,
        message_type: MessageType,
        return_code: ReturnCode,
    ) -> Self {
        let mut message = Self { message_id, request_id, message_type, return_code, ..Self::new() };
        message.update_length();
        message
    }

    /// The C++ move: gives the message away and leaves this one invalid.
    ///
    /// Safety-critical design: moved-from messages are invalid. Protocol Version must be
    /// 0x01 at the header layer; 0xFF makes `is_valid()` false. Interface Version is the
    /// service major (any `u8`), so it cannot be used to invalidate.
    pub fn take(&mut self) -> Message {
        let moved = Message { payload: core::mem::take(&mut self.payload), ..self.clone_header() };
        self.protocol_version = 0xFF;
        self.reset_e2e();
        self.length = 8; // Reset length for empty payload
        moved
    }

    /// Everything but the payload, which `take` moves rather than copies.
    fn clone_header(&self) -> Message {
        Message {
            message_id: self.message_id,
            length: self.length,
            request_id: self.request_id,
            protocol_version: self.protocol_version,
            interface_version: self.interface_version,
            message_type: self.message_type,
            return_code: self.return_code,
            payload: ByteBuffer::new(),
            e2e_offset_bits: self.e2e_offset_bits,
            e2e_header_size: self.e2e_header_size,
            e2e_prefix_size: self.e2e_prefix_size,
            e2e_header_bytes: self.e2e_header_bytes,
            e2e_prefix_bytes: self.e2e_prefix_bytes,
            timestamp: self.timestamp,
        }
    }

    // Header field accessors

    /// The Message ID.
    pub fn get_message_id(&self) -> MessageId {
        self.message_id
    }
    /// Sets the Message ID.
    pub fn set_message_id(&mut self, id: MessageId) {
        self.message_id = id;
    }

    /// The Length field: the bytes from the Request ID to the end.
    pub fn get_length(&self) -> u32 {
        self.length
    }
    /// Sets the Length field, whatever the payload's size.
    pub fn set_length(&mut self, length: u32) {
        self.length = length;
    }

    /// The Request ID.
    pub fn get_request_id(&self) -> RequestId {
        self.request_id
    }
    /// Sets the Request ID.
    pub fn set_request_id(&mut self, id: RequestId) {
        self.request_id = id;
    }

    /// The Protocol Version.
    pub fn get_protocol_version(&self) -> u8 {
        self.protocol_version
    }
    /// Sets the Protocol Version.
    pub fn set_protocol_version(&mut self, version: u8) {
        self.protocol_version = version;
    }

    /// The Interface Version.
    pub fn get_interface_version(&self) -> u8 {
        self.interface_version
    }
    /// Sets the Interface Version.
    pub fn set_interface_version(&mut self, version: u8) {
        self.interface_version = version;
    }

    /// The Message Type.
    pub fn get_message_type(&self) -> MessageType {
        self.message_type
    }
    /// Sets the Message Type.
    pub fn set_message_type(&mut self, message_type: MessageType) {
        self.message_type = message_type;
    }

    /// The Return Code.
    pub fn get_return_code(&self) -> ReturnCode {
        self.return_code
    }
    /// Sets the Return Code.
    pub fn set_return_code(&mut self, code: ReturnCode) {
        self.return_code = code;
    }

    // Payload accessors

    /// The payload.
    pub fn get_payload(&self) -> &ByteBuffer {
        &self.payload
    }
    /// A view of the payload.
    pub fn payload_view(&self) -> PayloadView<'_> {
        PayloadView::new(&self.payload)
    }
    /// Takes `payload` as the message's, and updates the Length.
    pub fn set_payload(&mut self, payload: ByteBuffer) {
        self.payload = payload;
        self.update_length();
    }
    /// Copies `data` as the message's payload, and updates the Length.
    pub fn set_payload_from(&mut self, data: &[u8]) {
        self.payload.clear();
        self.payload.extend_from_slice(data);
        self.update_length();
    }

    // Service and method ID convenience accessors

    /// The Service ID.
    pub fn get_service_id(&self) -> u16 {
        self.message_id.service_id
    }
    /// Sets the Service ID.
    pub fn set_service_id(&mut self, service_id: u16) {
        self.message_id.service_id = service_id;
    }
    /// The Method ID.
    pub fn get_method_id(&self) -> u16 {
        self.message_id.method_id
    }
    /// Sets the Method ID.
    pub fn set_method_id(&mut self, method_id: u16) {
        self.message_id.method_id = method_id;
    }
    /// The Client ID.
    pub fn get_client_id(&self) -> u16 {
        self.request_id.client_id
    }
    /// Sets the Client ID.
    pub fn set_client_id(&mut self, client_id: u16) {
        self.request_id.client_id = client_id;
    }
    /// The Session ID.
    pub fn get_session_id(&self) -> u16 {
        self.request_id.session_id
    }
    /// Sets the Session ID.
    pub fn set_session_id(&mut self, session_id: u16) {
        self.request_id.session_id = session_id;
    }

    // Serialization methods

    /// Serialize message to byte vector.
    ///
    /// Implements REQ_MSG_001, REQ_MSG_002, REQ_MSG_003, REQ_MSG_010, REQ_MSG_011,
    /// REQ_MSG_020, REQ_MSG_021, REQ_MSG_022, REQ_MSG_030, REQ_MSG_040, REQ_MSG_050,
    /// REQ_MSG_070, REQ_MSG_073, REQ_MSG_074, REQ_MSG_075, REQ_MSG_076, REQ_MSG_077,
    /// REQ_MSG_078, REQ_MSG_079, REQ_MSG_080, REQ_MSG_090, REQ_MSG_091. Satisfies
    /// feat_req_someip_45.
    pub fn serialize(&self) -> ByteBuffer {
        let mut data = ByteBuffer::with_capacity(self.get_total_size());

        // Serialize header in big-endian format (network byte order)
        data.extend_from_slice(&self.message_id.to_uint32().to_be_bytes());
        data.extend_from_slice(&self.length.to_be_bytes());
        data.extend_from_slice(&self.request_id.to_uint32().to_be_bytes());
        data.push(self.protocol_version);
        data.push(self.interface_version);
        data.push(self.message_type.0);
        data.push(self.return_code.0);

        // Unprotected prefix, then profile header. Default Offset 64 has an empty
        // prefix, so the header still starts at wire byte 16.
        if self.e2e_header_size > 0 {
            data.extend_from_slice(&self.e2e_prefix_bytes[..self.e2e_prefix_size]);
            data.extend_from_slice(&self.e2e_header_bytes[..self.e2e_header_size]);
        }

        // Append payload
        data.extend_from_slice(&self.payload);
        data
    }

    /// Deserialize message from bytes: [`try_deserialize`](Self::try_deserialize) as a
    /// `bool`.
    pub fn deserialize(&mut self, data: &[u8], expect_e2e: bool) -> bool {
        opensomeip_common::is_success(self.try_deserialize(data, expect_e2e))
    }

    /// Deserialize with a structured local Result (not an on-wire ReturnCode).
    ///
    /// Parsed header fields that were read before a failure remain on this object for
    /// receiver diagnostics.
    ///
    /// `expect_e2e == true` selects the default layout only: Offset 64 bits and a
    /// 12-byte header immediately after Return Code. Any other layout must be passed to
    /// [`try_deserialize_with`](Self::try_deserialize_with). Offset and header size are
    /// not discovered from the datagram.
    pub fn try_deserialize(&mut self, data: &[u8], expect_e2e: bool) -> Result {
        let options = E2EParseOptions { present: expect_e2e, ..E2EParseOptions::default() };
        self.try_deserialize_with(data, &options)
    }

    /// Deserialize a message whose E2E header, if any, is where `options` say.
    ///
    /// Implements REQ_MSG_001, REQ_MSG_002, REQ_MSG_003, REQ_MSG_010, REQ_MSG_010_E01,
    /// REQ_MSG_011, REQ_MSG_012, REQ_MSG_014, REQ_MSG_015, REQ_MSG_020, REQ_MSG_020_E01,
    /// REQ_MSG_021, REQ_MSG_022, REQ_MSG_030, REQ_MSG_031, REQ_MSG_032, REQ_MSG_040,
    /// REQ_MSG_040_E01, REQ_MSG_050, REQ_MSG_070, REQ_MSG_073, REQ_MSG_074, REQ_MSG_075,
    /// REQ_MSG_076, REQ_MSG_077, REQ_MSG_078, REQ_MSG_079, REQ_MSG_080, REQ_MSG_090,
    /// REQ_MSG_092, REQ_MSG_093, REQ_MSG_100, REQ_MSG_100_E02, REQ_MSG_100_E03,
    /// REQ_MSG_012_E01, REQ_MSG_014_E01, REQ_MSG_014_E02, REQ_MSG_150. Satisfies
    /// feat_req_someip_45, feat_req_someip_60, feat_req_someip_67.
    pub fn try_deserialize_with(&mut self, data: &[u8], options: &E2EParseOptions) -> Result {
        if data.len() < MIN_MESSAGE_SIZE {
            return Result::MALFORMED_MESSAGE;
        }

        let word =
            |at: usize| u32::from_be_bytes([data[at], data[at + 1], data[at + 2], data[at + 3]]);
        self.message_id = MessageId::from_uint32(word(0));
        self.length = word(4);
        self.request_id = RequestId::from_uint32(word(8));
        self.protocol_version = data[12];
        self.interface_version = data[13];
        self.message_type = MessageType(data[14]);
        self.return_code = ReturnCode(data[15]);
        let mut offset = HEADER_SIZE;

        // E2E headers are NOT auto-detected from wire bytes — heuristic detection is
        // unreliable and produces platform-dependent results. Offset and header size
        // come from E2EParseOptions (configuration). expect_e2e == true is only the
        // default layout: Offset 64 bits, 12-byte header at wire byte 16.
        self.reset_e2e();
        if options.present {
            let prefix_bytes = match check_e2e_layout(options.offset_bits, options.header_size) {
                Ok(prefix_bytes) => prefix_bytes,
                Err(layout) => return layout,
            };
            let header_index = e2e_header_wire_index(options.offset_bits);
            if data.len() < header_index + options.header_size
                || (self.length as usize) < 8 + prefix_bytes + options.header_size
            {
                return Result::MALFORMED_MESSAGE;
            }
            self.e2e_prefix_bytes[..prefix_bytes].copy_from_slice(&data[16..16 + prefix_bytes]);
            self.e2e_header_bytes[..options.header_size]
                .copy_from_slice(&data[header_index..header_index + options.header_size]);
            self.e2e_prefix_size = prefix_bytes;
            self.e2e_header_size = options.header_size;
            self.e2e_offset_bits = options.offset_bits;
            offset = header_index + options.header_size;
        }

        // Calculate expected payload size based on whether we found an E2E header
        if self.length < 8 {
            return Result::MALFORMED_MESSAGE;
        }
        let expected_payload_size = self.length as usize - 8 - self.e2e_on_wire_size();
        let actual_payload_size = data.len() - offset;
        if actual_payload_size != expected_payload_size {
            return Result::MALFORMED_MESSAGE;
        }

        // Copy payload
        self.payload.clear();
        self.payload.extend_from_slice(&data[offset..]);

        // Update timestamp
        self.update_timestamp();

        self.validation_result()
    }

    // Validation methods

    /// Check if message is valid. Implements REQ_MSG_100, REQ_MSG_100_E01.
    pub fn is_valid(&self) -> bool {
        self.validation_result() == Result::SUCCESS
    }

    /// Validate message header fields.
    ///
    /// Implements REQ_MSG_031, REQ_MSG_032, REQ_MSG_033, REQ_MSG_032_E01,
    /// REQ_MSG_032_E02, REQ_MSG_063, REQ_MSG_064, REQ_MSG_063_E01, REQ_MSG_063_E02,
    /// REQ_MSG_072, REQ_MSG_072_E01, REQ_MSG_041, REQ_MSG_090_E01, REQ_MSG_093,
    /// REQ_MSG_150, REQ_COMPAT_001, REQ_COMPAT_001_E01, REQ_COMPAT_002,
    /// REQ_COMPAT_003_E01, REQ_COMPAT_004, REQ_COMPAT_005, REQ_COMPAT_010,
    /// REQ_COMPAT_010_E01, REQ_COMPAT_011, REQ_COMPAT_020, REQ_COMPAT_020_E01,
    /// REQ_COMPAT_021, REQ_COMPAT_022, REQ_COMPAT_023, REQ_COMPAT_024. Satisfies
    /// feat_req_someip_92, feat_req_someip_100, feat_req_someip_103,
    /// feat_req_someip_278.
    pub fn has_valid_header(&self) -> bool {
        self.header_validation_result() == Result::SUCCESS
    }

    /// Validate message payload. Implements REQ_MSG_013. Satisfies
    /// feat_req_someiptp_760.
    pub fn has_valid_payload(&self) -> bool {
        // Payload plus the 8 Length-covered header bytes and any E2E region must
        // still fit in the 32-bit Length field.
        if self.payload.len() > MAX_TCP_PAYLOAD_SIZE {
            return false;
        }
        let counted = 8_u64 + self.e2e_on_wire_size() as u64 + self.payload.len() as u64;
        counted <= 0xFFFF_FFFF
    }

    // Component validation methods

    /// Validate Message ID components. Implements REQ_MSG_002, REQ_MSG_003.
    pub fn has_valid_message_id(&self) -> bool {
        self.has_valid_service_id() && self.has_valid_method_id()
    }

    /// Validate Service ID according to SOME/IP specification.
    ///
    /// Implements REQ_MSG_004, REQ_MSG_005, REQ_MSG_004_E01, REQ_MSG_004_E02.
    pub fn has_valid_service_id(&self) -> bool {
        self.get_service_id() != 0x0000
    }

    /// Validate Method ID according to SOME/IP specification.
    ///
    /// Implements REQ_MSG_006, REQ_MSG_007, REQ_MSG_008.
    pub fn has_valid_method_id(&self) -> bool {
        // REQ_MSG_008: Reserved Method ID 0xFFFF is invalid
        // REQ_MSG_006: Method IDs for methods (0x0001-0x7FFF) are valid
        // REQ_MSG_007: Method IDs for events (0x8001-0x8FFF) are valid
        // Allow 0x0000 for default/uninitialized messages
        self.get_method_id() != 0xFFFF
    }

    /// Validate Request ID components. Implements REQ_MSG_021, REQ_MSG_022,
    /// REQ_MSG_041.
    pub fn has_valid_request_id(&self) -> bool {
        self.has_valid_client_id() && self.has_valid_session_id()
    }

    /// Validate Client ID. Implements REQ_MSG_025.
    pub fn has_valid_client_id(&self) -> bool {
        // REQ_MSG_025: Client ID 0 is reserved for SD
        // But allow it for default/uninitialized messages
        true // Allow all client IDs for now
    }

    /// Validate Session ID.
    ///
    /// Implements REQ_MSG_023, REQ_MSG_024, REQ_MSG_024_E01, REQ_MSG_024_E02.
    pub fn has_valid_session_id(&self) -> bool {
        // REQ_MSG_023: Session ID 0 is disabled session handling
        // This is valid but indicates no session management
        // REQ_MSG_024: Session ID wrap-around handling
        // Session IDs are 16-bit and can wrap around, this is normal
        true // All session IDs are technically valid
    }

    /// Validate length field. Implements REQ_MSG_012, REQ_MSG_015, REQ_MSG_012_E02.
    pub fn has_valid_length(&self) -> bool {
        // REQ_MSG_012: Minimum length value
        // REQ_MSG_015: Length must be at least minimum header size
        // Additional validation happens in has_valid_header()
        self.length >= 8
    }

    /// Validate message type according to SOME/IP specification.
    ///
    /// Implements REQ_MSG_042, REQ_MSG_042_E01, REQ_MSG_051, REQ_MSG_052, REQ_MSG_053,
    /// REQ_MSG_053_E01, REQ_MSG_054, REQ_MSG_054_E01, REQ_MSG_055, REQ_MSG_056,
    /// REQ_MSG_057, REQ_MSG_058, REQ_MSG_059, REQ_MSG_060_TP, REQ_MSG_061_TP,
    /// REQ_MSG_062_TP, REQ_MSG_060_TP_RESPONSE, REQ_MSG_063. Satisfies
    /// feat_req_someip_761.
    pub fn has_valid_message_type(&self) -> bool {
        // Unknown means unknown after masking TP flag bit 5 (REQ_MSG_063).
        // 0xA0 (RESPONSE|TP) and 0xA1 (ERROR|TP) are valid, not unknown.
        matches!(
            without_tp_flag(self.message_type),
            MessageType::REQUEST            // REQ_MSG_051, TP 0x20
                | MessageType::REQUEST_NO_RETURN // REQ_MSG_052, TP 0x21
                | MessageType::NOTIFICATION // REQ_MSG_053, TP 0x22
                | MessageType::REQUEST_ACK  // REQ_MSG_057, TP 0x60
                | MessageType::RESPONSE     // REQ_MSG_054, TP 0xA0
                | MessageType::ERROR        // REQ_MSG_055, TP 0xA1
                | MessageType::RESPONSE_ACK // REQ_MSG_058, TP 0xE0
                | MessageType::ERROR_ACK // REQ_MSG_059, TP 0xE1
        )
    }

    /// Check if message has TP flag set.
    ///
    /// Implements REQ_MSG_056, REQ_MSG_060_TP, REQ_MSG_061_TP, REQ_MSG_062_TP.
    pub fn has_tp_flag(&self) -> bool {
        types::uses_tp(self.message_type)
    }

    // Utility methods

    /// The size of the message on the wire.
    pub fn get_total_size(&self) -> usize {
        HEADER_SIZE + self.e2e_on_wire_size() + self.payload.len()
    }
    /// The size of the SOME/IP header.
    pub const fn get_header_size() -> usize {
        HEADER_SIZE
    }
    /// Whether the message is a request.
    pub fn is_request(&self) -> bool {
        types::is_request(self.message_type)
    }
    /// Whether the message is a response.
    pub fn is_response(&self) -> bool {
        types::is_response(self.message_type)
    }
    /// Whether the message is a TP segment.
    pub fn uses_tp(&self) -> bool {
        types::uses_tp(self.message_type)
    }
    /// Whether the Return Code is `E_OK`.
    pub fn is_success(&self) -> bool {
        types::is_success(self.return_code)
    }

    // Timestamp for diagnostics

    /// When the message was made or last deserialized.
    pub fn get_timestamp(&self) -> Instant {
        self.timestamp
    }
    /// Sets the timestamp to now.
    pub fn update_timestamp(&mut self) {
        self.timestamp = steady_now();
    }

    // E2E protection support.
    // Profile bytes live in a fixed buffer. The 12-byte E2EHeader view is available
    // only when the stored header is exactly that size. set_e2e_header() installs the
    // default layout (Offset 64, no prefix).

    /// Whether the message carries an E2E header.
    pub fn has_e2e_header(&self) -> bool {
        self.e2e_header_size > 0
    }

    /// Installs `header` in the default layout (Offset 64, no prefix).
    pub fn set_e2e_header(&mut self, header: &E2EHeader) {
        header.write_to(&mut self.e2e_header_bytes);
        self.e2e_header_size = E2EHeader::get_header_size();
        self.e2e_prefix_size = 0;
        self.e2e_offset_bits = DEFAULT_OFFSET_BITS;
        self.update_length();
    }

    /// The E2E header, if the stored one is the 12-byte basic profile's.
    pub fn get_e2e_header(&self) -> Option<E2EHeader> {
        if self.e2e_header_size != E2EHeader::get_header_size() {
            return None;
        }
        let mut header = E2EHeader::default();
        header.read_from(&self.e2e_header_bytes[..self.e2e_header_size]).then_some(header)
    }

    /// Removes the E2E header and prefix.
    pub fn clear_e2e_header(&mut self) {
        self.reset_e2e();
        self.update_length();
    }

    /// Store the unprotected bytes that sit between Return Code and the E2E header.
    ///
    /// `data.len()` must equal `(offset_bits / 8) - 8`. Those bytes are not part of
    /// `get_payload()` and are not covered by the basic profile CRC. They are included
    /// in Length once a header is installed.
    pub fn set_e2e_unprotected_prefix(&mut self, offset_bits: u32, data: &[u8]) -> Result {
        if offset_bits < DEFAULT_OFFSET_BITS || !offset_bits.is_multiple_of(8) {
            return Result::INVALID_ARGUMENT;
        }
        let expected = ((offset_bits - DEFAULT_OFFSET_BITS) / 8) as usize;
        if expected > MAX_E2E_PREFIX_SIZE {
            return Result::NOT_IMPLEMENTED;
        }
        if data.len() != expected {
            return Result::INVALID_ARGUMENT;
        }
        self.e2e_prefix_bytes[..data.len()].copy_from_slice(data);
        self.e2e_prefix_size = data.len();
        self.e2e_offset_bits = offset_bits;
        if self.e2e_header_size > 0 {
            self.update_length();
        }
        Result::SUCCESS
    }

    /// Install profile header bytes at a resolved Offset.
    ///
    /// `prefix.len()` must equal the prefix implied by `offset_bits`.
    pub fn set_e2e_profile_bytes(
        &mut self,
        offset_bits: u32,
        header: &[u8],
        prefix: &[u8],
    ) -> Result {
        let expected_prefix = match check_e2e_layout(offset_bits, header.len()) {
            Ok(expected_prefix) => expected_prefix,
            Err(layout) => return layout,
        };
        if prefix.len() != expected_prefix {
            return Result::INVALID_ARGUMENT;
        }
        self.e2e_header_bytes[..header.len()].copy_from_slice(header);
        self.e2e_prefix_bytes[..prefix.len()].copy_from_slice(prefix);
        self.e2e_header_size = header.len();
        self.e2e_prefix_size = prefix.len();
        self.e2e_offset_bits = offset_bits;
        self.update_length();
        Result::SUCCESS
    }

    /// Where the E2E header starts, in bits from the Request ID.
    pub fn e2e_offset_bits(&self) -> u32 {
        self.e2e_offset_bits
    }
    /// How many bytes the stored E2E header takes; zero for none.
    pub fn e2e_header_size(&self) -> usize {
        self.e2e_header_size
    }
    /// The stored E2E header.
    pub fn e2e_header_bytes(&self) -> &[u8] {
        &self.e2e_header_bytes[..self.e2e_header_size]
    }
    /// How many unprotected bytes sit before the E2E header.
    pub fn e2e_unprotected_prefix_size(&self) -> usize {
        self.e2e_prefix_size
    }
    /// The unprotected bytes before the E2E header.
    pub fn e2e_unprotected_prefix(&self) -> &[u8] {
        &self.e2e_prefix_bytes[..self.e2e_prefix_size]
    }

    // Helper methods

    /// Update length field based on payload and E2E header size.
    ///
    /// Implements REQ_MSG_011. Satisfies feat_req_someip_67.
    fn update_length(&mut self) {
        // SOME/IP length field contains length from client_id to end of message
        // client_id(2) + session_id(2) + protocol_version(1) + interface_version(1) +
        // message_type(1) + return_code(1) + unprotected prefix + e2e header + payload
        self.length = (8 + self.e2e_on_wire_size() + self.payload.len()) as u32;
    }

    fn validation_result(&self) -> Result {
        let header = self.header_validation_result();
        if header != Result::SUCCESS {
            return header;
        }
        if !self.has_valid_payload() {
            return Result::BUFFER_OVERFLOW;
        }
        Result::SUCCESS
    }

    fn header_validation_result(&self) -> Result {
        // Check Message ID components (REQ_MSG_002-008)
        if !self.has_valid_service_id() {
            return Result::INVALID_SERVICE_ID;
        }
        if !self.has_valid_method_id() {
            return Result::INVALID_METHOD_ID;
        }

        // Check Request ID components (REQ_MSG_021-025)
        if !self.has_valid_request_id() {
            return Result::INVALID_MESSAGE;
        }

        // Check length field (REQ_MSG_012-015)
        if !self.has_valid_length() {
            return Result::MALFORMED_MESSAGE;
        }

        // Check message type (REQ_MSG_051-059)
        if !self.has_valid_message_type() {
            return Result::INVALID_MESSAGE_TYPE;
        }

        // Protocol Version must be 0x01 (REQ_MSG_031). Interface Version is the service
        // major (feat_req_someip_92 / REQ_MSG_041): any uint8_t is valid at the header
        // layer. RPC/application code validates per service.
        if self.protocol_version != SOMEIP_PROTOCOL_VERSION {
            return Result::INVALID_PROTOCOL_VERSION;
        }
        // SD SOME/IP wrappers (service 0xFFFF, method 0x8100) keep Interface Version 0x01.
        if self.get_service_id() == SOMEIP_SD_SERVICE_ID
            && self.get_method_id() == SOMEIP_SD_METHOD_ID
            && self.interface_version != SOMEIP_SD_INTERFACE_VERSION
        {
            return Result::INVALID_INTERFACE_VERSION;
        }

        // Check length consistency (Request ID through end, including E2E prefix and
        // header)
        let expected_length = (8 + self.e2e_on_wire_size() + self.payload.len()) as u32;
        if self.length != expected_length {
            return Result::MALFORMED_MESSAGE;
        }

        // REQ_MSG_053_E01: NOTIFICATION / TP_NOTIFICATION must carry return code E_OK
        if matches!(self.message_type, MessageType::NOTIFICATION | MessageType::TP_NOTIFICATION)
            && self.return_code != ReturnCode::E_OK
        {
            return Result::INVALID_MESSAGE;
        }

        // Check return code validity: E_OK through E_E2E_NO_NEW_DATA are the codes.
        if self.return_code.0 > ReturnCode::E_E2E_NO_NEW_DATA.0 {
            return Result::INVALID_MESSAGE;
        }

        Result::SUCCESS
    }

    fn e2e_on_wire_size(&self) -> usize {
        if self.e2e_header_size == 0 { 0 } else { self.e2e_prefix_size + self.e2e_header_size }
    }

    fn reset_e2e(&mut self) {
        self.e2e_offset_bits = DEFAULT_OFFSET_BITS;
        self.e2e_header_size = 0;
        self.e2e_prefix_size = 0;
    }
}

/// String representation for debugging: the C++ `Message::to_string()`.
impl fmt::Display for Message {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "Message{{service_id=0x{:04x}, method_id=0x{:04x}, client_id=0x{:04x}, \
             session_id=0x{:04x}, type={}, return_code={}, length={}, payload_size={}}}",
            self.get_service_id(),
            self.get_method_id(),
            self.get_client_id(),
            self.get_session_id(),
            self.message_type,
            self.return_code,
            self.length,
            self.payload.len()
        )
    }
}

// tests/test_message.cpp. The cases that only checked for a null pointer have none
// here: a slice has no null.
#[cfg(test)]
mod tests {
    extern crate std;

    use super::*;
    use crate::types::{SOMEIP_SD_CLIENT_ID, without_tp_flag};
    use alloc::string::ToString;
    use alloc::vec;

    fn request(service: u16, method: u16, client: u16, session: u16) -> Message {
        Message::with_ids(
            MessageId::new(service, method),
            RequestId::new(client, session),
            MessageType::REQUEST,
            ReturnCode::E_OK,
        )
    }

    /// TC_MSG_001: REQ_MSG_071.
    #[test]
    fn default_constructor() {
        let msg = Message::new();
        assert_eq!(msg.get_service_id(), 0);
        assert_eq!(msg.get_method_id(), 0);
        assert_eq!(msg.get_client_id(), 0);
        assert_eq!(msg.get_session_id(), 0);
        assert_eq!(msg.get_message_type(), MessageType::REQUEST);
        assert_eq!(msg.get_return_code(), ReturnCode::E_OK);
        assert!(msg.get_payload().is_empty());
        assert!(!msg.is_valid(), "Default service_id 0x0000 is reserved");
    }

    #[test]
    fn constructor_with_ids() {
        let msg = Message::with_ids(
            MessageId::new(0x1234, 0x5678),
            RequestId::new(0x9ABC, 0xDEF0),
            MessageType::RESPONSE,
            ReturnCode::E_NOT_OK,
        );
        assert_eq!(msg.get_service_id(), 0x1234);
        assert_eq!(msg.get_method_id(), 0x5678);
        assert_eq!(msg.get_client_id(), 0x9ABC);
        assert_eq!(msg.get_session_id(), 0xDEF0);
        assert_eq!(msg.get_message_type(), MessageType::RESPONSE);
        assert_eq!(msg.get_return_code(), ReturnCode::E_NOT_OK);
        assert!(msg.is_valid());
    }

    #[test]
    fn setters_and_getters() {
        let mut msg = Message::new();
        msg.set_service_id(0x1234);
        msg.set_method_id(0x5678);
        msg.set_client_id(0x9ABC);
        msg.set_session_id(0xDEF0);
        msg.set_message_type(MessageType::NOTIFICATION);
        msg.set_return_code(ReturnCode::E_OK);
        let payload = vec![0x01, 0x02, 0x03, 0x04];
        msg.set_payload(payload.clone());

        assert_eq!(msg.get_service_id(), 0x1234);
        assert_eq!(msg.get_method_id(), 0x5678);
        assert_eq!(msg.get_client_id(), 0x9ABC);
        assert_eq!(msg.get_session_id(), 0xDEF0);
        assert_eq!(msg.get_message_type(), MessageType::NOTIFICATION);
        assert_eq!(msg.get_return_code(), ReturnCode::E_OK);
        assert_eq!(msg.get_payload(), &payload);
        assert_eq!(msg.get_length() as usize, 8 + payload.len()); // Length from client_id to end
        assert!(msg.is_valid());
    }

    #[test]
    fn serialization_round_trip() {
        // Create a message with payload
        let mut original = request(0x1234, 0x5678, 0x9ABC, 0xDEF0);
        original.set_payload(vec![0x01, 0x02, 0x03, 0x04, 0x05]);

        // Serialize
        let serialized = original.serialize();
        assert!(!serialized.is_empty());
        assert_eq!(serialized.len(), original.get_total_size());
        assert_eq!(
            serialized,
            [
                0x12, 0x34, 0x56, 0x78, 0x00, 0x00, 0x00, 0x0D, 0x9A, 0xBC, 0xDE, 0xF0, 0x01, 0x01,
                0x00, 0x00, 0x01, 0x02, 0x03, 0x04, 0x05
            ],
            "the header is big-endian"
        );

        // Deserialize
        let mut deserialized = Message::new();
        assert!(deserialized.deserialize(&serialized, false));

        // Compare
        assert_eq!(deserialized.get_service_id(), original.get_service_id());
        assert_eq!(deserialized.get_method_id(), original.get_method_id());
        assert_eq!(deserialized.get_client_id(), original.get_client_id());
        assert_eq!(deserialized.get_session_id(), original.get_session_id());
        assert_eq!(deserialized.get_message_type(), original.get_message_type());
        assert_eq!(deserialized.get_return_code(), original.get_return_code());
        assert_eq!(deserialized.get_payload(), original.get_payload());
        assert_eq!(deserialized.get_length(), original.get_length());
        assert!(deserialized.is_valid());
    }

    #[test]
    fn validation() {
        let mut msg = Message::new();
        msg.set_service_id(0x0001);
        assert!(msg.is_valid());
        assert!(msg.has_valid_header());

        // Invalid protocol version (must remain 0x01)
        msg.set_protocol_version(0xFF);
        assert!(!msg.is_valid());
        msg.set_protocol_version(SOMEIP_PROTOCOL_VERSION);

        // Interface Version is the service major: any uint8_t is valid at the header layer
        msg.set_interface_version(0xFF);
        assert!(msg.is_valid());
        assert!(msg.has_valid_header());
        msg.set_interface_version(0x02);
        assert!(msg.is_valid());
        assert!(msg.has_valid_header());
        msg.set_interface_version(SOMEIP_INTERFACE_VERSION);

        // Invalid message type
        msg.set_message_type(MessageType(0xFF));
        assert!(!msg.has_valid_header());
    }

    #[test]
    fn rpc_interface_version_two_is_valid() {
        let mut msg = request(0x1234, 0x0001, 0x0001, 0x0001);
        msg.set_interface_version(0x02);
        assert!(msg.has_valid_header());
        assert!(msg.is_valid());

        let wire = msg.serialize();
        assert!(wire.len() >= 16);
        assert_eq!(wire[13], 0x02);

        let mut decoded = Message::new();
        assert!(decoded.deserialize(&wire, false));
        assert_eq!(decoded.get_interface_version(), 0x02);
        assert!(decoded.has_valid_header());
    }

    fn sd_notification() -> Message {
        Message::with_ids(
            MessageId::new(SOMEIP_SD_SERVICE_ID, SOMEIP_SD_METHOD_ID),
            RequestId::new(SOMEIP_SD_CLIENT_ID, 0x0001),
            MessageType::NOTIFICATION,
            ReturnCode::E_OK,
        )
    }

    #[test]
    fn sd_header_requires_interface_version_one() {
        let mut sd = sd_notification();
        assert_eq!(sd.get_interface_version(), SOMEIP_SD_INTERFACE_VERSION);
        assert!(sd.has_valid_header());

        sd.set_interface_version(0x02);
        assert!(!sd.has_valid_header());
        assert!(!sd.is_valid());

        sd.set_interface_version(SOMEIP_SD_INTERFACE_VERSION);
        assert!(sd.has_valid_header());
    }

    #[test]
    fn service_id_validation() {
        let mut msg = Message::new();

        // Valid service ID
        msg.set_service_id(0x1234);
        assert!(msg.has_valid_service_id());

        // REQ_MSG_004: Service ID 0x0000 is reserved and rejected
        msg.set_service_id(0x0000);
        assert!(!msg.has_valid_service_id());

        // SD service ID 0xFFFF (valid)
        msg.set_service_id(0xFFFF);
        assert!(msg.has_valid_service_id());
    }

    #[test]
    fn method_id_validation() {
        let mut msg = Message::new();

        // Valid method ID
        msg.set_method_id(0x1234);
        assert!(msg.has_valid_method_id());

        // Reserved method ID 0xFFFF (invalid)
        msg.set_method_id(0xFFFF);
        assert!(!msg.has_valid_method_id());

        // Valid event ID
        msg.set_method_id(0x8123); // Event ID range
        assert!(msg.has_valid_method_id());
    }

    #[test]
    fn message_id_validation() {
        let mut msg = Message::new();

        // Valid Message ID
        msg.set_service_id(0x1234);
        msg.set_method_id(0x5678);
        assert!(msg.has_valid_message_id());

        msg.set_service_id(0x0000);
        assert!(!msg.has_valid_message_id(), "Service ID 0x0000 is reserved");

        msg.set_service_id(0x1234);
        // Invalid Method ID (0xFFFF is reserved per spec)
        msg.set_method_id(0xFFFF);
        assert!(!msg.has_valid_message_id());
    }

    #[test]
    fn length_validation() {
        let mut msg = Message::new();

        // Valid length
        msg.set_length(16); // Minimum valid length
        assert!(msg.has_valid_length());

        // Invalid length (too small)
        msg.set_length(7);
        assert!(!msg.has_valid_length());
    }

    #[test]
    fn method_id_validation_boundary() {
        let mut msg = Message::new();
        for (method_id, valid) in [(0x0000, true), (0x0001, true), (0xFFFE, true), (0xFFFF, false)]
        {
            msg.set_method_id(method_id);
            assert_eq!(msg.has_valid_method_id(), valid, "{method_id:#06x}");
        }
    }

    #[test]
    fn length_validation_boundary() {
        let mut msg = Message::new();
        for (length, valid) in [(0, false), (7, false), (8, true), (9, true), (u32::MAX, true)] {
            msg.set_length(length);
            assert_eq!(msg.has_valid_length(), valid, "{length}");
        }
    }

    #[test]
    fn e2e_header_size_static_access() {
        const HEADER_SIZE: usize = E2EHeader::get_header_size();
        assert_eq!(HEADER_SIZE, 12);
    }

    #[test]
    fn request_id_validation() {
        let mut msg = Message::new();

        // Valid Request ID
        msg.set_client_id(0x1234);
        msg.set_session_id(0x5678);
        assert!(msg.has_valid_request_id());

        // Client ID 0 (valid for SD)
        msg.set_client_id(0);
        msg.set_message_type(MessageType::NOTIFICATION);
        assert!(msg.has_valid_client_id());

        // Session ID 0 (valid, indicates no session management)
        msg.set_session_id(0);
        assert!(msg.has_valid_session_id());
    }

    #[test]
    fn string_representation() {
        let msg = request(0x1234, 0x5678, 0x9ABC, 0xDEF0);
        let text = msg.to_string();
        assert!(!text.is_empty());
        assert!(text.contains("service_id=0x1234"));
        assert!(text.contains("method_id=0x5678"));
        assert!(text.contains("client_id=0x9abc"));
        assert!(text.contains("session_id=0xdef0"));
        assert_eq!(
            text,
            "Message{service_id=0x1234, method_id=0x5678, client_id=0x9abc, \
             session_id=0xdef0, type=REQUEST, return_code=E_OK, length=8, payload_size=0}"
        );
    }

    #[test]
    fn copy_and_move() {
        let mut original = request(0x1234, 0x5678, 0x9ABC, 0xDEF0);
        original.set_payload(vec![0x01, 0x02, 0x03]);

        // Copy constructor
        let copy = original.clone();
        assert_eq!(copy.get_service_id(), original.get_service_id());
        assert_eq!(copy.get_payload(), original.get_payload());

        // Move constructor
        let moved = original.take();
        assert_eq!(moved.get_service_id(), 0x1234);
        assert_eq!(moved.get_payload(), &[0x01, 0x02, 0x03]);

        // Original should be in valid but unspecified state after move
        // For safety, moved-from SOME/IP messages are considered invalid
        assert!(!original.is_valid());
    }

    #[test]
    fn move_assignment_preserves_interface_version() {
        let mut source = Message::new();
        source.set_service_id(0x1234);
        source.set_interface_version(0x42);
        source.set_payload(vec![0xAA, 0xBB]);

        let mut target = Message::new();
        assert!(!target.is_valid());
        target = source.take();

        assert_eq!(target.get_service_id(), 0x1234);
        assert_eq!(target.get_interface_version(), 0x42);
        assert_eq!(target.get_payload(), &[0xAA, 0xBB]);
    }

    #[test]
    fn message_type_helpers() {
        let mut request_msg = Message::new();
        request_msg.set_message_type(MessageType::REQUEST);
        assert!(request_msg.is_request());
        assert!(!request_msg.is_response());

        let mut response_msg = Message::new();
        response_msg.set_message_type(MessageType::RESPONSE);
        assert!(!response_msg.is_request());
        assert!(response_msg.is_response());

        let mut notification_msg = Message::new();
        notification_msg.set_message_type(MessageType::NOTIFICATION);
        assert!(!notification_msg.is_request());
        assert!(!notification_msg.is_response());
    }

    #[test]
    fn tp_flagged_response_and_error_accepted() {
        let round_trip = |type_byte: u8| {
            let mut original = Message::with_ids(
                MessageId::new(0x1234, 0x0001),
                RequestId::new(0x0001, 0x0001),
                MessageType(type_byte),
                ReturnCode::E_OK,
            );
            original.set_payload(vec![0xAA, 0xBB]);
            original.serialize()
        };

        let mut response = Message::new();
        assert!(response.deserialize(&round_trip(0xA0), false));
        assert!(response.uses_tp());
        assert!(response.has_tp_flag());
        assert!(response.is_response());
        assert!(!response.is_request());
        assert_eq!(without_tp_flag(response.get_message_type()), MessageType::RESPONSE);
        assert_eq!(response.get_message_type().0 & 0x20, 0x20);

        let mut error = Message::new();
        assert!(error.deserialize(&round_trip(0xA1), false));
        assert!(error.uses_tp());
        assert!(error.is_response());
        assert_eq!(without_tp_flag(error.get_message_type()), MessageType(0x81));

        let mut unknown = Message::new();
        unknown.set_service_id(0x1234);
        unknown.set_method_id(0x0001);
        unknown.set_message_type(MessageType(0x50));
        assert!(!unknown.has_valid_message_type());
        unknown.set_message_type(MessageType(0xFF));
        assert!(!unknown.has_valid_message_type());
        unknown.set_message_type(MessageType(0xA0));
        assert!(unknown.has_valid_message_type());
    }

    #[test]
    fn length_overflow_rejection() {
        let mut raw = vec![0_u8; 16];
        raw[4..8].copy_from_slice(&[0xFF; 4]);
        raw[11] = 0x01;
        let mut msg = Message::new();
        assert!(!msg.deserialize(&raw, false), "Should reject Length=0xFFFFFFFF");
    }

    #[test]
    fn all_zero_request_id_warning() {
        let mut msg = Message::new();
        msg.set_service_id(0x1234);
        msg.set_method_id(0x0001);
        msg.set_client_id(0x0000);
        msg.set_session_id(0x0000);
        msg.set_message_type(MessageType::REQUEST);
        assert_eq!(msg.get_client_id(), 0x0000);
        assert_eq!(msg.get_session_id(), 0x0000);
        assert!(msg.is_valid());
    }

    #[test]
    fn interface_version_zero_warning() {
        let mut msg = Message::new();
        msg.set_interface_version(0x00);
        assert_eq!(msg.get_interface_version(), 0x00);
    }

    #[test]
    fn notification_non_zero_return_code() {
        let mut msg = Message::new();
        msg.set_message_type(MessageType::NOTIFICATION);
        msg.set_return_code(ReturnCode::E_NOT_OK);
        assert!(!msg.is_valid(), "NOTIFICATION with non-zero return code should be invalid");
    }

    #[test]
    fn response_for_fire_and_forget() {
        let mut msg = Message::new();
        msg.set_message_type(MessageType::RESPONSE);
        msg.set_service_id(0x1234);
        msg.set_method_id(0x0001);
        msg.set_return_code(ReturnCode::E_OK);
        assert!(msg.is_response());
        assert_eq!(msg.get_return_code(), ReturnCode::E_OK);
    }

    #[test]
    fn serialization_buffer_overflow() {
        let mut msg = Message::new();
        msg.set_service_id(0x1234);
        msg.set_method_id(0x5678);
        // A payload that exceeds the Length field cannot be allocated, so this checks
        // that a 1 MiB payload still serializes (positive path).
        msg.set_payload(vec![0xAA; 1024 * 1024]);
        let serialized = msg.serialize();
        assert!(!serialized.is_empty(), "1 MiB payload should serialize successfully");
        assert_eq!(serialized.len(), msg.get_total_size());
    }

    #[test]
    fn payload_size_exceeds_maximum() {
        let mut msg = Message::new();
        msg.set_service_id(0x1234);
        msg.set_method_id(0x0001);
        // Set a small payload then manually set an oversized length to avoid OOM
        msg.set_payload(vec![0x01, 0x02, 0x03]);
        // Force the internal length to exceed the SOME/IP maximum
        msg.set_length(0xFFFF_FFF0);
        assert!(!msg.is_valid(), "Oversized length should fail validation");
    }

    #[test]
    fn reserved_instance_id_rejection() {
        // REQ_MSG_110_E01: Verify that reserved client/instance IDs can be set and
        // retrieved correctly. The SD layer (ServiceEntry) enforces instance ID
        // restrictions; the Message layer currently accepts all client IDs.
        let mut msg = Message::new();
        msg.set_service_id(0x1234);
        msg.set_method_id(0x0001);
        msg.set_message_type(MessageType::REQUEST);
        msg.set_return_code(ReturnCode::E_OK);
        for client_id in [0x0000, 0xFFFF, 0x0001] {
            msg.set_client_id(client_id);
            assert_eq!(msg.get_client_id(), client_id);
        }
        assert!(msg.is_valid(), "Normal client ID should produce a valid message");
    }

    #[test]
    fn session_id_zero_with_active_session() {
        let mut msg = Message::new();
        msg.set_service_id(0x1234);
        msg.set_method_id(0x0001);
        msg.set_client_id(0xABCD);
        msg.set_session_id(0x0000);
        msg.set_message_type(MessageType::REQUEST);
        assert_eq!(msg.get_session_id(), 0x0000);
        assert!(msg.is_valid());
    }

    #[test]
    fn truncated_buffer_deserialization() {
        let mut msg = Message::new();
        assert!(
            !msg.deserialize(&[0x12, 0x34, 0x56, 0x78], false),
            "Should reject truncated buffer"
        );
    }

    fn valid_request_wire() -> ByteBuffer {
        let mut original = request(0x1234, 0x0001, 0x0001, 0x0002);
        original.set_payload(vec![0xAA, 0xBB]);
        original.serialize()
    }

    #[test]
    fn try_deserialize_distinguishes_rejection_classes() {
        let mut msg = Message::new();

        let truncated = [0x12, 0x34, 0x56, 0x78];
        assert_eq!(msg.try_deserialize(&truncated, false), Result::MALFORMED_MESSAGE);
        assert!(!msg.deserialize(&truncated, false));

        let mut too_short_length = valid_request_wire();
        too_short_length[4..8].copy_from_slice(&[0, 0, 0, 7]); // Length < 8
        assert_eq!(msg.try_deserialize(&too_short_length, false), Result::MALFORMED_MESSAGE);

        let mut length_mismatch = valid_request_wire();
        length_mismatch[7] = 100; // Length does not match remaining bytes
        assert_eq!(msg.try_deserialize(&length_mismatch, false), Result::MALFORMED_MESSAGE);

        let mut bad_protocol = valid_request_wire();
        bad_protocol[12] = 0x02;
        assert_eq!(msg.try_deserialize(&bad_protocol, false), Result::INVALID_PROTOCOL_VERSION);
        assert_eq!(msg.get_protocol_version(), 0x02);
        assert_eq!(msg.get_service_id(), 0x1234);

        let mut sd_wire = sd_notification().serialize();
        sd_wire[13] = 0x02;
        assert_eq!(msg.try_deserialize(&sd_wire, false), Result::INVALID_INTERFACE_VERSION);
        assert_eq!(msg.get_service_id(), SOMEIP_SD_SERVICE_ID);

        let mut bad_type = valid_request_wire();
        bad_type[14] = 0x50;
        assert_eq!(msg.try_deserialize(&bad_type, false), Result::INVALID_MESSAGE_TYPE);

        let mut unknown_rc = valid_request_wire();
        unknown_rc[15] = 0x70;
        assert_eq!(msg.try_deserialize(&unknown_rc, false), Result::INVALID_MESSAGE);

        let notification = Message::with_ids(
            MessageId::new(0x1234, 0x8001),
            RequestId::new(0x0001, 0x0001),
            MessageType::NOTIFICATION,
            ReturnCode::E_NOT_OK,
        );
        assert_eq!(msg.try_deserialize(&notification.serialize(), false), Result::INVALID_MESSAGE);

        let mut zero_service = valid_request_wire();
        zero_service[0..2].copy_from_slice(&[0, 0]);
        assert_eq!(msg.try_deserialize(&zero_service, false), Result::INVALID_SERVICE_ID);

        let mut reserved_method = valid_request_wire();
        reserved_method[2..4].copy_from_slice(&[0xFF, 0xFF]);
        assert_eq!(msg.try_deserialize(&reserved_method, false), Result::INVALID_METHOD_ID);

        assert_eq!(msg.try_deserialize(&valid_request_wire(), true), Result::MALFORMED_MESSAGE);

        // A 65536-byte payload fits in the 32-bit Length field.
        let mut oversized = vec![0_u8; 16 + 65536];
        oversized[0] = 0x12;
        oversized[1] = 0x34;
        oversized[3] = 0x01; // method 0x0001
        let length: u32 = 8 + 65536;
        oversized[4..8].copy_from_slice(&length.to_be_bytes());
        oversized[11] = 0x01; // session
        oversized[12] = SOMEIP_PROTOCOL_VERSION;
        oversized[14] = MessageType::REQUEST.0;
        assert_eq!(msg.try_deserialize(&oversized, false), Result::SUCCESS);
        assert_eq!(msg.get_payload().len(), 65536);
        assert!(msg.is_valid());

        let mut round_trip = Message::new();
        assert_eq!(round_trip.try_deserialize(&valid_request_wire(), false), Result::SUCCESS);
        assert!(round_trip.deserialize(&valid_request_wire(), false));
    }

    #[test]
    fn try_deserialize_e2e_default_layout() {
        let mut original = request(0x1234, 0x0001, 0x0001, 0x0001);
        original.set_payload(vec![0x01, 0x02]);
        original.set_e2e_header(&E2EHeader::new(0x1111_1111, 1, 0x1234, 0x0001));
        let wire = original.serialize();

        let mut decoded = Message::new();
        assert_eq!(decoded.try_deserialize(&wire, true), Result::SUCCESS);
        assert!(decoded.has_e2e_header());
        assert_eq!(decoded.get_payload().len(), 2);
        assert_eq!(decoded.get_e2e_header(), original.get_e2e_header());
    }

    // The E2E region has no case of its own in test_message.cpp; test_e2e.cpp covers it
    // with the profiles. This pins the layout with a prefix until that file is ported.
    #[test]
    fn e2e_prefix_and_profile_bytes_round_trip() {
        let mut original = request(0x1234, 0x0001, 0x0001, 0x0001);
        original.set_payload(vec![0x01, 0x02]);
        assert_eq!(original.set_e2e_profile_bytes(64, &[], &[]), Result::INVALID_ARGUMENT);
        assert_eq!(original.set_e2e_profile_bytes(128, &[9; 4], &[]), Result::INVALID_ARGUMENT);
        assert_eq!(original.set_e2e_profile_bytes(128, &[9; 4], &[7; 8]), Result::SUCCESS);
        assert_eq!(original.get_length(), 8 + 8 + 4 + 2);
        assert_eq!(original.get_e2e_header(), None, "not the 12-byte basic profile");
        let wire = original.serialize();
        assert_eq!(&wire[16..24], &[7; 8]);
        assert_eq!(&wire[24..28], &[9; 4]);

        let options = E2EParseOptions { present: true, offset_bits: 128, header_size: 4 };
        let mut decoded = Message::new();
        assert_eq!(decoded.try_deserialize_with(&wire, &options), Result::SUCCESS);
        assert_eq!(decoded.e2e_offset_bits(), 128);
        assert_eq!(decoded.e2e_header_bytes(), &[9; 4]);
        assert_eq!(decoded.e2e_unprotected_prefix(), &[7; 8]);
        assert_eq!(decoded.get_payload(), &[0x01, 0x02]);

        decoded.clear_e2e_header();
        assert!(!decoded.has_e2e_header());
        assert_eq!(decoded.get_length(), 8 + 2);
        assert_eq!(decoded.set_e2e_unprotected_prefix(60, &[]), Result::INVALID_ARGUMENT);
        assert_eq!(decoded.set_e2e_unprotected_prefix(64 + 8 * 65, &[]), Result::NOT_IMPLEMENTED);
        assert_eq!(decoded.set_e2e_unprotected_prefix(72, &[1]), Result::SUCCESS);
        assert_eq!(decoded.get_length(), 8 + 2, "a prefix counts only once a header is installed");
    }

    // ========================================================================
    // PayloadView tests
    // ========================================================================

    #[test]
    fn payload_view_basic() {
        let mut msg = Message::new();
        msg.set_payload(vec![0xDE, 0xAD, 0xBE, 0xEF]);
        let view = msg.payload_view();
        assert_eq!(view.size(), 4);
        assert!(!view.empty());
        assert_eq!(view[0], 0xDE);
        assert_eq!(view[3], 0xEF);
        assert_eq!(view.data().as_ptr(), msg.get_payload().as_ptr());
    }

    #[test]
    fn payload_view_empty() {
        let msg = Message::new();
        let view = msg.payload_view();
        assert!(view.empty());
        assert_eq!(view.size(), 0);
    }

    #[test]
    fn payload_view_subview() {
        let mut msg = Message::new();
        msg.set_payload_from(&[0x01, 0x02, 0x03, 0x04, 0x05]);
        let sub = msg.payload_view().subview(1, 3);
        assert_eq!(sub.size(), 3);
        assert_eq!(sub[0], 0x02);
        assert_eq!(sub[2], 0x04);
    }

    #[test]
    fn payload_view_subview_clipped() {
        let mut msg = Message::new();
        msg.set_payload(vec![0x01, 0x02, 0x03, 0x04, 0x05]);
        let sub = msg.payload_view().subview(3, 10);
        assert_eq!(sub.size(), 2);
        assert_eq!(sub[0], 0x04);
        assert_eq!(sub[1], 0x05);
        assert!(msg.payload_view().subview(5, 1).empty());
    }

    #[test]
    fn payload_view_iterable() {
        let mut msg = Message::new();
        msg.set_payload(vec![0x10, 0x20, 0x30]);
        let mut sum = 0_u8;
        for byte in msg.payload_view() {
            sum += byte;
        }
        assert_eq!(sum, 0x60);
    }
}
