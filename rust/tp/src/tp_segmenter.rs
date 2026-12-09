// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0
//
// Ported from include/tp/tp_segmenter.h and src/tp/tp_segmenter.cpp,
// Copyright (c) 2025 Vinicius Tadeu Zein.

//! The SOME/IP-TP segmenter, ported from `tp/tp_segmenter.h` and
//! `src/tp/tp_segmenter.cpp`.
//!
//! The C++ header also declares `segment_data`, which no source file defines; it is not
//! ported.
//!
//! Satisfies feat_req_someiptp_402, feat_req_someiptp_403, feat_req_someiptp_404.

use opensomeip_platform::buffer_pool::ByteBuffer;
use opensomeip_someip::{Message, MessageType};

use crate::tp_types::{TpConfig, TpMessageType, TpResult, TpSegment, TpSegmentVector};

/// SOME/IP TP Message Segmenter.
///
/// Breaks large messages into smaller segments for transmission over networks with MTU
/// limitations (typically UDP).
#[derive(Debug)]
pub struct TpSegmenter {
    config: TpConfig,
    next_sequence_number: u8,
}

impl Default for TpSegmenter {
    fn default() -> Self {
        Self::new(TpConfig::default())
    }
}

impl TpSegmenter {
    /// Constructor.
    pub const fn new(config: TpConfig) -> Self {
        Self { config, next_sequence_number: 0 }
    }

    /// Segment a message into TP segments, appended to `segments`.
    ///
    /// Returns `SUCCESS` if segmentation was successful, an error code otherwise.
    ///
    /// Implements REQ_TP_001, REQ_TP_002, REQ_TP_003, REQ_TP_004, REQ_TP_001_E01,
    /// REQ_TP_070, REQ_TP_071, REQ_TP_072, REQ_TP_073, REQ_TP_074, REQ_TP_075.
    pub fn segment_message(
        &mut self,
        message: &Message,
        segments: &mut TpSegmentVector,
    ) -> TpResult {
        let payload = message.get_payload();

        if payload.len() > self.config.max_message_size as usize {
            return TpResult::MESSAGE_TOO_LARGE;
        }

        // Ceiling is the serialized message, header included. A payload that is not a
        // multiple of 16 is still one SOME/IP message when it fits. 16-byte alignment is
        // applied only while building TP segments.
        if message.get_total_size() <= self.config.max_single_datagram_size as usize {
            let message_data = message.serialize();
            let Ok(segment_length) = u16::try_from(message_data.len()) else {
                return TpResult::SEGMENTATION_FAILED;
            };

            let mut segment = TpSegment::default();
            segment.header.message_type = TpMessageType::SINGLE_MESSAGE;
            segment.header.message_length = payload.len() as u32;
            segment.header.segment_offset = 0;
            segment.header.segment_length = segment_length;
            segment.header.sequence_number = self.next_sequence_number;
            self.next_sequence_number = self.next_sequence_number.wrapping_add(1);
            segment.header.service_id = message.get_service_id();
            segment.header.method_id = message.get_method_id();
            segment.header.client_id = message.get_client_id();
            segment.header.session_id = message.get_session_id();
            segment.header.protocol_version = message.get_protocol_version();
            segment.header.interface_version = message.get_interface_version();
            segment.payload = message_data;

            segments.push(segment);
            return TpResult::SUCCESS;
        }

        // Default E2E (Offset 64) and TP both start at wire byte 16. A message that
        // already carries an E2E header — any Offset or header size — is not segmented.
        // Reassembly must finish before E2E is parsed, and a non-default Offset does not
        // lift this refusal. create_multi_segments keeps the first 16 bytes of the
        // serialized message, which would drop the header and any prefix.
        if message.has_e2e_header() {
            return TpResult::SEGMENTATION_FAILED;
        }

        self.create_multi_segments(message, segments)
    }

    /// Update segmentation configuration.
    ///
    /// Implements REQ_TP_070, REQ_TP_071, REQ_TP_072, REQ_TP_073, REQ_TP_074,
    /// REQ_TP_075.
    pub fn update_config(&mut self, config: TpConfig) {
        self.config = config;
    }

    /// Create multiple TP segments from a large message.
    ///
    /// Implements REQ_TP_002, REQ_TP_003, REQ_TP_004, REQ_TP_005, REQ_TP_006,
    /// REQ_TP_007, REQ_TP_008, REQ_TP_010, REQ_TP_011, REQ_TP_012, REQ_TP_013,
    /// REQ_TP_014, REQ_TP_015, REQ_TP_016, REQ_TP_017, REQ_TP_018, REQ_TP_019,
    /// REQ_TP_020, REQ_TP_021, REQ_TP_022, REQ_TP_001_E02, REQ_TP_001_E03,
    /// REQ_TP_013_E01, REQ_TP_015_E01, REQ_TP_070, REQ_TP_071, REQ_TP_072, REQ_TP_073,
    /// REQ_TP_074, REQ_TP_075, REQ_TP_076, REQ_TP_077, REQ_TP_078.
    fn create_multi_segments(
        &mut self,
        message: &Message,
        segments: &mut TpSegmentVector,
    ) -> TpResult {
        let payload = message.get_payload();
        let total_length = payload.len() as u32;

        // Create a copy of the message with TP flag added to message type
        let mut tp_message = message.clone();
        tp_message.set_message_type(Self::add_tp_flag(message.get_message_type()));

        if self.config.max_segment_size == 0 {
            return TpResult::SEGMENTATION_FAILED;
        }

        // segment_length (uint16_t) stores 20 + payload; guard against overflow.
        const SEGMENT_OVERHEAD: u32 = 16 + 4;
        if self.config.max_segment_size > u32::from(u16::MAX) - SEGMENT_OVERHEAD {
            return TpResult::SEGMENTATION_FAILED;
        }

        // max_segment_size is the payload capacity (excluding headers). Round down to a
        // multiple of 16 for non-last segments.
        let uniform_payload = (self.config.max_segment_size / 16) * 16;
        if uniform_payload == 0 {
            return TpResult::SEGMENTATION_FAILED;
        }

        // Serialize the common 16-byte SOME/IP header once, then reuse per segment.
        let mut common_header = tp_message.serialize();
        common_header.truncate(16);

        let sequence_number = self.next_sequence_number;

        let mut payload_offset: u32 = 0;
        while payload_offset < total_length {
            let remaining = total_length - payload_offset;
            let more_segments = remaining > uniform_payload;
            let seg_payload_size = if more_segments { uniform_payload } else { remaining };

            let mut segment = TpSegment::default();
            segment.header.message_type = if payload_offset == 0 {
                TpMessageType::FIRST_SEGMENT
            } else if !more_segments {
                TpMessageType::LAST_SEGMENT
            } else {
                TpMessageType::CONSECUTIVE_SEGMENT
            };

            segment.header.message_length = total_length;
            segment.header.segment_offset = payload_offset;
            segment.header.sequence_number = sequence_number;
            segment.header.service_id = message.get_service_id();
            segment.header.method_id = message.get_method_id();
            segment.header.client_id = message.get_client_id();
            segment.header.session_id = message.get_session_id();
            segment.header.protocol_version = message.get_protocol_version();
            segment.header.interface_version = message.get_interface_version();

            // Copy the pre-built 16-byte SOME/IP header
            let mut seg_data = common_header.clone();

            // Patch the SOME/IP Length field: 8 + 4 + seg_payload_size
            let someip_length = 8 + 4 + seg_payload_size;
            seg_data[4..8].copy_from_slice(&someip_length.to_be_bytes());

            if !Self::serialize_tp_header(&mut seg_data, payload_offset, more_segments) {
                return TpResult::SEGMENTATION_FAILED;
            }

            // Append payload data
            let start = payload_offset as usize;
            seg_data.extend_from_slice(&payload[start..start + seg_payload_size as usize]);

            segment.header.segment_length = seg_data.len() as u16;
            segment.payload = seg_data;

            segments.push(segment);
            payload_offset += seg_payload_size;
        }

        self.next_sequence_number = self.next_sequence_number.wrapping_add(1);
        TpResult::SUCCESS
    }

    /// Serialize TP header into segment payload, after its 16-byte SOME/IP header.
    ///
    /// Implements REQ_TP_011, REQ_TP_012, REQ_TP_013, REQ_TP_014, REQ_TP_015,
    /// REQ_TP_016, REQ_TP_017, REQ_TP_019, REQ_TP_020, REQ_TP_021, REQ_TP_013_E01,
    /// REQ_TP_015_E01.
    fn serialize_tp_header(payload: &mut ByteBuffer, offset: u32, more_segments: bool) -> bool {
        // TP header: [Offset (28 bits) | Reserved (3 bits) | More Segments (1 bit)]
        // Offset field stores byte_offset / 16.
        if !offset.is_multiple_of(16) {
            return false; // REQ_TP_015_E01: offset must be 16-byte aligned
        }
        let offset_units = offset / 16;
        if offset_units > 0x0FFF_FFFF {
            return false; // REQ_TP_013_E01: exceeds 28-bit field
        }
        let tp_header = (offset_units << 4) | u32::from(more_segments);
        payload.splice(16..16, tp_header.to_be_bytes());
        true
    }

    /// Add TP flag to message type. Implements REQ_TP_007, REQ_TP_008.
    fn add_tp_flag(message_type: MessageType) -> MessageType {
        // TP flag is bit 5 (0x20)
        MessageType(message_type.0 | 0x20)
    }
}
