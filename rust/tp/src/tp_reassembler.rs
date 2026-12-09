// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0
//
// Ported from include/tp/tp_reassembler.h and src/tp/tp_reassembler.cpp,
// Copyright (c) 2025 Vinicius Tadeu Zein.

//! The SOME/IP-TP reassembler, ported from `tp/tp_reassembler.h` and
//! `src/tp/tp_reassembler.cpp`.

use alloc::collections::BTreeMap;

use opensomeip_platform::buffer_pool::ByteBuffer;
use opensomeip_platform::thread::Locked;
use opensomeip_platform::time::steady_now;

use crate::tp_types::{TpConfig, TpMessageType, TpReassemblyBuffer, TpReassemblyKey, TpSegment};

/// Build the spec-mandated reassembly key from the wire payload.
///
/// Key = Message ID + Protocol Version + Interface Version + Message Type (SOME/IP byte
/// 14, TP-flag masked off) + Request ID (Client ID << 16 | Session ID).
///
/// Satisfies feat_req_someiptp_781.
fn make_reassembly_key(segment: &TpSegment) -> TpReassemblyKey {
    // Parse ALL key fields from the wire 16-byte SOME/IP header when available, so a
    // peer datagram stored in segment.payload keys correctly regardless of whether
    // TpSegmentHeader was populated.
    if let Some(p) = segment.payload.get(..16) {
        TpReassemblyKey {
            message_id: u32::from_be_bytes([p[0], p[1], p[2], p[3]]),
            protocol_version: p[12],
            interface_version: p[13],
            message_type: p[14] & !0x20,
            request_id: u32::from_be_bytes([p[8], p[9], p[10], p[11]]),
            sender_ipv4: segment.sender_ipv4,
            sender_port: segment.sender_port,
        }
    } else {
        // Fallback for payloads too short (rejected by validate_segment for TP).
        TpReassemblyKey {
            message_id: (u32::from(segment.header.service_id) << 16)
                | u32::from(segment.header.method_id),
            protocol_version: segment.header.protocol_version,
            interface_version: segment.header.interface_version,
            message_type: 0,
            request_id: (u32::from(segment.header.client_id) << 16)
                | u32::from(segment.header.session_id),
            sender_ipv4: segment.sender_ipv4,
            sender_port: segment.sender_port,
        }
    }
}

const SOMEIP_HEADER_SIZE: usize = 16;
const TP_OVERHEAD: usize = SOMEIP_HEADER_SIZE + 4;

fn tp_payload_bytes(segment: &TpSegment) -> u16 {
    if segment.payload.len() <= TP_OVERHEAD {
        return 0;
    }
    (segment.payload.len() - TP_OVERHEAD) as u16
}

fn store_someip_header(buffer: &mut TpReassemblyBuffer, segment: &TpSegment, last_segment: bool) {
    let Some(header) = segment.payload.get(..SOMEIP_HEADER_SIZE) else {
        return;
    };
    if !buffer.has_someip_header || last_segment {
        buffer.someip_header.copy_from_slice(header);
        buffer.has_someip_header = true;
    }
}

/// Parse the 4-byte TP header at offset 16 of a SOME/IP-TP datagram.
///
/// Returns the segment's offset in bytes and whether more segments follow, or `None` if
/// the datagram is too short to hold the header.
///
/// Implements REQ_TP_011, REQ_TP_012, REQ_TP_013, REQ_TP_014, REQ_TP_015, REQ_TP_016,
/// REQ_TP_018, REQ_TP_019, REQ_TP_020, REQ_TP_021, REQ_TP_015_E01, REQ_TP_082_E01,
/// REQ_TP_082_E02, REQ_TP_082_E03, REQ_TP_082_E04, REQ_TP_072_E01, REQ_TP_076_E01,
/// REQ_TP_076_E02, REQ_TP_082.
pub fn parse_tp_header(data: &[u8]) -> Option<(u32, bool)> {
    let header = data.get(16..TP_OVERHEAD)?;
    let tp_header = u32::from_be_bytes([header[0], header[1], header[2], header[3]]);
    let offset_units = tp_header >> 4;
    // offset is always 16-byte aligned by construction (feat_req_someiptp_768).
    Some((offset_units * 16, tp_header & 0x01 != 0))
}

/// Parse a raw SOME/IP-TP UDP datagram into a TpSegment.
///
/// Does not require `Message::deserialize`. Sets `header.message_length` to 0 because
/// the wire TP header does not carry the total message size.
pub fn parse_wire_segment(data: &[u8]) -> Option<TpSegment> {
    let size = data.len();
    if size < TP_OVERHEAD || size > usize::from(u16::MAX) {
        return None;
    }

    // Validate the declared SOME/IP Length field (bytes 4-7) against the actual
    // datagram size. The Length field counts every byte after the initial 8-byte
    // Service-ID/Method-ID/Length header, so a well-formed datagram satisfies:
    // size == 8 + declared_length.
    let declared_length = u32::from_be_bytes([data[4], data[5], data[6], data[7]]);
    if size as u32 != 8u32.wrapping_add(declared_length) {
        return None;
    }

    if data[14] & 0x20 == 0 {
        return None;
    }
    let (offset, more) = parse_tp_header(data)?;

    let mut out_segment = TpSegment { payload: data.to_vec(), ..TpSegment::default() };
    out_segment.header.segment_length = size as u16;
    out_segment.header.segment_offset = offset;
    out_segment.header.message_length = 0; // wire TP header has no total size

    out_segment.header.service_id = u16::from_be_bytes([data[0], data[1]]);
    out_segment.header.method_id = u16::from_be_bytes([data[2], data[3]]);
    out_segment.header.client_id = u16::from_be_bytes([data[8], data[9]]);
    out_segment.header.session_id = u16::from_be_bytes([data[10], data[11]]);
    out_segment.header.protocol_version = data[12];
    out_segment.header.interface_version = data[13];

    out_segment.header.message_type = if more && offset > 0 {
        TpMessageType::CONSECUTIVE_SEGMENT
    } else if !more && offset > 0 {
        TpMessageType::LAST_SEGMENT
    } else {
        // offset == 0 (first or single TP segment)
        TpMessageType::FIRST_SEGMENT
    };
    Some(out_segment)
}

/// What the reassembler's buffers mutex guards.
#[derive(Debug)]
struct Buffers {
    // The C++ map is unordered; where its order shows (the first of several matches),
    // the C++ leaves the choice unspecified.
    reassembly: BTreeMap<TpReassemblyKey, TpReassemblyBuffer>,
    last_completed_someip_header: [u8; 16],
    has_last_completed_someip_header: bool,
}

/// SOME/IP TP Message Reassembler.
///
/// Reassembles TP segments back into complete messages on the receiving side. Handles
/// out-of-order delivery and duplicate segments.
///
/// Satisfies feat_req_someiptp_410, feat_req_someiptp_412, feat_req_someiptp_782.
/// Implements REQ_TP_030_E03.
#[derive(Debug)]
pub struct TpReassembler {
    config: Locked<TpConfig>,
    buffers: Locked<Buffers>,
}

impl Default for TpReassembler {
    fn default() -> Self {
        Self::new(TpConfig::default())
    }
}

impl TpReassembler {
    /// Constructor.
    pub const fn new(config: TpConfig) -> Self {
        Self {
            config: Locked::new(config),
            buffers: Locked::new(Buffers {
                reassembly: BTreeMap::new(),
                last_completed_someip_header: [0; 16],
                has_last_completed_someip_header: false,
            }),
        }
    }

    /// Process a received TP segment.
    ///
    /// When a complete message is ready, the reassembled payload is written to
    /// `complete_message` **and** the 16-byte SOME/IP header is written to
    /// `out_someip_header` (if given). Returning both values under the internal lock
    /// makes the operation atomic with respect to concurrent calls — callers no longer
    /// need to query the header separately.
    ///
    /// Returns true if the segment was processed successfully, false on error.
    ///
    /// Implements REQ_TP_030, REQ_TP_031, REQ_TP_032, REQ_TP_033, REQ_TP_030_E01,
    /// REQ_TP_076, REQ_TP_077, REQ_TP_078, REQ_TP_079, REQ_TP_080, REQ_TP_081,
    /// REQ_TP_082, REQ_TP_081_ATOM, REQ_TP_081_FW.
    pub fn process_segment(
        &self,
        segment: &TpSegment,
        complete_message: &mut ByteBuffer,
        out_someip_header: Option<&mut [u8; 16]>,
    ) -> bool {
        if !self.validate_segment(segment) {
            return false;
        }

        let mut buffers = self.buffers.lock();
        let key = make_reassembly_key(segment);

        if !self.find_or_create_buffer(&mut buffers, &key, segment) {
            return false;
        }
        let Some(buffer) = buffers.reassembly.get_mut(&key) else {
            return false;
        };

        // When the sender populated message_length (internal segmenter path), reject
        // follow-up segments that disagree. Wire ingest leaves message_length at 0
        // because the TP header has no total size.
        if segment.header.message_length > 0
            && buffer.known_total
            && segment.header.message_length != buffer.total_length
        {
            return false;
        }

        let config = self.get_config_copy();
        if !Self::add_segment_to_buffer(buffer, segment, config.max_message_size) {
            return false;
        }

        if buffer.is_complete() {
            buffer.complete = true;
            *complete_message = buffer.get_complete_message();
            let has_someip_header = buffer.has_someip_header;
            let someip_header = buffer.someip_header;
            buffers.reassembly.remove(&key);
            if !has_someip_header {
                // Invariant: every accepted segment stores a SOME/IP header before the
                // buffer can complete. If this is violated, the completed message would
                // carry an uninitialised header — discard it.
                return false;
            }
            buffers.last_completed_someip_header = someip_header;
            buffers.has_last_completed_someip_header = true;
            if let Some(out_someip_header) = out_someip_header {
                *out_someip_header = someip_header;
            }
        }

        true
    }

    /// Validate a TP segment.
    ///
    /// Implements REQ_TP_033, REQ_TP_034, REQ_TP_035, REQ_TP_030_E02, REQ_TP_072_E01,
    /// REQ_TP_076_E01, REQ_TP_076_E02, REQ_TP_044.
    fn validate_segment(&self, segment: &TpSegment) -> bool {
        let config = self.get_config_copy();

        if usize::from(segment.header.segment_length) != segment.payload.len() {
            return false;
        }

        if segment.header.message_length > config.max_message_size {
            return false;
        }

        let single = segment.header.message_type == TpMessageType::SINGLE_MESSAGE;
        let header_overhead: u16 = if single { 16 } else { 20 };
        if segment.header.segment_length < header_overhead {
            return false;
        }
        let actual_payload_bytes = u32::from(segment.header.segment_length - header_overhead);

        if actual_payload_bytes == 0 {
            return false;
        }

        if single {
            if segment.header.message_length > 0 {
                return actual_payload_bytes <= segment.header.message_length;
            }
            return true;
        }

        let Some((wire_offset, wire_more)) = parse_tp_header(&segment.payload) else {
            return false;
        };

        // REQ_TP_044: Non-final segments (more-segments set) must carry a multiple of 16
        // bytes.
        if wire_more && !actual_payload_bytes.is_multiple_of(16) {
            return false;
        }

        if wire_offset > config.max_message_size {
            return false;
        }
        if actual_payload_bytes > config.max_message_size - wire_offset {
            return false;
        }

        // Known total (internal segmenter path) still bounds-checks against
        // message_length.
        if segment.header.message_length > 0 {
            if wire_offset > segment.header.message_length {
                return false;
            }
            return actual_payload_bytes <= segment.header.message_length - wire_offset;
        }
        true
    }

    /// Find or create reassembly buffer. Returns whether `buffers` holds one for `key`.
    ///
    /// Implements REQ_TP_036, REQ_TP_037, REQ_TP_038. Satisfies feat_req_someiptp_781,
    /// feat_req_someiptp_794, feat_req_someiptp_795, feat_req_someiptp_793.
    fn find_or_create_buffer(
        &self,
        buffers: &mut Buffers,
        key: &TpReassemblyKey,
        segment: &TpSegment,
    ) -> bool {
        if buffers.reassembly.contains_key(key) {
            return true;
        }

        // FIRST (offset 0) and LAST (More=0) may open a buffer so last-arrives-first
        // works. CONSECUTIVE (offset>0 and More=1) must attach to an existing buffer.
        if segment.header.message_type == TpMessageType::CONSECUTIVE_SEGMENT {
            return false;
        }

        // Stale detection (feat_req_someiptp_795, 793): discard any existing buffer that
        // matches on everything except Session ID (same Client ID, different Session).
        let client_id_bits = (key.request_id >> 16) as u16;
        let stale = buffers.reassembly.keys().copied().find(|stale| {
            stale.message_id == key.message_id
                && stale.protocol_version == key.protocol_version
                && stale.interface_version == key.interface_version
                && stale.message_type == key.message_type
                && stale.sender_ipv4 == key.sender_ipv4
                && stale.sender_port == key.sender_port
                && (stale.request_id >> 16) as u16 == client_id_bits
                && stale.request_id != key.request_id
        });
        if let Some(stale) = stale {
            buffers.reassembly.remove(&stale);
        }

        let config = self.get_config_copy();
        if buffers.reassembly.len() >= config.max_concurrent_transfers as usize {
            return false;
        }

        let mut initial_length = segment.header.message_length;
        if initial_length == 0
            && segment.header.message_type != TpMessageType::SINGLE_MESSAGE
            && let Some((wire_offset, _)) = parse_tp_header(&segment.payload)
        {
            initial_length = wire_offset.wrapping_add(u32::from(tp_payload_bytes(segment)));
        }

        let mut buffer =
            TpReassemblyBuffer::new(key.message_id, initial_length, segment.header.session_id);
        if segment.header.message_length == 0 {
            buffer.known_total = false;
        }
        buffers.reassembly.insert(*key, buffer);
        true
    }

    /// Add segment to reassembly buffer.
    ///
    /// Implements REQ_TP_039, REQ_TP_040, REQ_TP_041, REQ_TP_042, REQ_TP_043,
    /// REQ_TP_039_E01, REQ_TP_080, REQ_TP_081, REQ_TP_081_FW.
    fn add_segment_to_buffer(
        buffer: &mut TpReassemblyBuffer,
        segment: &TpSegment,
        max_message_size: u32,
    ) -> bool {
        if segment.header.message_type == TpMessageType::SINGLE_MESSAGE {
            if segment.payload.len() <= SOMEIP_HEADER_SIZE {
                return false;
            }
            let bytes = (segment.payload.len() - SOMEIP_HEADER_SIZE) as u32;
            if buffer.is_segment_received(0, bytes) {
                return true;
            }
            if buffer.known_total && bytes > buffer.total_length {
                return false;
            }
            if !buffer.ensure_size(bytes, max_message_size) {
                return false;
            }
            Self::copy_first_writer_wins(buffer, 0, &segment.payload[SOMEIP_HEADER_SIZE..]);
            buffer.mark_segment_received(0, bytes);
            buffer.last_sequence_number = segment.header.sequence_number;
            buffer.last_segment_seen = true;
            buffer.finalized_length = bytes;
            store_someip_header(buffer, segment, true);
            return true;
        }

        if segment.payload.len() <= TP_OVERHEAD {
            return false;
        }

        let Some((wire_offset, wire_more)) = parse_tp_header(&segment.payload) else {
            return false;
        };

        let bytes = (segment.payload.len() - TP_OVERHEAD) as u32;
        if buffer.is_segment_received(wire_offset, bytes) {
            return true;
        }

        if buffer.last_segment_seen
            && (wire_offset > buffer.finalized_length
                || bytes > buffer.finalized_length - wire_offset)
        {
            return false;
        }

        if buffer.known_total {
            if wire_offset > buffer.total_length || bytes > buffer.total_length - wire_offset {
                return false;
            }
        } else {
            if wire_offset > max_message_size || bytes > max_message_size - wire_offset {
                return false;
            }
            if !buffer.ensure_size(wire_offset + bytes, max_message_size) {
                return false;
            }
        }

        if !wire_more {
            let implied = wire_offset + bytes;
            if buffer.last_segment_seen && buffer.finalized_length != implied {
                return false;
            }
            if buffer.known_total && implied != buffer.total_length {
                return false;
            }
            buffer.last_segment_seen = true;
            buffer.finalized_length = implied;
            if !buffer.known_total {
                buffer.total_length = implied;
            }
        }

        Self::copy_first_writer_wins(buffer, wire_offset as usize, &segment.payload[TP_OVERHEAD..]);
        buffer.mark_segment_received(wire_offset, bytes);
        buffer.last_sequence_number = segment.header.sequence_number;
        store_someip_header(buffer, segment, !wire_more);
        true
    }

    /// Copies `src` to `offset` of the buffer's data, leaving each byte already received
    /// as it is. Implements REQ_TP_081_FW.
    fn copy_first_writer_wins(buffer: &mut TpReassemblyBuffer, offset: usize, src: &[u8]) {
        for (i, byte) in src.iter().enumerate() {
            let buf_idx = offset + i;
            if buffer.received_segments.get(buf_idx).copied().unwrap_or(false) {
                continue;
            }
            buffer.received_data[buf_idx] = *byte;
        }
    }

    /// Check if any buffer with this message_id is being reassembled.
    ///
    /// Scans all active buffers and returns true if at least one has a matching
    /// message_id. When multiple transfers share a message_id (different
    /// client/session/message-type), this cannot distinguish them — use
    /// [`is_reassembling_key`](Self::is_reassembling_key) for per-transfer queries.
    pub fn is_reassembling(&self, message_id: u32) -> bool {
        self.buffers.lock().reassembly.keys().any(|key| key.message_id == message_id)
    }

    /// Check if a specific transfer (exact composite key) is active. Unambiguous when
    /// multiple transfers share a message_id.
    pub fn is_reassembling_key(&self, key: &TpReassemblyKey) -> bool {
        self.buffers.lock().reassembly.contains_key(key)
    }

    /// Get reassembly progress for the first buffer matching message_id: the bytes
    /// received so far and the total expected, or `None` if no buffer matches.
    ///
    /// When multiple buffers share message_id, which one answers is unspecified. Use
    /// [`get_reassembly_progress_key`](Self::get_reassembly_progress_key) for
    /// deterministic per-transfer progress.
    pub fn get_reassembly_progress(&self, message_id: u32) -> Option<(u32, u32)> {
        let buffers = self.buffers.lock();
        let (_, buffer) =
            buffers.reassembly.iter().find(|(key, _)| key.message_id == message_id)?;
        Some(Self::progress(buffer))
    }

    /// Get reassembly progress for an exact transfer: the bytes received so far and the
    /// total expected, or `None` if the transfer does not exist.
    pub fn get_reassembly_progress_key(&self, key: &TpReassemblyKey) -> Option<(u32, u32)> {
        self.buffers.lock().reassembly.get(key).map(Self::progress)
    }

    fn progress(buffer: &TpReassemblyBuffer) -> (u32, u32) {
        // received_segments is a per-byte bitmap; count set bits.
        let received_bytes = buffer.received_segments.iter().filter(|received| **received).count();
        (received_bytes as u32, buffer.total_length)
    }

    /// Cancel all reassembly buffers matching message_id. Implements REQ_TP_079.
    pub fn cancel_reassembly(&self, message_id: u32) {
        self.buffers.lock().reassembly.retain(|key, _| key.message_id != message_id);
    }

    /// Cancel reassembly for one exact transfer.
    pub fn cancel_reassembly_key(&self, key: &TpReassemblyKey) {
        self.buffers.lock().reassembly.remove(key);
    }

    /// Process timeouts and cleanup stale reassembly buffers. Should be called
    /// periodically. Implements REQ_TP_079.
    pub fn process_timeouts(&self) {
        let config = self.get_config_copy();
        let now = steady_now();
        // Completed buffers are removed when reassembly finishes.
        self.buffers.lock().reassembly.retain(|_, buffer| {
            now.duration_since(buffer.start_time).as_millis()
                <= config.reassembly_timeout.as_millis()
        });
    }

    /// Get number of active reassembly operations.
    pub fn get_active_reassemblies(&self) -> usize {
        self.buffers.lock().reassembly.len()
    }

    /// Update reassembly configuration.
    pub fn update_config(&self, config: TpConfig) {
        *self.config.lock() = config;
    }

    /// Copy the 16-byte SOME/IP header from the most recently completed message, or
    /// `None` if no message has been reassembled.
    pub fn copy_last_completed_someip_header(&self) -> Option<[u8; 16]> {
        let buffers = self.buffers.lock();
        buffers.has_last_completed_someip_header.then_some(buffers.last_completed_someip_header)
    }

    fn get_config_copy(&self) -> TpConfig {
        *self.config.lock()
    }
}
