// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0
//
// Ported from include/tp/tp_types.h and the TpReassemblyBuffer methods of
// src/tp/tp_reassembler.cpp, Copyright (c) 2025 Vinicius Tadeu Zein.

//! The types of SOME/IP-TP, ported from `tp/tp_types.h`.

use alloc::sync::Arc;
use core::time::Duration;

use opensomeip_platform::buffer_pool::ByteBuffer;
use opensomeip_platform::containers::Vector;
use opensomeip_platform::time::{Instant, steady_now};

/// TP (Transport Protocol) result codes.
#[allow(non_camel_case_types, clippy::upper_case_acronyms, missing_docs)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum TpResult {
    SUCCESS,
    MESSAGE_TOO_LARGE,
    SEGMENTATION_FAILED,
    REASSEMBLY_TIMEOUT,
    INVALID_SEGMENT,
    SEQUENCE_ERROR,
    NETWORK_ERROR,
    RESOURCE_EXHAUSTED,
    TIMEOUT,
}

/// TP message types.
#[allow(non_camel_case_types)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[repr(u8)]
pub enum TpMessageType {
    /// First segment of a multi-segment message.
    FIRST_SEGMENT = 0x20,
    /// Consecutive segments.
    CONSECUTIVE_SEGMENT = 0x21,
    /// Last segment of a multi-segment message.
    LAST_SEGMENT = 0x22,
    /// Single message that fits in one segment.
    #[default]
    SINGLE_MESSAGE = 0x23,
}

/// Default budget for one unsegmented SOME/IP message on UDP.
///
/// This is the serialized message: the 16-byte SOME/IP header plus the application
/// payload. 1416 covers a 1400-byte payload. Segmentation starts only when the
/// serialized message is larger than this. A message that still fits is not padded to a
/// 16-byte boundary.
pub const DEFAULT_SINGLE_DATAGRAM_SIZE: u32 = 1416;

/// Default TP segment payload. Already a multiple of 16.
///
/// A TP datagram is the 16-byte SOME/IP header, the 4-byte TP header, and this payload
/// (1412 bytes). That fits in `DEFAULT_SINGLE_DATAGRAM_SIZE`. The value is the chunk
/// size for segments, not the single-message ceiling.
pub const DEFAULT_MAX_SEGMENT_PAYLOAD: u32 = 1392;

/// TP segmentation configuration.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TpConfig {
    /// TP payload bytes per segment. Non-final segments are rounded down to a multiple
    /// of 16. Not the single-datagram ceiling.
    pub max_segment_size: u32,
    /// Serialized SOME/IP message (header + payload) that still fits in one UDP
    /// datagram. The 16-byte header counts toward this budget.
    pub max_single_datagram_size: u32,
    /// Maximum total message size (1MB default).
    pub max_message_size: u32,
    /// Maximum retransmission attempts.
    pub max_retries: u8,
    /// Timeout between retries.
    pub retry_timeout: Duration,
    /// Timeout for reassembly.
    pub reassembly_timeout: Duration,
    /// Maximum concurrent transfers.
    pub max_concurrent_transfers: u32,
    /// Enable acknowledgment mechanism.
    pub enable_acknowledgments: bool,
}

impl Default for TpConfig {
    fn default() -> Self {
        Self {
            max_segment_size: DEFAULT_MAX_SEGMENT_PAYLOAD,
            max_single_datagram_size: DEFAULT_SINGLE_DATAGRAM_SIZE,
            max_message_size: 1_000_000,
            max_retries: 3,
            retry_timeout: Duration::from_millis(500),
            reassembly_timeout: Duration::from_millis(5000),
            max_concurrent_transfers: 10,
            enable_acknowledgments: true,
        }
    }
}

/// TP segment header.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TpSegmentHeader {
    /// Total message length.
    pub message_length: u32,
    /// Offset of this segment in the message.
    pub segment_offset: u32,
    /// Length of this segment's payload.
    pub segment_length: u16,
    /// Sequence number for ordering.
    pub sequence_number: u8,
    /// Type of TP message.
    pub message_type: TpMessageType,
    /// For reassembly key.
    pub service_id: u16,
    /// For reassembly key.
    pub method_id: u16,
    /// For reassembly key.
    pub client_id: u16,
    /// For reassembly key + stale detection.
    pub session_id: u16,
    /// For reassembly key.
    pub protocol_version: u8,
    /// For reassembly key.
    pub interface_version: u8,
}

/// TP segment information.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TpSegment {
    /// What the segment is and whose.
    pub header: TpSegmentHeader,
    /// The datagram: SOME/IP header, TP header if segmented, and data.
    pub payload: ByteBuffer,
    /// When the segment was made.
    pub timestamp: Instant,
    /// How often it was sent again.
    pub retransmit_count: u32,
    /// Host-order IPv4 of the UDP source.
    pub sender_ipv4: u32,
    /// Port of the UDP source.
    pub sender_port: u16,
}

impl Default for TpSegment {
    fn default() -> Self {
        Self {
            header: TpSegmentHeader::default(),
            payload: ByteBuffer::new(),
            timestamp: steady_now(),
            retransmit_count: 0,
            sender_ipv4: 0,
            sender_port: 0,
        }
    }
}

/// Capacity for the per-byte reception bitvector inside TpReassemblyBuffer, for the
/// static backend. The dynamic backend this port follows does not use it.
pub const SOMEIP_MAX_TP_REASSEMBLY_SIZE: usize = 16384;
/// The same, by its C++ constant's name.
pub const MAX_TP_REASSEMBLY_SIZE: usize = SOMEIP_MAX_TP_REASSEMBLY_SIZE;

// feat_req_someiptp_782: the reassembly buffer capacity must be large enough to hold at
// least the minimum useful TP transfer (one 16-byte aligned payload chunk).
const _: () = assert!(
    MAX_TP_REASSEMBLY_SIZE >= 16,
    "SOMEIP_MAX_TP_REASSEMBLY_SIZE must be at least 16 bytes"
);

/// How many reassembly buffers the static backend holds.
pub const SOMEIP_MAX_TP_REASSEMBLY_BUFFERS: usize = 16;

/// Composite key for TP reassembly per Open SOME/IP-TP spec.
///
/// Key fields (per someip-tp.rst): Message ID + Protocol Version + Interface Version +
/// Message Type (SOME/IP wire byte 14, TP-flag 0x20 masked off) + Request ID (Client ID
/// << 16 | Session ID) + UDP sender IPv4 + port (two peers must not share a buffer).
///
/// Session ID changes for the same Client ID trigger stale-buffer discard in
/// `find_or_create_buffer` (feat_req_someiptp_795).
///
/// The C++ hashes the key (`TpReassemblyKeyHash`) for an unordered map; the port's map
/// is ordered, so the key is ordered instead.
///
/// Satisfies feat_req_someiptp_781, feat_req_someiptp_794. Implements REQ_TP_031.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TpReassemblyKey {
    /// Service ID << 16 | Method ID.
    pub message_id: u32,
    /// The Protocol Version.
    pub protocol_version: u8,
    /// The Interface Version.
    pub interface_version: u8,
    /// Wire Message Type with TP-flag masked off.
    pub message_type: u8,
    /// Client ID << 16 | Session ID.
    pub request_id: u32,
    /// Host-order IPv4 of the UDP source.
    pub sender_ipv4: u32,
    /// Port of the UDP source.
    pub sender_port: u16,
}

/// TP message being reassembled.
#[derive(Clone, Debug)]
pub struct TpReassemblyBuffer {
    /// Service ID << 16 | Method ID.
    pub message_id: u32,
    /// The message's length, as far as it is known.
    pub total_length: u32,
    /// The bytes received, each at its place.
    pub received_data: ByteBuffer,
    /// Which bytes have been received.
    pub received_segments: Vector<bool>,
    /// When reassembly began.
    pub start_time: Instant,
    /// The sequence number of the last segment taken.
    pub last_sequence_number: u8,
    /// Track Session ID for stale detection (feat_req_someiptp_795).
    pub session_id: u16,
    /// Whether the message is whole.
    pub complete: bool,
    /// Whether the segment that ends the message has come.
    pub last_segment_seen: bool,
    /// Whether the sender said how long the message is.
    pub known_total: bool,
    /// The message's length, once the last segment has come.
    pub finalized_length: u32,
    /// The SOME/IP header the message will carry.
    pub someip_header: [u8; 16],
    /// Whether `someip_header` has been set.
    pub has_someip_header: bool,
}

impl TpReassemblyBuffer {
    /// A buffer for a message of `length` bytes, or of a length not known yet if zero.
    pub fn new(msg_id: u32, length: u32, sess_id: u16) -> Self {
        Self {
            message_id: msg_id,
            total_length: length,
            received_data: alloc::vec![0; length as usize],
            received_segments: Vector::new(),
            start_time: steady_now(),
            last_sequence_number: 0,
            session_id: sess_id,
            complete: false,
            last_segment_seen: false,
            known_total: length > 0,
            finalized_length: 0,
            someip_header: [0; 16],
            has_someip_header: false,
        }
    }

    /// Whether every byte of the `length` from `offset` has been received.
    pub fn is_segment_received(&self, offset: u32, length: u32) -> bool {
        if length == 0 {
            return false;
        }
        (0..length).all(|i| {
            let bit_index = offset.wrapping_add(i) as usize;
            self.received_segments.get(bit_index).copied().unwrap_or(false)
        })
    }

    /// Marks the `length` bytes from `offset` as received.
    pub fn mark_segment_received(&mut self, offset: u32, length: u32) {
        if self.received_segments.len() < self.total_length as usize {
            self.received_segments.resize(self.total_length as usize, false);
        }
        for i in 0..length {
            let bit_index = offset.wrapping_add(i) as usize;
            if let Some(received) = self.received_segments.get_mut(bit_index) {
                *received = true;
            }
        }
    }

    /// Whether the last segment has come and no byte before its end is missing.
    pub fn is_complete(&self) -> bool {
        if self.complete {
            return true;
        }
        if !self.last_segment_seen || self.finalized_length == 0 {
            return false;
        }
        match self.received_segments.get(..self.finalized_length as usize) {
            Some(received) => received.iter().all(|received| *received),
            None => false,
        }
    }

    /// The whole message, or nothing if it is not complete.
    pub fn get_complete_message(&self) -> ByteBuffer {
        if !self.is_complete() {
            return ByteBuffer::new();
        }
        match self.received_data.get(..self.finalized_length as usize) {
            Some(data) => data.to_vec(),
            None => ByteBuffer::new(),
        }
    }

    /// Makes room for `needed` bytes. False for none, or for more than
    /// `max_message_size`.
    pub fn ensure_size(&mut self, needed: u32, max_message_size: u32) -> bool {
        if needed == 0 || needed > max_message_size {
            return false;
        }
        let size = needed as usize;
        if self.received_data.len() < size {
            self.received_data.resize(size, 0);
        }
        if self.received_segments.len() < size {
            self.received_segments.resize(size, false);
        }
        if self.total_length < needed {
            self.total_length = needed;
        }
        true
    }
}

/// TP transfer state.
#[allow(non_camel_case_types, clippy::upper_case_acronyms)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[repr(u8)]
pub enum TpTransferState {
    /// Nothing is being transferred.
    #[default]
    IDLE,
    /// Sender: breaking message into segments.
    SEGMENTING,
    /// Sender: sending segments.
    SENDING,
    /// Sender: waiting for acknowledgments.
    WAITING_ACK,
    /// Receiver: receiving segments.
    RECEIVING,
    /// Receiver: reassembling message.
    REASSEMBLING,
    /// Transfer completed successfully.
    COMPLETE,
    /// Transfer failed.
    FAILED,
    /// Transfer timed out.
    TIMEOUT,
}

/// Capacity for TP segment vectors under the static backend. The dynamic backend's
/// vectors have none.
pub const MAX_TP_SEGMENTS: usize = 64;

/// The segments of one message.
pub type TpSegmentVector = Vector<TpSegment>;

/// TP transfer information.
#[derive(Clone, Debug)]
pub struct TpTransfer {
    /// The transfer's identifier.
    pub transfer_id: u32,
    /// Service ID << 16 | Method ID.
    pub message_id: u32,
    /// How far the transfer is.
    pub state: TpTransferState,
    /// The message's segments.
    pub segments: TpSegmentVector,
    /// The index of the segment to send next.
    pub next_segment_to_send: usize,
    /// When the transfer began.
    pub start_time: Instant,
    /// When a segment was last taken or acknowledged.
    pub last_activity: Instant,
    /// How often it was tried again.
    pub retry_count: u32,
}

impl Default for TpTransfer {
    fn default() -> Self {
        Self::new(0, 0)
    }
}

impl TpTransfer {
    /// An idle transfer of a message, begun now.
    pub fn new(id: u32, msg_id: u32) -> Self {
        let start_time = steady_now();
        Self {
            transfer_id: id,
            message_id: msg_id,
            state: TpTransferState::IDLE,
            segments: TpSegmentVector::new(),
            next_segment_to_send: 0,
            start_time,
            last_activity: start_time,
            retry_count: 0,
        }
    }
}

// TP callback types. The manager copies a callback out from under its lock before it
// calls it, so each is shared.

/// Called when a transfer completes: the transfer's ID and its result.
pub type TpCompletionCallback = Arc<dyn Fn(u32, TpResult) + Send + Sync>;
/// Called to report progress: the transfer's ID, the bytes transferred, the total.
pub type TpProgressCallback = Arc<dyn Fn(u32, u32, u32) + Send + Sync>;
/// Called when a message is fully reassembled: its message ID and its data.
pub type TpMessageCallback = Arc<dyn Fn(u32, &ByteBuffer) + Send + Sync>;

/// TP statistics.
#[allow(missing_docs)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TpStatistics {
    pub messages_segmented: u32,
    pub messages_reassembled: u32,
    pub segments_sent: u32,
    pub segments_received: u32,
    pub retransmissions: u32,
    pub timeouts: u32,
    pub errors: u32,
}
