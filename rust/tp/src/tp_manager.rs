// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0
//
// Ported from include/tp/tp_manager.h and src/tp/tp_manager.cpp,
// Copyright (c) 2025 Vinicius Tadeu Zein.

//! The SOME/IP-TP manager, ported from `tp/tp_manager.h` and `src/tp/tp_manager.cpp`.
//!
//! Satisfies feat_req_someiptp_400, feat_req_someiptp_401.

use alloc::collections::BTreeMap;
use alloc::vec::Vec;
use core::sync::atomic::{AtomicU32, Ordering};

use opensomeip_common::Result;
use opensomeip_platform::buffer_pool::ByteBuffer;
use opensomeip_platform::thread::Locked;
use opensomeip_platform::time::steady_now;
use opensomeip_someip::{Message, MessageType, ReturnCode, without_tp_flag};

use crate::tp_reassembler::{TpReassembler, parse_wire_segment};
use crate::tp_segmenter::TpSegmenter;
use crate::tp_types::{
    TpCompletionCallback, TpConfig, TpMessageCallback, TpMessageType, TpProgressCallback, TpResult,
    TpSegment, TpSegmentVector, TpStatistics, TpTransfer, TpTransferState,
};

/// Atomic statistics counters for lock-free diagnostic reads.
///
/// All fields are atomics used with relaxed ordering so that a diagnostic thread can
/// call `get_sender_statistics()` or `get_receiver_statistics()` without locking, while
/// the owning path (send or receive) is actively incrementing.
#[allow(missing_docs)]
#[derive(Debug, Default)]
pub struct AtomicTpStatistics {
    pub messages_segmented: AtomicU32,
    pub messages_reassembled: AtomicU32,
    pub segments_sent: AtomicU32,
    pub segments_received: AtomicU32,
    pub retransmissions: AtomicU32,
    pub timeouts: AtomicU32,
    pub errors: AtomicU32,
}

impl AtomicTpStatistics {
    /// Counters at zero.
    pub const fn new() -> Self {
        Self {
            messages_segmented: AtomicU32::new(0),
            messages_reassembled: AtomicU32::new(0),
            segments_sent: AtomicU32::new(0),
            segments_received: AtomicU32::new(0),
            retransmissions: AtomicU32::new(0),
            timeouts: AtomicU32::new(0),
            errors: AtomicU32::new(0),
        }
    }

    /// Return a point-in-time snapshot as a plain copyable struct.
    ///
    /// Each field is read with relaxed ordering; the snapshot is not guaranteed to be a
    /// consistent cut across all fields, but each individual counter is race-free.
    pub fn snapshot(&self) -> TpStatistics {
        TpStatistics {
            messages_segmented: self.messages_segmented.load(Ordering::Relaxed),
            messages_reassembled: self.messages_reassembled.load(Ordering::Relaxed),
            segments_sent: self.segments_sent.load(Ordering::Relaxed),
            segments_received: self.segments_received.load(Ordering::Relaxed),
            retransmissions: self.retransmissions.load(Ordering::Relaxed),
            timeouts: self.timeouts.load(Ordering::Relaxed),
            errors: self.errors.load(Ordering::Relaxed),
        }
    }
}

/// What the manager's transfers mutex guards.
struct Transfers {
    active: BTreeMap<u32, TpTransfer>,
    completion_callback: Option<TpCompletionCallback>,
    progress_callback: Option<TpProgressCallback>,
    message_callback: Option<TpMessageCallback>,
    next_transfer_id: u32,
}

/// SOME/IP Transport Protocol Manager.
///
/// Handles segmentation of large messages and reassembly of received segments.
/// Integrates with the transport layer to provide transparent large message support.
///
/// The C++ leaves its configuration and its segmenter unguarded, for callers that keep
/// to one thread; here each has a lock, since the manager is shared.
pub struct TpManager {
    config: Locked<TpConfig>,
    segmenter: Locked<TpSegmenter>,
    reassembler: TpReassembler,
    transfers: Locked<Transfers>,
    sender_statistics: AtomicTpStatistics,
    receiver_statistics: AtomicTpStatistics,
}

impl Default for TpManager {
    fn default() -> Self {
        Self::new(TpConfig::default())
    }
}

impl TpManager {
    /// Constructor.
    pub const fn new(config: TpConfig) -> Self {
        Self {
            config: Locked::new(config),
            segmenter: Locked::new(TpSegmenter::new(config)),
            reassembler: TpReassembler::new(config),
            transfers: Locked::new(Transfers {
                active: BTreeMap::new(),
                completion_callback: None,
                progress_callback: None,
                message_callback: None,
                next_transfer_id: 1,
            }),
            sender_statistics: AtomicTpStatistics::new(),
            receiver_statistics: AtomicTpStatistics::new(),
        }
    }

    /// Initialize the TP manager. Returns true on success, false on failure.
    pub fn initialize(&self) -> bool {
        // Initialization if needed
        true
    }

    /// Shutdown the TP manager.
    pub fn shutdown(&self) {
        self.transfers.lock().active.clear();
    }

    /// Check if a message needs TP segmentation.
    ///
    /// True when the serialized SOME/IP message, including the 16-byte header, exceeds
    /// `TpConfig::max_single_datagram_size`. `max_segment_size` is the aligned chunk
    /// size used after that decision.
    pub fn needs_segmentation(&self, message: &Message) -> bool {
        // Header plus payload (and any E2E bytes). Not the application length alone.
        message.get_total_size() > self.config.lock().max_single_datagram_size as usize
    }

    /// Segment a large message for transmission.
    ///
    /// Returns the transfer's identifier if segmentation started, an error code
    /// otherwise.
    ///
    /// Implements REQ_TP_050, REQ_TP_051, REQ_TP_050_E01.
    pub fn segment_message(&self, message: &Message) -> core::result::Result<u32, TpResult> {
        let mut transfers = self.transfers.lock();

        // Check if we have capacity for new transfers
        if transfers.active.len() >= self.config.lock().max_concurrent_transfers as usize {
            return Err(TpResult::RESOURCE_EXHAUSTED);
        }

        // Create new transfer. The identifier is spent even if segmentation fails.
        let transfer_id = transfers.next_transfer_id;
        transfers.next_transfer_id = transfer_id.wrapping_add(1);
        let message_id =
            (u32::from(message.get_service_id()) << 16) | u32::from(message.get_method_id());

        let mut transfer = TpTransfer::new(transfer_id, message_id);
        let mut segments = TpSegmentVector::new();

        let result = self.segmenter.lock().segment_message(message, &mut segments);
        if result != TpResult::SUCCESS {
            return Err(result);
        }

        transfer.segments = segments;
        transfer.state = TpTransferState::SENDING;

        transfers.active.insert(transfer_id, transfer);
        self.sender_statistics.messages_segmented.fetch_add(1, Ordering::Relaxed);

        Ok(transfer_id)
    }

    /// Get next segment for transmission.
    ///
    /// Returns `SUCCESS` with the next segment in `segment`, or with an empty one when
    /// the transfer has no more; `INVALID_SEGMENT` for a transfer that does not exist.
    ///
    /// Implements REQ_TP_052, REQ_TP_053, REQ_TP_054.
    pub fn get_next_segment(&self, transfer_id: u32, segment: &mut TpSegment) -> TpResult {
        let mut transfers = self.transfers.lock();

        let Some(transfer) = transfers.active.get_mut(&transfer_id) else {
            return TpResult::INVALID_SEGMENT;
        };

        let Some(next) = transfer.segments.get(transfer.next_segment_to_send) else {
            transfer.state = TpTransferState::COMPLETE;
            *segment = TpSegment::default(); // Clear the segment
            return TpResult::SUCCESS; // No more segments
        };

        *segment = next.clone();
        transfer.next_segment_to_send += 1;
        transfer.last_activity = steady_now();

        self.sender_statistics.segments_sent.fetch_add(1, Ordering::Relaxed);

        TpResult::SUCCESS
    }

    /// Handle received TP segment.
    ///
    /// Writes the complete reassembled message to `complete_message` if one is ready.
    /// Returns true if the segment was processed successfully.
    ///
    /// Implements REQ_TP_055, REQ_TP_056, REQ_TP_057, REQ_TP_050_E02.
    pub fn handle_received_segment(
        &self,
        segment: &TpSegment,
        complete_message: &mut ByteBuffer,
    ) -> bool {
        // Update statistics
        self.receiver_statistics.segments_received.fetch_add(1, Ordering::Relaxed);

        if segment.header.message_type == TpMessageType::SINGLE_MESSAGE {
            if usize::from(segment.header.segment_length) != segment.payload.len() {
                return false;
            }
            if segment.header.message_length > self.config.lock().max_message_size {
                return false;
            }
            if segment.payload.is_empty() {
                return false;
            }
            complete_message.clone_from(&segment.payload);
            return true;
        }

        self.reassembler.process_segment(segment, complete_message, None)
    }

    /// Ingest a raw UDP datagram that has the TP flag set.
    ///
    /// Parses the wire TP header, feeds the reassembler, and if a complete message is
    /// ready fills `out_complete` with TP flag cleared and the reassembled payload.
    /// `sender_ipv4` / `sender_port` are part of the reassembly key so two peers cannot
    /// collide.
    ///
    /// `ingest_error`, when given, is set to `SUCCESS` on incomplete reassembly (the
    /// segment was accepted but the message is not complete) and to a failure code when
    /// the datagram is structurally rejected, including `process_segment` failures.
    /// Incomplete must not be reported as a transport rejection.
    ///
    /// Returns true if a complete valid message is ready.
    ///
    /// Implements REQ_TP_055, REQ_TP_078, REQ_TP_091. Satisfies feat_req_someiptp_785.
    pub fn ingest_datagram(
        &self,
        data: &[u8],
        out_complete: &mut Message,
        sender_ipv4: u32,
        sender_port: u16,
        ingest_error: Option<&mut Result>,
    ) -> bool {
        let mut unused = Result::SUCCESS;
        let ingest_error = ingest_error.unwrap_or(&mut unused);
        *ingest_error = Result::SUCCESS;

        let Some(mut segment) = parse_wire_segment(data) else {
            *ingest_error = Result::MALFORMED_MESSAGE;
            return false;
        };
        segment.sender_ipv4 = sender_ipv4;
        segment.sender_port = sender_port;

        self.receiver_statistics.segments_received.fetch_add(1, Ordering::Relaxed);

        // Retrieve payload and SOME/IP header atomically from the reassembler so that
        // concurrent ingest_datagram() calls cannot pair the wrong header with a payload
        // (issue #327).
        let mut hdr = [0_u8; 16];
        let mut complete_payload = ByteBuffer::new();
        if !self.reassembler.process_segment(&segment, &mut complete_payload, Some(&mut hdr)) {
            *ingest_error = Result::MALFORMED_MESSAGE;
            return false;
        }
        if complete_payload.is_empty() {
            return false;
        }

        self.receiver_statistics.messages_reassembled.fetch_add(1, Ordering::Relaxed);

        if !assemble_message_from_tp(&hdr, complete_payload, out_complete) {
            *ingest_error = Result::MALFORMED_MESSAGE;
            return false;
        }
        true
    }

    /// Segment a message and return wire datagrams (segment payloads), appended to
    /// `segments`.
    ///
    /// Implements REQ_TP_050, REQ_TP_090.
    pub fn segment_and_serialize(
        &self,
        message: &Message,
        segments: &mut TpSegmentVector,
    ) -> TpResult {
        let result = self.segmenter.lock().segment_message(message, segments);
        if result == TpResult::SUCCESS {
            self.sender_statistics.messages_segmented.fetch_add(1, Ordering::Relaxed);
            self.sender_statistics
                .segments_sent
                .fetch_add(segments.len() as u32, Ordering::Relaxed);
        }
        result
    }

    /// Acknowledge receipt of segments, by their offsets.
    ///
    /// Returns `SUCCESS` if the acknowledgment was processed.
    pub fn acknowledge_segments(
        &self,
        transfer_id: u32,
        _segments_acknowledged: &[u16],
    ) -> TpResult {
        let mut transfers = self.transfers.lock();
        let Some(transfer) = transfers.active.get_mut(&transfer_id) else {
            return TpResult::INVALID_SEGMENT;
        };

        // For now, we assume all segments are acknowledged
        // In a full implementation, we'd track individual segment acknowledgments
        transfer.last_activity = steady_now();
        TpResult::SUCCESS
    }

    /// Cancel an ongoing transfer. Returns `SUCCESS` if cancelled, an error otherwise.
    pub fn cancel_transfer(&self, transfer_id: u32) -> TpResult {
        match self.transfers.lock().active.remove(&transfer_id) {
            Some(_) => TpResult::SUCCESS,
            None => TpResult::INVALID_SEGMENT,
        }
    }

    /// Get transfer status: the transfer's state, or `FAILED` if there is none.
    pub fn get_transfer_status(&self, transfer_id: u32) -> TpTransferState {
        match self.transfers.lock().active.get(&transfer_id) {
            Some(transfer) => transfer.state,
            None => TpTransferState::FAILED,
        }
    }

    /// Set completion callback for transfers: called when a transfer completes.
    pub fn set_completion_callback(&self, callback: TpCompletionCallback) {
        self.transfers.lock().completion_callback = Some(callback);
    }

    /// Set progress callback for transfers: called to report transfer progress.
    pub fn set_progress_callback(&self, callback: TpProgressCallback) {
        self.transfers.lock().progress_callback = Some(callback);
    }

    /// Set message callback for completed reassembly: called when a message is fully
    /// reassembled.
    pub fn set_message_callback(&self, callback: TpMessageCallback) {
        self.transfers.lock().message_callback = Some(callback);
    }

    /// Process timeouts and cleanup stale transfers. Should be called periodically.
    pub fn process_timeouts(&self) {
        let mut timed_out: Vec<(u32, TpResult)> = Vec::new();
        let cb;
        {
            let mut transfers = self.transfers.lock();
            cb = transfers.completion_callback.clone();

            let now = steady_now();
            let reassembly_timeout = self.config.lock().reassembly_timeout;

            transfers.active.retain(|_, transfer| {
                let elapsed = now.duration_since(transfer.last_activity);
                if elapsed.as_millis() > reassembly_timeout.as_millis() {
                    transfer.state = TpTransferState::TIMEOUT;
                    self.sender_statistics.timeouts.fetch_add(1, Ordering::Relaxed);
                    timed_out.push((transfer.transfer_id, TpResult::TIMEOUT));
                    false
                } else {
                    true
                }
            });

            self.reassembler.process_timeouts();

            // cleanup_completed_transfers
            transfers.active.retain(|_, transfer| {
                !matches!(transfer.state, TpTransferState::COMPLETE | TpTransferState::FAILED)
            });
        }

        if let Some(cb) = cb {
            for (id, result) in timed_out {
                cb(id, result);
            }
        }
    }

    /// Get sender-path statistics (segmentation) — point-in-time snapshot.
    ///
    /// The counters written by the sender path: `messages_segmented`, `segments_sent`,
    /// `errors`. Safe to call concurrently from any thread.
    ///
    /// Implements REQ_TP_060, REQ_TP_061.
    pub fn get_sender_statistics(&self) -> TpStatistics {
        self.sender_statistics.snapshot()
    }

    /// Get receiver-path statistics (reassembly) — point-in-time snapshot.
    ///
    /// The counters written by the receiver path: `messages_reassembled`,
    /// `segments_received`, `timeouts`, `retransmissions`, `errors`. Safe to call
    /// concurrently from any thread.
    ///
    /// Implements REQ_TP_062, REQ_TP_063.
    pub fn get_receiver_statistics(&self) -> TpStatistics {
        self.receiver_statistics.snapshot()
    }

    /// Update TP configuration.
    ///
    /// Implements REQ_TP_070, REQ_TP_071, REQ_TP_072, REQ_TP_073, REQ_TP_074,
    /// REQ_TP_075, REQ_TP_076, REQ_TP_077, REQ_TP_078.
    pub fn update_config(&self, config: TpConfig) {
        *self.config.lock() = config;
        self.segmenter.lock().update_config(config);
        self.reassembler.update_config(config);
    }
}

fn assemble_message_from_tp(
    hdr: &[u8; 16],
    payload: ByteBuffer,
    out_complete: &mut Message,
) -> bool {
    out_complete.set_service_id(u16::from_be_bytes([hdr[0], hdr[1]]));
    out_complete.set_method_id(u16::from_be_bytes([hdr[2], hdr[3]]));
    out_complete.set_client_id(u16::from_be_bytes([hdr[8], hdr[9]]));
    out_complete.set_session_id(u16::from_be_bytes([hdr[10], hdr[11]]));
    out_complete.set_protocol_version(hdr[12]);
    out_complete.set_interface_version(hdr[13]);
    out_complete.set_message_type(without_tp_flag(MessageType(hdr[14])));
    out_complete.set_return_code(ReturnCode(hdr[15]));
    out_complete.set_payload(payload);
    out_complete.is_valid()
}
