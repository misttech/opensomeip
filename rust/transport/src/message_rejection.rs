// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0
//
// Ported from include/transport/message_rejection.h,
// Copyright (c) 2025 Vinicius Tadeu Zein.

//! What a listener is told about an incoming message that was refused, ported from
//! `transport/message_rejection.h`.

use opensomeip_common::Result;
use opensomeip_someip::{Message, MessageId, RequestId};

use crate::endpoint::Endpoint;

/// Stage at which an incoming PDU was rejected.
///
/// Local diagnostics only — not an on-wire ReturnCode.
#[allow(non_camel_case_types, clippy::upper_case_acronyms)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[repr(u8)]
pub enum MessageRejectionStage {
    /// `Message::deserialize` rejected the PDU.
    #[default]
    DESERIALIZE = 0,
    /// TCP length/resync rejected a complete frame.
    TCP_FRAMING = 1,
    /// TP reassembly failed or timed out.
    TP_REASSEMBLY = 2,
    /// `E2EProtection::validate` failed on a configured receive.
    E2E_INTEGRITY = 3,
}

/// Application-visible structural rejection of an incoming message.
///
/// Implements REQ_TRANSPORT_026.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MessageRejectionInfo {
    /// Who sent the message.
    pub sender: Endpoint,
    /// Why it was refused.
    pub result: Result,
    /// Where it was refused.
    pub stage: MessageRejectionStage,
    /// Whether `message_id` was read from the message.
    pub has_message_id: bool,
    /// The message's Message ID.
    pub message_id: MessageId,
    /// Whether `request_id` was read from the message.
    pub has_request_id: bool,
    /// The message's Request ID.
    pub request_id: RequestId,
}

impl Default for MessageRejectionInfo {
    fn default() -> Self {
        Self {
            sender: Endpoint::unresolved(),
            result: Result::MALFORMED_MESSAGE,
            stage: MessageRejectionStage::DESERIALIZE,
            has_message_id: false,
            message_id: MessageId::default(),
            has_request_id: false,
            request_id: RequestId::default(),
        }
    }
}

const MESSAGE_ID_SIZE: usize = 4;
const REQUEST_ID_END: usize = 12;

/// Copy Message ID / Request ID from a SOME/IP wire prefix.
///
/// IDs are reported only when enough header bytes were present to parse them (4 bytes
/// for Message ID, 12 bytes for Request ID). Reads the on-wire big-endian fields so a
/// failed deserialize cannot leave default zeros.
pub fn fill_rejection_ids(info: &mut MessageRejectionInfo, data: &[u8]) {
    if let Some(id) = data.get(..MESSAGE_ID_SIZE) {
        info.has_message_id = true;
        info.message_id = MessageId::from_uint32(u32::from_be_bytes([id[0], id[1], id[2], id[3]]));
    }
    if let Some(id) = data.get(8..REQUEST_ID_END) {
        info.has_request_id = true;
        info.request_id = RequestId::from_uint32(u32::from_be_bytes([id[0], id[1], id[2], id[3]]));
    }
}

/// Copy Message ID / Request ID from a partially parsed Message that came from
/// `wire_size` bytes.
///
/// IDs are reported only when enough header bytes were present to parse them (4 bytes
/// for Message ID, 12 bytes for Request ID).
pub fn fill_rejection_ids_from_message(
    info: &mut MessageRejectionInfo,
    msg: &Message,
    wire_size: usize,
) {
    if wire_size >= MESSAGE_ID_SIZE {
        info.has_message_id = true;
        info.message_id = msg.get_message_id();
    }
    if wire_size >= REQUEST_ID_END {
        info.has_request_id = true;
        info.request_id = msg.get_request_id();
    }
}

/// What a facade calls with a structural rejection of an incoming message.
pub type MessageRejectionHandler = alloc::sync::Arc<dyn Fn(&MessageRejectionInfo) + Send + Sync>;
