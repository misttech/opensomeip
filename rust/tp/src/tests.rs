// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// tests/test_tp.cpp. Every case there has a counterpart here but one:
// StaticBuildClampsReassemblySize exists only under SOMEIP_STATIC_ALLOC, for the static
// backend, which is not ported. ManagerCallbackRegistration ends in EXPECT_TRUE(true),
// which asserts nothing and is left out; the registration it guards is kept.

// A segment or a config is default-constructed and then assigned field by field, as the
// C++ does.
#![allow(clippy::field_reassign_with_default)]

extern crate std;

use alloc::sync::Arc;
use alloc::vec;
use alloc::vec::Vec;
use core::sync::atomic::{AtomicBool, Ordering};
use core::time::Duration;

use opensomeip_common::Result;
use opensomeip_someip::e2e::E2EHeader;
use opensomeip_someip::{
    Message, MessageId, MessageType, RequestId, ReturnCode, uses_tp, without_tp_flag,
};

use crate::{
    DEFAULT_MAX_SEGMENT_PAYLOAD, DEFAULT_SINGLE_DATAGRAM_SIZE, MAX_TP_REASSEMBLY_SIZE, TpConfig,
    TpManager, TpMessageType, TpReassembler, TpReassemblyKey, TpResult, TpSegment, TpSegmentVector,
    TpSegmenter, TpTransfer, TpTransferState, parse_wire_segment,
};

/// The C++ fixture `TpTest`: what its SetUp leaves in `config`.
///
/// SOME/IP-TP Transport Protocol unit tests: REQ_ARCH_001, REQ_ARCH_002, REQ_TP_001 to
/// REQ_TP_008, REQ_TP_010 to REQ_TP_022, REQ_TP_030 to REQ_TP_043, REQ_TP_050 to
/// REQ_TP_057, REQ_TP_060 to REQ_TP_063, REQ_TP_001_E01, REQ_TP_001_E02, REQ_TP_001_E03,
/// REQ_TP_013_E01, REQ_TP_015_E01, REQ_TP_030_E01, REQ_TP_030_E02, REQ_TP_039_E01,
/// REQ_TP_050_E01, REQ_TP_050_E02, REQ_TP_070 to REQ_TP_082, REQ_TP_072_E01,
/// REQ_TP_076_E01, REQ_TP_076_E02, REQ_TP_082_E01 to REQ_TP_082_E04,
/// feat_req_someiptp_400, feat_req_someiptp_402, feat_req_someiptp_782, REQ_TP_044,
/// feat_req_someiptp_410, feat_req_someip_761, REQ_MSG_056, REQ_MSG_060_TP_RESPONSE,
/// REQ_TP_090, REQ_TP_091, REQ_TP_078.
fn config() -> TpConfig {
    let mut config = TpConfig::default();
    config.max_segment_size = 512; // Small for testing
    // Keep the fixture's segmentation threshold at a 512-byte payload.
    // The ceiling is the serialized message, so the budget includes the header.
    config.max_single_datagram_size = Message::get_header_size() as u32 + config.max_segment_size;
    config.max_message_size = 10000;
    config.reassembly_timeout = Duration::from_millis(1000);
    config
}

/// The C++ `Message(MessageId, RequestId, MessageType, ReturnCode)`.
fn message_with(
    service: u16,
    method: u16,
    client: u16,
    session: u16,
    message_type: MessageType,
    return_code: ReturnCode,
) -> Message {
    Message::with_ids(
        MessageId::new(service, method),
        RequestId::new(client, session),
        message_type,
        return_code,
    )
}

/// The C++ `Message(MessageId, RequestId)`, whose other arguments default to a request
/// and E_OK.
fn message(service: u16, method: u16, client: u16, session: u16) -> Message {
    message_with(service, method, client, session, MessageType::REQUEST, ReturnCode::E_OK)
}

/// The C++ `ingest_datagram(data, size, out_complete)`, whose other arguments default to
/// no sender and no error out-parameter.
fn ingest(manager: &TpManager, data: &[u8], out_complete: &mut Message) -> bool {
    manager.ingest_datagram(data, out_complete, 0, 0, None)
}

/// Collects a transfer's segments until the manager hands back an empty one.
fn collect_segments(tp_manager: &TpManager, transfer_id: u32) -> Vec<TpSegment> {
    let mut segments = Vec::new();
    let mut segment = TpSegment::default();
    while tp_manager.get_next_segment(transfer_id, &mut segment) == TpResult::SUCCESS {
        if segment.payload.is_empty() {
            break;
        }
        segments.push(segment.clone());
    }
    segments
}

/// The wire TP header: the offset in units of 16 bytes, and the More Segments bit.
fn tp_header(offset: u32, more: bool) -> [u8; 4] {
    (((offset / 16) << 4) | u32::from(more)).to_be_bytes()
}

/// Build a wire TP datagram with caller-supplied payload bytes.
///
/// `offset` is the TP byte offset (must be 16-byte aligned), `more` is true if more
/// segments follow, `chunk` is the payload bytes for this segment. Returns the complete
/// wire datagram (20-byte header + chunk).
fn make_tp_datagram(
    service: u16,
    method: u16,
    client: u16,
    session: u16,
    offset: u32,
    more: bool,
    chunk: &[u8],
) -> Vec<u8> {
    let mut dg = vec![0_u8; 20 + chunk.len()];
    dg[0..2].copy_from_slice(&service.to_be_bytes());
    dg[2..4].copy_from_slice(&method.to_be_bytes());
    let sl: u32 = 8 + 4 + chunk.len() as u32;
    dg[4..8].copy_from_slice(&sl.to_be_bytes());
    dg[8..10].copy_from_slice(&client.to_be_bytes());
    dg[10..12].copy_from_slice(&session.to_be_bytes());
    dg[12] = 0x01; // Protocol Version
    dg[13] = 0x01; // Interface Version
    dg[14] = 0x20; // REQUEST | TP-Flag
    dg[15] = 0x00; // Return Code
    dg[16..20].copy_from_slice(&tp_header(offset, more));
    dg[20..].copy_from_slice(chunk);
    dg
}

/// TC_TP_001: REQ_TP_001, REQ_TP_010, REQ_TP_050.
/// Test single segment message handling.
#[test]
fn single_segment_message() {
    let tp_manager = TpManager::new(config());
    assert!(tp_manager.initialize());

    // Create small message that fits in one segment
    let mut message =
        message_with(0x1234, 0x5678, 0xABCD, 0x0001, MessageType::REQUEST, ReturnCode::E_OK);
    let small_payload = vec![0xAA_u8; 256];
    message.set_payload(small_payload);

    // Should not need segmentation
    assert!(!tp_manager.needs_segmentation(&message));

    // But should still handle as single segment
    let result = tp_manager.segment_message(&message);
    assert!(result.is_ok(), "{result:?}");
    let transfer_id = result.unwrap();

    let mut segment = TpSegment::default();
    let result = tp_manager.get_next_segment(transfer_id, &mut segment);
    assert_eq!(result, TpResult::SUCCESS);
    assert_eq!(segment.header.message_type, TpMessageType::SINGLE_MESSAGE);

    // Single segment contains full serialized message
    let expected_data = message.serialize();
    assert_eq!(segment.payload.len(), expected_data.len());
    assert_eq!(segment.payload, expected_data);

    tp_manager.shutdown();
}

/// TC_TP_002: REQ_TP_001, REQ_TP_002, REQ_TP_003, REQ_TP_010, REQ_TP_011, REQ_TP_012,
/// REQ_TP_013.
/// Test multi-segment message segmentation.
#[test]
fn multi_segment_message() {
    let tp_manager = TpManager::new(config());
    assert!(tp_manager.initialize());

    // Create large message that needs segmentation
    let mut message =
        message_with(0x1234, 0x5678, 0xABCD, 0x0001, MessageType::REQUEST, ReturnCode::E_OK);
    let large_payload = vec![0xBB_u8; 1500];
    message.set_payload(large_payload);

    // Should need segmentation
    assert!(tp_manager.needs_segmentation(&message));

    // Segment the message
    let result = tp_manager.segment_message(&message);
    assert!(result.is_ok(), "{result:?}");
    let transfer_id = result.unwrap();

    // Collect all segments
    let segments = collect_segments(&tp_manager, transfer_id);

    // Should have multiple segments
    assert!(segments.len() > 1);

    // First segment should be FIRST_SEGMENT
    assert_eq!(segments[0].header.message_type, TpMessageType::FIRST_SEGMENT);

    // Last segment should be LAST_SEGMENT
    assert_eq!(segments[segments.len() - 1].header.message_type, TpMessageType::LAST_SEGMENT);

    // Middle segments should be CONSECUTIVE_SEGMENT
    for seg in &segments[1..segments.len() - 1] {
        assert_eq!(seg.header.message_type, TpMessageType::CONSECUTIVE_SEGMENT);
    }

    // All segments should have same sequence number
    let sequence_number = segments[0].header.sequence_number;
    for seg in &segments {
        assert_eq!(seg.header.sequence_number, sequence_number);
    }

    tp_manager.shutdown();
}

#[test]
fn message_reassembly() {
    let tp_manager = TpManager::new(config());
    assert!(tp_manager.initialize());

    // Create large message
    let mut original_message =
        message_with(0x1234, 0x5678, 0xABCD, 0x0001, MessageType::REQUEST, ReturnCode::E_OK);
    let original_payload = vec![0xCC_u8; 1024];
    original_message.set_payload(original_payload.clone());

    // Segment the message
    let result = tp_manager.segment_message(&original_message);
    assert!(result.is_ok(), "{result:?}");
    let transfer_id = result.unwrap();

    // Collect all segments
    let segments = collect_segments(&tp_manager, transfer_id);

    // Should have multiple segments for large message
    assert!(segments.len() > 1);

    // Simulate receiving and reassembling
    let mut reassembled_payload: Vec<u8> = Vec::new();
    let mut reassembly_complete = false;

    for seg in &segments {
        let mut complete_payload: Vec<u8> = Vec::new();
        if tp_manager.handle_received_segment(seg, &mut complete_payload)
            && !complete_payload.is_empty()
        {
            reassembled_payload = complete_payload;
            reassembly_complete = true;
            break;
        }
    }

    // Should have reassembled the complete payload
    assert!(reassembly_complete);
    assert_eq!(reassembled_payload.len(), original_payload.len());
    assert_eq!(reassembled_payload, original_payload);

    tp_manager.shutdown();
}

// Out-of-order reassembly and duplicate handling are tested in MessageReassembly

#[test]
fn timeout_handling() {
    let mut short_timeout_config = config();
    short_timeout_config.reassembly_timeout = Duration::from_millis(100);

    let reassembler = TpReassembler::new(short_timeout_config);

    // Start a reassembly
    let mut seg = TpSegment::default();
    seg.header.message_length = 1000;
    seg.header.segment_offset = 0;
    seg.header.segment_length = 500;
    seg.header.sequence_number = 1;
    seg.header.message_type = TpMessageType::FIRST_SEGMENT;
    seg.header.service_id = 0x0001;
    seg.header.method_id = 0x0001;
    seg.header.session_id = 0x0001;
    seg.payload.resize(500, 0x11);
    // Wire SOME/IP header: Service=0x0001, Method=0x0001
    seg.payload[0..4].copy_from_slice(&[0x00, 0x01, 0x00, 0x01]);
    // Client=0x0000, Session=0x0001
    seg.payload[8..12].copy_from_slice(&[0x00, 0x00, 0x00, 0x01]);
    seg.payload[12] = 0x01; // Protocol Version
    seg.payload[13] = 0x01; // Interface Version
    seg.payload[14] = 0x20; // REQUEST | TP-Flag
    seg.payload[15] = 0x00; // Return Code
    // Wire TP header: offset=0, more=true
    seg.payload[16..20].copy_from_slice(&[0x00, 0x00, 0x00, 0x01]);

    let expected_msg_id: u32 = (0x0001_u32 << 16) | 0x0001;

    let mut complete_message: Vec<u8> = Vec::new();
    assert!(reassembler.process_segment(&seg, &mut complete_message, None));
    assert!(complete_message.is_empty());

    // Should be actively reassembling
    assert!(reassembler.is_reassembling(expected_msg_id));

    // Wait for timeout
    std::thread::sleep(Duration::from_millis(150));

    // Process timeouts
    reassembler.process_timeouts();

    // Should no longer be reassembling
    assert!(!reassembler.is_reassembling(expected_msg_id));
}

#[test]
fn invalid_segment_handling() {
    let reassembler = TpReassembler::new(config());

    // Create invalid segment (offset + length > message_length)
    let mut invalid_seg = TpSegment::default();
    invalid_seg.header.message_length = 500;
    invalid_seg.header.segment_offset = 300;
    invalid_seg.header.segment_length = 300; // 300 + 300 = 600 > 500
    invalid_seg.header.sequence_number = 1;
    invalid_seg.header.message_type = TpMessageType::CONSECUTIVE_SEGMENT;
    invalid_seg.payload.resize(300, 0x22);

    let mut complete_message: Vec<u8> = Vec::new();
    assert!(!reassembler.process_segment(&invalid_seg, &mut complete_message, None));
}

#[test]
fn statistics_tracking() {
    let tp_manager = TpManager::new(config());
    assert!(tp_manager.initialize());

    // Create and segment a message
    let mut message =
        message_with(0x1111, 0x2222, 0x3333, 0x4444, MessageType::REQUEST, ReturnCode::E_OK);
    message.set_payload(vec![0x55_u8; 800]);

    let result = tp_manager.segment_message(&message);
    assert!(result.is_ok(), "{result:?}");
    let transfer_id = result.unwrap();

    // Send all segments
    let mut segment = TpSegment::default();
    let mut segment_count = 0_u32;
    while tp_manager.get_next_segment(transfer_id, &mut segment) == TpResult::SUCCESS {
        if segment.payload.is_empty() {
            break;
        }
        segment_count += 1;
    }

    // Check statistics
    let stats = tp_manager.get_sender_statistics();
    assert_eq!(stats.messages_segmented, 1);
    assert_eq!(stats.segments_sent, segment_count);

    tp_manager.shutdown();
}

/// TC_TP_002: REQ_TP_002.
/// Test maximum segment payload size is 1392 bytes.
#[test]
fn maximum_segment_size() {
    let test_config = TpConfig::default();
    assert_eq!(test_config.max_segment_size, DEFAULT_MAX_SEGMENT_PAYLOAD);
    assert_eq!(test_config.max_single_datagram_size, DEFAULT_SINGLE_DATAGRAM_SIZE);
    assert!(test_config.max_single_datagram_size >= 1416);

    let mut segmenter = TpSegmenter::new(test_config);

    let mut fits =
        message_with(0x1234, 0x5678, 0xABCD, 0x0001, MessageType::REQUEST, ReturnCode::E_OK);
    let one_datagram = vec![0xAA_u8; 1400];
    assert_eq!(one_datagram.len(), 1400);
    fits.set_payload(one_datagram);

    let mut single = TpSegmentVector::new();
    assert_eq!(segmenter.segment_message(&fits, &mut single), TpResult::SUCCESS);
    assert_eq!(single.len(), 1);
    assert_eq!(single[0].header.message_type, TpMessageType::SINGLE_MESSAGE);
    assert_eq!(single[0].payload.len(), 1416);
    assert_eq!(single[0].payload[14] & 0x20, 0);
    assert_ne!(1400 % 16, 0);

    let mut over =
        message_with(0x1234, 0x5678, 0xABCD, 0x0002, MessageType::REQUEST, ReturnCode::E_OK);
    let past_budget = vec![0xBB_u8; 1401];
    assert_eq!(past_budget.len(), 1401);
    over.set_payload(past_budget);

    let mut segments = TpSegmentVector::new();
    assert_eq!(segmenter.segment_message(&over, &mut segments), TpResult::SUCCESS);
    assert!(segments.len() > 1);
    for seg in segments.iter().take(segments.len().saturating_sub(1)) {
        assert!(seg.payload.len() > 20);
        assert_eq!((seg.payload.len() - 20) % 16, 0);
        assert_ne!(seg.payload[14] & 0x20, 0);
    }
}

/// TC_TP_003: REQ_TP_003.
/// Test segment alignment requirements (multiples of 16 bytes).
#[test]
fn segment_alignment() {
    let mut segmenter = TpSegmenter::new(config());

    let mut message =
        message_with(0x1234, 0x5678, 0xABCD, 0x0001, MessageType::REQUEST, ReturnCode::E_OK);
    let large_payload = vec![0xBB_u8; 2000];
    message.set_payload(large_payload);

    let mut segments = TpSegmentVector::new();
    let result = segmenter.segment_message(&message, &mut segments);
    assert_eq!(result, TpResult::SUCCESS);
    assert!(segments.len() > 1);

    // Check alignment of all segments except the last
    for (i, seg) in segments.iter().enumerate().take(segments.len() - 1) {
        // All segments: subtract 20 (SOME/IP header + TP header) to get payload
        // Payload of non-last segments must be multiple of 16 (REQ_TP_003)
        assert!(seg.payload.len() > 20);
        let data_size = seg.payload.len() - 20;
        assert_eq!(data_size % 16, 0, "Segment {i} payload not 16-byte aligned");
    }
}

/// TC_TP_FULL_HEADER: feat_req_someiptp_765, feat_req_someiptp_766, feat_req_someiptp_774.
/// Every TP segment must carry a full 16-byte SOME/IP header + 4-byte TP header.
#[test]
fn all_segments_have_full_some_ip_header() {
    let mut segmenter = TpSegmenter::new(config());

    let mut message =
        message_with(0x1234, 0x5678, 0xABCD, 0x0001, MessageType::REQUEST, ReturnCode::E_OK);
    let large_payload = vec![0xAA_u8; 2000];
    message.set_payload(large_payload);

    let mut segments = TpSegmentVector::new();
    let result = segmenter.segment_message(&message, &mut segments);
    assert_eq!(result, TpResult::SUCCESS);
    assert!(segments.len() > 1);

    for (i, seg) in segments.iter().enumerate() {
        // Each segment must be at least 20 bytes (16 SOME/IP + 4 TP)
        assert!(seg.payload.len() >= 20, "Segment {i} too small for headers");

        // Verify Service ID preserved
        let service_id = (u16::from(seg.payload[0]) << 8) | u16::from(seg.payload[1]);
        assert_eq!(service_id, 0x1234, "Segment {i} wrong Service ID");

        // Verify Method ID preserved
        let method_id = (u16::from(seg.payload[2]) << 8) | u16::from(seg.payload[3]);
        assert_eq!(method_id, 0x5678, "Segment {i} wrong Method ID");

        // Verify TP flag set in Message Type (byte 14)
        assert_ne!(seg.payload[14] & 0x20, 0, "Segment {i} TP flag not set");

        // Verify SOME/IP Length = 8 + 4 + payload_data_size
        let someip_length = (u32::from(seg.payload[4]) << 24)
            | (u32::from(seg.payload[5]) << 16)
            | (u32::from(seg.payload[6]) << 8)
            | u32::from(seg.payload[7]);
        let expected_length = 8 + 4 + (seg.payload.len() - 20) as u32;
        assert_eq!(someip_length, expected_length, "Segment {i} wrong SOME/IP Length");

        // Identity fields must be populated for composite-key reassembly
        assert_eq!(seg.header.service_id, 0x1234, "Segment {i} header service_id");
        assert_eq!(seg.header.method_id, 0x5678, "Segment {i} header method_id");
        assert_eq!(seg.header.client_id, 0xABCD, "Segment {i} header client_id");
        assert_eq!(seg.header.session_id, 0x0001, "Segment {i} header session_id");
        assert_eq!(seg.header.protocol_version, 0x01, "Segment {i} header protocol_version");
        assert_eq!(seg.header.interface_version, 0x01, "Segment {i} header interface_version");
    }
}

/// TC_TP_UNIFORM_SIZE: feat_req_someiptp_778, feat_req_someiptp_779.
/// All MS=1 segments must have the same payload size.
#[test]
fn more_segments_uniform_size() {
    let mut segmenter = TpSegmenter::new(config());

    let mut message =
        message_with(0x1234, 0x5678, 0xABCD, 0x0001, MessageType::REQUEST, ReturnCode::E_OK);
    let large_payload = vec![0xBB_u8; 3000];
    message.set_payload(large_payload);

    let mut segments = TpSegmentVector::new();
    let result = segmenter.segment_message(&message, &mut segments);
    assert_eq!(result, TpResult::SUCCESS);
    assert!(segments.len() > 2);

    // All non-last segments should have the same total size
    let first_size = segments[0].payload.len();
    for (i, seg) in segments.iter().enumerate().take(segments.len() - 1).skip(1) {
        assert_eq!(seg.payload.len(), first_size, "Segment {i} size differs from first segment");
    }
}

/// TC_TP_006: REQ_TP_006.
/// Test all segments have the same TP sequence number.
#[test]
fn same_session_id() {
    let mut segmenter = TpSegmenter::new(config());

    let mut message =
        message_with(0x1234, 0x5678, 0xABCD, 0x0001, MessageType::REQUEST, ReturnCode::E_OK);
    let large_payload = vec![0xCC_u8; 1500];
    message.set_payload(large_payload);

    let mut segments = TpSegmentVector::new();
    let result = segmenter.segment_message(&message, &mut segments);
    assert_eq!(result, TpResult::SUCCESS);
    assert!(segments.len() > 1);

    // All segments should have the same TP sequence number
    let expected_sequence = segments[0].header.sequence_number;
    for segment in &segments {
        assert_eq!(segment.header.sequence_number, expected_sequence);
    }
}

/// TC_TP_007: REQ_TP_007.
/// Test TP flag is set in Message Type for segmented messages.
#[test]
fn tp_flag_in_message_type() {
    let mut segmenter = TpSegmenter::new(config());

    let mut message =
        message_with(0x1234, 0x5678, 0xABCD, 0x0001, MessageType::REQUEST, ReturnCode::E_OK);
    let large_payload = vec![0xDD_u8; 1500];
    message.set_payload(large_payload);

    let mut segments = TpSegmentVector::new();
    let result = segmenter.segment_message(&message, &mut segments);
    assert_eq!(result, TpResult::SUCCESS);
    assert!(segments.len() > 1);

    // Check that TP flag (0x20) is set in the message type for the first segment
    let first_segment = &segments[0];
    // Has SOME/IP header
    if first_segment.payload.len() >= 16 {
        // Message type is at offset 14 in SOME/IP header
        let message_type = first_segment.payload[14];
        assert_ne!(message_type & 0x20, 0, "TP flag not set in message type");
    }
}

/// TC_TP_008: REQ_TP_008.
/// Test original message type is preserved with TP flag added.
#[test]
fn preserve_message_type_with_tp_flag() {
    let mut segmenter = TpSegmenter::new(config());

    let mut message = message_with(
        0x1234,
        0x5678,
        0xABCD,
        0x0001,
        MessageType::REQUEST_NO_RETURN,
        ReturnCode::E_OK,
    );
    let large_payload = vec![0xEE_u8; 1500];
    message.set_payload(large_payload);

    let mut segments = TpSegmentVector::new();
    let result = segmenter.segment_message(&message, &mut segments);
    assert_eq!(result, TpResult::SUCCESS);
    assert!(segments.len() > 1);

    // Original message type should be REQUEST_NO_RETURN (0x01)
    // With TP flag it should become TP_REQUEST_NO_RETURN (0x21)
    let expected_tp_type = MessageType(MessageType::REQUEST_NO_RETURN.0 | 0x20);

    // Every segment carries a full 16-byte SOME/IP header with TP-Flag set.
    for (i, seg) in segments.iter().enumerate() {
        assert!(seg.payload.len() >= 16, "Segment {i} too small");
        let msg_type_byte = seg.payload[14];
        assert_eq!(
            MessageType(msg_type_byte),
            expected_tp_type,
            "Segment {i}: message type not preserved with TP flag"
        );
    }
}

// ============================================================================
// TP Error Handling Tests
// ============================================================================

/// TC_TP_ERR_001: REQ_TP_001_E01, REQ_TP_001_E02.
/// Test segmentation of message exceeding max_message_size.
#[test]
fn message_too_large() {
    let mut small_config = TpConfig::default();
    small_config.max_segment_size = 512;
    small_config.max_message_size = 1000;
    let mut segmenter = TpSegmenter::new(small_config);

    let mut message = message(0x1234, 0x5678, 0xABCD, 0x0001);
    let oversized_payload = vec![0xAA_u8; 2000];
    message.set_payload(oversized_payload);

    let mut segments = TpSegmentVector::new();
    let result = segmenter.segment_message(&message, &mut segments);
    assert_eq!(result, TpResult::MESSAGE_TOO_LARGE);
    assert!(segments.is_empty());
}

/// TC_TP_ERR_002: REQ_TP_001_E03, REQ_TP_013_E01.
/// Test TpManager resource exhaustion.
#[test]
fn manager_resource_exhausted() {
    let mut limited_config = TpConfig::default();
    limited_config.max_segment_size = 512;
    limited_config.max_message_size = 10000;
    limited_config.max_concurrent_transfers = 1;
    let manager = TpManager::new(limited_config);
    assert!(manager.initialize());

    let mut msg1 = message(0x1234, 0x5678, 0xABCD, 0x0001);
    msg1.set_payload(vec![0xAA_u8; 1500]);

    let mut msg2 = message(0x1234, 0x5679, 0xABCD, 0x0002);
    msg2.set_payload(vec![0xBB_u8; 1500]);

    let result1 = manager.segment_message(&msg1);
    assert!(result1.is_ok(), "{result1:?}");
    assert_eq!(manager.segment_message(&msg2), Err(TpResult::RESOURCE_EXHAUSTED));

    manager.shutdown();
}

/// TC_TP_ERR_003: REQ_TP_015_E01, REQ_TP_030_E01.
/// Test TpManager get_next_segment with invalid transfer ID.
#[test]
fn invalid_transfer_id() {
    let manager = TpManager::new(config());
    assert!(manager.initialize());

    let mut segment = TpSegment::default();
    assert_eq!(manager.get_next_segment(99999, &mut segment), TpResult::INVALID_SEGMENT);

    manager.shutdown();
}

/// TC_TP_ERR_004: REQ_TP_030_E02, REQ_TP_039_E01.
/// Test TpManager cancel_transfer and acknowledge_segments with invalid transfer ID.
#[test]
fn cancel_and_acknowledge_invalid() {
    let manager = TpManager::new(config());
    assert!(manager.initialize());

    assert_eq!(manager.cancel_transfer(99999), TpResult::INVALID_SEGMENT);
    assert_eq!(manager.acknowledge_segments(99999, &[1, 2]), TpResult::INVALID_SEGMENT);

    manager.shutdown();
}

/// TC_TP_ERR_005: REQ_TP_050_E01, REQ_TP_050_E02.
/// Test TpManager get_transfer_status for unknown transfer.
#[test]
fn transfer_status_unknown() {
    let manager = TpManager::new(config());
    assert!(manager.initialize());

    assert_eq!(manager.get_transfer_status(99999), TpTransferState::FAILED);

    manager.shutdown();
}

/// TC_TP_ERR_006: REQ_TP_013_E01, REQ_TP_015_E01.
/// Test reassembler with invalid segment (payload too short for TP header).
#[test]
fn reassembler_invalid_segment() {
    let reassembler = TpReassembler::new(config());

    let mut invalid_segment = TpSegment::default();
    invalid_segment.header.message_length = 50;
    invalid_segment.header.segment_offset = 0;
    invalid_segment.header.segment_length = 100;
    invalid_segment.header.message_type = TpMessageType::FIRST_SEGMENT;
    // Payload too short - less than 20 bytes (SOME/IP header + TP header)
    invalid_segment.payload.resize(10, 0xAA);

    let mut reassembled: Vec<u8> = Vec::new();
    assert!(!reassembler.process_segment(&invalid_segment, &mut reassembled, None));
}

/// TC_TP_ERR_007: REQ_TP_030_E01, REQ_TP_030_E02.
/// Test reassembler cancel and progress queries.
#[test]
fn reassembler_cancel_and_progress() {
    let reassembler = TpReassembler::new(config());

    // No active reassembly: cancel should be safe
    reassembler.cancel_reassembly(0x12345678);
    assert_eq!(reassembler.get_active_reassemblies(), 0);

    assert!(reassembler.get_reassembly_progress(0x12345678).is_none());
}

/// TC_TP_ERR_008: REQ_TP_050_E01.
/// Test TpManager callback registration.
#[test]
fn manager_callback_registration() {
    let manager = TpManager::new(config());
    assert!(manager.initialize());

    let completion_set = Arc::new(AtomicBool::new(false));
    let set = Arc::clone(&completion_set);
    manager.set_completion_callback(Arc::new(move |_, _| {
        set.store(true, Ordering::Relaxed);
    }));

    let progress_set = Arc::new(AtomicBool::new(false));
    let set = Arc::clone(&progress_set);
    manager.set_progress_callback(Arc::new(move |_, _, _| {
        set.store(true, Ordering::Relaxed);
    }));

    // Verify callbacks were registered without crash.
    // Callback invocation depends on internal transfer lifecycle;
    // this test validates that registration itself is safe.

    manager.shutdown();
}

/// TC_TP_E01: REQ_TP_072_E01.
/// Test TP segment with invalid offset alignment.
#[test]
fn invalid_offset_alignment() {
    let tp_manager = TpManager::new(config());
    assert!(tp_manager.initialize());

    let mut segment = TpSegment::default();
    segment.header.segment_offset = 15;
    segment.header.message_type = TpMessageType::CONSECUTIVE_SEGMENT;
    segment.payload.resize(256, 0xBB);

    let mut complete_message: Vec<u8> = Vec::new();
    let result = tp_manager.handle_received_segment(&segment, &mut complete_message);
    assert!(!result, "Non-aligned offset should be rejected");

    tp_manager.shutdown();
}

/// TC_TP_E02: REQ_TP_076_E01, REQ_TP_076_E02.
/// Test TP reassembly timeout.
#[test]
fn reassembly_timeout() {
    let mut config = config();
    config.reassembly_timeout = Duration::from_millis(50);
    let tp_manager = TpManager::new(config);
    assert!(tp_manager.initialize());

    let mut large_msg =
        message_with(0x1234, 0x5678, 0xABCD, 0x0001, MessageType::REQUEST, ReturnCode::E_OK);
    let payload = vec![0xCC_u8; 2048];
    large_msg.set_payload(payload);

    let result = tp_manager.segment_message(&large_msg);
    assert!(result.is_ok(), "{result:?}");
    let transfer_id = result.unwrap();

    let mut first_segment = TpSegment::default();
    let result = tp_manager.get_next_segment(transfer_id, &mut first_segment);
    assert_eq!(result, TpResult::SUCCESS);

    let mut complete_message: Vec<u8> = Vec::new();
    let handle_result = tp_manager.handle_received_segment(&first_segment, &mut complete_message);
    assert!(handle_result);

    std::thread::sleep(Duration::from_millis(100));
    tp_manager.process_timeouts();

    let mut second_segment = TpSegment::default();
    let result = tp_manager.get_next_segment(transfer_id, &mut second_segment);
    if result == TpResult::SUCCESS {
        let mut complete_msg2: Vec<u8> = Vec::new();
        let handle_result = tp_manager.handle_received_segment(&second_segment, &mut complete_msg2);
        assert!(!handle_result, "Should fail after timeout");
    }

    tp_manager.shutdown();
}

/// TC_TP_E03: REQ_TP_082_E03, REQ_TP_082_E04.
/// Test TP with zero-length segment payload.
#[test]
fn zero_length_segment_payload() {
    let tp_manager = TpManager::new(config());
    assert!(tp_manager.initialize());

    let mut empty_segment = TpSegment::default();
    empty_segment.header.segment_offset = 0;
    empty_segment.header.segment_length = 100;
    empty_segment.header.message_type = TpMessageType::FIRST_SEGMENT;
    empty_segment.payload.clear();

    let mut complete_message: Vec<u8> = Vec::new();
    let result = tp_manager.handle_received_segment(&empty_segment, &mut complete_message);
    assert!(!result, "Segment with segment_length != payload.size() should be rejected");

    tp_manager.shutdown();
}

/// TC_TP_E04: REQ_TP_082_E01, REQ_TP_082_E02.
/// Test TP message exceeding max size.
#[test]
fn message_exceeds_max_size() {
    let mut config = config();
    config.max_message_size = 1000;
    let tp_manager = TpManager::new(config);
    assert!(tp_manager.initialize());

    let mut oversized =
        message_with(0x1234, 0x5678, 0xABCD, 0x0001, MessageType::REQUEST, ReturnCode::E_OK);
    let payload = vec![0xDD_u8; 2000];
    oversized.set_payload(payload);

    let result = tp_manager.segment_message(&oversized);
    assert_eq!(result, Err(TpResult::MESSAGE_TOO_LARGE), "Oversized message should be rejected");

    tp_manager.shutdown();
}

/// TC_TP_TRANSFER_INIT.
/// Verify TpTransfer initializes start_time and last_activity consistently.
#[test]
fn transfer_init_timestamps() {
    let before = std::time::Instant::now();
    let transfer = TpTransfer::new(42, 0x12345678);
    let after = std::time::Instant::now();

    assert_eq!(transfer.transfer_id, 42);
    assert_eq!(transfer.message_id, 0x12345678);
    assert!(transfer.start_time >= before);
    assert!(transfer.start_time <= after);
    assert_eq!(transfer.start_time, transfer.last_activity);
}

// ============================================================================
// TP Receive Validation Tests (Issue #259)
// ============================================================================

/// TC_TP_VALID_001: REQ_TP_055.
/// SINGLE_MESSAGE with mismatched segment_length is rejected.
#[test]
fn single_message_mismatched_length_rejected() {
    let config = TpConfig::default();
    let tp_manager = TpManager::new(config);
    assert!(tp_manager.initialize());

    let mut segment = TpSegment::default();
    segment.header.message_type = TpMessageType::SINGLE_MESSAGE;
    segment.header.segment_length = 100;
    segment.payload = vec![0xAA_u8; 50];
    segment.header.message_length = 50;

    let mut complete: Vec<u8> = Vec::new();
    assert!(
        !tp_manager.handle_received_segment(&segment, &mut complete),
        "Segment with length mismatch must be rejected"
    );
}

/// TC_TP_VALID_002: REQ_TP_055.
/// SINGLE_MESSAGE with empty payload is rejected.
#[test]
fn single_message_empty_payload_rejected() {
    let config = TpConfig::default();
    let tp_manager = TpManager::new(config);
    assert!(tp_manager.initialize());

    let mut segment = TpSegment::default();
    segment.header.message_type = TpMessageType::SINGLE_MESSAGE;
    segment.header.segment_length = 0;
    segment.payload.clear();
    segment.header.message_length = 0;

    let mut complete: Vec<u8> = Vec::new();
    assert!(
        !tp_manager.handle_received_segment(&segment, &mut complete),
        "Empty SINGLE_MESSAGE must be rejected"
    );
}

/// TC_TP_VALID_003: REQ_TP_055.
/// Valid SINGLE_MESSAGE is accepted.
#[test]
fn single_message_valid_accepted() {
    let config = TpConfig::default();
    let tp_manager = TpManager::new(config);
    assert!(tp_manager.initialize());

    let mut segment = TpSegment::default();
    segment.header.message_type = TpMessageType::SINGLE_MESSAGE;
    segment.payload = vec![0xBB_u8; 20];
    segment.header.segment_length = 20;
    segment.header.message_length = 20;

    let mut complete: Vec<u8> = Vec::new();
    assert!(tp_manager.handle_received_segment(&segment, &mut complete));
    assert_eq!(complete.len(), 20);
}

/// TC_TP_VALID_004: REQ_TP_055.
/// SINGLE_MESSAGE exceeding max_message_size is rejected.
#[test]
fn single_message_exceeds_max_size_rejected() {
    let mut config = TpConfig::default();
    config.max_message_size = 100;
    let tp_manager = TpManager::new(config);
    assert!(tp_manager.initialize());

    let mut segment = TpSegment::default();
    segment.header.message_type = TpMessageType::SINGLE_MESSAGE;
    segment.payload = vec![0xCC_u8; 50];
    segment.header.segment_length = 50;
    segment.header.message_length = 200;

    let mut complete: Vec<u8> = Vec::new();
    assert!(
        !tp_manager.handle_received_segment(&segment, &mut complete),
        "Message exceeding max_message_size must be rejected"
    );
}

/// TC_TP_VALID_005: REQ_TP_055.
/// SINGLE_MESSAGE with segment_length < payload.size() is rejected.
#[test]
fn single_message_segment_length_smaller_than_payload_rejected() {
    let config = TpConfig::default();
    let tp_manager = TpManager::new(config);
    assert!(tp_manager.initialize());

    let mut segment = TpSegment::default();
    segment.header.message_type = TpMessageType::SINGLE_MESSAGE;
    segment.payload = vec![0xDD_u8; 50];
    segment.header.segment_length = 30;
    segment.header.message_length = 50;

    let mut complete: Vec<u8> = Vec::new();
    assert!(
        !tp_manager.handle_received_segment(&segment, &mut complete),
        "Segment with segment_length < payload.size() must be rejected"
    );
}

/// TC_TP_REASSEMBLY_KEY: feat_req_someiptp_781, feat_req_someiptp_794.
/// Reassembly uses composite key, not internal sequence number.
#[test]
fn reassembly_composite_key() {
    let reassembler = TpReassembler::new(config());

    let make_first_segment = |service: u16, method: u16, client: u16, session: u16| {
        let mut seg = TpSegment::default();
        seg.header.message_length = 100;
        seg.header.segment_offset = 0;
        seg.header.segment_length = 52;
        seg.header.sequence_number = 1;
        seg.header.message_type = TpMessageType::FIRST_SEGMENT;
        seg.header.service_id = service;
        seg.header.method_id = method;
        seg.header.client_id = client;
        seg.header.session_id = session;
        seg.header.protocol_version = 1;
        seg.header.interface_version = 1;
        seg.payload.resize(52, 0xAA);
        // Wire SOME/IP header
        seg.payload[0..2].copy_from_slice(&service.to_be_bytes());
        seg.payload[2..4].copy_from_slice(&method.to_be_bytes());
        // SOME/IP Length = 8 + 4 + 32 = 44
        seg.payload[4..8].copy_from_slice(&[0x00, 0x00, 0x00, 44]);
        seg.payload[8..10].copy_from_slice(&client.to_be_bytes());
        seg.payload[10..12].copy_from_slice(&session.to_be_bytes());
        seg.payload[12] = 0x01; // Protocol Version
        seg.payload[13] = 0x01; // Interface Version
        seg.payload[14] = 0x20; // REQUEST | TP-Flag
        seg.payload[15] = 0x00; // Return Code
        // TP header: offset=0, more=true
        seg.payload[16..20].copy_from_slice(&[0x00, 0x00, 0x00, 0x01]);
        seg
    };

    // Two segments from different services should go to different buffers
    let seg1 = make_first_segment(0x1111, 0x2222, 0xAAAA, 0x0001);
    let seg2 = make_first_segment(0x3333, 0x4444, 0xBBBB, 0x0001);

    let mut complete: Vec<u8> = Vec::new();
    assert!(reassembler.process_segment(&seg1, &mut complete, None));
    assert!(reassembler.process_segment(&seg2, &mut complete, None));
    assert_eq!(
        reassembler.get_active_reassemblies(),
        2,
        "Different Message IDs must create separate buffers"
    );
}

/// The `make_tp_segment` / `make_seg` lambda that ReassemblySessionIdDiscard,
/// MismatchedMessageLengthRejectedBufferPreserved and PlacementFailurePreservesBuffer each
/// define: a segment of service 0x1111, method 0x2222, client 0xAAAA.
fn make_tp_segment(
    tp_type: TpMessageType,
    session: u16,
    msg_len: u32,
    offset: u32,
    more: bool,
) -> TpSegment {
    // Payload = 32 bytes (16-aligned) when more=true, so datagram = 52
    let payload_bytes: usize = if more { 32 } else { 20 };
    let total = 20 + payload_bytes;
    let mut seg = TpSegment::default();
    seg.header.message_length = msg_len;
    seg.header.segment_offset = offset;
    seg.header.segment_length = total as u16;
    seg.header.sequence_number = 1;
    seg.header.message_type = tp_type;
    seg.header.service_id = 0x1111;
    seg.header.method_id = 0x2222;
    seg.header.client_id = 0xAAAA;
    seg.header.session_id = session;
    seg.header.protocol_version = 1;
    seg.header.interface_version = 1;
    seg.payload.resize(total, 0x00);
    // Wire SOME/IP header
    seg.payload[0..2].copy_from_slice(&[0x11, 0x11]); // Service
    seg.payload[2..4].copy_from_slice(&[0x22, 0x22]); // Method
    // SOME/IP Length = 8 + 4 + payload_bytes
    let sl = (8 + 4 + payload_bytes) as u32;
    seg.payload[4..8].copy_from_slice(&sl.to_be_bytes());
    seg.payload[8..10].copy_from_slice(&[0xAA, 0xAA]); // Client
    seg.payload[10..12].copy_from_slice(&session.to_be_bytes());
    seg.payload[12] = 0x01; // Protocol Version
    seg.payload[13] = 0x01; // Interface Version
    seg.payload[14] = 0x20; // REQUEST | TP-Flag
    seg.payload[15] = 0x00; // Return Code
    // TP header
    seg.payload[16..20].copy_from_slice(&tp_header(offset, more));
    seg
}

/// TC_TP_REASSEMBLY_SESSION_DISCARD: feat_req_someiptp_795, feat_req_someiptp_793.
/// New Session ID discards stale reassembly buffer.
#[test]
fn reassembly_session_id_discard() {
    let reassembler = TpReassembler::new(config());

    // Start reassembly with session 1
    let seg1 = make_tp_segment(TpMessageType::FIRST_SEGMENT, 0x0001, 100, 0, true);

    let mut complete: Vec<u8> = Vec::new();
    assert!(reassembler.process_segment(&seg1, &mut complete, None));
    assert_eq!(reassembler.get_active_reassemblies(), 1);

    // New FIRST segment with different session ID → stale discard + new buffer
    let seg2 = make_tp_segment(TpMessageType::FIRST_SEGMENT, 0x0002, 200, 0, true);

    assert!(reassembler.process_segment(&seg2, &mut complete, None));
    assert_eq!(
        reassembler.get_active_reassemblies(),
        1,
        "Stale buffer must be replaced, not accumulated"
    );

    // Verify the replacement buffer carries the new session's total length
    let msg_id: u32 = (0x1111_u32 << 16) | 0x2222;
    let progress = reassembler.get_reassembly_progress(msg_id);
    assert!(progress.is_some());
    let (_received_bytes, total_bytes) = progress.unwrap_or((0, 0));
    assert_eq!(total_bytes, 200, "Replacement buffer must use new session's message_length");

    // Mid-stream segment with a different Session ID must NOT create a new buffer
    let seg3 = make_tp_segment(TpMessageType::CONSECUTIVE_SEGMENT, 0x9999, 300, 32, true);

    assert!(
        !reassembler.process_segment(&seg3, &mut complete, None),
        "Mid-stream segment with mismatched Session ID must be rejected"
    );
    assert_eq!(
        reassembler.get_active_reassemblies(),
        1,
        "Stale mid-stream segment must not destroy existing buffer"
    );
}

// ============================================================================
// P0 compliance tests
// ============================================================================

/// TC_TP_PAYLOAD_1392: feat_req_someiptp_778, feat_req_someiptp_779.
/// Non-last TP segment payloads are exactly 1392 bytes with default config.
///
/// Expected wire layout per non-last segment:
///   [16 SOME/IP header][4 TP header][1392 payload] = 1412 bytes total
///   SOME/IP Length = 8 + 4 + 1392 = 1404
#[test]
fn default_config_produces1392_byte_payloads() {
    let default_config = TpConfig::default(); // max_segment_size = 1392
    let mut segmenter = TpSegmenter::new(default_config);

    let mut message =
        message_with(0x1234, 0x5678, 0xABCD, 0x0001, MessageType::REQUEST, ReturnCode::E_OK);
    // 2 * 1392 + 100 = 2884 → at least 2 non-last MS=1 segments
    let payload = vec![0xAA_u8; 2884];
    message.set_payload(payload);

    let mut segments = TpSegmentVector::new();
    let result = segmenter.segment_message(&message, &mut segments);
    assert_eq!(result, TpResult::SUCCESS);
    assert!(segments.len() >= 3, "Need ≥ 2 MS=1 + 1 last segment");

    for (i, seg) in segments.iter().enumerate().take(segments.len() - 1) {
        // Total wire size = 20 + payload_bytes
        let wire_size = seg.payload.len();
        assert!(wire_size > 20);
        let data_bytes = wire_size - 20;
        assert_eq!(data_bytes, 1392, "Non-last segment {i} payload must be exactly 1392 bytes");

        // Verify SOME/IP Length = 8 + 4 + 1392 = 1404
        let someip_length = (u32::from(seg.payload[4]) << 24)
            | (u32::from(seg.payload[5]) << 16)
            | (u32::from(seg.payload[6]) << 8)
            | u32::from(seg.payload[7]);
        assert_eq!(someip_length, 8 + 4 + 1392, "Non-last segment {i} SOME/IP Length");
    }
}

/// TC_TP_NO_TP_FLAG_BELOW_THRESHOLD: feat_req_someiptp_402.
/// Payload fitting in one message: no TP-Flag, no TP header.
///
/// A 512-byte payload with default max_segment_size=1392 must produce a plain SOME/IP
/// message: 16-byte header + payload, no TP-Flag (byte 14 bit 5 = 0), no 4-byte TP
/// header.
#[test]
fn below_threshold_no_tp_flag() {
    let default_config = TpConfig::default();
    let mut segmenter = TpSegmenter::new(default_config);

    let mut message =
        message_with(0x1234, 0x5678, 0xABCD, 0x0001, MessageType::REQUEST, ReturnCode::E_OK);
    let payload = vec![0xBB_u8; 512];
    message.set_payload(payload);

    let mut segments = TpSegmentVector::new();
    let result = segmenter.segment_message(&message, &mut segments);
    assert_eq!(result, TpResult::SUCCESS);
    assert_eq!(segments.len(), 1);

    let seg = &segments[0];
    assert_eq!(seg.header.message_type, TpMessageType::SINGLE_MESSAGE);
    // Wire size = 16-byte SOME/IP header + 512-byte payload = 528
    assert_eq!(seg.payload.len(), 16 + 512);
    // TP-Flag must NOT be set
    assert_eq!(seg.payload[14] & 0x20, 0, "TP-Flag must be clear for non-TP message");
    // Identity fields populated
    assert_eq!(seg.header.service_id, 0x1234);
    assert_eq!(seg.header.method_id, 0x5678);
    assert_eq!(seg.header.client_id, 0xABCD);
    assert_eq!(seg.header.session_id, 0x0001);
}

/// TC_TP_REQUEST_VS_NOTIFICATION_DIFFERENT_BUFFERS: feat_req_someiptp_781.
/// REQUEST and NOTIFICATION with same identity go to different reassembly buffers.
///
/// The reassembly key includes the wire Message Type (TP-flag masked off). REQUEST (0x00)
/// and NOTIFICATION (0x02) must produce different keys.
#[test]
fn request_vs_notification_different_buffers() {
    let reassembler = TpReassembler::new(config());

    let make_segment = |wire_message_type: u8| {
        let mut seg = TpSegment::default();
        seg.header.message_length = 100;
        seg.header.segment_offset = 0;
        seg.header.segment_length = 52;
        seg.header.sequence_number = 1;
        seg.header.message_type = TpMessageType::FIRST_SEGMENT;
        seg.header.service_id = 0x1111;
        seg.header.method_id = 0x2222;
        seg.header.client_id = 0xAAAA;
        seg.header.session_id = 0x0001;
        seg.header.protocol_version = 1;
        seg.header.interface_version = 1;
        seg.payload.resize(52, 0x00);
        // Wire SOME/IP header
        seg.payload[0..2].copy_from_slice(&[0x11, 0x11]); // Service
        seg.payload[2..4].copy_from_slice(&[0x22, 0x22]); // Method
        // SOME/IP Length = 8 + 4 + 32 = 44
        seg.payload[4..8].copy_from_slice(&[0x00, 0x00, 0x00, 44]);
        seg.payload[8..10].copy_from_slice(&[0xAA, 0xAA]); // Client
        seg.payload[10..12].copy_from_slice(&[0x00, 0x01]); // Session
        seg.payload[12] = 0x01; // Protocol Version
        seg.payload[13] = 0x01; // Interface Version
        seg.payload[14] = wire_message_type | 0x20;
        seg.payload[15] = 0x00;
        // Wire TP header: offset=0, more=true
        seg.payload[16..20].copy_from_slice(&[0x00, 0x00, 0x00, 0x01]);
        seg
    };

    // REQUEST = 0x00, NOTIFICATION = 0x02
    let req_seg = make_segment(0x00);
    let notif_seg = make_segment(0x02);

    let mut complete: Vec<u8> = Vec::new();
    assert!(reassembler.process_segment(&req_seg, &mut complete, None));
    assert!(reassembler.process_segment(&notif_seg, &mut complete, None));
    assert_eq!(
        reassembler.get_active_reassemblies(),
        2,
        "REQUEST and NOTIFICATION must create separate reassembly buffers"
    );
}

/// TC_TP_UNDERSIZED_FIRST_SEGMENT_REJECTED: REQ_TP_033.
/// A FIRST_SEGMENT shorter than 20 bytes is rejected.
///
/// A 19-byte FIRST_SEGMENT with a large message_length must not create a reassembly
/// buffer or complete one.
#[test]
fn undersized_first_segment_rejected() {
    let reassembler = TpReassembler::new(config());

    let mut seg = TpSegment::default();
    seg.header.message_length = 5000;
    seg.header.segment_offset = 0;
    seg.header.segment_length = 19; // < 20 = min for TP
    seg.header.sequence_number = 1;
    seg.header.message_type = TpMessageType::FIRST_SEGMENT;
    seg.header.service_id = 0x1111;
    seg.header.method_id = 0x2222;
    seg.header.client_id = 0xAAAA;
    seg.header.session_id = 0x0001;
    seg.payload.resize(19, 0x00);

    let mut complete: Vec<u8> = Vec::new();
    assert!(
        !reassembler.process_segment(&seg, &mut complete, None),
        "19-byte FIRST_SEGMENT must be rejected"
    );
    assert!(complete.is_empty(), "No complete message must be produced");
    assert_eq!(
        reassembler.get_active_reassemblies(),
        0,
        "Undersized segment must not create a buffer"
    );
}

/// TC_TP_ZERO_PAYLOAD_NO_COMPLETE: REQ_TP_033.
/// A TP segment with exactly 20 bytes (headers only, zero payload) must not complete.
#[test]
fn zero_payload_tp_segment_does_not_complete() {
    let reassembler = TpReassembler::new(config());

    let mut seg = TpSegment::default();
    seg.header.message_length = 100;
    seg.header.segment_offset = 0;
    seg.header.segment_length = 20; // exactly header overhead, zero payload
    seg.header.sequence_number = 1;
    seg.header.message_type = TpMessageType::FIRST_SEGMENT;
    seg.header.service_id = 0x1111;
    seg.header.method_id = 0x2222;
    seg.header.client_id = 0xAAAA;
    seg.header.session_id = 0x0001;
    seg.payload.resize(20, 0x00);

    let mut complete: Vec<u8> = Vec::new();
    assert!(
        !reassembler.process_segment(&seg, &mut complete, None),
        "Zero-payload TP segment must be rejected"
    );
    assert_eq!(reassembler.get_active_reassemblies(), 0);
}

/// TC_TP_NEEDS_SEGMENTATION_USES_SERIALIZED: REQ_TP_001.
/// Segmentation follows the serialized message, header included.
#[test]
fn needs_segmentation_uses_serialized_size() {
    let defaults = TpConfig::default();
    let default_manager = TpManager::new(defaults);
    assert!(default_manager.initialize());

    let mut msg =
        message_with(0x1234, 0x5678, 0xABCD, 0x0001, MessageType::REQUEST, ReturnCode::E_OK);

    msg.set_payload(vec![0xAA_u8; 1400]);
    assert_eq!(msg.get_payload().len(), 1400);
    assert_eq!(msg.get_total_size(), 1416);
    assert!(
        !default_manager.needs_segmentation(&msg),
        "1400-byte payload plus the 16-byte header fits the default budget"
    );

    msg.set_payload(vec![0xBB_u8; 1401]);
    assert_eq!(msg.get_total_size(), 1417);
    assert!(
        default_manager.needs_segmentation(&msg),
        "one byte past the serialized budget must be segmented"
    );
    default_manager.shutdown();

    // A lowered budget still keys off the serialized size, not max_segment_size.
    let mut test_config = TpConfig::default();
    test_config.max_segment_size = 100;
    test_config.max_single_datagram_size = Message::get_header_size() as u32 + 100;
    let tp_manager = TpManager::new(test_config);
    assert!(tp_manager.initialize());

    msg.set_payload(vec![0xAA_u8; 100]);
    assert!(
        !tp_manager.needs_segmentation(&msg),
        "serialized size equal to the budget must stay one message"
    );

    msg.set_payload(vec![0xBB_u8; 101]);
    assert!(
        tp_manager.needs_segmentation(&msg),
        "serialized size one past the budget must be segmented"
    );

    tp_manager.shutdown();
}

/// TC_TP_PROGRESS_COUNTS_BYTES: REQ_TP_039.
/// get_reassembly_progress reports per-byte received count, not N * max_segment_size.
///
/// After one FIRST_SEGMENT carrying 32 payload bytes (52 - 20 header overhead),
/// received_bytes must be 32, not 32 * max_segment_size.
#[test]
fn reassembly_progress_counts_bytes() {
    let reassembler = TpReassembler::new(config());

    let mut seg = TpSegment::default();
    seg.header.message_length = 100;
    seg.header.segment_offset = 0;
    seg.header.segment_length = 52; // 20 header + 32 payload (16-aligned)
    seg.header.sequence_number = 1;
    seg.header.message_type = TpMessageType::FIRST_SEGMENT;
    seg.header.service_id = 0x1111;
    seg.header.method_id = 0x2222;
    seg.header.client_id = 0xAAAA;
    seg.header.session_id = 0x0001;
    seg.payload.resize(52, 0x00);
    // Wire SOME/IP header
    seg.payload[0..2].copy_from_slice(&[0x11, 0x11]); // Service
    seg.payload[2..4].copy_from_slice(&[0x22, 0x22]); // Method
    // SOME/IP Length = 8 + 4 + 32 = 44
    seg.payload[4..8].copy_from_slice(&[0x00, 0x00, 0x00, 44]);
    seg.payload[8..10].copy_from_slice(&[0xAA, 0xAA]); // Client
    seg.payload[10..12].copy_from_slice(&[0x00, 0x01]); // Session
    seg.payload[12..14].copy_from_slice(&[0x01, 0x01]); // Proto, Iface
    seg.payload[14] = 0x20; // REQUEST | TP-Flag
    seg.payload[15] = 0x00;
    // TP header: offset=0, more=true
    seg.payload[16..20].copy_from_slice(&[0x00, 0x00, 0x00, 0x01]);

    let mut complete: Vec<u8> = Vec::new();
    assert!(reassembler.process_segment(&seg, &mut complete, None));

    let msg_id: u32 = (0x1111_u32 << 16) | 0x2222;
    let progress = reassembler.get_reassembly_progress(msg_id);
    assert!(progress.is_some());
    let (received_bytes, total_bytes) = progress.unwrap();
    assert_eq!(total_bytes, 100);
    assert_eq!(
        received_bytes, 32,
        "received_bytes must be the actual byte count, not bytes * max_segment_size"
    );
}

/// TC_TP_WIRE_KEY_OVERRIDES_HEADER: feat_req_someiptp_781.
/// Reassembly key is built from wire SOME/IP header, not TpSegmentHeader fields.
///
/// Two FIRST_SEGMENTs with header.service_id = 0 but payload bytes 0-1 set to different
/// Service IDs must create two buffers.
#[test]
fn wire_key_overrides_tp_segment_header() {
    let reassembler = TpReassembler::new(config());

    let make_segment = |wire_service: u16| {
        let mut seg = TpSegment::default();
        seg.header.message_length = 100;
        seg.header.segment_offset = 0;
        seg.header.segment_length = 52;
        seg.header.sequence_number = 1;
        seg.header.message_type = TpMessageType::FIRST_SEGMENT;
        seg.header.service_id = 0; // intentionally zero
        seg.header.method_id = 0;
        seg.header.client_id = 0xAAAA;
        seg.header.session_id = 0x0001;
        seg.payload.resize(52, 0x00);
        // Wire Service ID at bytes 0-1
        seg.payload[0..2].copy_from_slice(&wire_service.to_be_bytes());
        // SOME/IP Length = 8 + 4 + 32 = 44
        seg.payload[4..8].copy_from_slice(&[0x00, 0x00, 0x00, 44]);
        // Wire Message Type at byte 14: REQUEST | TP-Flag
        seg.payload[14] = 0x20;
        // Wire Client ID at 8-9, Session ID at 10-11
        seg.payload[8..10].copy_from_slice(&[0xAA, 0xAA]);
        seg.payload[10..12].copy_from_slice(&[0x00, 0x01]);
        // TP header: offset=0, more=true
        seg.payload[16..20].copy_from_slice(&[0x00, 0x00, 0x00, 0x01]);
        seg
    };

    let seg1 = make_segment(0x1111);
    let seg2 = make_segment(0x2222);

    let mut complete: Vec<u8> = Vec::new();
    assert!(reassembler.process_segment(&seg1, &mut complete, None));
    assert!(reassembler.process_segment(&seg2, &mut complete, None));
    assert_eq!(
        reassembler.get_active_reassemblies(),
        2,
        "Different wire Service IDs must create separate buffers even when header.service_id=0"
    );
}

/// TC_TP_E2E_REJECTED.
/// E2E-protected message must not be segmented.
///
/// serialize()+resize(16) would silently drop E2E; the segmenter must reject with
/// SEGMENTATION_FAILED.
#[test]
fn e2e_protected_message_rejected() {
    let default_config = TpConfig::default();
    let mut segmenter = TpSegmenter::new(default_config);

    let mut msg =
        message_with(0x1234, 0x5678, 0xABCD, 0x0001, MessageType::REQUEST, ReturnCode::E_OK);
    msg.set_payload(vec![0xAA_u8; 2000]);
    msg.set_e2e_header(&E2EHeader::new(0x12345678, 0xABCDEF00, 0x1234, 0x5678));

    let mut segments = TpSegmentVector::new();
    let result = segmenter.segment_message(&msg, &mut segments);
    assert_eq!(
        result,
        TpResult::SEGMENTATION_FAILED,
        "E2E-protected message needing TP must be rejected by the segmenter"
    );
    assert!(segments.is_empty());
}

/// TC_TP_E2E_BELOW_THRESHOLD_OK.
/// E2E-protected message below TP threshold passes as a single message.
///
/// When the payload fits in one non-TP SOME/IP message, E2E is preserved by serialize()
/// and no TP framing is applied.
#[test]
fn e2e_below_threshold_passes_single_message() {
    let default_config = TpConfig::default();
    let mut segmenter = TpSegmenter::new(default_config);

    let mut msg =
        message_with(0x1234, 0x5678, 0xABCD, 0x0001, MessageType::REQUEST, ReturnCode::E_OK);
    msg.set_payload(vec![0xBB_u8; 100]);
    msg.set_e2e_header(&E2EHeader::new(0x12345678, 0xABCDEF00, 0x1234, 0x5678));

    let mut segments = TpSegmentVector::new();
    let result = segmenter.segment_message(&msg, &mut segments);
    assert_eq!(
        result,
        TpResult::SUCCESS,
        "E2E-protected message below TP threshold must succeed as a single message"
    );
    assert_eq!(segments.len(), 1);
    assert_eq!(segments[0].header.message_type, TpMessageType::SINGLE_MESSAGE);
}

/// TC_TP_MISMATCHED_MSG_LEN_REJECTED: REQ_TP_030_E02.
/// Follow-up segment with mismatched message_length is rejected but the active buffer is
/// preserved.
#[test]
fn mismatched_message_length_rejected_buffer_preserved() {
    let reassembler = TpReassembler::new(config());

    let make_seg = |msg_len: u32, offset: u32, more: bool, tp_type: TpMessageType, session: u16| {
        make_tp_segment(tp_type, session, msg_len, offset, more)
    };

    // FIRST segment: message_length = 100
    let mut complete: Vec<u8> = Vec::new();
    assert!(reassembler.process_segment(
        &make_seg(100, 0, true, TpMessageType::FIRST_SEGMENT, 0x0001),
        &mut complete,
        None
    ));
    assert_eq!(reassembler.get_active_reassemblies(), 1);

    // CONSECUTIVE with mismatched message_length = 200
    assert!(!reassembler.process_segment(
        &make_seg(200, 32, true, TpMessageType::CONSECUTIVE_SEGMENT, 0x0001),
        &mut complete,
        None
    ));
    assert_eq!(
        reassembler.get_active_reassemblies(),
        1,
        "Buffer must be preserved when a segment is rejected for message_length mismatch"
    );
}

/// TC_TP_PLACEMENT_FAILURE_PRESERVES_BUFFER: REQ_TP_039_E01.
/// Placement failure (offset past total_length) does not erase the buffer.
#[test]
fn placement_failure_preserves_buffer() {
    let reassembler = TpReassembler::new(config());

    let make_seg = |msg_len: u32, offset: u32, more: bool, tp_type: TpMessageType| {
        make_tp_segment(tp_type, 0x0001, msg_len, offset, more)
    };

    // FIRST segment: message_length = 64, offset 0, 32 payload bytes
    let mut complete: Vec<u8> = Vec::new();
    assert!(reassembler.process_segment(
        &make_seg(64, 0, true, TpMessageType::FIRST_SEGMENT),
        &mut complete,
        None
    ));
    assert_eq!(reassembler.get_active_reassemblies(), 1);

    // LAST with wire offset 64 — past total_length, same message_length
    // validate_segment will reject because 64 > 64 (wire_offset > message_length)
    assert!(!reassembler.process_segment(
        &make_seg(64, 64, false, TpMessageType::LAST_SEGMENT),
        &mut complete,
        None
    ));
    assert_eq!(
        reassembler.get_active_reassemblies(),
        1,
        "Buffer must be preserved after placement failure"
    );
}

/// TC_TP_KEY_API_TARGETS_EXACT_KEY: feat_req_someiptp_781.
/// Key-based API targets only the exact transfer; a second transfer with the same
/// message_id but different client/session is unaffected.
#[test]
fn key_based_api_targets_exact_key() {
    let reassembler = TpReassembler::new(config());

    let make_seg = |client: u16, session: u16| {
        let mut seg = TpSegment::default();
        seg.header.message_length = 100;
        seg.header.segment_offset = 0;
        seg.header.segment_length = 52;
        seg.header.sequence_number = 1;
        seg.header.message_type = TpMessageType::FIRST_SEGMENT;
        seg.header.service_id = 0x1111;
        seg.header.method_id = 0x2222;
        seg.header.client_id = client;
        seg.header.session_id = session;
        seg.header.protocol_version = 1;
        seg.header.interface_version = 1;
        seg.payload.resize(52, 0x00);
        seg.payload[0..2].copy_from_slice(&[0x11, 0x11]);
        seg.payload[2..4].copy_from_slice(&[0x22, 0x22]);
        // SOME/IP Length = 8 + 4 + 32 = 44
        seg.payload[4..8].copy_from_slice(&[0x00, 0x00, 0x00, 44]);
        seg.payload[8..10].copy_from_slice(&client.to_be_bytes());
        seg.payload[10..12].copy_from_slice(&session.to_be_bytes());
        seg.payload[12..14].copy_from_slice(&[0x01, 0x01]);
        seg.payload[14..16].copy_from_slice(&[0x20, 0x00]);
        seg.payload[16..20].copy_from_slice(&[0x00, 0x00, 0x00, 0x01]);
        seg
    };

    let mut complete: Vec<u8> = Vec::new();
    assert!(reassembler.process_segment(&make_seg(0xAAAA, 0x0001), &mut complete, None));
    assert!(reassembler.process_segment(&make_seg(0xBBBB, 0x0002), &mut complete, None));
    assert_eq!(reassembler.get_active_reassemblies(), 2);

    // Both share message_id = 0x11112222
    let msg_id: u32 = (0x1111_u32 << 16) | 0x2222;
    assert!(reassembler.is_reassembling(msg_id));

    // Build exact key for transfer A
    let mut key_a = TpReassemblyKey::default();
    key_a.message_id = msg_id;
    key_a.protocol_version = 1;
    key_a.interface_version = 1;
    key_a.message_type = 0x00;
    key_a.request_id = (0xAAAA_u32 << 16) | 0x0001;

    let mut key_b = TpReassemblyKey::default();
    key_b.message_id = msg_id;
    key_b.protocol_version = 1;
    key_b.interface_version = 1;
    key_b.message_type = 0x00;
    key_b.request_id = (0xBBBB_u32 << 16) | 0x0002;

    assert!(reassembler.is_reassembling_key(&key_a));
    assert!(reassembler.is_reassembling_key(&key_b));

    let progress = reassembler.get_reassembly_progress_key(&key_a);
    assert!(progress.is_some());
    let (received, total) = progress.unwrap_or((0, 0));
    assert_eq!(total, 100);
    assert_eq!(received, 32);

    // Cancel only transfer A
    reassembler.cancel_reassembly_key(&key_a);
    assert!(!reassembler.is_reassembling_key(&key_a));
    assert!(
        reassembler.is_reassembling_key(&key_b),
        "cancel_reassembly(key) must not affect other transfers with the same message_id"
    );
    assert_eq!(reassembler.get_active_reassemblies(), 1);
}

/// TC_TP_TYPE_A0_A1: REQ_MSG_056, REQ_MSG_060_TP_RESPONSE, feat_req_someip_761.
/// uses_tp is a bit test; 0xA0 and 0xA1 deserialize.
#[test]
fn tp_flag_bit_includes_response_and_error() {
    assert!(uses_tp(MessageType::TP_REQUEST));
    assert!(uses_tp(MessageType::TP_RESPONSE));
    assert!(uses_tp(MessageType::TP_ERROR));
    assert!(uses_tp(MessageType(0xA0)));
    assert!(uses_tp(MessageType(0xA1)));
    assert!(!uses_tp(MessageType::REQUEST));
    assert!(!uses_tp(MessageType::RESPONSE));
    assert_eq!(without_tp_flag(MessageType::TP_RESPONSE), MessageType::RESPONSE);
    assert_eq!(without_tp_flag(MessageType::TP_ERROR), MessageType::ERROR);

    let mut response =
        message_with(0x1234, 0x0001, 0x0001, 0x0001, MessageType::TP_RESPONSE, ReturnCode::E_OK);
    response.set_payload(vec![0x11]);
    let mut decoded = Message::new();
    assert!(decoded.deserialize(&response.serialize(), false));
    assert!(decoded.uses_tp());
    assert!(decoded.is_response());

    let mut error =
        message_with(0x1234, 0x0001, 0x0001, 0x0001, MessageType::TP_ERROR, ReturnCode::E_NOT_OK);
    error.set_payload(vec![0x22]);
    assert!(decoded.deserialize(&error.serialize(), false));
    assert!(decoded.uses_tp());
    assert!(decoded.is_response());
}

/// TC_TP_RESPONSE_WIRE_A0: REQ_TP_007, REQ_MSG_056, feat_req_someip_761.
/// Segmented RESPONSE carries Message Type 0xA0 on the wire.
#[test]
fn response_segments_have_type_a0() {
    let mut segmenter = TpSegmenter::new(config());

    let mut message =
        message_with(0x1234, 0x5678, 0xABCD, 0x0001, MessageType::RESPONSE, ReturnCode::E_OK);
    message.set_payload(vec![0xAB_u8; 1500]);

    let mut segments = TpSegmentVector::new();
    assert_eq!(segmenter.segment_message(&message, &mut segments), TpResult::SUCCESS);
    assert!(segments.len() > 1);

    for (i, seg) in segments.iter().enumerate() {
        assert!(seg.payload.len() >= 15);
        assert_eq!(
            seg.payload[14], 0xA0,
            "Segment {i} must have TP-flagged RESPONSE (0xA0) at byte 14"
        );
        assert!(uses_tp(MessageType(seg.payload[14])));
    }
}

/// TC_TP_WIRE_INGEST_UNKNOWN_TOTAL: REQ_TP_032, REQ_TP_033, REQ_TP_091.
/// Reassembler completes when total length is unknown until the last segment.
#[test]
fn wire_ingest_unknown_total_until_last() {
    let manager = TpManager::new(config());
    assert!(manager.initialize());

    let make_wire = |offset: u32, more: bool, chunk: &[u8]| {
        let mut datagram = vec![0_u8; 20 + chunk.len()];
        datagram[0..4].copy_from_slice(&[0x11, 0x11, 0x22, 0x22]);
        let someip_length: u32 = 8 + 4 + chunk.len() as u32;
        datagram[4..8].copy_from_slice(&someip_length.to_be_bytes());
        datagram[8..12].copy_from_slice(&[0xAA, 0xAA, 0x00, 0x01]);
        datagram[12..14].copy_from_slice(&[0x01, 0x01]);
        datagram[14] = 0x20; // REQUEST | TP
        datagram[15] = 0x00;
        datagram[16..20].copy_from_slice(&tp_header(offset, more));
        datagram[20..].copy_from_slice(chunk);
        datagram
    };

    let part1 = vec![0xA1_u8; 32];
    let part2 = vec![0xB2_u8; 16];
    let first = make_wire(0, true, &part1);
    let last = make_wire(32, false, &part2);

    let mut complete = Message::new();
    assert!(
        !ingest(&manager, &first, &mut complete),
        "First segment with unknown total must not complete"
    );

    assert!(ingest(&manager, &last, &mut complete));
    assert!(!complete.uses_tp(), "Reassembled type must have bit 5 cleared");
    assert_eq!(complete.get_message_type(), MessageType::REQUEST);
    assert_eq!(complete.get_payload().len(), 48);
    assert_eq!(complete.get_service_id(), 0x1111);
    assert_eq!(complete.get_method_id(), 0x2222);

    let mut expected: Vec<u8> = Vec::new();
    expected.extend_from_slice(&part1);
    expected.extend_from_slice(&part2);
    assert_eq!(complete.get_payload(), &expected);
}

/// TC_TP_WIRE_LAST_ARRIVES_FIRST: REQ_TP_032, REQ_TP_033.
/// Last segment first sizes the buffer; first segment then completes.
#[test]
fn wire_ingest_last_arrives_first() {
    let manager = TpManager::new(config());
    assert!(manager.initialize());

    let make_wire = |offset: u32, more: bool, fill: u8, n: usize| {
        let mut datagram = vec![0_u8; 20 + n];
        datagram[0..4].copy_from_slice(&[0x33, 0x33, 0x44, 0x44]);
        let someip_length: u32 = 8 + 4 + n as u32;
        datagram[4..8].copy_from_slice(&someip_length.to_be_bytes());
        datagram[8..12].copy_from_slice(&[0x00, 0x01, 0x00, 0x02]);
        datagram[12..14].copy_from_slice(&[0x01, 0x01]);
        datagram[14] = 0xA0; // RESPONSE | TP
        datagram[15] = 0x00;
        datagram[16..20].copy_from_slice(&tp_header(offset, more));
        datagram[20..].fill(fill);
        datagram
    };

    let last = make_wire(32, false, 0x22, 16);
    let first = make_wire(0, true, 0x11, 32);

    let mut complete = Message::new();
    assert!(!ingest(&manager, &last, &mut complete));
    assert!(ingest(&manager, &first, &mut complete));
    assert_eq!(complete.get_message_type(), MessageType::RESPONSE);
    assert!(!complete.uses_tp());
    assert_eq!(complete.get_payload().len(), 48);
    assert_eq!(complete.get_payload()[0], 0x11);
    assert_eq!(complete.get_payload()[32], 0x22);
}

/// TC_TP_REASSEMBLY_KEY_INCLUDES_SENDER: REQ_TP_031.
/// Segments from different UDP senders with the same SOME/IP IDs stay isolated.
#[test]
fn reassembly_key_includes_sender() {
    let manager = TpManager::new(config());
    assert!(manager.initialize());

    let make_wire = |offset: u32, more: bool, fill: u8, n: usize| {
        let mut datagram = vec![0_u8; 20 + n];
        datagram[0..4].copy_from_slice(&[0x11, 0x11, 0x22, 0x22]);
        let someip_length: u32 = 8 + 4 + n as u32;
        datagram[4..8].copy_from_slice(&someip_length.to_be_bytes());
        datagram[8..12].copy_from_slice(&[0x00, 0x01, 0x00, 0x01]);
        datagram[12..14].copy_from_slice(&[0x01, 0x01]);
        datagram[14] = 0x20;
        datagram[15] = 0x00;
        datagram[16..20].copy_from_slice(&tp_header(offset, more));
        datagram[20..].fill(fill);
        datagram
    };

    let a_first = make_wire(0, true, 0xAA, 32);
    let b_first = make_wire(0, true, 0xBB, 32);
    let b_last = make_wire(32, false, 0xCC, 16);

    let mut complete = Message::new();
    assert!(!manager.ingest_datagram(&a_first, &mut complete, 0x0A00_0001, 30000, None));
    assert!(!manager.ingest_datagram(&b_first, &mut complete, 0x0B00_0001, 30001, None));
    assert!(manager.ingest_datagram(&b_last, &mut complete, 0x0B00_0001, 30001, None));
    assert_eq!(complete.get_payload().len(), 48);
    assert_eq!(complete.get_payload()[0], 0xBB);
    assert_eq!(complete.get_payload()[32], 0xCC);
}

/// TC_TP_REJECT_INVALID_RECONSTRUCTED_HEADER: REQ_MSG_100.
/// A completed TP transfer with an invalid SOME/IP header is not delivered.
#[test]
fn reject_invalid_reconstructed_header() {
    let manager = TpManager::new(config());
    assert!(manager.initialize());

    let mut datagram = vec![0_u8; 36];
    datagram[0] = 0x00;
    datagram[1] = 0x00; // Service ID 0 is invalid
    datagram[2] = 0x00;
    datagram[3] = 0x01;
    let someip_length: u32 = 8 + 4 + 16;
    datagram[4..8].copy_from_slice(&someip_length.to_be_bytes());
    datagram[8] = 0x00;
    datagram[9] = 0x01;
    datagram[10] = 0x00;
    datagram[11] = 0x01;
    datagram[12] = 0x01;
    datagram[13] = 0x01;
    datagram[14] = 0x20;
    datagram[15] = 0x00;
    datagram[19] = 0x00; // offset 0, more = 0
    datagram[20..].fill(0x11);

    let mut complete = Message::new();
    assert!(!ingest(&manager, &datagram, &mut complete));
}

#[test]
fn ingest_datagram_reports_error_on_length_mismatch() {
    let manager = TpManager::new(config());
    assert!(manager.initialize());

    let mut datagram = vec![0_u8; 20];
    datagram[14] = 0x20; // TP flag; declared length 0 does not match size 20
    let mut err = Result::SUCCESS;
    let mut complete = Message::new();
    assert!(!manager.ingest_datagram(&datagram, &mut complete, 0, 0, Some(&mut err)));
    assert_eq!(err, Result::MALFORMED_MESSAGE);
}

// ============================================================================
// Fix 1: Misaligned non-final segment rejection (REQ_TP_044)
// ============================================================================

/// TC_TP_MISALIGNED_NONFINAL_REJECTED: REQ_TP_044.
/// Non-final TP segment with payload not a multiple of 16 bytes is rejected.
///
/// REQ_TP_044 rejects a segment with More Segments = 1 whose payload length is not a
/// multiple of 16 bytes. The last segment may have any length.
#[test]
fn misaligned_non_final_segment_rejected() {
    let manager = TpManager::new(config());
    assert!(manager.initialize());

    // Build a wire datagram where More=1 but payload is 17 bytes (not 16-aligned).
    // Total datagram = 20 (headers) + 17 = 37 bytes.
    let payload_bytes: usize = 17;
    let mut datagram = vec![0_u8; 20 + payload_bytes];
    datagram[0..2].copy_from_slice(&[0x11, 0x11]); // Service
    datagram[2..4].copy_from_slice(&[0x22, 0x22]); // Method
    let someip_length: u32 = 8 + 4 + payload_bytes as u32;
    datagram[4..8].copy_from_slice(&someip_length.to_be_bytes());
    datagram[8..10].copy_from_slice(&[0xAA, 0xAA]); // Client
    datagram[10..12].copy_from_slice(&[0x00, 0x01]); // Session
    datagram[12] = 0x01; // Protocol Version
    datagram[13] = 0x01; // Interface Version
    datagram[14] = 0x20; // REQUEST | TP
    datagram[15] = 0x00; // Return Code
    // TP header: offset=0, more=1
    datagram[16..20].copy_from_slice(&[0x00, 0x00, 0x00, 0x01]);
    datagram[20..].fill(0xAA);

    let mut complete = Message::new();
    let mut err = Result::SUCCESS;
    assert!(
        !manager.ingest_datagram(&datagram, &mut complete, 0, 0, Some(&mut err)),
        "Non-final segment with 17-byte payload (not 16-aligned) must be rejected"
    );
    assert_eq!(err, Result::MALFORMED_MESSAGE);
}

/// TC_TP_ALIGNED_NONFINAL_ACCEPTED: REQ_TP_044.
/// Non-final TP segment with 16-byte-aligned payload is accepted.
#[test]
fn aligned_non_final_segment_accepted() {
    let manager = TpManager::new(config());
    assert!(manager.initialize());

    // Build a wire datagram where More=1, payload is 32 bytes (16-aligned).
    let payload_bytes: usize = 32;
    let mut datagram = vec![0_u8; 20 + payload_bytes];
    datagram[0..2].copy_from_slice(&[0x11, 0x11]);
    datagram[2..4].copy_from_slice(&[0x22, 0x22]);
    let someip_length: u32 = 8 + 4 + payload_bytes as u32;
    datagram[4..8].copy_from_slice(&someip_length.to_be_bytes());
    datagram[8..10].copy_from_slice(&[0xAA, 0xAA]);
    datagram[10..12].copy_from_slice(&[0x00, 0x01]);
    datagram[12..14].copy_from_slice(&[0x01, 0x01]);
    datagram[14] = 0x20;
    datagram[15] = 0x00;
    // TP header: offset=0, more=1
    datagram[16..20].copy_from_slice(&[0x00, 0x00, 0x00, 0x01]);
    datagram[20..].fill(0xBB);

    let mut complete = Message::new();
    assert!(
        !ingest(&manager, &datagram, &mut complete),
        "First segment with more=1 must not complete (expected partial)"
    );
}

/// TC_TP_MISALIGNED_FINAL_ACCEPTED: REQ_TP_044.
/// Final TP segment (More=0) with non-16-aligned payload is accepted.
///
/// Only non-final segments must be 16-byte aligned; the last segment can be any size.
#[test]
fn misaligned_final_segment_accepted() {
    let manager = TpManager::new(config());
    assert!(manager.initialize());

    // First segment: offset=0, more=1, 32-byte payload (aligned)
    let first_payload: usize = 32;
    let mut first = vec![0_u8; 20 + first_payload];
    first[0..2].copy_from_slice(&[0x11, 0x11]);
    first[2..4].copy_from_slice(&[0x22, 0x22]);
    let mut sl: u32 = 8 + 4 + first_payload as u32;
    first[4..8].copy_from_slice(&sl.to_be_bytes());
    first[8..10].copy_from_slice(&[0xAA, 0xAA]);
    first[10..12].copy_from_slice(&[0x00, 0x01]);
    first[12..14].copy_from_slice(&[0x01, 0x01]);
    first[14..16].copy_from_slice(&[0x20, 0x00]);
    // TP: offset=0, more=1
    first[16..20].copy_from_slice(&[0x00, 0x00, 0x00, 0x01]);
    first[20..].fill(0xA1);

    // Last segment: offset=32, more=0, 7-byte payload (NOT 16-aligned — OK for last)
    let last_payload: usize = 7;
    let mut last = vec![0_u8; 20 + last_payload];
    last[0..2].copy_from_slice(&[0x11, 0x11]);
    last[2..4].copy_from_slice(&[0x22, 0x22]);
    sl = 8 + 4 + last_payload as u32;
    last[4..8].copy_from_slice(&sl.to_be_bytes());
    last[8..10].copy_from_slice(&[0xAA, 0xAA]);
    last[10..12].copy_from_slice(&[0x00, 0x01]);
    last[12..14].copy_from_slice(&[0x01, 0x01]);
    last[14..16].copy_from_slice(&[0x20, 0x00]);
    // TP: offset=32/16=2 → bits [31:4] = 2, more=0
    let tp_hdr: u32 = 2 << 4;
    last[16..20].copy_from_slice(&tp_hdr.to_be_bytes());
    last[20..].fill(0xB2);

    let mut complete = Message::new();
    assert!(!ingest(&manager, &first, &mut complete));
    assert!(
        ingest(&manager, &last, &mut complete),
        "Final segment with 7-byte (non-aligned) payload must be accepted"
    );
    assert_eq!(complete.get_payload().len(), 39);
}

// ============================================================================
// Fix 3: Static-alloc buffer size clamp (feat_req_someiptp_782)
// ============================================================================

/// TC_TP_REASSEMBLY_CLAMP_WORKS: feat_req_someiptp_782.
/// MAX_TP_REASSEMBLY_SIZE limits effective max_message_size for reassembly.
///
/// When max_message_size exceeds the compile-time reassembly buffer capacity, the
/// reassembler must reject segments that would exceed that capacity. This test validates
/// the principle even on dynamic-alloc builds by using a config with max_message_size
/// larger than MAX_TP_REASSEMBLY_SIZE and verifying the static_assert on the constant.
// The C++ checks the constant at run time too, beside its static_assert.
#[allow(clippy::assertions_on_constants)]
#[test]
fn max_tp_reassembly_size_is_at_least16() {
    assert!(
        MAX_TP_REASSEMBLY_SIZE >= 16,
        "MAX_TP_REASSEMBLY_SIZE must be at least 16 (one aligned chunk)"
    );
}

// ============================================================================
// Fix: Overlapping TP segment handling — first-wins (REQ_TP_081_FW)
// ============================================================================

/// TC_TP_OVERLAP_SAME_DATA: REQ_TP_081_FW.
/// Overlapping segment with identical data succeeds (first-wins, no corruption).
///
/// Segment A: offset 0, 32 bytes of 0xAA (more=1)
/// Segment B: offset 16, 32 bytes of 0xAA (more=0, total=48)
/// Overlap [16..31] contains the same data → message completes with all 0xAA for bytes
/// [0..47] except [32..47] which are also 0xAA.
#[test]
fn overlap_same_data_succeeds() {
    let manager = TpManager::new(config());
    assert!(manager.initialize());

    let chunk_a = vec![0xAA_u8; 32];
    let chunk_b = vec![0xAA_u8; 32];
    let dg_a = make_tp_datagram(0x1111, 0x2222, 0xAAAA, 0x0001, 0, true, &chunk_a);
    let dg_b = make_tp_datagram(0x1111, 0x2222, 0xAAAA, 0x0001, 16, false, &chunk_b);

    let mut complete = Message::new();
    assert!(!ingest(&manager, &dg_a, &mut complete));
    assert!(
        ingest(&manager, &dg_b, &mut complete),
        "Overlapping segment with same data must complete"
    );
    assert_eq!(complete.get_payload().len(), 48);
    for (i, byte) in complete.get_payload().iter().enumerate().take(48) {
        assert_eq!(*byte, 0xAA, "Byte {i} must be 0xAA");
    }
}

/// TC_TP_OVERLAP_DIFFERENT_DATA_FIRST_WINS: REQ_TP_081_FW.
/// Overlapping segment with different data → first-wins preserves original bytes.
///
/// Segment A: offset 0, 32 bytes of 0xAA (more=1)  → covers [0..31]
/// Segment B: offset 16, 32 bytes of 0xBB (more=0)  → covers [16..47]
/// Overlap region [16..31]: first-wins keeps 0xAA from segment A.
/// Non-overlap [32..47]: filled with 0xBB from segment B.
#[test]
fn overlap_different_data_first_wins() {
    let manager = TpManager::new(config());
    assert!(manager.initialize());

    let chunk_a = vec![0xAA_u8; 32];
    let chunk_b = vec![0xBB_u8; 32];
    let dg_a = make_tp_datagram(0x1111, 0x2222, 0xAAAA, 0x0001, 0, true, &chunk_a);
    let dg_b = make_tp_datagram(0x1111, 0x2222, 0xAAAA, 0x0001, 16, false, &chunk_b);

    let mut complete = Message::new();
    assert!(!ingest(&manager, &dg_a, &mut complete));
    assert!(
        ingest(&manager, &dg_b, &mut complete),
        "Overlapping segment with different data must still complete"
    );
    assert_eq!(complete.get_payload().len(), 48);

    // [0..15]: 0xAA from segment A (no overlap)
    for i in 0..16 {
        assert_eq!(
            complete.get_payload()[i],
            0xAA,
            "Byte {i} must be 0xAA (segment A, no overlap)"
        );
    }
    // [16..31]: 0xAA from segment A — first-wins preserves original data
    for i in 16..32 {
        assert_eq!(
            complete.get_payload()[i],
            0xAA,
            "Byte {i} must be 0xAA (first-wins, not overwritten by 0xBB)"
        );
    }
    // [32..47]: 0xBB from segment B (new bytes)
    for i in 32..48 {
        assert_eq!(
            complete.get_payload()[i],
            0xBB,
            "Byte {i} must be 0xBB (segment B, no overlap)"
        );
    }
}

/// TC_TP_EXACT_DUPLICATE_ACCEPTED: REQ_TP_081_FW.
/// Exact duplicate segment is accepted without changing data.
///
/// Send segment A twice (offset 0, 32 bytes 0xAA, more=1). Then send last segment B
/// (offset 32, 16 bytes 0xBB, more=0). Duplicate A must be accepted (return true) and the
/// final message is correct.
#[test]
fn exact_duplicate_accepted() {
    let manager = TpManager::new(config());
    assert!(manager.initialize());

    let chunk_a = vec![0xAA_u8; 32];
    let chunk_b = vec![0xBB_u8; 16];
    let dg_a = make_tp_datagram(0x1111, 0x2222, 0xAAAA, 0x0001, 0, true, &chunk_a);
    let dg_b = make_tp_datagram(0x1111, 0x2222, 0xAAAA, 0x0001, 32, false, &chunk_b);

    let mut complete = Message::new();
    // First copy of segment A
    assert!(!ingest(&manager, &dg_a, &mut complete));
    // Duplicate of segment A — accepted (is_segment_received returns true)
    assert!(
        !ingest(&manager, &dg_a, &mut complete),
        "Exact duplicate must be accepted but not complete the message yet"
    );
    // Last segment completes the message
    assert!(ingest(&manager, &dg_b, &mut complete));
    assert_eq!(complete.get_payload().len(), 48);

    for i in 0..32 {
        assert_eq!(complete.get_payload()[i], 0xAA, "Byte {i} must be 0xAA from segment A");
    }
    for i in 32..48 {
        assert_eq!(complete.get_payload()[i], 0xBB, "Byte {i} must be 0xBB from segment B");
    }
}

// ============================================================================
// Fix: Atomic header + payload completion (issue #327)
// ============================================================================

/// TC_TP_HEADER_MATCHES_PAYLOAD: REQ_TP_077, REQ_TP_078.
/// Completed header matches the payload after ingest_datagram.
///
/// Verifies that the SOME/IP fields in the reassembled Message (service ID, method ID,
/// client ID, session ID, message type) match the wire headers used during reassembly,
/// not some stale header from an earlier completion.
#[test]
fn header_matches_payload_after_completion() {
    let manager = TpManager::new(config());
    assert!(manager.initialize());

    let chunk1 = vec![0xC1_u8; 32];
    let chunk2 = vec![0xC2_u8; 16];
    let dg1 = make_tp_datagram(0x5555, 0x6666, 0x7777, 0x8888, 0, true, &chunk1);
    let dg2 = make_tp_datagram(0x5555, 0x6666, 0x7777, 0x8888, 32, false, &chunk2);

    let mut complete = Message::new();
    assert!(!ingest(&manager, &dg1, &mut complete));
    assert!(ingest(&manager, &dg2, &mut complete));

    // Verify header fields match the segments
    assert_eq!(complete.get_service_id(), 0x5555);
    assert_eq!(complete.get_method_id(), 0x6666);
    assert_eq!(complete.get_client_id(), 0x7777);
    assert_eq!(complete.get_session_id(), 0x8888);
    assert_eq!(complete.get_protocol_version(), 0x01);
    assert_eq!(complete.get_interface_version(), 0x01);
    assert_eq!(
        complete.get_message_type(),
        MessageType::REQUEST,
        "TP flag must be cleared after reassembly"
    );
    assert!(!complete.uses_tp());

    // Verify payload
    assert_eq!(complete.get_payload().len(), 48);
    assert_eq!(complete.get_payload()[0], 0xC1);
    assert_eq!(complete.get_payload()[32], 0xC2);
}

/// TC_TP_PROCESS_SEGMENT_RETURNS_HEADER: REQ_TP_081_ATOM.
/// process_segment with out_someip_header returns the header atomically.
///
/// Calls the TpReassembler API directly with the new out_someip_header parameter and
/// verifies it is populated on completion.
#[test]
fn process_segment_returns_header() {
    let reassembler = TpReassembler::new(config());

    let chunk1 = vec![0xD1_u8; 32];
    let chunk2 = vec![0xD2_u8; 16];
    let dg1 = make_tp_datagram(0xAAAA, 0xBBBB, 0xCCCC, 0xDDDD, 0, true, &chunk1);
    let dg2 = make_tp_datagram(0xAAAA, 0xBBBB, 0xCCCC, 0xDDDD, 32, false, &chunk2);

    let seg1 = parse_wire_segment(&dg1);
    let seg2 = parse_wire_segment(&dg2);
    assert!(seg1.is_some());
    assert!(seg2.is_some());
    let seg1 = seg1.unwrap();
    let seg2 = seg2.unwrap();

    let mut complete: Vec<u8> = Vec::new();
    let mut hdr = [0_u8; 16];

    // First segment — no completion, header unchanged
    assert!(reassembler.process_segment(&seg1, &mut complete, Some(&mut hdr)));
    assert!(complete.is_empty());

    // Last segment — completes, header populated
    assert!(reassembler.process_segment(&seg2, &mut complete, Some(&mut hdr)));
    assert!(!complete.is_empty());

    // Verify header contains the wire SOME/IP fields
    let svc = (u16::from(hdr[0]) << 8) | u16::from(hdr[1]);
    let mtd = (u16::from(hdr[2]) << 8) | u16::from(hdr[3]);
    assert_eq!(svc, 0xAAAA);
    assert_eq!(mtd, 0xBBBB);
}

/// TC_TP_PAYLOAD_64K.
///
/// Reassembly of a payload above 65535 stays valid under TpConfig.
#[test]
fn reassembled_payload_above_64_kib_is_valid() {
    const K_PAYLOAD: usize = 65536;
    let mut config = config();
    config.max_segment_size = 4096;
    config.max_single_datagram_size = 1416;
    config.max_message_size = 1_000_000;

    let mut message = message(0x1234, 0x0001, 0x0001, 0x0001);
    message.set_payload(vec![0xAB; K_PAYLOAD]);
    assert!(message.is_valid());

    let manager = TpManager::new(config);
    assert!(manager.initialize());
    let mut segments = TpSegmentVector::new();
    assert_eq!(manager.segment_and_serialize(&message, &mut segments), TpResult::SUCCESS);
    assert!(segments.len() > 1);

    let mut complete = Message::new();
    let mut finished = false;
    for segment in &segments {
        finished = ingest(&manager, &segment.payload, &mut complete);
    }
    assert!(finished);
    assert!(!complete.uses_tp());
    assert_eq!(complete.get_payload().len(), K_PAYLOAD);
    assert_eq!(complete.get_payload()[0], 0xAB);
    assert_eq!(complete.get_payload()[K_PAYLOAD - 1], 0xAB);
    assert!(complete.is_valid());
}
