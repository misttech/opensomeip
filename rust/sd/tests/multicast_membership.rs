// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0
//
// Ported from tests/test_multicast_membership.cpp, Copyright (c) 2025 Vinicius Tadeu Zein.

//! Unit tests for bounded multicast join retry state machine.
//!
//! Tests REQ_TRANSPORT_011_E01, REQ_TRANSPORT_011_E03.
//!
//! tests/test_multicast_membership.cpp. Every case there has a counterpart here.

// A config is default-constructed and then assigned field by field, as the C++ does.
#![allow(clippy::field_reassign_with_default)]

use core::time::Duration;

use opensomeip_platform::time::{Instant, steady_now};
use opensomeip_sd::{MulticastMembership, MulticastRejoinConfig, MulticastState};

/// The C++ `t0()` is the clock's epoch. The steady clock here has no epoch to name, so
/// each case reads the clock once and measures from there.
fn t0() -> Instant {
    steady_now()
}

/// TC_MC_MEMBERSHIP_001: REQ_TRANSPORT_011_E01.
#[test]
fn successful_join_reports_joined() {
    let mut m = MulticastMembership::new();
    m.note_join_success();
    assert_eq!(m.state(), MulticastState::JOINED);
    assert!(!m.is_retrying());
}

/// TC_MC_MEMBERSHIP_002: REQ_TRANSPORT_011_E01, REQ_TRANSPORT_011_E03.
#[test]
fn failure_arms_retrying() {
    let t0 = t0();
    let mut m = MulticastMembership::new();
    let mut cfg = MulticastRejoinConfig::default();
    cfg.max_attempts = 3;
    cfg.interval = Duration::from_millis(100);
    m.note_join_failure(&cfg, t0);
    assert_eq!(m.state(), MulticastState::RETRYING);
    assert!(!m.due(t0));
    assert!(m.due(t0 + Duration::from_millis(100)));
}

/// TC_MC_MEMBERSHIP_003: REQ_TRANSPORT_011_E03.
#[test]
fn zero_bound_disables_retry_and_reports_exhausted() {
    let t0 = t0();
    let mut m = MulticastMembership::new();
    let mut cfg = MulticastRejoinConfig::default();
    cfg.max_attempts = 0;
    m.note_join_failure(&cfg, t0);
    assert_eq!(m.state(), MulticastState::EXHAUSTED);
    assert!(!m.due(t0 + Duration::from_secs(3600)));
}

/// TC_MC_MEMBERSHIP_004: REQ_TRANSPORT_011_E03.
#[test]
fn fail_once_then_succeed_reaches_joined() {
    let t0 = t0();
    let mut m = MulticastMembership::new();
    let mut cfg = MulticastRejoinConfig::default();
    cfg.max_attempts = 3;
    cfg.interval = Duration::from_millis(10);

    m.note_join_failure(&cfg, t0);
    assert_eq!(m.state(), MulticastState::RETRYING);

    let due_at = t0 + cfg.interval;
    assert!(m.due(due_at));
    m.note_rejoin_result(true, &cfg, due_at);
    assert_eq!(m.state(), MulticastState::JOINED);
    assert!(!m.due(due_at + cfg.interval));
}

/// TC_MC_MEMBERSHIP_005: REQ_TRANSPORT_011_E03.
#[test]
fn persistent_failure_reports_exhaustion() {
    let mut m = MulticastMembership::new();
    let mut cfg = MulticastRejoinConfig::default();
    cfg.max_attempts = 2;
    cfg.interval = Duration::from_millis(1);

    let mut now = t0();
    m.note_join_failure(&cfg, now);
    now += cfg.interval;
    m.note_rejoin_result(false, &cfg, now);
    assert_eq!(m.state(), MulticastState::RETRYING);

    now += cfg.interval;
    m.note_rejoin_result(false, &cfg, now);
    assert_eq!(m.state(), MulticastState::EXHAUSTED);
    assert!(!m.due(now + cfg.interval));
}

/// TC_MC_MEMBERSHIP_006: REQ_TRANSPORT_011_E03.
#[test]
fn leave_cancels_pending_reattempt() {
    let t0 = t0();
    let mut m = MulticastMembership::new();
    let mut cfg = MulticastRejoinConfig::default();
    cfg.max_attempts = 5;
    cfg.interval = Duration::from_millis(50);

    m.note_join_failure(&cfg, t0);
    assert_eq!(m.state(), MulticastState::RETRYING);
    m.cancel();
    assert_eq!(m.state(), MulticastState::JOINED);
    assert!(!m.due(t0 + Duration::from_secs(10)));
}

/// TC_MC_MEMBERSHIP_007: REQ_TRANSPORT_011_E03.
#[test]
fn time_until_retry_tracks_deadline() {
    let t0 = t0();
    let mut m = MulticastMembership::new();
    let mut cfg = MulticastRejoinConfig::default();
    cfg.max_attempts = 3;
    cfg.interval = Duration::from_millis(100);

    assert!(m.time_until_retry(t0).is_none());

    m.note_join_failure(&cfg, t0);
    let until = m.time_until_retry(t0);
    assert!(until.is_some());
    assert_eq!(until.unwrap(), Duration::from_millis(100));

    let until = m.time_until_retry(t0 + Duration::from_millis(100));
    assert!(until.is_some());
    assert_eq!(until.unwrap(), Duration::from_millis(0));
}
