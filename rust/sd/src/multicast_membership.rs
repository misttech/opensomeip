// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0
//
// Ported from include/sd/multicast_membership.h, Copyright (c) 2025 Vinicius Tadeu Zein.

//! Retrying a multicast join that failed, ported from `sd/multicast_membership.h`.

use core::time::Duration;

use opensomeip_platform::time::Instant;

/// Local multicast membership state.
///
/// Distinct from remote subscription acceptance: a peer may have acknowledged a
/// SubscribeEventgroup while the local membership needed to receive those events has
/// failed. The two facts must not be conflated.
#[allow(clippy::upper_case_acronyms)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[repr(u8)]
pub enum MulticastState {
    /// Membership is active (or not required).
    #[default]
    JOINED,
    /// Join failed; bounded re-attempts are in progress.
    RETRYING,
    /// Re-attempts exhausted; multicast reception is unavailable.
    EXHAUSTED,
}

/// Bounded re-attempt policy for a failed multicast join.
///
/// Implements REQ_TRANSPORT_011_E03.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MulticastRejoinConfig {
    /// Re-attempts after the initial failure (0 disables re-attempt).
    pub max_attempts: u8,
    /// Minimum wall-clock spacing between re-attempts.
    pub interval: Duration,
}

impl Default for MulticastRejoinConfig {
    fn default() -> Self {
        Self { max_attempts: 5, interval: Duration::from_millis(1000) }
    }
}

/// Single-group membership retry state machine.
///
/// Used by SdServer for the SD multicast group and by SdClient for each owned
/// eventgroup multicast group. Leave/unsubscribe must call `cancel()` so a pending
/// re-attempt cannot outlive ownership of the group.
///
/// Implements REQ_TRANSPORT_011_E01, REQ_TRANSPORT_011_E03.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct MulticastMembership {
    state: MulticastState,
    attempts: u8,
    /// When the next re-attempt is due. The C++ holds the clock's epoch when none is
    /// scheduled.
    next_attempt: Option<Instant>,
}

impl MulticastMembership {
    /// A membership that has not failed.
    pub const fn new() -> Self {
        Self { state: MulticastState::JOINED, attempts: 0, next_attempt: None }
    }

    /// The membership's state.
    pub const fn state(&self) -> MulticastState {
        self.state
    }

    /// Whether re-attempts are in progress.
    pub const fn is_retrying(&self) -> bool {
        matches!(self.state, MulticastState::RETRYING)
    }

    /// Record a successful join (clears any prior failure state).
    pub fn note_join_success(&mut self) {
        *self = Self::new();
    }

    /// Record an initial join failure and arm bounded re-attempts.
    pub fn note_join_failure(&mut self, cfg: &MulticastRejoinConfig, now: Instant) {
        self.attempts = 0;
        if cfg.max_attempts == 0 {
            self.state = MulticastState::EXHAUSTED;
            self.next_attempt = None;
            return;
        }
        self.state = MulticastState::RETRYING;
        self.next_attempt = Some(now + cfg.interval);
    }

    /// Cancel pending re-attempts (leave / ownership released).
    pub fn cancel(&mut self) {
        *self = Self::new();
    }

    /// True when a re-attempt should be issued at `now`.
    pub fn due(&self, now: Instant) -> bool {
        self.is_retrying() && self.next_attempt.is_none_or(|next_attempt| now >= next_attempt)
    }

    /// Wall-clock delay until the next scheduled re-attempt.
    ///
    /// Returns 0 when a re-attempt is already due. When not retrying, returns `None` so
    /// callers can ignore the membership in sleep math.
    pub fn time_until_retry(&self, now: Instant) -> Option<Duration> {
        if !self.is_retrying() {
            return None;
        }
        Some(match self.next_attempt {
            Some(next_attempt) if now < next_attempt => {
                Duration::from_millis(next_attempt.duration_since(now).as_millis() as u64)
            }
            _ => Duration::from_millis(0),
        })
    }

    /// Apply the result of a scheduled re-attempt.
    pub fn note_rejoin_result(&mut self, success: bool, cfg: &MulticastRejoinConfig, now: Instant) {
        if success {
            self.note_join_success();
            return;
        }
        if !self.is_retrying() {
            return;
        }
        self.attempts = self.attempts.wrapping_add(1);
        if self.attempts >= cfg.max_attempts {
            self.state = MulticastState::EXHAUSTED;
            self.next_attempt = None;
            return;
        }
        self.next_attempt = Some(now + cfg.interval);
    }
}

/// Aggregate membership state across a set of MulticastMembership values.
///
/// Priority: any RETRYING, else any EXHAUSTED, else JOINED.
pub fn aggregate_multicast_state<'a>(
    memberships: impl IntoIterator<Item = &'a MulticastMembership>,
) -> MulticastState {
    let mut any_exhausted = false;
    for membership in memberships {
        match membership.state() {
            MulticastState::RETRYING => return MulticastState::RETRYING,
            MulticastState::EXHAUSTED => any_exhausted = true,
            MulticastState::JOINED => {}
        }
    }
    if any_exhausted { MulticastState::EXHAUSTED } else { MulticastState::JOINED }
}
