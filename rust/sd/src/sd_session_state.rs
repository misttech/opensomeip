// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0
//
// Ported from include/sd/sd_session_state.h, Copyright (c) 2025 Vinicius Tadeu Zein.

//! The session counters of one SD source address, ported from `sd/sd_session_state.h`.

use alloc::collections::BTreeMap;

use opensomeip_platform::containers::String;
use opensomeip_platform::thread::Locked;

use crate::sd_message::{SdMessage, apply_sd_tx_flags};
use crate::sd_types::SdSessionIdCounter;

struct Counters {
    multicast: SdSessionIdCounter,
    unicast: BTreeMap<String, SdSessionIdCounter>,
}

impl Counters {
    fn stamp_multicast(&mut self, message: &mut SdMessage) -> u16 {
        apply_sd_tx_flags(message, &self.multicast);
        self.multicast.next()
    }

    fn stamp_unicast(&mut self, message: &mut SdMessage, peer: &[u8]) -> u16 {
        // The static backend's table can be full, and then a new peer gets 0. The
        // dynamic backend's table has no limit.
        let counter = self.unicast.entry(peer.to_vec()).or_default();
        apply_sd_tx_flags(message, counter);
        counter.next()
    }
}

/// Multicast and per-peer unicast SD session counters for one source address.
///
/// Session identity is the pair of source address and destination address. Multicast
/// and unicast are separate sequences. Each sequence starts at 0x0001, increments by
/// one per message, and wraps from 0xFFFF to 0x0001. The reboot flag stays set until
/// that wrap. 0x0000 is never emitted. The reboot flag is sampled before the id is
/// consumed, so the 0xFFFF datagram still carries Reboot=1.
///
/// Co-located SdClient and SdServer on one source address must borrow the same
/// SdSessionState, even when they use two sockets. A peer that sees two sequences from
/// that source treats the second as a reboot. A role constructed without one keeps
/// private counters and starts at session 1.
///
/// `commit_multicast` and `commit_unicast` hold the mutex from the session id through
/// the publisher. The publisher serializes the datagram and submits it to the
/// transport, and it must not call back into this object. A later id therefore cannot
/// be sent before an earlier one on the same sequence. Application callbacks run only
/// after commit returns. `stamp_multicast` and `stamp_unicast` only allocate an id;
/// they do not order a later send.
pub struct SdSessionState {
    counters: Locked<Counters>,
}

impl Default for SdSessionState {
    fn default() -> Self {
        Self::new()
    }
}

impl SdSessionState {
    /// Counters at their start.
    pub const fn new() -> Self {
        Self {
            counters: Locked::new(Counters {
                multicast: SdSessionIdCounter::new(),
                unicast: BTreeMap::new(),
            }),
        }
    }

    /// Next multicast session id. Same wrap and reboot rules as SdSessionIdCounter.
    pub fn stamp_multicast(&self, message: &mut SdMessage) -> u16 {
        self.counters.lock().stamp_multicast(message)
    }

    /// Allocate the next multicast id and run `publish` before releasing it.
    ///
    /// Returns the session id when `publish` returns true, otherwise 0. A failed
    /// publish still consumes the id.
    pub fn commit_multicast(
        &self,
        message: &mut SdMessage,
        publish: impl FnOnce(&mut SdMessage, u16) -> bool,
    ) -> u16 {
        let mut counters = self.counters.lock();
        let session_id = counters.stamp_multicast(message);
        if !publish(message, session_id) {
            return 0;
        }
        session_id
    }

    /// Next unicast session id for one peer address.
    pub fn stamp_unicast(&self, message: &mut SdMessage, peer: &[u8]) -> u16 {
        self.counters.lock().stamp_unicast(message, peer)
    }

    /// Allocate the next unicast id for `peer` and run `publish` before releasing it.
    ///
    /// Returns 0 when `publish` returns false. A failed publish still consumes the id.
    pub fn commit_unicast(
        &self,
        message: &mut SdMessage,
        peer: &[u8],
        publish: impl FnOnce(&mut SdMessage, u16) -> bool,
    ) -> u16 {
        let mut counters = self.counters.lock();
        let session_id = counters.stamp_unicast(message, peer);
        if session_id == 0 || !publish(message, session_id) {
            return 0;
        }
        session_id
    }
}
