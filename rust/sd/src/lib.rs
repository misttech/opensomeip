// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! Port of OpenSOME/IP's `src/sd`: SOME/IP Service Discovery.
//!
//! - [`sd_types`]: service instances, the configuration, the timing of offers.
//! - [`sd_message`]: the SD message with its entries and options, and its wire format.
//! - [`sd_session_state`]: the session counters of one source address.
//! - [`multicast_membership`]: retrying a multicast join that failed.

#![no_std]
#![deny(unsafe_op_in_unsafe_fn)]
#![warn(missing_docs)]

extern crate alloc;

pub mod multicast_membership;
pub mod sd_message;
pub mod sd_session_state;
pub mod sd_types;

pub use multicast_membership::{
    MulticastMembership, MulticastRejoinConfig, MulticastState, aggregate_multicast_state,
};
pub use sd_message::*;
pub use sd_session_state::SdSessionState;
pub use sd_types::*;
