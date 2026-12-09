// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! Port of OpenSOME/IP's `src/tp`: SOME/IP-TP, which carries a message too large for one
//! UDP datagram as segments.
//!
//! - [`tp_types`]: the configuration, a segment, a reassembly buffer and its key.
//! - [`tp_segmenter`]: breaking a message into segments.
//! - [`tp_reassembler`]: putting received segments together again.
//! - [`tp_manager`]: both, with transfers and statistics, for the transports.

#![no_std]
#![deny(unsafe_op_in_unsafe_fn)]
#![warn(missing_docs)]

extern crate alloc;

pub mod tp_manager;
pub mod tp_reassembler;
pub mod tp_segmenter;
pub mod tp_types;

pub use tp_manager::{AtomicTpStatistics, TpManager};
pub use tp_reassembler::{TpReassembler, parse_tp_header, parse_wire_segment};
pub use tp_segmenter::TpSegmenter;
pub use tp_types::*;

#[cfg(test)]
mod tests;
