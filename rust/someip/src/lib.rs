// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! Port of OpenSOME/IP's `src/someip`: the protocol's types and the [`Message`], with
//! its wire format.
//!
//! - [`types`]: `MessageId`, `RequestId`, `MessageType`, `ReturnCode` and the protocol's
//!   constants.
//! - [`message`]: the `Message`, its serialization and its validation.
//! - [`payload_view`]: a view over a message's payload.
//! - [`e2e`]: the part of `include/e2e` a `Message` holds: the E2E header and where it
//!   sits on the wire. The C++ `someip` and `e2e` modules include each other; crates
//!   cannot, so these live here and the `e2e` crate gives them their C++ names again.

#![no_std]
#![deny(unsafe_op_in_unsafe_fn)]
#![warn(missing_docs)]

extern crate alloc;

pub mod e2e;
pub mod message;
pub mod payload_view;
pub mod types;

pub use message::{Message, MessagePtr};
pub use payload_view::PayloadView;
pub use types::*;
