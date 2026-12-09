// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! The part of `include/e2e` a [`Message`](crate::Message) holds: the E2E header, the
//! limits of what a message stores, and where the header sits on the wire.

pub mod header;
pub mod layout;
pub mod limits;

pub use header::E2EHeader;
pub use layout::{
    DEFAULT_OFFSET_BITS, E2EParseOptions, MAX_E2E_HEADER_SIZE, MAX_E2E_PREFIX_SIZE,
    check_e2e_layout, e2e_header_wire_index,
};
