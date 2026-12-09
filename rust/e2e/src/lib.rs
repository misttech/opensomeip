// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! Port of OpenSOME/IP's `src/e2e`: End-to-End protection of SOME/IP messages.
//!
//! - [`e2e_config`]: what protects one kind of message.
//! - [`e2e_crc`]: the CRCs, from public standards.
//! - [`e2e_profile`] and [`e2e_profile_registry`]: the interface a protection profile
//!   implements, and where profiles are registered.
//! - [`e2e_profiles`]: the basic profile.
//! - [`e2e_protection`]: protecting a message to send and validating one received.
//! - [`e2e_receive_policy`]: which received messages are protected, and who checks them.
//! - [`e2e_header`], [`e2e_layout`], [`e2e_limits`]: ported in `opensomeip-someip`,
//!   which a `Message` needs them in, and given their C++ place again here.

#![no_std]
#![deny(unsafe_op_in_unsafe_fn)]
#![warn(missing_docs)]

extern crate alloc;

pub mod e2e_config;
pub mod e2e_crc;
pub mod e2e_profile;
pub mod e2e_profile_registry;
pub mod e2e_profiles;
pub mod e2e_protection;
pub mod e2e_receive_policy;

pub use opensomeip_someip::e2e::header as e2e_header;
pub use opensomeip_someip::e2e::layout as e2e_layout;
pub use opensomeip_someip::e2e::limits as e2e_limits;

pub use e2e_config::E2EConfig;
pub use e2e_header::E2EHeader;
pub use e2e_layout::{
    E2EParseOptions, MAX_E2E_HEADER_SIZE, MAX_E2E_PREFIX_SIZE, check_e2e_layout,
    e2e_header_wire_index,
};
pub use e2e_profile::{E2EProfile, E2EProfilePtr};
pub use e2e_profile_registry::E2EProfileRegistry;
pub use e2e_profiles::standard_profile::initialize_basic_profile;
pub use e2e_protection::E2EProtection;
pub use e2e_receive_policy::{
    E2EReceiveBinding, E2EReceiveOutcome, E2EReceivePolicy, E2EReceiveStatus, E2EReceiveTable,
    MAX_E2E_RECEIVE_BINDINGS, receive_if_e2e_protected,
};

#[cfg(test)]
mod tests;
