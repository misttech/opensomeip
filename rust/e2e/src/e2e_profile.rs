// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0
//
// Ported from include/e2e/e2e_profile.h, Copyright (c) 2025 Vinicius Tadeu Zein.

//! The interface of an E2E protection profile, ported from `e2e/e2e_profile.h`.

use alloc::boxed::Box;

use opensomeip_common::Result;
use opensomeip_platform::containers::String;
use opensomeip_someip::Message;

use crate::e2e_config::E2EConfig;

/// Abstract interface for E2E protection profiles.
///
/// This interface allows external E2E profile implementations (e.g., AUTOSAR profiles)
/// to be plugged in via the plugin mechanism.
///
/// A profile is shared between the threads that send and receive, so it keeps what it
/// counts behind its own locks, as the C++ basic profile does.
pub trait E2EProfile: Send + Sync {
    /// Protect a message before sending. Returns `Result::SUCCESS` on success, an error
    /// code otherwise.
    fn protect(&self, msg: &mut Message, config: &E2EConfig) -> Result;

    /// Validate a received message. Returns `Result::SUCCESS` on success, an error code
    /// otherwise.
    fn validate(&self, msg: &Message, config: &E2EConfig) -> Result;

    /// Get the size of the E2E header for this profile, in bytes.
    ///
    /// Message stores up to `SOMEIP_MAX_E2E_HEADER_SIZE` profile bytes. A larger size
    /// makes `E2EProtection::protect`/`validate` return `Result::NOT_IMPLEMENTED`. The
    /// basic profile returns 12.
    fn get_header_size(&self) -> usize;

    /// Get the profile name.
    fn get_profile_name(&self) -> String;

    /// Get the profile ID (unique identifier).
    fn get_profile_id(&self) -> u32;
}

/// Type alias for profile pointer: the C++ `std::unique_ptr<E2EProfile>`.
pub type E2EProfilePtr = Box<dyn E2EProfile>;
