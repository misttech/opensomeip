// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0
//
// Ported from include/e2e/e2e_protection.h and src/e2e/e2e_protection.cpp,
// Copyright (c) 2025 Vinicius Tadeu Zein.

//! Main E2E protection manager, ported from `e2e/e2e_protection.h` and
//! `src/e2e/e2e_protection.cpp`.

use alloc::sync::Arc;

use opensomeip_common::Result;
use opensomeip_someip::Message;

use crate::e2e_config::E2EConfig;
use crate::e2e_header::E2EHeader;
use crate::e2e_layout::check_e2e_layout;
use crate::e2e_profile::E2EProfile;
use crate::e2e_profile_registry::E2EProfileRegistry;

/// Resolve the active profile and reject layouts Message cannot represent.
///
/// Implements REQ_E2E_PLUGIN_005. Satisfies feat_req_someip_102, feat_req_someip_103.
fn resolve_supported_profile(
    config: &E2EConfig,
) -> core::result::Result<Arc<dyn E2EProfile>, Result> {
    let registry = E2EProfileRegistry::instance();
    let mut profile = None;
    if config.profile_id != 0 {
        profile = registry.get_profile(config.profile_id);
    }
    if profile.is_none() && !config.profile_name.is_empty() {
        profile = registry.get_profile_by_name(&config.profile_name);
    }
    if profile.is_none() {
        profile = registry.get_default_profile();
    }
    let profile = profile.ok_or(Result::NOT_INITIALIZED)?;
    check_e2e_layout(config.offset_bits, profile.get_header_size())?;
    Ok(profile)
}

/// Main E2E protection manager.
///
/// Provides interface for protecting and validating SOME/IP messages with End-to-End
/// protection according to SOME/IP specification.
#[derive(Clone, Copy, Debug, Default)]
pub struct E2EProtection;

impl E2EProtection {
    /// Constructor.
    pub const fn new() -> Self {
        Self
    }

    /// Protect a message before sending.
    ///
    /// Adds E2E header to the message according to SOME/IP spec feat_req_someip_102.
    /// Default Offset 64 bits places a header immediately after Return Code. A larger
    /// byte-aligned Offset places it after an unprotected prefix that the caller stored
    /// with `Message::set_e2e_unprotected_prefix()`. Offset overlap or a non-multiple of
    /// 8 returns `Result::INVALID_ARGUMENT`. A prefix or profile header above the
    /// compile-time cap returns `Result::NOT_IMPLEMENTED`. `Result::NOT_INITIALIZED` is
    /// returned first when no profile is registered. CRC, Data ID, and replay failures
    /// stay `Result::INVALID_ARGUMENT`.
    ///
    /// Implements REQ_E2E_PLUGIN_001, REQ_E2E_PLUGIN_004, REQ_E2E_PLUGIN_005. Satisfies
    /// feat_req_someip_102, feat_req_someip_103.
    pub fn protect(&self, message: &mut Message, config: &E2EConfig) -> Result {
        match resolve_supported_profile(config) {
            Ok(profile) => profile.protect(message, config),
            Err(layout) => layout,
        }
    }

    /// Validate a received message.
    ///
    /// Validates the E2E header and checks CRC, counter, and freshness. Applies the same
    /// Offset and header-size contract as `protect()`.
    ///
    /// Implements REQ_E2E_PLUGIN_001, REQ_E2E_PLUGIN_004, REQ_E2E_PLUGIN_005. Satisfies
    /// feat_req_someip_102, feat_req_someip_103.
    pub fn validate(&self, message: &Message, config: &E2EConfig) -> Result {
        match resolve_supported_profile(config) {
            Ok(profile) => profile.validate(message, config),
            Err(layout) => layout,
        }
    }

    /// Extract E2E header from message: the header if present, `None` if not.
    pub fn extract_header(&self, message: &Message) -> Option<E2EHeader> {
        message.get_e2e_header()
    }

    /// Check if message has E2E protection.
    pub fn has_e2e_protection(&self, message: &Message) -> bool {
        message.has_e2e_header()
    }
}
