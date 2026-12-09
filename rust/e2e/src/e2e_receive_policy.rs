// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0
//
// Ported from include/e2e/e2e_receive_policy.h and src/e2e/e2e_receive.cpp,
// Copyright (c) 2025 Vinicius Tadeu Zein.

//! Which received messages are E2E protected and who validates them, ported from
//! `e2e/e2e_receive_policy.h` and `src/e2e/e2e_receive.cpp`.

use opensomeip_common::Result;
use opensomeip_someip::Message;

use crate::e2e_config::E2EConfig;
use crate::e2e_profile_registry::E2EProfileRegistry;
use crate::e2e_profiles::standard_profile::initialize_basic_profile;
use crate::e2e_protection::E2EProtection;

/// Bound on E2E receive bindings stored in one transport config.
///
/// Adding past this cap returns `Result::RESOURCE_EXHAUSTED` from the table. It is not
/// reported through `on_message_rejected`. The C++ lets a build override it with `-D`.
pub const SOMEIP_MAX_E2E_RECEIVE_BINDINGS: usize = 16;

/// The most bindings a table holds.
pub const MAX_E2E_RECEIVE_BINDINGS: usize = SOMEIP_MAX_E2E_RECEIVE_BINDINGS;

/// Who runs `E2EProtection::validate` on a configured receive.
///
/// Both policies deserialize the default layout (Offset 64, 12-byte header) so those
/// bytes are not application payload. This receive path does not accept a non-default
/// Offset or a non-12-byte header.
#[allow(non_camel_case_types, clippy::upper_case_acronyms)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[repr(u8)]
pub enum E2EReceivePolicy {
    /// Validate before the application handler.
    #[default]
    STACK_MANAGED,
    /// Deliver parsed header metadata; the app validates.
    APPLICATION_MANAGED,
}

/// One protected service method or event.
///
/// Keyed by Service ID and Method/Event ID. `profile_id` 0 selects the basic profile and
/// registers it if needed. Checks use the default Offset-64 12-byte layout only.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct E2EReceiveBinding {
    /// The service.
    pub service_id: u16,
    /// The method or event of the service.
    pub method_id: u16,
    /// The Data ID a valid message carries.
    pub data_id: u16,
    /// The profile that validates; 0 is the basic profile.
    pub profile_id: u32,
    /// Who validates.
    pub policy: E2EReceivePolicy,
    /// Whether the CRC is checked.
    pub enable_crc: bool,
    /// Whether the counter is checked.
    pub enable_counter: bool,
    /// Whether the freshness value is checked.
    pub enable_freshness: bool,
    /// The CRC, as `E2EConfig::crc_type`.
    pub crc_type: u8,
    /// Copied into the stack-managed E2EConfig. Same default as E2EConfig.
    pub max_counter_value: u32,
    /// Copied into the stack-managed E2EConfig. Same default as E2EConfig.
    pub freshness_timeout_ms: u32,
}

impl E2EReceiveBinding {
    /// The C++ default member values.
    pub const fn new() -> Self {
        Self {
            service_id: 0,
            method_id: 0,
            data_id: 0,
            profile_id: 0,
            policy: E2EReceivePolicy::STACK_MANAGED,
            enable_crc: true,
            enable_counter: true,
            enable_freshness: false,
            crc_type: 1,
            max_counter_value: 0xFFFF_FFFF,
            freshness_timeout_ms: 1000,
        }
    }
}

impl Default for E2EReceiveBinding {
    fn default() -> Self {
        Self::new()
    }
}

/// Fixed table of receive bindings. Copy it into a transport config before `start()`;
/// receive loops only read it.
///
/// Implements REQ_E2E_RECEIVE_001.
#[derive(Clone, Debug)]
pub struct E2EReceiveTable {
    entries: [E2EReceiveBinding; MAX_E2E_RECEIVE_BINDINGS],
    count: usize,
}

impl Default for E2EReceiveTable {
    fn default() -> Self {
        Self::new()
    }
}

impl E2EReceiveTable {
    /// A table with no bindings.
    pub const fn new() -> Self {
        Self { entries: [E2EReceiveBinding::new(); MAX_E2E_RECEIVE_BINDINGS], count: 0 }
    }

    /// Adds a binding. `INVALID_ARGUMENT` for Service ID 0 or a service and method the
    /// table already holds; `RESOURCE_EXHAUSTED` when the table is full.
    pub fn add(&mut self, binding: &E2EReceiveBinding) -> Result {
        if binding.service_id == 0 {
            return Result::INVALID_ARGUMENT;
        }
        if self.find(binding.service_id, binding.method_id).is_some() {
            return Result::INVALID_ARGUMENT;
        }
        if self.count >= MAX_E2E_RECEIVE_BINDINGS {
            return Result::RESOURCE_EXHAUSTED;
        }
        if binding.profile_id == 0 && E2EProfileRegistry::instance().get_profile(0).is_none() {
            initialize_basic_profile();
        }
        self.entries[self.count] = *binding;
        self.count += 1;
        Result::SUCCESS
    }

    /// The binding of a service's method or event, if the table holds one.
    pub fn find(&self, service_id: u16, method_id: u16) -> Option<&E2EReceiveBinding> {
        self.entries[..self.count]
            .iter()
            .find(|entry| entry.service_id == service_id && entry.method_id == method_id)
    }

    /// Whether the table holds no bindings.
    pub fn empty(&self) -> bool {
        self.count == 0
    }

    /// How many bindings the table holds.
    pub fn size(&self) -> usize {
        self.count
    }
}

/// What became of a received frame.
#[allow(non_camel_case_types, clippy::upper_case_acronyms)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[repr(u8)]
pub enum E2EReceiveStatus {
    /// No binding; caller keeps the historical deserialize.
    #[default]
    NOT_CONFIGURED,
    /// The message is ready for the application handler.
    ACCEPTED,
    /// Do not deliver; report the result.
    REJECTED,
}

/// The outcome of [`receive_if_e2e_protected`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct E2EReceiveOutcome {
    /// What became of the frame.
    pub status: E2EReceiveStatus,
    /// Why, when it was rejected.
    pub result: Result,
    /// True when status is Rejected because validate() failed (E2E_INTEGRITY). False
    /// when the protected frame itself failed to deserialize.
    pub integrity_failure: bool,
}

impl Default for E2EReceiveOutcome {
    fn default() -> Self {
        Self {
            status: E2EReceiveStatus::NOT_CONFIGURED,
            result: Result::SUCCESS,
            integrity_failure: false,
        }
    }
}

impl E2EReceiveOutcome {
    fn rejected(result: Result, integrity_failure: bool) -> Self {
        Self { status: E2EReceiveStatus::REJECTED, result, integrity_failure }
    }

    fn accepted() -> Self {
        Self { status: E2EReceiveStatus::ACCEPTED, ..Self::default() }
    }
}

/// Apply the default-layout receive policy to one complete SOME/IP frame.
///
/// Call this only after TP reassembly. A TP segment is not an E2E frame. An empty table
/// returns NotConfigured without touching `message`.
///
/// Implements REQ_E2E_RECEIVE_001.
pub fn receive_if_e2e_protected(
    table: &E2EReceiveTable,
    data: &[u8],
    message: &mut Message,
) -> E2EReceiveOutcome {
    if table.empty() || data.len() < 4 {
        return E2EReceiveOutcome::default();
    }

    let service_id = u16::from_be_bytes([data[0], data[1]]);
    let method_id = u16::from_be_bytes([data[2], data[3]]);
    let Some(binding) = table.find(service_id, method_id) else {
        return E2EReceiveOutcome::default();
    };

    let parsed = message.try_deserialize(data, /* expect_e2e= */ true);
    if parsed != Result::SUCCESS {
        return E2EReceiveOutcome::rejected(parsed, false);
    }

    if binding.policy == E2EReceivePolicy::APPLICATION_MANAGED {
        return E2EReceiveOutcome::accepted();
    }

    if binding.profile_id != 0
        && E2EProfileRegistry::instance().get_profile(binding.profile_id).is_none()
    {
        return E2EReceiveOutcome::rejected(Result::NOT_INITIALIZED, true);
    }

    let config = E2EConfig {
        profile_id: binding.profile_id,
        profile_name: if binding.profile_id == 0 { b"basic".to_vec() } else { Default::default() },
        data_id: binding.data_id,
        offset_bits: E2EConfig::DEFAULT_OFFSET_BITS,
        enable_crc: binding.enable_crc,
        enable_counter: binding.enable_counter,
        enable_freshness: binding.enable_freshness,
        crc_type: binding.crc_type,
        max_counter_value: binding.max_counter_value,
        freshness_timeout_ms: binding.freshness_timeout_ms,
    };

    let checked = E2EProtection::new().validate(message, &config);
    if checked != Result::SUCCESS {
        return E2EReceiveOutcome::rejected(checked, true);
    }

    E2EReceiveOutcome::accepted()
}
