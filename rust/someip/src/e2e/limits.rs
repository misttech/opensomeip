// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0
//
// Ported from include/e2e/e2e_limits.h, Copyright (c) 2025 Vinicius Tadeu Zein.

//! Compile-time caps for an E2E region stored inside Message, ported from
//! `e2e/e2e_limits.h`.
//!
//! Headers or unprotected prefixes above these caps are spec-legal but not
//! representable: protect, validate, and deserialize return `Result::NOT_IMPLEMENTED`.
//! They are not resized at runtime and are not allocated from the byte pool.
//!
//! The C++ lets a build override both with `-D`. Nothing overrides them yet here.

/// Must be at least the 12-byte basic profile. 64 bytes leaves room for larger plugins
/// without a per-message heap buffer.
pub const SOMEIP_MAX_E2E_HEADER_SIZE: usize = 64;

/// The unprotected gap between Return Code and the E2E header when Offset is greater
/// than 64 bits (8 bytes of prefix per 64 extra bits).
pub const SOMEIP_MAX_E2E_PREFIX_SIZE: usize = 64;
