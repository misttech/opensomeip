// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! The steady clock of a hosted operating system.

/// A point in time on the steady clock: `std::chrono::steady_clock::time_point`.
pub type Instant = std::time::Instant;

/// The steady clock's time now: `std::chrono::steady_clock::now()`.
pub fn steady_now() -> Instant {
    Instant::now()
}

/// Milliseconds on the steady clock: the C++ `steady_clock::now().time_since_epoch()` in
/// milliseconds. The clock's epoch is the first call here, since the standard library
/// gives none; callers use differences, or the low bits, as the C++ does.
pub fn steady_millis() -> u64 {
    static EPOCH: std::sync::OnceLock<Instant> = std::sync::OnceLock::new();
    EPOCH.get_or_init(Instant::now).elapsed().as_millis() as u64
}
