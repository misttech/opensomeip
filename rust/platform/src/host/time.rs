// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! The steady clock of a hosted operating system.

/// A point in time on the steady clock: `std::chrono::steady_clock::time_point`.
pub type Instant = std::time::Instant;

/// The steady clock's time now: `std::chrono::steady_clock::now()`.
pub fn steady_now() -> Instant {
    Instant::now()
}
