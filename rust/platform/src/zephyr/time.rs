// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! The steady clock on Zephyr: the kernel's uptime.

use core::ops::{Add, AddAssign, Sub};
use core::time::Duration;

unsafe extern "C" {
    fn cpp_someip_uptime_ns() -> u64;
}

/// A point on the steady clock, with the operations the stack uses of
/// `std::time::Instant`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Instant {
    nanos: u64,
}

impl Instant {
    /// The time now.
    pub fn now() -> Self {
        // SAFETY: the shim function takes nothing and reads the kernel's tick count.
        Self { nanos: unsafe { cpp_someip_uptime_ns() } }
    }

    /// The time from `earlier` to this instant, or zero if `earlier` is later.
    pub fn duration_since(&self, earlier: Instant) -> Duration {
        Duration::from_nanos(self.nanos.saturating_sub(earlier.nanos))
    }

    /// The time since this instant.
    pub fn elapsed(&self) -> Duration {
        Self::now().duration_since(*self)
    }

    /// This instant later by `duration`, if the clock can hold it.
    pub fn checked_add(&self, duration: Duration) -> Option<Instant> {
        let nanos = u64::try_from(duration.as_nanos()).ok()?;
        self.nanos.checked_add(nanos).map(|nanos| Instant { nanos })
    }
}

impl Add<Duration> for Instant {
    type Output = Instant;

    fn add(self, duration: Duration) -> Instant {
        self.checked_add(duration).unwrap_or(Instant { nanos: u64::MAX })
    }
}

impl AddAssign<Duration> for Instant {
    fn add_assign(&mut self, duration: Duration) {
        *self = *self + duration;
    }
}

impl Sub<Instant> for Instant {
    type Output = Duration;

    fn sub(self, earlier: Instant) -> Duration {
        self.duration_since(earlier)
    }
}

/// The time now on the steady clock.
pub fn steady_now() -> Instant {
    Instant::now()
}

/// Milliseconds on the steady clock, from the system's start.
pub fn steady_millis() -> u64 {
    Instant::now().nanos / 1_000_000
}
