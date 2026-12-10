// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! The steady clock. The C++ uses `std::chrono::steady_clock` directly; a backend
//! provides it here, since `core` has no clock.

pub use crate::backend::time::{Instant, steady_millis, steady_now};
