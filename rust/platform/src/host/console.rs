// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! The standard output of a hosted operating system.

use std::io::Write;

/// Writes bytes to the standard output. A failure to write is ignored, as a failed
/// `std::cout` write is in the C++.
pub fn write(bytes: &[u8]) {
    let _ = std::io::stdout().write_all(bytes);
}
