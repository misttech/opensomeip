// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! Zephyr's console, through `printk`.

unsafe extern "C" {
    fn cpp_someip_console_write(bytes: *const u8, len: usize);
}

/// Writes bytes to the console.
pub fn write(bytes: &[u8]) {
    // SAFETY: `bytes` is live for its length.
    unsafe { cpp_someip_console_write(bytes.as_ptr(), bytes.len()) }
}
