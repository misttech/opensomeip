// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! What a Rust Zephyr sample needs besides the stack: the global allocator, over
//! Zephyr's heap; the panic handler; and [`print!`], in place of the C++ samples'
//! `printf`.

#![no_std]
#![deny(unsafe_op_in_unsafe_fn)]
#![warn(missing_docs)]

use core::alloc::{GlobalAlloc, Layout};
use core::ffi::c_void;
use core::fmt;

unsafe extern "C" {
    fn cpp_someip_alloc(align: usize, size: usize) -> *mut c_void;
    fn cpp_someip_free(ptr: *mut c_void);
    fn rust_panic_wrap() -> !;
}

/// Zephyr's kernel heap (`CONFIG_HEAP_MEM_POOL_SIZE`), through the platform shim.
struct KernelHeap;

// SAFETY: `k_aligned_alloc` gives a block of at least the size and alignment asked for,
// or null, and `k_free` takes back what it gave.
unsafe impl GlobalAlloc for KernelHeap {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        // SAFETY: plain scalar call.
        unsafe { cpp_someip_alloc(layout.align(), layout.size()).cast() }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, _layout: Layout) {
        // SAFETY: `ptr` came from `alloc`.
        unsafe { cpp_someip_free(ptr.cast()) }
    }
}

#[global_allocator]
static HEAP: KernelHeap = KernelHeap;

#[panic_handler]
fn panic(_info: &core::panic::PanicInfo<'_>) -> ! {
    // SAFETY: the application's panic entry (cmake/rust_main.c), which does not return.
    unsafe { rust_panic_wrap() }
}

/// The console, as a `fmt::Write`.
pub struct Console;

impl fmt::Write for Console {
    fn write_str(&mut self, text: &str) -> fmt::Result {
        opensomeip_platform::console::write(text.as_bytes());
        Ok(())
    }
}

/// Prints to the console, as `printf` does in the C++ samples.
#[macro_export]
macro_rules! print {
    ($($arg:tt)*) => {{
        use core::fmt::Write as _;
        let _ = write!($crate::Console, $($arg)*);
    }};
}

/// Bytes as text, for `{}`: the C++ `%s` of a string's `c_str()`.
pub struct Text<'a>(pub &'a [u8]);

impl fmt::Display for Text<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for chunk in self.0.utf8_chunks() {
            f.write_str(chunk.valid())?;
            if !chunk.invalid().is_empty() {
                f.write_str("\u{FFFD}")?;
            }
        }
        Ok(())
    }
}
