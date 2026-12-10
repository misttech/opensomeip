// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! Port of OpenSOME/IP's `include/platform`: what the stack needs from the system it
//! runs on, behind one interface.
//!
//! - [`thread`]: `Mutex`, `ScopedLock`, `ConditionVariable`, `Thread` and
//!   `this_thread`, as `platform/thread.h` gives them, and [`thread::Locked`], the lock
//!   that owns what it guards.
//! - [`byteorder`]: host to network byte order, as `platform/byteorder.h`.
//! - [`buffer_pool`]: `ByteBuffer`, as `platform/buffer_pool.h` with the dynamic backend.
//! - [`containers`]: `Vector` and `String`, as `platform/containers.h` with the dynamic
//!   backend.
//! - [`console`]: the program's standard output, which the C++ writes with `std::cout` and
//!   `printf`.
//! - [`net`]: sockets, as `platform/net.h`.
//! - [`time`]: the steady clock the C++ takes from `<chrono>`.
//!
//! The C++ selects a backend by include path. Here a cargo feature does: `host` is the
//! backend over the Rust standard library, the counterpart of `platform/posix` and
//! `platform/host`. `zephyr` is the backend over Zephyr's kernel and sockets, the
//! counterpart of `platform/zephyr`; the application compiles its C shim,
//! `zephyr/someip_shim.c`.

#![no_std]
#![deny(unsafe_op_in_unsafe_fn)]
#![warn(missing_docs)]

extern crate alloc;
#[cfg(feature = "host")]
extern crate std;

#[cfg(all(feature = "host", feature = "zephyr"))]
compile_error!("opensomeip-platform: `host` and `zephyr` are two backends; enable one");

pub mod buffer_pool;
pub mod byteorder;
#[cfg(any(feature = "host", feature = "zephyr"))]
pub mod console;
pub mod containers;
#[cfg(feature = "host")]
mod host;
#[cfg(feature = "host")]
use host as backend;
#[cfg(feature = "zephyr")]
mod zephyr;
#[cfg(all(feature = "zephyr", not(feature = "host")))]
use zephyr as backend;
// Sockets, threads and time need a backend; without one the crate is byte order and
// buffers.
#[cfg(any(feature = "host", feature = "zephyr"))]
pub mod net;
#[cfg(any(feature = "host", feature = "zephyr"))]
pub mod thread;
#[cfg(any(feature = "host", feature = "zephyr"))]
pub mod time;
