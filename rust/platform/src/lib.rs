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
//! `platform/host`.

#![no_std]
#![deny(unsafe_op_in_unsafe_fn)]
#![warn(missing_docs)]

extern crate alloc;
#[cfg(feature = "host")]
extern crate std;

pub mod buffer_pool;
pub mod byteorder;
#[cfg(feature = "host")]
pub mod console;
pub mod containers;
#[cfg(feature = "host")]
mod host;
// Sockets, threads and time need a backend; without one the crate is byte order and
// buffers.
#[cfg(feature = "host")]
pub mod net;
#[cfg(feature = "host")]
pub mod thread;
#[cfg(feature = "host")]
pub mod time;
