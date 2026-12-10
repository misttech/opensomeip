// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! The Zephyr backend, the counterpart of `include/platform/zephyr`.
//!
//! It reaches Zephyr through the C shim `zephyr/someip_shim.c`, which the application
//! compiles: no bindings are generated from Zephyr's headers. Every `unsafe` block here
//! is a call into that shim.

pub(crate) mod console;
pub(crate) mod net;
pub(crate) mod thread;
pub(crate) mod time;
