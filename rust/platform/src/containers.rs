// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0
//
// Ported from include/platform/containers.h and
// include/platform/dynamic/containers_impl.h, Copyright (c) 2025 Vinicius Tadeu Zein.

//! Dynamic (heap-backed) container types, ported from `platform/containers.h`.
//!
//! The C++ also aliases an unordered map, a queue and a function wrapper; the port uses
//! the language's own where it needs them.

/// The C++ `std::vector<T>`.
pub type Vector<T> = alloc::vec::Vec<T>;

/// The C++ `std::string`: bytes, with no promise that they are UTF-8. The C++ copies a
/// string from the wire without checking its encoding, so the port does not check
/// either; `str::as_bytes` and `core::str::from_utf8` convert.
pub type String = alloc::vec::Vec<u8>;
