// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0
//
// Ported from include/platform/buffer_pool.h and
// include/platform/dynamic/buffer_pool_impl.h, Copyright (c) 2025 Vinicius Tadeu Zein.

//! The byte buffer, ported from `platform/buffer_pool.h`.

/// Dynamic (heap-backed) byte buffer type: the C++ `std::vector<uint8_t>`.
pub type ByteBuffer = alloc::vec::Vec<u8>;
