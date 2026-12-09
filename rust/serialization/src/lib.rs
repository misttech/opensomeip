// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! Port of OpenSOME/IP's `src/serialization`: the [`Serializer`] and [`Deserializer`]
//! of SOME/IP data types (big-endian, aligned).

#![no_std]
#![deny(unsafe_op_in_unsafe_fn)]
#![warn(missing_docs)]

extern crate alloc;

pub mod serializer;

pub use serializer::{DeserializationResult, Deserializer, Element, Serializer};

#[cfg(test)]
mod tests;
