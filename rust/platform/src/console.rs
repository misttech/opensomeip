// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! The program's standard output. The C++ writes a few warnings to `std::cout`, and its
//! samples print with `printf`; a backend provides the same output here, since `core`
//! has none.

pub use crate::backend::console::write;
