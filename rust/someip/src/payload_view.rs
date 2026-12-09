// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0
//
// Ported from include/someip/payload_view.h, Copyright (c) 2025 Vinicius Tadeu Zein.

//! Non-owning view over a contiguous byte range, ported from `someip/payload_view.h`.

use core::ops::Deref;

/// Non-owning, span-like view over a contiguous byte range.
///
/// It is a byte slice with the C++ class's names. Indexing is checked, as a slice's is;
/// the C++ checks it in debug builds only. Use [`subview`](Self::subview) for safe
/// sub-ranging.
///
/// Implements REQ_MSG_151.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PayloadView<'a>(&'a [u8]);

impl<'a> PayloadView<'a> {
    /// A view of `data`.
    pub const fn new(data: &'a [u8]) -> Self {
        Self(data)
    }

    /// The bytes viewed.
    pub const fn data(&self) -> &'a [u8] {
        self.0
    }

    /// How many bytes the view covers.
    pub const fn size(&self) -> usize {
        self.0.len()
    }

    /// Whether the view covers no bytes.
    pub const fn empty(&self) -> bool {
        self.0.is_empty()
    }

    /// The `count` bytes from `offset`, or as many as there are. Empty if `offset` is
    /// past the end.
    pub fn subview(&self, offset: usize, count: usize) -> PayloadView<'a> {
        if offset >= self.0.len() {
            return PayloadView::default();
        }
        let count = count.min(self.0.len() - offset);
        PayloadView(&self.0[offset..offset + count])
    }
}

impl Deref for PayloadView<'_> {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        self.0
    }
}

impl<'a> IntoIterator for PayloadView<'a> {
    type Item = &'a u8;
    type IntoIter = core::slice::Iter<'a, u8>;

    fn into_iter(self) -> Self::IntoIter {
        self.0.iter()
    }
}
