// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0
//
// Ported from include/transport/multicast_transport.h,
// Copyright (c) 2025 Vinicius Tadeu Zein.

//! Multicast group management, ported from `transport/multicast_transport.h`.

use opensomeip_common::Result;

/// Interface for transports that support IPv4 multicast group management.
///
/// Both UdpTransport (BSD sockets) and EventDrivenUdpTransport (adapter-based) implement
/// this so that SD and other callers can join/leave multicast groups without knowing the
/// concrete transport type.
pub trait IMulticastTransport: Send + Sync {
    /// Joins a multicast group, named by its dotted address.
    #[must_use]
    fn join_multicast_group(&self, multicast_address: &[u8]) -> Result;

    /// Leaves a multicast group, named by its dotted address.
    #[must_use]
    fn leave_multicast_group(&self, multicast_address: &[u8]) -> Result;
}
