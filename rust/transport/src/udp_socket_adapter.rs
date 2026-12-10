// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0
//
// Ported from include/transport/udp_socket_adapter.h,
// Copyright (c) 2025 Vinicius Tadeu Zein.

//! The UDP socket an integrator supplies, ported from `transport/udp_socket_adapter.h`.

use alloc::sync::Arc;

use opensomeip_common::Result;
use opensomeip_platform::buffer_pool::ByteBuffer;

use crate::endpoint::Endpoint;

/// Callback invoked by the adapter when a datagram is received: its data and its
/// sender.
///
/// Integrators call this from their I/O event path after a packet is available. The
/// payload is the raw UDP payload (one datagram).
pub type UdpReceiveCallback = Arc<dyn Fn(&ByteBuffer, &Endpoint) + Send + Sync>;

/// UDP socket abstraction for event-driven SOME/IP transport.
///
/// Implemented by integrators using non-BSD stacks (e.g. custom datagram sockets). Must
/// not depend on platform socket headers.
pub trait IUdpSocketAdapter: Send + Sync {
    /// Open and bind the local endpoint (port 0 selects an ephemeral port).
    #[must_use]
    fn open(&self, local_endpoint: &Endpoint) -> Result;

    /// Close the socket and release resources.
    fn close(&self);

    /// Send one datagram to the destination.
    #[must_use]
    fn send(&self, data: &ByteBuffer, destination: &Endpoint) -> Result;

    /// Join an IPv4 multicast group (e.g. 224.0.0.1) on the outgoing interface with
    /// `interface_address`; empty uses the stack default.
    #[must_use]
    fn join_multicast(&self, multicast_address: &[u8], interface_address: &[u8]) -> Result;

    /// Leave a multicast group previously joined.
    #[must_use]
    fn leave_multicast(&self, multicast_address: &[u8], interface_address: &[u8]) -> Result;

    /// Register the receive callback (`None` clears).
    ///
    /// The adapter must invoke the callback for each received datagram from the
    /// integrator's event loop or I/O thread.
    ///
    /// Callback ordering: connected/receive callbacks for a given socket must not run
    /// concurrently with each other. Deliver connected before the first receive that
    /// depends on the peer endpoint.
    ///
    /// Quiescence: after `set_receive_callback(None)` returns to an *external* caller,
    /// the adapter must not invoke any previously registered callback, and no in-flight
    /// callback from another thread may still be executing. When clear is invoked *from
    /// inside* the active receive callback (e.g. listener calls stop()), the setter
    /// must return without waiting for that same callback to finish — otherwise a
    /// single-threaded adapter would deadlock.
    fn set_receive_callback(&self, callback: Option<UdpReceiveCallback>);

    /// Effective local endpoint after open (required after bind with port 0).
    fn get_local_endpoint(&self) -> Endpoint;
}
