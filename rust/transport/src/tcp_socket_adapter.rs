// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0
//
// Ported from include/transport/tcp_socket_adapter.h,
// Copyright (c) 2025 Vinicius Tadeu Zein.

//! The TCP socket an integrator supplies, ported from `transport/tcp_socket_adapter.h`.

use alloc::sync::Arc;

use opensomeip_common::Result;
use opensomeip_platform::buffer_pool::ByteBuffer;

use crate::endpoint::Endpoint;

/// Invoked when payload bytes arrive on the established connection.
pub type TcpReceiveCallback = Arc<dyn Fn(&ByteBuffer) + Send + Sync>;

/// Invoked when the connection is ready (outgoing connect or accepted peer), with the
/// peer.
pub type TcpConnectedCallback = Arc<dyn Fn(&Endpoint) + Send + Sync>;

/// Invoked when the connection is closed or reset.
pub type TcpDisconnectedCallback = Arc<dyn Fn() + Send + Sync>;

/// TCP socket abstraction for event-driven SOME/IP transport.
///
/// Implemented by integrators using non-BSD stacks. The adapter owns the semantics of
/// connect/accept; it must invoke callbacks from its event context.
pub trait ITcpSocketAdapter: Send + Sync {
    /// Create socket bound to the local endpoint (listening or pre-connect).
    #[must_use]
    fn open(&self, local_endpoint: &Endpoint) -> Result;

    /// Close the socket and release resources.
    fn close(&self);

    /// Start listening after open (server mode). No-op or `NOT_IMPLEMENTED` for
    /// client-only adapters.
    #[must_use]
    fn listen(&self, backlog: i32) -> Result;

    /// Connect to a remote endpoint (client mode).
    #[must_use]
    fn connect(&self, remote_endpoint: &Endpoint) -> Result;

    /// Accept one pending connection if available (non-blocking from SOME/IP's
    /// perspective): the peer endpoint, or why none was accepted.
    fn accept(&self) -> core::result::Result<Endpoint, Result>;

    /// Send bytes on the active connection.
    #[must_use]
    fn send(&self, data: &ByteBuffer) -> Result;

    /// Registers the receive callback (`None` clears).
    ///
    /// Callback ordering: connected, receive, and disconnected callbacks for a given
    /// connection must not run concurrently. Deliver connected before any receive that
    /// reports the peer endpoint, and disconnected after the last receive for that
    /// connection.
    ///
    /// Quiescence: after any `set_*_callback(None)` returns to an *external* caller,
    /// the adapter must not invoke that previously registered callback, and no
    /// in-flight callback from another thread may still be executing. When clear is
    /// invoked *from inside* the active callback (e.g. a listener calls stop() from
    /// on_message_received), the setter must return without waiting for that same
    /// callback to finish — otherwise a single-threaded adapter would deadlock.
    fn set_receive_callback(&self, callback: Option<TcpReceiveCallback>);

    /// Registers the connected callback (`None` clears).
    fn set_connected_callback(&self, callback: Option<TcpConnectedCallback>);

    /// Registers the disconnected callback (`None` clears).
    fn set_disconnected_callback(&self, callback: Option<TcpDisconnectedCallback>);

    /// The local endpoint after open.
    fn get_local_endpoint(&self) -> Endpoint;

    /// Whether a connection is established.
    fn is_connected(&self) -> bool;
}
