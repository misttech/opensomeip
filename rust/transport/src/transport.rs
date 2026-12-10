// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0
//
// Ported from include/transport/transport.h, Copyright (c) 2025 Vinicius Tadeu Zein.

//! The transport interfaces, ported from `transport/transport.h`.

use alloc::sync::Arc;

use opensomeip_common::Result;
use opensomeip_someip::{Message, MessagePtr};

use crate::endpoint::Endpoint;
use crate::message_rejection::MessageRejectionInfo;
use crate::multicast_transport::IMulticastTransport;

/// Transport listener interface.
///
/// Classes implementing this interface can receive transport events and incoming
/// messages. A transport calls them from its receive thread.
pub trait ITransportListener: Send + Sync {
    /// Called when a message is received. `sender` is the sender endpoint (for
    /// responses).
    fn on_message_received(&self, message: MessagePtr, sender: &Endpoint);

    /// Called when a message is received, including the datagram destination.
    ///
    /// The destination is empty when the local stack cannot report it (non-POSIX or
    /// recv ancillary data unavailable). Default forwards to
    /// [`on_message_received`](Self::on_message_received). Transport implementations
    /// call this version. In C++ it is an overload of the same name.
    fn on_message_received_with_destination(
        &self,
        message: &MessagePtr,
        sender: &Endpoint,
        _destination: &Endpoint,
    ) {
        self.on_message_received(Arc::clone(message), sender);
    }

    /// Called when connection to endpoint is lost.
    fn on_connection_lost(&self, endpoint: &Endpoint);

    /// Called when connection to endpoint is established.
    fn on_connection_established(&self, endpoint: &Endpoint);

    /// Called when a transport error occurs.
    fn on_error(&self, error: Result);

    /// Called when a complete incoming PDU is structurally rejected.
    ///
    /// Default is a no-op so existing listeners remain source-compatible. Incomplete
    /// TCP frames and consumed Magic Cookies do not invoke this.
    ///
    /// Implements REQ_TRANSPORT_026.
    fn on_message_rejected(&self, _info: &MessageRejectionInfo) {}
}

/// Transport interface.
///
/// This interface defines the contract for all transport implementations (UDP, TCP,
/// etc.) in the SOME/IP stack.
///
/// RPC, event, and service-discovery facades may borrow an exclusive transport. Service
/// discovery also requires IMulticastTransport, reported by `multicast_transport()`. The
/// borrowed transport must outlive the facade, be stopped and have no listener when
/// `initialize()` is called, and must not be used by another facade or by the caller
/// until shutdown returns. Construction does not register a listener. The facade manages
/// start/stop and detaches its listener after `stop()` on shutdown or failed
/// initialization. The running-state precondition is checked; absence of an existing
/// listener is the caller's responsibility because this interface has no listener query.
///
/// `stop()` must quiesce callbacks and receive producers before returning, even on an
/// error or after a failed `start()`. After a successfully started session is stopped,
/// the facade discards queued messages. A failed start preserves the lender's queue.
/// Draining requires `receive_message()` to be non-blocking and eventually return
/// `None`; the facade consumes and discards queued data, including on a borrowed
/// backend. Resource cleanup failure can be reported separately from callback
/// quiescence; if `is_running()` remains true, `shutdown()` may be called again to retry
/// cleanup before reinitialization. Lifecycle calls must be serialized externally and
/// must not be made from a transport/application callback. Several handlers share one
/// socket through ServiceDemux, which is the transport's only listener and selects a
/// handler from the SOME/IP service id.
pub trait ITransport: Send + Sync {
    /// Send a message to an endpoint.
    #[must_use]
    fn send_message(&self, message: &Message, endpoint: &Endpoint) -> Result;

    /// Receive a message from the internal queue (non-blocking, polling mode).
    ///
    /// Only returns messages when no listener is installed via `set_listener()`. In
    /// listener mode, new incoming messages are dispatched through
    /// `ITransportListener::on_message_received` and are not enqueued. Messages that
    /// were already queued before a listener was installed remain drainable via this
    /// method until the queue is empty.
    ///
    /// Returns the received message, or `None` if no message is available.
    fn receive_message(&self) -> Option<MessagePtr>;

    /// Connect to an endpoint (TCP only).
    #[must_use]
    fn connect(&self, endpoint: &Endpoint) -> Result;

    /// Disconnect (TCP).
    ///
    /// For TCP, this closes every connection the transport holds: a client closes its
    /// outbound peer, a server closes all accepted peers.
    #[must_use]
    fn disconnect(&self) -> Result;

    /// Check if connected. For TCP, true when any peer is connected.
    fn is_connected(&self) -> bool;

    /// Get local endpoint.
    fn get_local_endpoint(&self) -> Endpoint;

    /// Set transport listener for asynchronous message delivery.
    ///
    /// Listener mode and polling mode are mutually exclusive:
    /// - When a listener is set, incoming messages are dispatched exclusively through
    ///   `ITransportListener::on_message_received`. They are **not** enqueued, so
    ///   `receive_message()` returns `None`.
    /// - When listener is `None` (or never set), incoming messages are enqueued for
    ///   retrieval via `receive_message()`.
    /// - Messages already queued before a listener is installed remain drainable via
    ///   `receive_message()`; only new arrivals go to the listener.
    /// - Clearing the listener (passing `None`) restores polling mode for subsequent
    ///   messages.
    ///
    /// The C++ transport stores a raw pointer the caller must keep alive. The transport
    /// shares the listener here, and lets go of it when it is replaced or the transport
    /// stops.
    fn set_listener(&self, listener: Option<ITransportListenerPtr>);

    /// Start the transport (begin receiving).
    #[must_use]
    fn start(&self) -> Result;

    /// Stop the transport.
    #[must_use]
    fn stop(&self) -> Result;

    /// Check if transport is running.
    fn is_running(&self) -> bool;

    /// Multicast membership surface, when this transport has one: `None` unless the
    /// concrete transport also implements IMulticastTransport.
    fn multicast_transport(&self) -> Option<&dyn IMulticastTransport> {
        None
    }
}

// Type aliases for convenience

/// A shared transport.
pub type ITransportPtr = Arc<dyn ITransport>;
/// A shared listener.
pub type ITransportListenerPtr = Arc<dyn ITransportListener>;
