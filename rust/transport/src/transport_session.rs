// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0
//
// Ported from src/transport/transport_session.h, Copyright (c) 2025 Vinicius Tadeu Zein.

//! The transport lifecycle the RPC, event and SD facades share, ported from
//! `src/transport/transport_session.h`. It is an internal header in the C++, and is
//! public here only for the crates of those facades.

use alloc::sync::Arc;
use core::sync::atomic::{AtomicBool, AtomicU8, Ordering};

use opensomeip_common::Result;

use crate::endpoint::Endpoint;
use crate::multicast_transport::IMulticastTransport;
use crate::transport::{ITransportListenerPtr, ITransportPtr};
use crate::udp_transport::{UdpTransport, UdpTransportConfig};

/// Exclusive transport lifecycle for RPC, event, and SD facades.
///
/// Lifecycle calls require external serialization; only `result()` is concurrent.
///
/// Implements REQ_ARCH_002, REQ_ARCH_003, REQ_TRANSPORT_030.
pub struct TransportSession {
    transport: ITransportPtr,
    result: AtomicU8,
    active: AtomicBool,
    session_started: AtomicBool,
}

impl TransportSession {
    /// A session that owns a UDP transport on `endpoint`, with the default
    /// configuration. Fails as `UdpTransport::new` does.
    pub fn new(endpoint: &Endpoint) -> core::result::Result<Self, Result> {
        Self::with_config(endpoint, &UdpTransportConfig::default())
    }

    /// A session that owns a UDP transport on `endpoint`. Fails as `UdpTransport::new`
    /// does.
    pub fn with_config(
        endpoint: &Endpoint,
        config: &UdpTransportConfig,
    ) -> core::result::Result<Self, Result> {
        Ok(Self::borrowed(Arc::new(UdpTransport::new(endpoint, config)?)))
    }

    /// A session on a transport the caller lends.
    pub fn borrowed(transport: ITransportPtr) -> Self {
        Self {
            transport,
            result: AtomicU8::new(Result::SUCCESS as u8),
            active: AtomicBool::new(false),
            session_started: AtomicBool::new(false),
        }
    }

    /// The transport.
    pub fn get(&self) -> &ITransportPtr {
        &self.transport
    }

    /// Multicast membership of the owned or borrowed backend, if it has one: `None`
    /// when the borrowed transport does not implement IMulticastTransport.
    pub fn multicast(&self) -> Option<&dyn IMulticastTransport> {
        self.transport.multicast_transport()
    }

    fn set_result(&self, result: Result) -> Result {
        self.result.store(result as u8, Ordering::Release);
        result
    }

    /// Register the listener and start an exclusive transport.
    ///
    /// Returns the start error, a cleanup error in preference, or `INVALID_STATE` for
    /// an active transport.
    pub fn start(&self, listener: ITransportListenerPtr) -> Result {
        if self.active.load(Ordering::Acquire) || self.transport.is_running() {
            return self.set_result(Result::INVALID_STATE);
        }
        self.transport.set_listener(Some(listener));
        self.active.store(true, Ordering::Release);
        let started = self.transport.start();
        if started != Result::SUCCESS {
            let stopped = self.stop();
            return self.set_result(if stopped == Result::SUCCESS { started } else { stopped });
        }
        self.session_started.store(true, Ordering::Release);
        self.set_result(Result::SUCCESS)
    }

    /// Quiesce delivery before detaching and releasing the receive queue.
    ///
    /// A still-running backend retains cleanup ownership for a later retry. The
    /// exchange prevents duplicate backend stops, but a non-claiming caller returns
    /// without waiting for quiescence. Lifecycle operations and destruction still
    /// require external serialization.
    pub fn stop(&self) -> Result {
        if !self.active.swap(false, Ordering::AcqRel) {
            return Result::SUCCESS;
        }
        // stop() is the callback barrier; detaching first could switch live input to
        // polling.
        let stopped = self.transport.stop();
        self.transport.set_listener(None);
        let still_running = self.transport.is_running();
        // Re-arm if the backend is still running so the documented retry path still
        // works.
        self.active.store(still_running, Ordering::Release);
        if !still_running && self.session_started.load(Ordering::Acquire) {
            // Discard final queued arrivals from this facade's completed receive
            // session.
            while self.transport.receive_message().is_some() {}
            self.session_started.store(false, Ordering::Release);
        }
        // A backend that reports success while still running is not a successful stop.
        // Return the same status stored for get_transport_result().
        let status = if stopped == Result::SUCCESS && still_running {
            Result::INVALID_STATE
        } else {
            stopped
        };
        self.set_result(status)
    }

    /// The last lifecycle result; reading it does not serialize lifecycle calls.
    pub fn result(&self) -> Result {
        Result::from_u8(self.result.load(Ordering::Acquire)).unwrap_or(Result::UNKNOWN_ERROR)
    }
}

impl Drop for TransportSession {
    fn drop(&mut self) {
        // Facades must still stop before destroying their callback-owned state.
        self.stop();
    }
}
