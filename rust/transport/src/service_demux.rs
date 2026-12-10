// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0
//
// Ported from include/transport/service_demux.h and src/transport/service_demux.cpp,
// Copyright (c) 2025 Vinicius Tadeu Zein.

//! One socket shared by several services, ported from `transport/service_demux.h` and
//! `src/transport/service_demux.cpp`.

use alloc::sync::{Arc, Weak};

use opensomeip_common::Result;
use opensomeip_platform::thread::{ConditionVariable, Locked};
use opensomeip_someip::MessagePtr;

use crate::endpoint::Endpoint;
use crate::message_rejection::MessageRejectionInfo;
use crate::transport::{ITransportListener, ITransportListenerPtr, ITransportPtr};

/// How many services one demux serves. The C++ lets a build override it with `-D`.
pub const SOMEIP_MAX_DEMUX_SERVICES: usize = 16;

/// The same, by its C++ constant's name.
pub const MAX_DEMUX_SERVICES: usize = SOMEIP_MAX_DEMUX_SERVICES;

const _: () = assert!(MAX_DEMUX_SERVICES > 0, "SOMEIP_MAX_DEMUX_SERVICES must be at least 1");
const _: () = assert!(MAX_DEMUX_SERVICES <= 256, "SOMEIP_MAX_DEMUX_SERVICES is bounded");

#[derive(Clone, Default)]
struct Slot {
    service_id: u16,
    handler: Option<ITransportListenerPtr>,
    in_flight: u32,
    occupied: bool,
    closing: bool,
}

impl Slot {
    fn is_free(&self) -> bool {
        !self.occupied && !self.closing && self.in_flight == 0
    }

    fn serves(&self, service_id: u16) -> bool {
        self.occupied && self.service_id == service_id
    }
}

/// A handler claimed for one callback. Dropping it releases the claim.
struct Flight<'a> {
    demux: &'a ServiceDemux,
    handler: ITransportListenerPtr,
    index: usize,
}

impl Drop for Flight<'_> {
    fn drop(&mut self) {
        self.demux.release_flight(self.index);
    }
}

/// Dispatch one borrowed socket to several service handlers.
///
/// One UdpTransport or TcpTransport is the socket. This object is its only listener.
/// The service id in the SOME/IP header selects the handler, and the sender endpoint
/// passed by the transport is forwarded unchanged. Registering a different service id
/// does not replace an existing one. Registering a service id that is already on this
/// socket fails. Two instances of one service id use two sockets and therefore two
/// ports.
///
/// The table has a fixed capacity. Dispatch runs on the transport's existing receive
/// thread. This class does not create a thread and does not open a socket.
///
/// `start()` and `stop()` must not be called from a handler callback.
/// `unregister_service()` waits until an in-flight callback for that service id
/// returns, so it must not be called from that callback. A callback may unregister a
/// different service. Broadcasts claim each handler only when its callback is about to
/// run.
///
/// The C++ borrows the transport and the handlers by reference, and the caller keeps
/// them alive. The demux shares them here. While started, the transport holds the demux
/// as its listener, so the demux lives until it is stopped.
///
/// Implements REQ_TRANSPORT_013, REQ_TRANSPORT_022. Satisfies feat_req_someip_445,
/// feat_req_someip_732.
pub struct ServiceDemux {
    transport: ITransportPtr,
    this: Weak<ServiceDemux>,
    slots: Locked<[Slot; MAX_DEMUX_SERVICES]>,
    drained: ConditionVariable,
    started: Locked<bool>,
}

impl ServiceDemux {
    /// Borrow a stopped transport: the socket owner, which must have no listener.
    pub fn new(transport: ITransportPtr) -> Arc<Self> {
        Arc::new_cyclic(|this| Self {
            transport,
            this: this.clone(),
            slots: Locked::new(core::array::from_fn(|_| Slot::default())),
            drained: ConditionVariable::new(),
            started: Locked::new(false),
        })
    }

    /// Add a handler for one service id.
    ///
    /// A second registration of a different service id keeps the handlers already in
    /// the table. A second registration of the same service id fails and does not
    /// replace the first handler.
    ///
    /// Returns `SUCCESS`, `INVALID_STATE` when the id is already registered, or
    /// `RESOURCE_EXHAUSTED` when the table is full.
    #[must_use]
    pub fn register_service(&self, service_id: u16, handler: ITransportListenerPtr) -> Result {
        let mut slots = self.slots.lock();
        if slots.iter().any(|slot| slot.serves(service_id)) {
            return Result::INVALID_STATE;
        }
        let Some(slot) = slots.iter_mut().find(|slot| slot.is_free()) else {
            return Result::RESOURCE_EXHAUSTED;
        };
        *slot = Slot {
            service_id,
            handler: Some(handler),
            in_flight: 0,
            occupied: true,
            closing: false,
        };
        Result::SUCCESS
    }

    /// Remove the handler for one service id.
    ///
    /// Waits until an in-flight callback for this id returns. Do not call this from
    /// that callback. Calling it for a different id from a callback is safe, including
    /// when that id is later in the same broadcast.
    ///
    /// Returns `SUCCESS`, or `SERVICE_NOT_FOUND` when the id is not registered.
    #[must_use]
    pub fn unregister_service(&self, service_id: u16) -> Result {
        let mut slots = self.slots.lock();
        let Some(selected) = slots.iter().position(|slot| slot.serves(service_id)) else {
            return Result::SERVICE_NOT_FOUND;
        };
        slots[selected].occupied = false;
        slots[selected].closing = true;
        // The callback for this service id is on the transport thread. Waiting here
        // from that callback deadlocks; callers must not do so.
        slots.wait_pred(&self.drained, |slots| slots[selected].in_flight == 0);
        slots[selected] = Slot::default();
        Result::SUCCESS
    }

    /// Report whether a service id currently has a handler: true when
    /// `register_service()` succeeded and unregister has not finished.
    pub fn contains(&self, service_id: u16) -> bool {
        self.slots.lock().iter().any(|slot| slot.serves(service_id))
    }

    /// Borrowed socket, used by handlers to send replies: the transport passed to the
    /// constructor.
    pub fn transport(&self) -> &ITransportPtr {
        &self.transport
    }

    /// Install this demux as the listener and start the transport.
    ///
    /// The transport must be stopped. A transport that is already running is left
    /// unchanged and `start()` returns `INVALID_STATE`.
    ///
    /// Returns the transport start result. `SUCCESS` when already started by this
    /// demux.
    #[must_use]
    pub fn start(&self) -> Result {
        let mut started = self.started.lock();
        if *started {
            return Result::SUCCESS;
        }
        if self.transport.is_running() {
            return Result::INVALID_STATE;
        }
        let this: Option<ITransportListenerPtr> = match self.this.upgrade() {
            Some(this) => Some(this),
            None => None,
        };
        self.transport.set_listener(this);
        let result = self.transport.start();
        if result != Result::SUCCESS {
            self.transport.set_listener(None);
            return result;
        }
        *started = true;
        Result::SUCCESS
    }

    /// Stop the borrowed transport and detach this listener.
    ///
    /// Handlers stay registered. Their callbacks have returned when `stop()` returns,
    /// because the transport joins its receive thread.
    ///
    /// Returns the transport stop result, or `SUCCESS` when this demux is not started.
    #[must_use]
    pub fn stop(&self) -> Result {
        let mut started = self.started.lock();
        if !*started {
            return Result::SUCCESS;
        }
        let stopped = self.transport.stop();
        if !self.transport.is_running() {
            *started = false;
        }
        stopped
    }

    /// Claims the handler of a service id for one callback.
    fn claim(&self, service_id: u16) -> Option<Flight<'_>> {
        let mut slots = self.slots.lock();
        let index =
            slots.iter().position(|slot| slot.serves(service_id) && slot.handler.is_some())?;
        self.claim_slot(&mut slots[index], index)
    }

    /// Claims the handler in a slot, if it still serves `service_id`.
    fn claim_at(&self, index: usize, service_id: u16) -> Option<Flight<'_>> {
        let mut slots = self.slots.lock();
        let slot = slots.get_mut(index).filter(|slot| slot.serves(service_id))?;
        self.claim_slot(slot, index)
    }

    fn claim_slot(&self, slot: &mut Slot, index: usize) -> Option<Flight<'_>> {
        let handler = slot.handler.clone()?;
        slot.in_flight += 1;
        Some(Flight { demux: self, handler, index })
    }

    // Invoked once per registered handler.
    fn broadcast(&self, callback: impl Fn(&dyn ITransportListener)) {
        // Record who is registered, then claim one handler as its callback starts. A
        // callback can unregister a later service before that service is claimed.
        let mut targets = [(0_usize, 0_u16); MAX_DEMUX_SERVICES];
        let mut count = 0;
        for (index, slot) in self.slots.lock().iter().enumerate() {
            if slot.occupied && slot.handler.is_some() {
                targets[count] = (index, slot.service_id);
                count += 1;
            }
        }
        for (index, service_id) in &targets[..count] {
            if let Some(flight) = self.claim_at(*index, *service_id) {
                callback(flight.handler.as_ref());
            }
        }
    }

    fn release_flight(&self, index: usize) {
        let mut slots = self.slots.lock();
        if let Some(slot) = slots.get_mut(index).filter(|slot| slot.in_flight > 0) {
            slot.in_flight -= 1;
            self.drained.notify_all();
        }
    }
}

impl Drop for ServiceDemux {
    fn drop(&mut self) {
        let _ = self.stop();
    }
}

impl ITransportListener for ServiceDemux {
    fn on_message_received(&self, message: MessagePtr, sender: &Endpoint) {
        self.on_message_received_with_destination(&message, sender, &Endpoint::unresolved());
    }

    fn on_message_received_with_destination(
        &self,
        message: &MessagePtr,
        sender: &Endpoint,
        destination: &Endpoint,
    ) {
        if let Some(flight) = self.claim(message.get_service_id()) {
            flight.handler.on_message_received_with_destination(message, sender, destination);
        }
    }

    fn on_connection_lost(&self, endpoint: &Endpoint) {
        self.broadcast(|handler| handler.on_connection_lost(endpoint));
    }

    fn on_connection_established(&self, endpoint: &Endpoint) {
        self.broadcast(|handler| handler.on_connection_established(endpoint));
    }

    fn on_error(&self, error: Result) {
        self.broadcast(|handler| handler.on_error(error));
    }

    fn on_message_rejected(&self, info: &MessageRejectionInfo) {
        if !info.has_message_id {
            return;
        }
        if let Some(flight) = self.claim(info.message_id.service_id) {
            flight.handler.on_message_rejected(info);
        }
    }
}
