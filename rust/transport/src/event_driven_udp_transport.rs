// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0
//
// Ported from include/transport/event_driven_udp_transport.h and
// src/transport/event_driven_udp_transport.cpp, Copyright (c) 2025 Vinicius Tadeu Zein.

//! The UDP transport over an integrator's socket, ported from
//! `transport/event_driven_udp_transport.h` and
//! `src/transport/event_driven_udp_transport.cpp`.

use alloc::collections::VecDeque;
use alloc::sync::Arc;
use core::sync::atomic::{AtomicBool, Ordering};

use opensomeip_common::Result;
use opensomeip_e2e::{E2EReceiveStatus, E2EReceiveTable, receive_if_e2e_protected};
use opensomeip_platform::buffer_pool::ByteBuffer;
use opensomeip_platform::containers::String;
use opensomeip_platform::thread::Locked;
use opensomeip_someip::{Message, MessagePtr};

use crate::endpoint::{Endpoint, TransportProtocol};
use crate::message_rejection::{
    MessageRejectionInfo, MessageRejectionStage, fill_rejection_ids,
    fill_rejection_ids_from_message,
};
use crate::multicast_transport::IMulticastTransport;
use crate::transport::{ITransport, ITransportListenerPtr};
use crate::udp_socket_adapter::IUdpSocketAdapter;

/// Configuration for event-driven UDP transport.
#[derive(Clone, Debug)]
pub struct EventDrivenUdpTransportConfig {
    /// The interface multicast groups are joined on. Empty uses the stack default.
    pub multicast_interface: String,
    /// Serialized SOME/IP message budget: 16-byte header + 1400-byte payload. This
    /// transport does not segment; a larger message is rejected.
    pub max_message_size: usize,
    /// Filled before the transport is constructed. Default layout only.
    pub e2e_receive: E2EReceiveTable,
}

impl Default for EventDrivenUdpTransportConfig {
    fn default() -> Self {
        Self {
            multicast_interface: String::new(),
            max_message_size: 1416,
            e2e_receive: E2EReceiveTable::new(),
        }
    }
}

const MAX_UDP_PAYLOAD: usize = 65507;

/// What the adapter's callback and the transport's users share.
struct Inner {
    adapter: Arc<dyn IUdpSocketAdapter>,
    local_endpoint: Locked<Endpoint>,
    config: EventDrivenUdpTransportConfig,
    running: AtomicBool,
    opened: AtomicBool,
    listener: Locked<Option<ITransportListenerPtr>>,
    receive_queue: Locked<VecDeque<MessagePtr>>,
}

/// ITransport implementation driven by an IUdpSocketAdapter.
pub struct EventDrivenUdpTransport {
    inner: Arc<Inner>,
}

impl EventDrivenUdpTransport {
    /// A transport over `adapter` that will bind to `local_endpoint`.
    ///
    /// Fails with `INVALID_ARGUMENT` for an endpoint that is not valid, where the C++
    /// throws `std::invalid_argument`. The C++ `is_valid()`, for builds without
    /// exceptions, has nothing left to report here.
    ///
    /// Implements REQ_TRANSPORT_001a, REQ_TRANSPORT_001b, REQ_TRANSPORT_005,
    /// REQ_TRANSPORT_011.
    pub fn new(
        adapter: Arc<dyn IUdpSocketAdapter>,
        local_endpoint: &Endpoint,
        config: &EventDrivenUdpTransportConfig,
    ) -> core::result::Result<Self, Result> {
        if !local_endpoint.is_valid() {
            return Err(Result::INVALID_ARGUMENT);
        }
        Ok(Self {
            inner: Arc::new(Inner {
                adapter,
                local_endpoint: Locked::new(local_endpoint.clone()),
                config: config.clone(),
                running: AtomicBool::new(false),
                opened: AtomicBool::new(false),
                listener: Locked::new(None),
                receive_queue: Locked::new(VecDeque::new()),
            }),
        })
    }

    /// Check whether the transport was constructed with a valid endpoint.
    pub fn is_valid(&self) -> bool {
        self.inner.local_endpoint.lock().is_valid()
    }
}

impl Drop for EventDrivenUdpTransport {
    fn drop(&mut self) {
        let _ = self.stop();
    }
}

impl ITransport for EventDrivenUdpTransport {
    /// Implements REQ_TRANSPORT_001a, REQ_TRANSPORT_005.
    fn send_message(&self, message: &Message, endpoint: &Endpoint) -> Result {
        if !self.is_running() {
            return Result::NOT_CONNECTED;
        }
        if !endpoint.is_valid() {
            return Result::INVALID_ENDPOINT;
        }
        let data = message.serialize();
        if data.len() > MAX_UDP_PAYLOAD {
            return Result::BUFFER_OVERFLOW;
        }
        let max_message_size = self.inner.config.max_message_size;
        if max_message_size > 0 && data.len() > max_message_size {
            return Result::BUFFER_OVERFLOW;
        }
        self.inner.adapter.send(&data, endpoint)
    }

    fn receive_message(&self) -> Option<MessagePtr> {
        self.inner.receive_queue.lock().pop_front()
    }

    /// Implements REQ_TRANSPORT_001b, REQ_TRANSPORT_011.
    fn connect(&self, endpoint: &Endpoint) -> Result {
        if !endpoint.is_valid() {
            return Result::INVALID_ENDPOINT;
        }
        if endpoint.get_protocol() == TransportProtocol::MULTICAST_UDP {
            return self.join_multicast_group(endpoint.get_address());
        }
        Result::SUCCESS
    }

    fn disconnect(&self) -> Result {
        Result::SUCCESS
    }

    fn is_connected(&self) -> bool {
        self.is_running() && self.inner.opened.load(Ordering::Acquire)
    }

    fn get_local_endpoint(&self) -> Endpoint {
        if self.inner.opened.load(Ordering::Acquire) {
            return self.inner.adapter.get_local_endpoint();
        }
        self.inner.local_endpoint.lock().clone()
    }

    fn set_listener(&self, listener: Option<ITransportListenerPtr>) {
        let _previous = core::mem::replace(&mut *self.inner.listener.lock(), listener);
    }

    /// Implements REQ_TRANSPORT_001a, REQ_TRANSPORT_005.
    fn start(&self) -> Result {
        let inner = &self.inner;
        if self.is_running() {
            return Result::SUCCESS;
        }
        let receiver = Arc::clone(inner);
        inner.adapter.set_receive_callback(Some(Arc::new(move |data, sender| {
            receiver.on_adapter_receive(data, sender);
        })));
        let local_endpoint = inner.local_endpoint.lock().clone();
        let result = inner.adapter.open(&local_endpoint);
        if result != Result::SUCCESS {
            inner.adapter.set_receive_callback(None);
            return result;
        }
        *inner.local_endpoint.lock() = inner.adapter.get_local_endpoint();
        inner.opened.store(true, Ordering::Release);
        inner.running.store(true, Ordering::Release);
        Result::SUCCESS
    }

    fn stop(&self) -> Result {
        let inner = &self.inner;
        if !inner.running.load(Ordering::Acquire) {
            return Result::SUCCESS;
        }
        inner.running.store(false, Ordering::Release);
        inner.adapter.set_receive_callback(None);
        inner.adapter.close();
        inner.opened.store(false, Ordering::Release);
        inner.receive_queue.lock().clear();
        Result::SUCCESS
    }

    fn is_running(&self) -> bool {
        self.inner.running.load(Ordering::Acquire)
    }

    fn multicast_transport(&self) -> Option<&dyn IMulticastTransport> {
        Some(self)
    }
}

impl IMulticastTransport for EventDrivenUdpTransport {
    /// Implements REQ_TRANSPORT_001b, REQ_TRANSPORT_011, REQ_TRANSPORT_011_E01.
    fn join_multicast_group(&self, multicast_address: &[u8]) -> Result {
        if !self.inner.opened.load(Ordering::Acquire) {
            return Result::NOT_CONNECTED;
        }
        if !is_multicast_ipv4(multicast_address) {
            return Result::INVALID_ENDPOINT;
        }
        self.inner.adapter.join_multicast(multicast_address, &self.inner.config.multicast_interface)
    }

    /// Implements REQ_TRANSPORT_001b, REQ_TRANSPORT_011, REQ_TRANSPORT_011_E01.
    fn leave_multicast_group(&self, multicast_address: &[u8]) -> Result {
        if !self.inner.opened.load(Ordering::Acquire) {
            return Result::NOT_CONNECTED;
        }
        if !is_multicast_ipv4(multicast_address) {
            return Result::INVALID_ENDPOINT;
        }
        self.inner
            .adapter
            .leave_multicast(multicast_address, &self.inner.config.multicast_interface)
    }
}

impl Inner {
    fn listener(&self) -> Option<ITransportListenerPtr> {
        self.listener.lock().clone()
    }

    /// Implements REQ_TRANSPORT_001a, REQ_TRANSPORT_005, REQ_PAL_MEM_EXHAUST_E01.
    fn on_adapter_receive(&self, data: &ByteBuffer, sender: &Endpoint) {
        if !self.running.load(Ordering::Acquire) {
            return;
        }
        let mut message = Message::new();
        let e2e_outcome = receive_if_e2e_protected(&self.config.e2e_receive, data, &mut message);
        if e2e_outcome.status == E2EReceiveStatus::REJECTED {
            let mut info = MessageRejectionInfo {
                sender: sender.clone(),
                result: e2e_outcome.result,
                stage: if e2e_outcome.integrity_failure {
                    MessageRejectionStage::E2E_INTEGRITY
                } else {
                    MessageRejectionStage::DESERIALIZE
                },
                ..Default::default()
            };
            // try_deserialize can fail before it writes Message IDs. The wire prefix
            // still has them.
            if e2e_outcome.integrity_failure {
                fill_rejection_ids_from_message(&mut info, &message, data.len());
            } else {
                fill_rejection_ids(&mut info, data);
            }
            if let Some(cb) = self.listener() {
                cb.on_message_rejected(&info);
            }
            return;
        }
        if e2e_outcome.status == E2EReceiveStatus::NOT_CONFIGURED
            && !message.deserialize(data, false)
        {
            // Unbound datagrams keep the historical on_error path.
            if let Some(cb) = self.listener() {
                cb.on_error(Result::INVALID_MESSAGE);
            }
            return;
        }
        let message: MessagePtr = Arc::new(message);
        match self.listener() {
            Some(cb) => cb.on_message_received(message, sender),
            None => self.receive_queue.lock().push_back(message),
        }
    }
}

fn is_multicast_ipv4(address: &[u8]) -> bool {
    Endpoint::with_protocol(address, 0, TransportProtocol::MULTICAST_UDP).is_multicast()
}
