// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0
//
// Ported from include/transport/event_driven_tcp_transport.h and
// src/transport/event_driven_tcp_transport.cpp, Copyright (c) 2025 Vinicius Tadeu Zein.

//! The TCP transport over an integrator's socket, ported from
//! `transport/event_driven_tcp_transport.h` and
//! `src/transport/event_driven_tcp_transport.cpp`.

use alloc::collections::VecDeque;
use alloc::sync::Arc;
use core::sync::atomic::{AtomicBool, Ordering};

use opensomeip_common::Result;
use opensomeip_e2e::{E2EReceiveStatus, E2EReceiveTable, receive_if_e2e_protected};
use opensomeip_platform::buffer_pool::ByteBuffer;
use opensomeip_platform::thread::Locked;
use opensomeip_someip::{Message, MessagePtr};

use crate::endpoint::{Endpoint, TransportProtocol};
use crate::message_rejection::{
    MessageRejectionInfo, MessageRejectionStage, fill_rejection_ids,
    fill_rejection_ids_from_message,
};
use crate::tcp_socket_adapter::ITcpSocketAdapter;
use crate::tcp_transport::TcpTransport;
use crate::transport::{ITransport, ITransportListenerPtr};

/// Configuration for event-driven TCP transport (stream reassembly limits).
#[derive(Clone, Debug)]
pub struct EventDrivenTcpTransportConfig {
    /// The most bytes kept while a frame is incomplete.
    ///
    /// Raise this to accept a SOME/IP Length above the historical 65535 ceiling.
    /// The parser's frame limit is this buffer, not a second cap.
    pub max_receive_buffer: usize,
    /// Filled before the transport is constructed. Default layout only.
    pub e2e_receive: E2EReceiveTable,
}

impl Default for EventDrivenTcpTransportConfig {
    fn default() -> Self {
        Self { max_receive_buffer: 65536, e2e_receive: E2EReceiveTable::new() }
    }
}

const SOMEIP_HEADER_SIZE: usize = 16;
const MAX_MESSAGE_SIZE: usize = 65535;

#[allow(non_camel_case_types, clippy::upper_case_acronyms)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ParseOutcome {
    NEED_MORE,
    CONTROL_FRAME,
    REJECTED,
    MESSAGE,
}

/// What the C++ `queue_mutex_` guards.
struct Stream {
    receive_buffer: ByteBuffer,
    message_queue: VecDeque<(MessagePtr, Endpoint)>,
    connection_remote: Endpoint,
    fail_next_allocations: usize,
}

/// What the adapter's callbacks and the transport's users share.
struct Inner {
    adapter: Arc<dyn ITcpSocketAdapter>,
    config: EventDrivenTcpTransportConfig,
    local_endpoint: Locked<Endpoint>,
    listener: Locked<Option<ITransportListenerPtr>>,
    running: AtomicBool,
    initialized: AtomicBool,
    server_mode: AtomicBool,
    stream: Locked<Stream>,
}

/// ITransport implementation driven by an ITcpSocketAdapter.
///
/// Unlike EventDrivenUdpTransport, TCP requires explicit lifecycle steps that are not
/// part of the ITransport interface. Callers must use the concrete type to call
/// `initialize()`, and optionally `enable_server_mode()` / `try_accept_connection()` for
/// server-side usage, before calling `start()`.
///
/// Receive contract (REQ_TRANSPORT_027/028/029): parse one complete SOME/IP frame under
/// the queue mutex, unlock, then deliver or enqueue (listener XOR queue). Incomplete
/// trailing bytes may remain in the receive buffer. If the reassembly buffer cannot
/// retain those bytes (`max_receive_buffer`), the buffer is discarded and
/// `BUFFER_OVERFLOW` is reported via `on_message_rejected`. A failed message
/// allocation consumes the current complete frame and reports `OUT_OF_MEMORY` via
/// `on_error`; parsing continues so the TCP stream is not stalled with complete
/// unparsed PDUs.
pub struct EventDrivenTcpTransport {
    inner: Arc<Inner>,
}

impl EventDrivenTcpTransport {
    /// A transport over `adapter`.
    pub fn new(
        adapter: Arc<dyn ITcpSocketAdapter>,
        config: &EventDrivenTcpTransportConfig,
    ) -> Self {
        Self {
            inner: Arc::new(Inner {
                adapter,
                config: config.clone(),
                local_endpoint: Locked::new(Endpoint::unresolved()),
                listener: Locked::new(None),
                running: AtomicBool::new(false),
                initialized: AtomicBool::new(false),
                server_mode: AtomicBool::new(false),
                stream: Locked::new(Stream {
                    receive_buffer: ByteBuffer::new(),
                    message_queue: VecDeque::new(),
                    connection_remote: Endpoint::unresolved(),
                    fail_next_allocations: 0,
                }),
            }),
        }
    }

    /// Concrete-type-only: bind the adapter to a local endpoint.
    #[must_use]
    pub fn initialize(&self, local_endpoint: &Endpoint) -> Result {
        let inner = &self.inner;
        if inner.initialized.load(Ordering::Acquire) {
            return Result::INVALID_STATE;
        }
        let endpoint = Endpoint::with_protocol(
            local_endpoint.get_address(),
            local_endpoint.get_port(),
            TransportProtocol::TCP,
        );
        *inner.local_endpoint.lock() = endpoint.clone();
        let result = inner.adapter.open(&endpoint);
        if result != Result::SUCCESS {
            return result;
        }
        *inner.local_endpoint.lock() = inner.adapter.get_local_endpoint();
        inner.initialized.store(true, Ordering::Release);
        Result::SUCCESS
    }

    /// Concrete-type-only: switch to server mode after `initialize()`. The C++ default
    /// backlog is 5.
    #[must_use]
    pub fn enable_server_mode(&self, backlog: i32) -> Result {
        if !self.inner.initialized.load(Ordering::Acquire) {
            return Result::NOT_INITIALIZED;
        }
        let result = self.inner.adapter.listen(backlog);
        if result != Result::SUCCESS {
            return result;
        }
        self.inner.server_mode.store(true, Ordering::Release);
        Result::SUCCESS
    }

    /// Concrete-type-only: non-blocking accept (server mode): the peer, or why none was
    /// accepted. Adapter invokes connected/disconnected callbacks on completion.
    pub fn try_accept_connection(&self) -> core::result::Result<Endpoint, Result> {
        if !self.inner.server_mode.load(Ordering::Acquire) {
            return Err(Result::INVALID_STATE);
        }
        if !self.inner.running.load(Ordering::Acquire) {
            return Err(Result::INVALID_STATE);
        }
        self.inner.adapter.accept()
    }

    /// Test seam: the next `count` message allocations in the receive path fail. Not
    /// for production use.
    pub fn testing_fail_next_allocations(&self, count: usize) {
        self.inner.stream.lock().fail_next_allocations = count;
    }
}

impl Drop for EventDrivenTcpTransport {
    fn drop(&mut self) {
        let _ = self.stop();
    }
}

impl ITransport for EventDrivenTcpTransport {
    fn send_message(&self, message: &Message, _endpoint: &Endpoint) -> Result {
        if !self.is_connected() {
            return Result::NOT_CONNECTED;
        }
        self.inner.adapter.send(&message.serialize())
    }

    fn receive_message(&self) -> Option<MessagePtr> {
        self.inner.stream.lock().message_queue.pop_front().map(|(message, _)| message)
    }

    fn connect(&self, endpoint: &Endpoint) -> Result {
        let inner = &self.inner;
        if inner.server_mode.load(Ordering::Acquire) {
            return Result::INVALID_STATE;
        }
        if self.is_connected() {
            return Result::SUCCESS;
        }
        if !inner.initialized.load(Ordering::Acquire) {
            return Result::NOT_INITIALIZED;
        }
        if !inner.running.load(Ordering::Acquire) {
            return Result::INVALID_STATE;
        }
        inner.adapter.connect(endpoint)
    }

    fn disconnect(&self) -> Result {
        let inner = &self.inner;
        if !inner.adapter.is_connected() && !inner.initialized.load(Ordering::Acquire) {
            return Result::SUCCESS;
        }
        inner.adapter.close();
        inner.stream.lock().receive_buffer.clear();
        inner.initialized.store(false, Ordering::Release);
        Result::SUCCESS
    }

    fn is_connected(&self) -> bool {
        self.inner.adapter.is_connected()
    }

    fn get_local_endpoint(&self) -> Endpoint {
        if self.inner.initialized.load(Ordering::Acquire) {
            return self.inner.adapter.get_local_endpoint();
        }
        self.inner.local_endpoint.lock().clone()
    }

    fn set_listener(&self, listener: Option<ITransportListenerPtr>) {
        let _previous = core::mem::replace(&mut *self.inner.listener.lock(), listener);
    }

    fn start(&self) -> Result {
        let inner = &self.inner;
        if !inner.initialized.load(Ordering::Acquire) {
            return Result::NOT_INITIALIZED;
        }
        if inner.running.load(Ordering::Acquire) {
            return Result::SUCCESS;
        }
        let receiver = Arc::clone(inner);
        inner
            .adapter
            .set_receive_callback(Some(Arc::new(move |data| receiver.on_adapter_receive(data))));
        let receiver = Arc::clone(inner);
        inner.adapter.set_connected_callback(Some(Arc::new(move |remote| {
            receiver.on_adapter_connected(remote)
        })));
        let receiver = Arc::clone(inner);
        inner
            .adapter
            .set_disconnected_callback(Some(Arc::new(move || receiver.on_adapter_disconnected())));
        inner.running.store(true, Ordering::Release);
        Result::SUCCESS
    }

    fn stop(&self) -> Result {
        let inner = &self.inner;
        inner.running.store(false, Ordering::Release);
        inner.adapter.set_receive_callback(None);
        inner.adapter.set_connected_callback(None);
        inner.adapter.set_disconnected_callback(None);
        inner.adapter.close();
        inner.initialized.store(false, Ordering::Release);
        inner.server_mode.store(false, Ordering::Release);
        let mut stream = inner.stream.lock();
        stream.receive_buffer.clear();
        stream.message_queue.clear();
        Result::SUCCESS
    }

    fn is_running(&self) -> bool {
        self.inner.running.load(Ordering::Acquire)
    }
}

impl Inner {
    fn listener(&self) -> Option<ITransportListenerPtr> {
        self.listener.lock().clone()
    }

    /// Implements REQ_TRANSPORT_024, REQ_TRANSPORT_027.
    fn deliver_or_enqueue(&self, message: MessagePtr, sender: &Endpoint) {
        match self.listener() {
            Some(cb) => cb.on_message_received(message, sender),
            None => self.stream.lock().message_queue.push_back((message, sender.clone())),
        }
    }

    /// Implements REQ_TRANSPORT_024, REQ_TRANSPORT_027, REQ_TRANSPORT_028,
    /// REQ_TRANSPORT_029, REQ_TRANSPORT_026, REQ_PAL_MEM_EXHAUST_E01.
    fn on_adapter_receive(&self, data: &ByteBuffer) {
        if !self.running.load(Ordering::Acquire) || !self.initialized.load(Ordering::Acquire) {
            return;
        }
        self.stream.lock().receive_buffer.extend_from_slice(data);

        loop {
            let mut message = None;
            let mut rejection = Result::SUCCESS;
            let mut stage = MessageRejectionStage::DESERIALIZE;
            let mut header_prefix = [0_u8; 12];
            let prefix_len;
            let outcome;
            let sender_ep;
            {
                let mut stream = self.stream.lock();
                if stream.receive_buffer.is_empty() {
                    break;
                }
                prefix_len = header_prefix.len().min(stream.receive_buffer.len());
                header_prefix[..prefix_len].copy_from_slice(&stream.receive_buffer[..prefix_len]);
                outcome =
                    self.parse_next_message(&mut stream, &mut message, &mut rejection, &mut stage);
                sender_ep = stream.connection_remote.clone();
            }

            match outcome {
                ParseOutcome::NEED_MORE => break,
                ParseOutcome::CONTROL_FRAME => {}
                ParseOutcome::REJECTED => {
                    if rejection == Result::OUT_OF_MEMORY {
                        if let Some(cb) = self.listener() {
                            cb.on_error(Result::OUT_OF_MEMORY);
                        }
                        continue;
                    }
                    let mut info = MessageRejectionInfo {
                        sender: sender_ep,
                        result: rejection,
                        stage,
                        ..Default::default()
                    };
                    match &message {
                        Some(message) => {
                            fill_rejection_ids_from_message(&mut info, message, SOMEIP_HEADER_SIZE);
                        }
                        None => fill_rejection_ids(&mut info, &header_prefix[..prefix_len]),
                    }
                    // Implements REQ_TRANSPORT_026, REQ_TRANSPORT_028.
                    if let Some(cb) = self.listener() {
                        cb.on_message_rejected(&info);
                    }
                }
                ParseOutcome::MESSAGE => {
                    if let Some(message) = message {
                        self.deliver_or_enqueue(message, &sender_ep);
                    }
                }
            }
        }
    }

    fn on_adapter_connected(&self, remote: &Endpoint) {
        if !self.running.load(Ordering::Acquire) {
            return;
        }
        self.stream.lock().connection_remote = remote.clone();
        if let Some(cb) = self.listener() {
            cb.on_connection_established(remote);
        }
    }

    fn on_adapter_disconnected(&self) {
        if !self.running.load(Ordering::Acquire) {
            return;
        }
        let lost = {
            let mut stream = self.stream.lock();
            stream.receive_buffer.clear();
            stream.connection_remote.clone()
        };
        if let Some(cb) = self.listener() {
            cb.on_connection_lost(&lost);
        }
    }

    fn parse_next_message(
        &self,
        stream: &mut Stream,
        message: &mut Option<MessagePtr>,
        rejection: &mut Result,
        stage: &mut MessageRejectionStage,
    ) -> ParseOutcome {
        let max_receive_buffer = self.config.max_receive_buffer;
        let buffer = &mut stream.receive_buffer;
        let frame_length = |buffer: &[u8], at: usize| {
            u32::from_be_bytes([buffer[at + 4], buffer[at + 5], buffer[at + 6], buffer[at + 7]])
                as usize
        };
        let valid_length = |length: usize| (8..=MAX_MESSAGE_SIZE).contains(&length);

        *rejection = Result::SUCCESS;
        *stage = MessageRejectionStage::TCP_FRAMING;
        *message = None;

        loop {
            if buffer.len() < SOMEIP_HEADER_SIZE {
                // Retain only an incomplete trailer. If it already exceeds the
                // configured reassembly limit, discard and signal (REQ_TRANSPORT_028).
                if buffer.len() > max_receive_buffer {
                    buffer.clear();
                    *rejection = Result::BUFFER_OVERFLOW;
                    return ParseOutcome::REJECTED;
                }
                return ParseOutcome::NEED_MORE;
            }

            // Implements REQ_TRANSPORT_020, REQ_TRANSPORT_025.
            if TcpTransport::is_magic_cookie(buffer, 0) {
                buffer.drain(..SOMEIP_HEADER_SIZE);
                return ParseOutcome::CONTROL_FRAME;
            }

            let message_length = frame_length(buffer, 0);

            // Length may exceed the historical 65535 ceiling when it still fits in
            // max_receive_buffer. Only an impossible length (below 8, or not
            // representable as a size) is a framing error and is resynchronized.
            let length_unrepresentable = message_length > usize::MAX - 8;
            if message_length < 8 || length_unrepresentable {
                // Resynchronise on the next Magic Cookie or header with a plausible
                // Length, if the buffer holds one.
                let found_valid_header = (1..)
                    .take_while(|search_start| search_start + SOMEIP_HEADER_SIZE <= buffer.len())
                    .find(|search_start| {
                        TcpTransport::is_magic_cookie(buffer, *search_start)
                            || valid_length(frame_length(buffer, *search_start))
                    });
                let Some(search_start) = found_valid_header else {
                    buffer.clear();
                    *rejection = Result::MALFORMED_MESSAGE;
                    return ParseOutcome::REJECTED;
                };
                buffer.drain(..search_start);
                continue;
            }

            // Cannot wrap: an unrepresentable length was resynchronized above.
            let total_message_size = 8 + message_length;

            if total_message_size > max_receive_buffer {
                buffer.clear();
                *rejection = Result::BUFFER_OVERFLOW;
                return ParseOutcome::REJECTED;
            }

            if buffer.len() < total_message_size {
                if buffer.len() > max_receive_buffer {
                    buffer.clear();
                    *rejection = Result::BUFFER_OVERFLOW;
                    return ParseOutcome::REJECTED;
                }
                return ParseOutcome::NEED_MORE;
            }

            let message_data: ByteBuffer = buffer.drain(..total_message_size).collect();

            if stream.fail_next_allocations > 0 {
                stream.fail_next_allocations -= 1;
                *rejection = Result::OUT_OF_MEMORY;
                return ParseOutcome::REJECTED;
            }

            let mut parsed = Message::new();
            let e2e_outcome =
                receive_if_e2e_protected(&self.config.e2e_receive, &message_data, &mut parsed);
            let outcome = if e2e_outcome.status == E2EReceiveStatus::REJECTED {
                *rejection = e2e_outcome.result;
                *stage = if e2e_outcome.integrity_failure {
                    MessageRejectionStage::E2E_INTEGRITY
                } else {
                    MessageRejectionStage::DESERIALIZE
                };
                ParseOutcome::REJECTED
            } else if e2e_outcome.status == E2EReceiveStatus::NOT_CONFIGURED
                && !parsed.deserialize(&message_data, false)
            {
                *rejection = Result::MALFORMED_MESSAGE;
                *stage = MessageRejectionStage::DESERIALIZE;
                ParseOutcome::REJECTED
            } else {
                ParseOutcome::MESSAGE
            };
            *message = Some(Arc::new(parsed));
            return outcome;
        }
    }
}
