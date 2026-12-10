// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0
//
// Ported from include/rpc/rpc_server.h, src/rpc/rpc_server.cpp and
// src/common/callback_storage.h, Copyright (c) 2025 Vinicius Tadeu Zein.

//! The RPC server, ported from `rpc/rpc_server.h` and `src/rpc/rpc_server.cpp`.

use alloc::collections::BTreeMap;
use alloc::sync::Arc;
use core::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use core::time::Duration;

use opensomeip_common::Result;
use opensomeip_platform::buffer_pool::ByteBuffer;
use opensomeip_platform::containers::Vector;
use opensomeip_platform::thread::Locked;
use opensomeip_someip::{Message, MessageId, MessagePtr, MessageType, ReturnCode};
use opensomeip_transport::{
    Endpoint, ITransportListener, ITransportListenerPtr, ITransportPtr, MessageRejectionInfo,
    ServiceDemux, TransportSession,
};

use crate::MessageRejectionHandler;
use crate::rpc_types::{MethodId, MethodSemantics, RpcResult};

/// Method handler function type.
///
/// Function signature for handling RPC method calls on the server side. It is called
/// with the client id, the session id, the method's input parameters and the buffer for
/// its output parameters, and returns the result.
pub type MethodHandler =
    Arc<dyn Fn(u16, u16, &ByteBuffer, &mut ByteBuffer) -> RpcResult + Send + Sync>;

/// Statistics about handled RPC calls.
#[allow(missing_docs)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Statistics {
    pub total_calls_received: u32,
    pub successful_calls: u32,
    pub failed_calls: u32,
    pub method_not_found_errors: u32,
    pub average_processing_time: Duration,
}

/// SOME/IP RPC Server Interface.
///
/// This interface allows applications to register method handlers and respond to
/// incoming RPC method calls from clients.
pub struct RpcServer {
    inner: Arc<RpcServerImpl>,
}

impl RpcServer {
    /// A server with a UDP transport of its own.
    ///
    /// `interface_version` is the service major (0x01 in the C++ default);
    /// `bind_endpoint` is the local bind address (`127.0.0.1:30501`, not the SD port,
    /// in the C++ default). An endpoint that is not valid gives `INVALID_ARGUMENT`,
    /// where the C++ constructor throws.
    pub fn new(
        service_id: u16,
        interface_version: u8,
        bind_endpoint: &Endpoint,
    ) -> core::result::Result<Self, Result> {
        Ok(Self::build(service_id, interface_version, TransportSession::new(bind_endpoint)?, None))
    }

    /// Borrow an exclusive, stopped transport instead of creating UDP.
    ///
    /// The server manages start/stop. The supplied backend controls its bind endpoint;
    /// no default port is imposed.
    pub fn with_transport(
        service_id: u16,
        transport: ITransportPtr,
        interface_version: u8,
    ) -> Self {
        Self::build(service_id, interface_version, TransportSession::borrowed(transport), None)
    }

    /// Register this service on a shared socket.
    ///
    /// The demux borrows one UdpTransport or TcpTransport and is its listener.
    /// `initialize()` registers `service_id` and does not start or stop the transport.
    /// A second server with a different service id is added beside this one. A second
    /// server with the same service id fails `initialize()` and leaves the first
    /// registration in place. Two instances of one service id need two demuxes on two
    /// ports.
    ///
    /// `shutdown()` removes only this service id. Call it, and do not drop this server,
    /// from a transport callback.
    pub fn with_demux(service_id: u16, demux: Arc<ServiceDemux>, interface_version: u8) -> Self {
        let transport_session = TransportSession::borrowed(demux.transport().clone());
        Self::build(service_id, interface_version, transport_session, Some(demux))
    }

    fn build(
        service_id: u16,
        interface_version: u8,
        transport_session: TransportSession,
        demux: Option<Arc<ServiceDemux>>,
    ) -> Self {
        Self {
            inner: Arc::new(RpcServerImpl {
                service_id,
                interface_version,
                transport_session,
                demux,
                registration_result: AtomicU8::new(Result::SUCCESS as u8),
                methods: Locked::new(Methods::default()),
                lifecycle: Locked::new(()),
                running: AtomicBool::new(false),
                rejection_handler: Locked::new(None),
            }),
        }
    }

    /// Initialize the RPC server. Returns true on success, false on failure.
    ///
    /// Serialized with `shutdown()`. Method registration before initialization is
    /// allowed. Do not call lifecycle operations from method or transport callbacks.
    pub fn initialize(&self) -> bool {
        let inner = &self.inner;
        let _lifecycle = inner.lifecycle.lock();
        if inner.running() {
            return true;
        }

        let listener: ITransportListenerPtr = inner.clone();
        if let Some(demux) = &inner.demux {
            let registered = demux.register_service(inner.service_id, listener);
            inner.registration_result.store(registered as u8, Ordering::Release);
            if registered != Result::SUCCESS {
                return false;
            }
            inner.running.store(true, Ordering::Release);
            return true;
        }

        if inner.transport_session.start(listener) != Result::SUCCESS {
            return false;
        }

        inner.running.store(true, Ordering::Release);
        true
    }

    /// Shutdown the RPC server.
    ///
    /// Serialized with `initialize()` and other `shutdown()` calls through complete
    /// cleanup. Registration is rejected during teardown and allowed again after it
    /// finishes. Must not be called from method or transport callbacks: stopping the
    /// transport waits for callbacks to finish.
    pub fn shutdown(&self) {
        self.inner.shutdown();
    }

    /// Result of the last transport start/stop (including failed-start cleanup):
    /// `SUCCESS` initially, otherwise the last lifecycle outcome; not a receive error.
    pub fn get_transport_result(&self) -> Result {
        let inner = &self.inner;
        if inner.demux.is_some() {
            return Result::from_u8(inner.registration_result.load(Ordering::Acquire))
                .unwrap_or(Result::UNKNOWN_ERROR);
        }
        inner.transport_session.result()
    }

    /// Register a method handler. Returns true if registered successfully, false if
    /// the method already exists.
    pub fn register_method(
        &self,
        method_id: MethodId,
        handler: MethodHandler,
        semantics: MethodSemantics,
    ) -> bool {
        let mut methods = self.inner.methods.lock();
        // Registration before initialize() is supported; registration during teardown
        // is not.
        if methods.shutting_down || methods.handlers.contains_key(&method_id) {
            return false;
        }
        methods.handlers.insert(method_id, RegisteredMethod { handler, semantics });
        true
    }

    /// Unregister a method handler. Returns true if unregistered, false if the method
    /// is not found.
    pub fn unregister_method(&self, method_id: MethodId) -> bool {
        let removed = self.inner.methods.lock().handlers.remove(&method_id);
        removed.is_some()
    }

    /// Check if method is registered.
    pub fn is_method_registered(&self, method_id: MethodId) -> bool {
        self.inner.methods.lock().handlers.contains_key(&method_id)
    }

    /// Get registered method IDs.
    pub fn get_registered_methods(&self) -> Vector<MethodId> {
        self.inner.methods.lock().handlers.keys().copied().collect()
    }

    /// Local bind endpoint (port is assigned after initialize when using 0).
    pub fn get_local_endpoint(&self) -> Endpoint {
        self.inner.transport_session.get().get_local_endpoint()
    }

    /// Check if server is initialized and ready to handle RPC calls.
    pub fn is_ready(&self) -> bool {
        self.inner.running() && self.inner.transport_session.get().is_connected()
    }

    /// Observe structural rejections of incoming messages; `None` for no handler.
    ///
    /// Invoked on the transport receive thread. Does not send a SOME/IP error response.
    ///
    /// Implements REQ_TRANSPORT_026.
    pub fn set_message_rejection_handler(&self, handler: Option<MessageRejectionHandler>) {
        let _previous = core::mem::replace(&mut *self.inner.rejection_handler.lock(), handler);
    }

    /// Get server statistics. As in the C++, they are not tracked yet.
    pub fn get_statistics(&self) -> Statistics {
        Statistics::default()
    }
}

impl Drop for RpcServer {
    fn drop(&mut self) {
        self.inner.shutdown();
    }
}

#[derive(Clone)]
struct RegisteredMethod {
    handler: MethodHandler,
    semantics: MethodSemantics,
}

/// What `methods_mutex_` guards in the C++.
#[derive(Default)]
struct Methods {
    handlers: BTreeMap<MethodId, RegisteredMethod>,
    shutting_down: bool,
}

/// RPC Server implementation.
///
/// Implements REQ_ARCH_001, REQ_ARCH_002. Satisfies feat_req_someip_710,
/// feat_req_someip_711, feat_req_someip_712, feat_req_someip_92.
struct RpcServerImpl {
    service_id: u16,
    interface_version: u8,
    transport_session: TransportSession,
    demux: Option<Arc<ServiceDemux>>,
    registration_result: AtomicU8,
    methods: Locked<Methods>,
    lifecycle: Locked<()>,
    running: AtomicBool,
    rejection_handler: Locked<Option<MessageRejectionHandler>>,
}

impl RpcServerImpl {
    fn running(&self) -> bool {
        self.running.load(Ordering::Acquire)
    }

    fn shutdown(&self) {
        let _lifecycle = self.lifecycle.lock();
        self.methods.lock().shutting_down = true;

        if let Some(demux) = &self.demux {
            if self.running.swap(false, Ordering::AcqRel) {
                let _ = demux.unregister_service(self.service_id);
            }
            self.release_handlers();
        } else if !self.running() {
            self.transport_session.stop();
        } else {
            self.running.store(false, Ordering::Release);
            self.transport_session.stop();
            self.release_handlers();
        }

        self.methods.lock().shutting_down = false;
    }

    /// Releases the handlers one at a time, each dropped with the lock released, since
    /// what a handler captured may take the lock again when it is dropped. This is
    /// `release_entries` of `src/common/callback_storage.h`.
    fn release_handlers(&self) {
        let mut remaining = self.methods.lock().handlers.len();
        while remaining > 0 {
            remaining -= 1;
            let released = self.methods.lock().handlers.pop_first();
            if released.is_none() {
                return;
            }
        }
    }

    fn message_expects_response(message_type: MessageType) -> bool {
        message_type == MessageType::REQUEST || message_type == MessageType::TP_REQUEST
    }

    fn is_no_return(message_type: MessageType) -> bool {
        message_type == MessageType::REQUEST_NO_RETURN
            || message_type == MessageType::TP_REQUEST_NO_RETURN
    }

    /// Implements REQ_MSG_115, REQ_MSG_117, REQ_MSG_117_E01.
    fn send_success_response(
        &self,
        request: &Message,
        sender: &Endpoint,
        return_values: ByteBuffer,
    ) {
        let mut response = Message::with_ids(
            MessageId::new(request.get_service_id(), request.get_method_id()),
            request.get_request_id(),
            MessageType::RESPONSE,
            ReturnCode::E_OK,
        );
        response.set_interface_version(self.interface_version);
        response.set_payload(return_values);
        // A send failure is ignored, as in the C++.
        let _ = self.transport_session.get().send_message(&response, sender);
    }

    /// Implements REQ_MSG_042, REQ_MSG_115, REQ_MSG_117, REQ_MSG_117_E01, REQ_MSG_129.
    fn send_error_response(&self, request: &Message, sender: &Endpoint, error_code: ReturnCode) {
        let mut response = Message::with_ids(
            MessageId::new(request.get_service_id(), request.get_method_id()),
            request.get_request_id(),
            MessageType::ERROR,
            error_code,
        );
        response.set_interface_version(request.get_interface_version());
        // A send failure is ignored, as in the C++.
        let _ = self.transport_session.get().send_message(&response, sender);
    }

    fn map_rpc_result_to_return_code(result: RpcResult) -> ReturnCode {
        match result {
            RpcResult::SUCCESS => ReturnCode::E_OK,
            RpcResult::INVALID_PARAMETERS => ReturnCode::E_MALFORMED_MESSAGE,
            RpcResult::METHOD_NOT_FOUND => ReturnCode::E_UNKNOWN_METHOD,
            RpcResult::SERVICE_NOT_AVAILABLE => ReturnCode::E_NOT_REACHABLE,
            RpcResult::TIMEOUT => ReturnCode::E_TIMEOUT,
            _ => ReturnCode::E_NOT_OK,
        }
    }
}

impl ITransportListener for RpcServerImpl {
    /// Implements REQ_MSG_042, REQ_MSG_052, REQ_MSG_111, REQ_MSG_116, REQ_MSG_127,
    /// REQ_MSG_128, REQ_MSG_130, REQ_MSG_132A, REQ_MSG_133C, REQ_MSG_134,
    /// REQ_COMPAT_003.
    fn on_message_received(&self, message: MessagePtr, sender: &Endpoint) {
        // Check if this is for our service and is a request
        if message.get_service_id() != self.service_id || !message.is_request() {
            return;
        }

        let message_type = message.get_message_type();
        let expects_response = Self::message_expects_response(message_type);

        // Find method handler (needed before message-type/interface-version checks
        // because semantics are a per-method property).
        let registered = self.methods.lock().handlers.get(&message.get_method_id()).cloned();
        let Some(registered) = registered else {
            if expects_response {
                self.send_error_response(&message, sender, ReturnCode::E_UNKNOWN_METHOD);
            }
            return;
        };

        let fire_and_forget = registered.semantics == MethodSemantics::FIRE_AND_FORGET;

        // Per feat_req_someip_721 / feat_req_someip_718 the check order is:
        //   Message Type -> Interface Version -> Method (already resolved above).
        // E_WRONG_MESSAGE_TYPE (0x0a) takes precedence over E_WRONG_INTERFACE_VERSION
        // (0x08).
        if expects_response && fire_and_forget {
            self.send_error_response(&message, sender, ReturnCode::E_WRONG_MESSAGE_TYPE);
            return;
        }
        if Self::is_no_return(message_type) && !fire_and_forget {
            // Client does not wait; do not run the request/response handler.
            return;
        }

        // Interface Version is the service major; mismatch is an RPC error, not a
        // header drop.
        if message.get_interface_version() != self.interface_version {
            if expects_response {
                self.send_error_response(&message, sender, ReturnCode::E_WRONG_INTERFACE_VERSION);
            }
            return;
        }

        // Process the method call
        let mut output_params = ByteBuffer::new();
        let result = (registered.handler)(
            message.get_client_id(),
            message.get_session_id(),
            message.get_payload(),
            &mut output_params,
        );

        if !expects_response {
            return;
        }

        // Send response
        if result == RpcResult::SUCCESS {
            self.send_success_response(&message, sender, output_params);
        } else {
            self.send_error_response(&message, sender, Self::map_rpc_result_to_return_code(result));
        }
    }

    fn on_connection_lost(&self, _endpoint: &Endpoint) {
        // TODO: Handle connection loss
    }

    fn on_connection_established(&self, _endpoint: &Endpoint) {
        // TODO: Handle connection establishment
    }

    fn on_error(&self, _error: Result) {
        // TODO: Handle transport errors
    }

    /// Implements REQ_TRANSPORT_026.
    fn on_message_rejected(&self, info: &MessageRejectionInfo) {
        let handler = self.rejection_handler.lock().clone();
        if let Some(handler) = handler {
            handler(info);
        }
    }
}
