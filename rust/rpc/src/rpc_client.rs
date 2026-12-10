// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0
//
// Ported from include/rpc/rpc_client.h and src/rpc/rpc_client.cpp,
// Copyright (c) 2025 Vinicius Tadeu Zein.

//! The RPC client, ported from `rpc/rpc_client.h` and `src/rpc/rpc_client.cpp`.

use alloc::collections::BTreeMap;
use alloc::sync::Arc;
use alloc::vec::Vec;
use core::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use core::time::Duration;

use opensomeip_common::Result;
use opensomeip_core::SessionManager;
use opensomeip_platform::thread::{Locked, this_thread};
use opensomeip_platform::time::steady_now;
use opensomeip_someip::{Message, MessageId, MessagePtr, MessageType, RequestId, ReturnCode};
use opensomeip_transport::{
    Endpoint, ITransportListener, ITransportListenerPtr, ITransportPtr, MessageRejectionInfo,
    TransportSession,
};

use crate::MessageRejectionHandler;
use crate::rpc_types::{
    MethodId, RpcCallHandle, RpcCallback, RpcResponse, RpcResult, RpcSyncResult, RpcTimeout,
};

/// Statistics about RPC calls (success rate, timing, etc.).
#[allow(missing_docs)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Statistics {
    pub total_calls: u32,
    pub successful_calls: u32,
    pub failed_calls: u32,
    pub timeout_calls: u32,
    pub average_response_time: Duration,
}

/// SOME/IP RPC Client Interface.
///
/// This interface provides synchronous and asynchronous RPC method call capabilities.
/// Applications use this interface to invoke methods on remote SOME/IP services.
pub struct RpcClient {
    inner: Arc<RpcClientImpl>,
}

impl RpcClient {
    /// A client with a UDP transport of its own.
    ///
    /// `interface_version` is the service major stamped on outgoing calls (0x01 in the
    /// C++ default); `local_bind` is the local UDP bind endpoint (`0.0.0.0:0`, an
    /// ephemeral port, in the C++ default). An endpoint that is not valid gives
    /// `INVALID_ARGUMENT`, where the C++ constructor throws.
    pub fn new(
        client_id: u16,
        interface_version: u8,
        local_bind: &Endpoint,
    ) -> core::result::Result<Self, Result> {
        Ok(Self::build(client_id, interface_version, TransportSession::new(local_bind)?))
    }

    /// Borrow an exclusive, stopped transport instead of creating UDP.
    ///
    /// The client manages start/stop. Local binding and transport configuration belong
    /// to the supplied backend.
    pub fn with_transport(client_id: u16, transport: ITransportPtr, interface_version: u8) -> Self {
        Self::build(client_id, interface_version, TransportSession::borrowed(transport))
    }

    fn build(client_id: u16, interface_version: u8, transport_session: TransportSession) -> Self {
        Self {
            inner: Arc::new(RpcClientImpl {
                client_id,
                interface_version,
                session_manager: SessionManager::new(),
                transport_session,
                remote_endpoint: Locked::new(None),
                pending: Locked::new(Pending::default()),
                next_call_handle: AtomicU32::new(1),
                running: AtomicBool::new(false),
                rejection_handler: Locked::new(None),
            }),
        }
    }

    /// Initialize the RPC client. Returns true on success, false on failure.
    pub fn initialize(&self) -> bool {
        if self.inner.running() {
            return true;
        }
        let listener: ITransportListenerPtr = self.inner.clone();
        if self.inner.transport_session.start(listener) != Result::SUCCESS {
            return false;
        }
        self.inner.running.store(true, Ordering::Release);
        true
    }

    /// Shutdown the RPC client.
    ///
    /// All pending synchronous calls are completed before application callbacks run.
    /// Every pending application callback is called with `INTERNAL_ERROR`.
    pub fn shutdown(&self) {
        self.inner.shutdown();
    }

    /// Result of the last transport start/stop (including failed-start cleanup):
    /// `SUCCESS` initially, otherwise the last lifecycle outcome; not a receive error.
    pub fn get_transport_result(&self) -> Result {
        self.inner.transport_session.result()
    }

    /// Set the default destination for method calls.
    ///
    /// Must be the offered service endpoint (not the SD multicast/unicast port).
    pub fn set_remote_endpoint(&self, ep: &Endpoint) {
        *self.inner.remote_endpoint.lock() = Some(ep.clone());
    }

    /// Local endpoint after bind (port is assigned when using 0).
    pub fn get_local_endpoint(&self) -> Endpoint {
        self.inner.transport_session.get().get_local_endpoint()
    }

    /// Synchronous RPC method call using the configured remote endpoint.
    ///
    /// Completion and timeout removal are serialized under the pending-call lock; an
    /// already completed response wins over timeout. The response-time budget starts
    /// after the request has been handed to the transport; the reported elapsed time
    /// reflects only the wait for a reply, not the send duration.
    pub fn call_method_sync(
        &self,
        service_id: u16,
        method_id: MethodId,
        parameters: &[u8],
        timeout: &RpcTimeout,
    ) -> RpcSyncResult {
        match self.inner.remote_endpoint() {
            Some(dest) => {
                self.call_method_sync_to(service_id, method_id, parameters, &dest, timeout)
            }
            None => RpcSyncResult {
                result: RpcResult::SERVICE_NOT_AVAILABLE,
                return_values: Vec::new(),
                response_time: Duration::ZERO,
            },
        }
    }

    /// Synchronous RPC method call to an explicit service endpoint.
    pub fn call_method_sync_to(
        &self,
        service_id: u16,
        method_id: MethodId,
        parameters: &[u8],
        server_endpoint: &Endpoint,
        timeout: &RpcTimeout,
    ) -> RpcSyncResult {
        self.inner.call_method_sync(service_id, method_id, parameters, server_endpoint, timeout)
    }

    /// Asynchronous RPC method call using the configured remote endpoint. Returns the
    /// call handle for cancellation, or 0 on failure.
    pub fn call_method_async(
        &self,
        service_id: u16,
        method_id: MethodId,
        parameters: &[u8],
        callback: Option<RpcCallback>,
        timeout: &RpcTimeout,
    ) -> RpcCallHandle {
        match self.inner.remote_endpoint() {
            Some(dest) => self
                .call_method_async_to(service_id, method_id, parameters, callback, &dest, timeout),
            None => 0,
        }
    }

    /// Asynchronous RPC method call to an explicit service endpoint.
    ///
    /// Implements REQ_MSG_114, REQ_MSG_114_E01, REQ_MSG_114_E02, REQ_MSG_118,
    /// REQ_MSG_118_E01, REQ_MSG_120, REQ_MSG_120_E01.
    pub fn call_method_async_to(
        &self,
        service_id: u16,
        method_id: MethodId,
        parameters: &[u8],
        callback: Option<RpcCallback>,
        server_endpoint: &Endpoint,
        _timeout: &RpcTimeout,
    ) -> RpcCallHandle {
        self.inner
            .submit_call(service_id, method_id, parameters, callback, server_endpoint, false)
            .unwrap_or(0)
    }

    /// Fire-and-forget REQUEST_NO_RETURN (message type 0x01).
    ///
    /// Does not allocate a pending-call slot or wait for a response. Return Code on the
    /// wire is E_OK. Interface Version is the configured service major. Returns true if
    /// the datagram was sent.
    ///
    /// Implements REQ_MSG_052.
    pub fn send_request_no_return(
        &self,
        service_id: u16,
        method_id: MethodId,
        params: &[u8],
        dest: &Endpoint,
    ) -> bool {
        let inner = &self.inner;
        if !inner.running() {
            return false;
        }
        let session_id = inner.session_manager.create_session(inner.client_id);
        if session_id == 0 {
            return false;
        }
        let request = inner.request(
            service_id,
            method_id,
            session_id,
            MessageType::REQUEST_NO_RETURN,
            params,
        );
        let sent = inner.transport_session.get().send_message(&request, dest) == Result::SUCCESS;
        inner.session_manager.remove_session(session_id);
        sent
    }

    /// Cancel asynchronous RPC call. Returns true if the call was cancelled, false if
    /// not found or already completed.
    pub fn cancel_call(&self, handle: RpcCallHandle) -> bool {
        let inner = &self.inner;
        let cancelled = {
            let mut pending = inner.pending.lock();
            let Some(call) = pending.calls.remove(&handle) else {
                return false;
            };
            let response = inner.internal_error(&call);
            if call.sync {
                pending.sync_responses.insert(handle, response.clone());
            }
            inner.session_manager.remove_session(call.session_id);
            call.callback.map(|callback| (callback, response))
        };
        if let Some((cancel_cb, cancel_resp)) = cancelled {
            cancel_cb(&cancel_resp);
        }
        true
    }

    /// Check if client is initialized and ready for RPC calls.
    pub fn is_ready(&self) -> bool {
        self.inner.running() && self.inner.transport_session.get().is_connected()
    }

    /// Entries currently stored in this client's session table.
    ///
    /// A completed call removes its session before the call returns to the application.
    /// The count is the number of sessions still held for outstanding calls, not the
    /// number of calls this client has finished.
    pub fn session_count(&self) -> usize {
        self.inner.session_manager.session_count()
    }

    /// Observe structural rejections of incoming messages; `None` for no handler.
    ///
    /// Invoked on the transport receive thread. Does not send a SOME/IP error response.
    ///
    /// Implements REQ_TRANSPORT_026.
    pub fn set_message_rejection_handler(&self, handler: Option<MessageRejectionHandler>) {
        let _previous = core::mem::replace(&mut *self.inner.rejection_handler.lock(), handler);
    }

    /// Get client statistics. As in the C++, they are not tracked yet.
    pub fn get_statistics(&self) -> Statistics {
        Statistics::default()
    }
}

impl Drop for RpcClient {
    fn drop(&mut self) {
        self.inner.shutdown();
    }
}

struct PendingCall {
    service_id: u16,
    method_id: MethodId,
    session_id: u16,
    callback: Option<RpcCallback>,
    /// A synchronous caller is waiting; its answer goes to `Pending::sync_responses`.
    sync: bool,
}

/// What `pending_calls_mutex_` guards in the C++. The C++ completes a synchronous call
/// through a pointer to a waiter on the caller's stack; here the answer is left under
/// the call's handle for the caller to take.
#[derive(Default)]
struct Pending {
    calls: BTreeMap<RpcCallHandle, PendingCall>,
    sync_responses: BTreeMap<RpcCallHandle, RpcResponse>,
}

/// RPC Client implementation.
///
/// Implements REQ_ARCH_001, REQ_ARCH_002. Satisfies feat_req_someip_700,
/// feat_req_someip_701, feat_req_someip_702, feat_req_someip_92.
struct RpcClientImpl {
    client_id: u16,
    interface_version: u8,
    session_manager: SessionManager,
    transport_session: TransportSession,
    remote_endpoint: Locked<Option<Endpoint>>,
    pending: Locked<Pending>,
    next_call_handle: AtomicU32,
    running: AtomicBool,
    rejection_handler: Locked<Option<MessageRejectionHandler>>,
}

impl RpcClientImpl {
    fn running(&self) -> bool {
        self.running.load(Ordering::Acquire)
    }

    fn remote_endpoint(&self) -> Option<Endpoint> {
        self.remote_endpoint.lock().clone()
    }

    fn internal_error(&self, call: &PendingCall) -> RpcResponse {
        RpcResponse::new(
            call.service_id,
            call.method_id,
            self.client_id,
            call.session_id,
            RpcResult::INTERNAL_ERROR,
        )
    }

    /// A request message — Interface Version is the service major.
    fn request(
        &self,
        service_id: u16,
        method_id: MethodId,
        session_id: u16,
        message_type: MessageType,
        parameters: &[u8],
    ) -> Message {
        let mut request = Message::with_ids(
            MessageId::new(service_id, method_id),
            RequestId::new(self.client_id, session_id),
            message_type,
            ReturnCode::E_OK,
        );
        request.set_interface_version(self.interface_version);
        request.set_payload_from(parameters);
        request
    }

    fn shutdown(&self) {
        if !self.running() {
            self.transport_session.stop();
            return;
        }

        self.running.store(false, Ordering::Release);
        self.transport_session.stop();

        let mut shutdown_cbs = Vec::new();
        {
            let mut pending = self.pending.lock();
            // Complete the waiting synchronous callers before invoking application
            // callbacks.
            for (handle, call) in core::mem::take(&mut pending.calls) {
                let response = self.internal_error(&call);
                if call.sync {
                    pending.sync_responses.insert(handle, response.clone());
                }
                self.session_manager.remove_session(call.session_id);
                if let Some(callback) = call.callback {
                    shutdown_cbs.push((callback, response));
                }
            }
        }

        for (cb, resp) in shutdown_cbs {
            cb(&resp);
        }
    }

    fn call_method_sync(
        &self,
        service_id: u16,
        method_id: MethodId,
        parameters: &[u8],
        server_endpoint: &Endpoint,
        timeout: &RpcTimeout,
    ) -> RpcSyncResult {
        // submit_call performs the unbounded, blocking transport send; the
        // response-time budget must only cover the wait for a reply, so the clock
        // starts after submission succeeds, not before it.
        let handle = match self.submit_call(
            service_id,
            method_id,
            parameters,
            None,
            server_endpoint,
            true,
        ) {
            Ok(handle) => handle,
            Err(submit_failure) => {
                return RpcSyncResult {
                    result: submit_failure,
                    return_values: Vec::new(),
                    response_time: Duration::ZERO,
                };
            }
        };

        let started = steady_now();
        let deadline = started + timeout.response_timeout;

        loop {
            {
                let mut pending = self.pending.lock();
                let now = steady_now();
                let elapsed = Duration::from_millis(now.duration_since(started).as_millis() as u64);
                // Completion and timeout removal arbitrate under the same lock; an
                // already-delivered response must win over an expired deadline.
                if let Some(response) = pending.sync_responses.remove(&handle) {
                    return RpcSyncResult {
                        result: response.result,
                        return_values: response.return_values,
                        response_time: elapsed,
                    };
                }
                if steady_now() >= deadline {
                    if let Some(call) = pending.calls.remove(&handle) {
                        self.session_manager.remove_session(call.session_id);
                    }
                    return RpcSyncResult {
                        result: RpcResult::TIMEOUT,
                        return_values: Vec::new(),
                        response_time: elapsed,
                    };
                }
            }
            this_thread::sleep_for(Duration::from_millis(1));
        }
    }

    /// Registers the call and sends its request. Returns the call's handle, or why it
    /// could not be submitted.
    fn submit_call(
        &self,
        service_id: u16,
        method_id: MethodId,
        parameters: &[u8],
        callback: Option<RpcCallback>,
        server_endpoint: &Endpoint,
        sync: bool,
    ) -> core::result::Result<RpcCallHandle, RpcResult> {
        if !self.running() {
            return Err(RpcResult::SERVICE_NOT_AVAILABLE);
        }

        // Create session for this call. SOME/IP session ids are never 0; a 0 return
        // means the session table has no capacity left.
        let session_id = self.session_manager.create_session(self.client_id);
        if session_id == 0 {
            return Err(RpcResult::SERVICE_NOT_AVAILABLE);
        }

        let request =
            self.request(service_id, method_id, session_id, MessageType::REQUEST, parameters);

        // Create pending call record
        let call_info = PendingCall { service_id, method_id, session_id, callback, sync };

        let handle = {
            let mut pending = self.pending.lock();
            if !self.running() {
                self.session_manager.remove_session(session_id);
                return Err(RpcResult::SERVICE_NOT_AVAILABLE);
            }
            // Never overwrite an outstanding registration when the counter wraps.
            let mut handle = self.next_call_handle.fetch_add(1, Ordering::Relaxed);
            while handle == 0 || pending.calls.contains_key(&handle) {
                handle = self.next_call_handle.fetch_add(1, Ordering::Relaxed);
            }
            pending.calls.insert(handle, call_info);
            handle
        };

        if self.transport_session.get().send_message(&request, server_endpoint) != Result::SUCCESS {
            // Erase the entry, if it is still there, and release its session.
            let mut pending = self.pending.lock();
            if let Some(call) = pending.calls.remove(&handle) {
                self.session_manager.remove_session(call.session_id);
            }
            pending.sync_responses.remove(&handle);
            return Err(RpcResult::INTERNAL_ERROR);
        }

        Ok(handle)
    }
}

impl ITransportListener for RpcClientImpl {
    /// Implements REQ_MSG_118, REQ_MSG_118_E01.
    fn on_message_received(&self, message: MessagePtr, _sender: &Endpoint) {
        // Check if this is a response to one of our pending calls
        if !message.is_response() {
            return;
        }

        let completed = {
            let mut pending = self.pending.lock();
            let Some(handle) = pending.calls.iter().find_map(|(handle, call)| {
                (call.session_id == message.get_session_id()
                    && call.service_id == message.get_service_id()
                    && call.method_id == message.get_method_id())
                .then_some(*handle)
            }) else {
                return;
            };
            let Some(call) = pending.calls.remove(&handle) else {
                return;
            };

            let result = if message.get_interface_version() != self.interface_version {
                RpcResult::WRONG_INTERFACE_VERSION
            } else if message.is_success() {
                RpcResult::SUCCESS
            } else {
                RpcResult::INTERNAL_ERROR
            };
            let mut recv_resp = RpcResponse::new(
                message.get_service_id(),
                message.get_method_id(),
                message.get_client_id(),
                message.get_session_id(),
                result,
            );
            recv_resp.return_values = message.get_payload().clone();

            self.session_manager.remove_session(call.session_id);
            if call.sync {
                pending.sync_responses.insert(handle, recv_resp);
                return;
            }
            call.callback.map(|callback| (callback, recv_resp))
        };

        if let Some((recv_cb, recv_resp)) = completed {
            recv_cb(&recv_resp);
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
