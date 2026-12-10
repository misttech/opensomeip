// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0
//
// Ported from tests/test_transport_injection.cpp, Copyright (c) 2025 Vinicius Tadeu Zein.

//! The cases of tests/test_transport_injection.cpp that use RpcClient or RpcServer and
//! nothing of the events module.
//!
//! The thirteen typed cases of `TransportInjectionTest` are here for RpcClient and for
//! RpcServer, as `rpc_client::*` and `rpc_server::*`. Their EventPublisher and
//! EventSubscriber instances wait for the events crate, as do these cases of
//! `TransportInjectionRouting`: EventPublisherUsesInjectedTransport,
//! SetterNotificationKeepsANewerPublishedValue, EventSubscriberReceivesInjectedNotification,
//! SubscriberReleasesCallbackCapturesOutsideLocks, NotificationCallbackCanQueryAndUnsubscribe,
//! FieldCallbackCanRequestTheNextValue, FailedFieldSendDoesNotRetainCallback,
//! FieldResponseDuringSendReachesTheCallback, DuplicateFieldRequestPreservesTheAcceptedCallback,
//! ExpiredFieldRequestIsReplacedByNextRequest, SubscribeSendCanDeliverOnTheCallingThread,
//! ExternalUnsubscribeWaitsForCallbackAndCaptureRelease,
//! LaterNotificationsDoNotExtendAnUnsubscribeBarrier,
//! ConcurrentUnsubscribersCompleteAndCallbackUnsubscribeDoesNotDeadlock,
//! NestedSubscriberCallbacksRecognizeAnOuterDispatch,
//! ThrowingNotificationReleasesItsDispatchFrame and
//! SetterWithFullFieldValuesReturnsErrorNotOk.
//!
//! ThrowingSendUnregistersTheSynchronousWaiter and
//! ShutdownCompletesAllCallsAndSwallowsCallbackFailure have no counterpart: they are about
//! a transport or a callback that throws, and the Rust build aborts on panic, so neither
//! can fail that way. CallbackStorageDestroysEachExtractedValueOutsideItsMutex and
//! CallbackStorageDrainUsesAnInitialEntryBound call `release_entries` of
//! src/common/callback_storage.h, which the port has as a private function of the server.
//!
//! TC_TRANSPORT_INJECTION. Tests REQ_ARCH_002, REQ_ARCH_003, REQ_ARCH_004.

// A timeout is default-constructed and then assigned field by field, as the C++ does.
#![allow(clippy::field_reassign_with_default)]

mod common;

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

use opensomeip_common::Result;
use opensomeip_platform::buffer_pool::ByteBuffer;
use opensomeip_rpc::{
    MethodHandler, MethodSemantics, RpcClient, RpcResponse, RpcResult, RpcServer, RpcTimeout,
};
use opensomeip_someip::{Message, MessageId, MessagePtr, MessageType, RequestId, ReturnCode};
use opensomeip_transport::{Endpoint, ITransport, ITransportListenerPtr};

use common::{Signal, spawn_async};

const SERVICE: u16 = 0x1234;
const METHOD: u16 = 0x0042;

/// The C++ `PEER`.
fn peer() -> Endpoint {
    Endpoint::new(b"192.0.2.1", 31001)
}

/// The C++ `before_dispatch` and `on_stop`.
type Hook = Arc<dyn Fn() + Send + Sync>;
/// The C++ `on_send`. The C++ lambdas capture the transport by reference; here it is
/// handed to them.
type OnSend = Arc<dyn Fn(&FakeTransport, &Message) + Send + Sync>;

struct FakeState {
    messages: Vec<Message>,
    destinations: Vec<Endpoint>,
    queued_messages: VecDeque<MessagePtr>,
    listener: Option<ITransportListenerPtr>,
    in_flight: u32,
}

/// The C++ `FakeTransport`.
struct FakeTransport {
    start_result: Mutex<Result>,
    stop_result: Mutex<Result>,
    send_result: Mutex<Result>,
    remain_running_on_stop: AtomicBool,
    listener_present_at_stop: AtomicBool,
    starts: AtomicU32,
    stops: AtomicU32,
    before_dispatch: Mutex<Option<Hook>>,
    on_stop: Mutex<Option<Hook>>,
    on_send: Mutex<Option<OnSend>>,
    running: AtomicBool,
    state: Mutex<FakeState>,
    drained: Condvar,
    sent: Condvar,
}

impl ITransport for FakeTransport {
    fn send_message(&self, message: &Message, endpoint: &Endpoint) -> Result {
        if !self.running.load(Ordering::SeqCst) {
            return Result::NOT_CONNECTED;
        }
        let send_result = *self.send_result.lock().unwrap();
        if send_result != Result::SUCCESS {
            return send_result;
        }
        {
            let mut state = self.state.lock().unwrap();
            state.messages.push(message.clone());
            state.destinations.push(endpoint.clone());
            self.sent.notify_all();
        }
        let on_send = self.on_send.lock().unwrap().clone();
        if let Some(on_send) = on_send {
            on_send(self, message);
        }
        Result::SUCCESS
    }

    fn receive_message(&self) -> Option<MessagePtr> {
        self.state.lock().unwrap().queued_messages.pop_front()
    }

    fn connect(&self, _endpoint: &Endpoint) -> Result {
        Result::NOT_IMPLEMENTED
    }

    fn disconnect(&self) -> Result {
        Result::NOT_IMPLEMENTED
    }

    fn is_connected(&self) -> bool {
        self.running.load(Ordering::SeqCst)
    }

    fn get_local_endpoint(&self) -> Endpoint {
        Endpoint::new(b"192.0.2.2", 31002)
    }

    fn set_listener(&self, listener: Option<ITransportListenerPtr>) {
        self.state.lock().unwrap().listener = listener;
    }

    fn start(&self) -> Result {
        self.starts.fetch_add(1, Ordering::SeqCst);
        self.running.store(true, Ordering::SeqCst); // Failed starts may still need cleanup.
        *self.start_result.lock().unwrap()
    }

    fn stop(&self) -> Result {
        self.stops.fetch_add(1, Ordering::SeqCst);
        self.listener_present_at_stop.store(self.listener().is_some(), Ordering::SeqCst);
        self.running.store(self.remain_running_on_stop.load(Ordering::SeqCst), Ordering::SeqCst);
        let on_stop = self.on_stop.lock().unwrap().clone();
        if let Some(on_stop) = on_stop {
            on_stop();
        }
        let state = self.state.lock().unwrap();
        let _drained = self.drained.wait_while(state, |state| state.in_flight != 0).unwrap();
        *self.stop_result.lock().unwrap()
    }

    fn is_running(&self) -> bool {
        self.running.load(Ordering::SeqCst)
    }
}

/// The C++ `CompleteDispatch` of `emit`.
struct CompleteDispatch<'a>(&'a FakeTransport);

impl Drop for CompleteDispatch<'_> {
    fn drop(&mut self) {
        self.0.state.lock().unwrap().in_flight -= 1;
        self.0.drained.notify_all();
    }
}

impl FakeTransport {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            start_result: Mutex::new(Result::SUCCESS),
            stop_result: Mutex::new(Result::SUCCESS),
            send_result: Mutex::new(Result::SUCCESS),
            remain_running_on_stop: AtomicBool::new(false),
            listener_present_at_stop: AtomicBool::new(false),
            starts: AtomicU32::new(0),
            stops: AtomicU32::new(0),
            before_dispatch: Mutex::new(None),
            on_stop: Mutex::new(None),
            on_send: Mutex::new(None),
            running: AtomicBool::new(false),
            state: Mutex::new(FakeState {
                messages: Vec::new(),
                destinations: Vec::new(),
                queued_messages: VecDeque::new(),
                listener: None,
                in_flight: 0,
            }),
            drained: Condvar::new(),
            sent: Condvar::new(),
        })
    }

    fn set_start_result(&self, start_result: Result) {
        *self.start_result.lock().unwrap() = start_result;
    }

    fn set_stop_result(&self, stop_result: Result) {
        *self.stop_result.lock().unwrap() = stop_result;
    }

    fn set_send_result(&self, send_result: Result) {
        *self.send_result.lock().unwrap() = send_result;
    }

    fn set_remain_running_on_stop(&self, remain_running_on_stop: bool) {
        self.remain_running_on_stop.store(remain_running_on_stop, Ordering::SeqCst);
    }

    fn set_before_dispatch(&self, before_dispatch: impl Fn() + Send + Sync + 'static) {
        *self.before_dispatch.lock().unwrap() = Some(Arc::new(before_dispatch));
    }

    fn set_on_stop(&self, on_stop: impl Fn() + Send + Sync + 'static) {
        *self.on_stop.lock().unwrap() = Some(Arc::new(on_stop));
    }

    /// The C++ `transport.on_stop = nullptr`.
    fn clear_on_stop(&self) {
        *self.on_stop.lock().unwrap() = None;
    }

    fn set_on_send(&self, on_send: impl Fn(&FakeTransport, &Message) + Send + Sync + 'static) {
        *self.on_send.lock().unwrap() = Some(Arc::new(on_send));
    }

    fn starts(&self) -> u32 {
        self.starts.load(Ordering::SeqCst)
    }

    fn stops(&self) -> u32 {
        self.stops.load(Ordering::SeqCst)
    }

    fn messages(&self) -> Vec<Message> {
        self.state.lock().unwrap().messages.clone()
    }

    fn destinations(&self) -> Vec<Endpoint> {
        self.state.lock().unwrap().destinations.clone()
    }

    fn push_queued_message(&self, message: MessagePtr) {
        self.state.lock().unwrap().queued_messages.push_back(message);
    }

    fn queued_messages_len(&self) -> usize {
        self.state.lock().unwrap().queued_messages.len()
    }

    fn listener(&self) -> Option<ITransportListenerPtr> {
        self.state.lock().unwrap().listener.clone()
    }

    /// The C++ `emit(message)`, from `PEER`.
    fn emit(&self, message: &MessagePtr) -> bool {
        let target = {
            let mut state = self.state.lock().unwrap();
            if !self.running.load(Ordering::SeqCst) {
                return false;
            }
            let Some(listener) = state.listener.clone() else {
                return false;
            };
            state.in_flight += 1;
            listener
        };
        let _completion = CompleteDispatch(self);
        let before_dispatch = self.before_dispatch.lock().unwrap().clone();
        if let Some(before_dispatch) = before_dispatch {
            before_dispatch();
        }
        target.on_message_received_with_destination(message, &peer(), &self.get_local_endpoint());
        true
    }

    fn wait_for_send(&self) {
        let state = self.state.lock().unwrap();
        let _sent = self.sent.wait_while(state, |state| state.messages.is_empty()).unwrap();
    }
}

/// Whether two `transport.listener()` results are the same pointer.
fn same_listener(a: &Option<ITransportListenerPtr>, b: &Option<ITransportListenerPtr>) -> bool {
    match (a, b) {
        (Some(a), Some(b)) => Arc::as_ptr(a).cast::<()>() == Arc::as_ptr(b).cast::<()>(),
        (None, None) => true,
        _ => false,
    }
}

/// A lambda given to `register_method`.
fn method(
    handler: impl Fn(u16, u16, &ByteBuffer, &mut ByteBuffer) -> RpcResult + Send + Sync + 'static,
) -> MethodHandler {
    Arc::new(handler)
}

/// What the typed cases need of a facade: the C++ `make_facade<Facade>` and
/// `make_dispatch_message<Facade>`, and the members every facade has.
trait Facade: Send + Sync + 'static {
    fn make_facade(transport: &Arc<FakeTransport>) -> Self;

    /// Builds a message the facade's receive handler accepts, so dispatch reaches the
    /// facade mutex instead of returning early on a message-type check.
    fn make_dispatch_message() -> MessagePtr;

    fn initialize(&self) -> bool;
    fn shutdown(&self);
    fn get_transport_result(&self) -> Result;
}

impl Facade for RpcClient {
    fn make_facade(transport: &Arc<FakeTransport>) -> Self {
        RpcClient::with_transport(SERVICE, transport.clone(), 0x01)
    }

    fn make_dispatch_message() -> MessagePtr {
        Arc::new(Message::with_ids(
            MessageId::new(SERVICE, METHOD),
            RequestId::new(7, 1),
            MessageType::RESPONSE,
            ReturnCode::E_OK,
        ))
    }

    fn initialize(&self) -> bool {
        RpcClient::initialize(self)
    }

    fn shutdown(&self) {
        RpcClient::shutdown(self);
    }

    fn get_transport_result(&self) -> Result {
        RpcClient::get_transport_result(self)
    }
}

impl Facade for RpcServer {
    fn make_facade(transport: &Arc<FakeTransport>) -> Self {
        RpcServer::with_transport(SERVICE, transport.clone(), 0x01)
    }

    fn make_dispatch_message() -> MessagePtr {
        Arc::new(Message::with_ids(
            MessageId::new(SERVICE, METHOD),
            RequestId::new(7, 1),
            MessageType::REQUEST,
            ReturnCode::E_OK,
        ))
    }

    fn initialize(&self) -> bool {
        RpcServer::initialize(self)
    }

    fn shutdown(&self) {
        RpcServer::shutdown(self);
    }

    fn get_transport_result(&self) -> Result {
        RpcServer::get_transport_result(self)
    }
}

fn construction_does_not_touch_borrowed_transport<F: Facade>() {
    let transport = FakeTransport::new();
    {
        let facade = F::make_facade(&transport);
        assert!(transport.listener().is_none());
        assert_eq!(facade.get_transport_result(), Result::SUCCESS);
    }
    assert_eq!(transport.starts(), 0);
    assert_eq!(transport.stops(), 0);
    assert!(transport.listener().is_none());
}

fn reattaches_on_restart_and_stops_exactly_once_per_start<F: Facade>() {
    let transport = FakeTransport::new();
    {
        let facade = F::make_facade(&transport);
        assert!(facade.initialize());
        assert!(facade.initialize());
        assert_eq!(transport.starts(), 1);
        assert!(transport.listener().is_some());
        facade.shutdown();
        assert_eq!(transport.stops(), 1);
        assert!(transport.listener().is_none());
        facade.shutdown();
        assert_eq!(transport.stops(), 1);
        assert!(facade.initialize());
        assert_eq!(transport.starts(), 2);
        assert!(transport.listener().is_some());
    }
    assert_eq!(transport.stops(), 2);
    assert!(transport.listener().is_none());
    assert!(!transport.is_running());
}

fn failed_start_detaches_and_cleans_up_before_retry<F: Facade>() {
    let transport = FakeTransport::new();
    transport.set_start_result(Result::NETWORK_ERROR);
    {
        let facade = F::make_facade(&transport);
        assert!(!facade.initialize());
        assert_eq!(facade.get_transport_result(), Result::NETWORK_ERROR);
        assert!(!transport.is_running());
        assert!(transport.listener().is_none());
        assert_eq!(transport.stops(), 1);
        transport.set_start_result(Result::SUCCESS);
        assert!(facade.initialize());
        assert_eq!(facade.get_transport_result(), Result::SUCCESS);
    }
    assert_eq!(transport.stops(), 2);
    assert!(transport.listener().is_none());
}

fn rejects_active_transport_without_stealing_listener_or_stopping_it<F: Facade>() {
    let transport = FakeTransport::new();
    let owner = F::make_facade(&transport);
    assert!(owner.initialize());
    let listener = transport.listener();
    {
        let rejected = F::make_facade(&transport);
        assert!(same_listener(&transport.listener(), &listener));
        assert!(!rejected.initialize());
        assert_eq!(rejected.get_transport_result(), Result::INVALID_STATE);
    }
    assert!(same_listener(&transport.listener(), &listener));
    assert!(transport.is_running());
    assert_eq!(transport.starts(), 1);
    assert_eq!(transport.stops(), 0);
}

fn reports_stop_and_failed_start_cleanup_errors<F: Facade>() {
    let transport = FakeTransport::new();
    let facade = F::make_facade(&transport);
    transport.set_start_result(Result::NETWORK_ERROR);
    transport.set_stop_result(Result::INTERNAL_ERROR);
    assert!(!facade.initialize());
    assert_eq!(facade.get_transport_result(), Result::INTERNAL_ERROR);
    assert!(transport.listener().is_none());

    transport.set_start_result(Result::SUCCESS);
    assert!(facade.initialize());
    facade.shutdown();
    assert_eq!(facade.get_transport_result(), Result::INTERNAL_ERROR);
    assert!(transport.listener().is_none());
    assert!(!transport.is_running());
}

/// TC_INJECTED_RECEIVE_SESSION_DRAIN. Tests REQ_ARCH_002, REQ_ARCH_003.
fn stops_before_detaching_and_releases_queued_messages_on_every_restart<F: Facade>() {
    let transport = FakeTransport::new();
    let facade = F::make_facade(&transport);
    for _iteration in 0..40 {
        assert!(facade.initialize());
        let message = Arc::new(Message::new());
        transport.push_queued_message(message);
        facade.shutdown();
        assert!(transport.listener_present_at_stop.load(Ordering::SeqCst));
        assert_eq!(transport.queued_messages_len(), 0);
        assert!(transport.listener().is_none());
    }
}

/// TC_INJECTED_STOP_RETRY. Tests REQ_ARCH_004.
fn retries_stop_without_stealing_another_session<F: Facade>() {
    let transport = FakeTransport::new();
    let facade = F::make_facade(&transport);
    assert!(facade.initialize());
    transport.set_stop_result(Result::NETWORK_ERROR);
    transport.set_remain_running_on_stop(true);
    facade.shutdown();
    assert_eq!(facade.get_transport_result(), Result::NETWORK_ERROR);
    assert_eq!(transport.stops(), 1);
    assert!(transport.listener().is_none());
    assert!(!facade.initialize());

    transport.set_stop_result(Result::SUCCESS);
    transport.set_remain_running_on_stop(false);
    facade.shutdown();
    assert_eq!(transport.stops(), 2);
    assert_eq!(facade.get_transport_result(), Result::SUCCESS);
    assert!(facade.initialize());
}

/// TC_INJECTED_FAILED_START_RETRY. Tests REQ_ARCH_003, REQ_ARCH_004.
fn failed_start_cleanup_can_be_retried<F: Facade>() {
    let transport = FakeTransport::new();
    let facade = F::make_facade(&transport);
    transport.set_start_result(Result::NETWORK_ERROR);
    transport.set_stop_result(Result::INTERNAL_ERROR);
    transport.set_remain_running_on_stop(true);
    assert!(!facade.initialize());
    assert_eq!(facade.get_transport_result(), Result::INTERNAL_ERROR);
    assert!(transport.listener().is_none());
    transport.set_remain_running_on_stop(false);
    transport.set_stop_result(Result::SUCCESS);
    facade.shutdown();
    assert_eq!(transport.stops(), 2);
    transport.set_start_result(Result::SUCCESS);
    assert!(facade.initialize());
}

fn successful_stop_must_leave_the_backend_stopped<F: Facade>() {
    let transport = FakeTransport::new();
    let facade = F::make_facade(&transport);
    assert!(facade.initialize());
    transport.set_remain_running_on_stop(true);
    facade.shutdown();
    assert_eq!(facade.get_transport_result(), Result::INVALID_STATE);
    transport.set_remain_running_on_stop(false);
    facade.shutdown();
    assert_eq!(facade.get_transport_result(), Result::SUCCESS);
}

fn can_replace_facade_without_replacing_transport<F: Facade>() {
    let transport = FakeTransport::new();
    {
        let facade = F::make_facade(&transport);
        assert!(facade.initialize());
    }
    {
        let replacement = F::make_facade(&transport);
        assert!(replacement.initialize());
        assert!(transport.listener().is_some());
    }
    assert_eq!(transport.starts(), 2);
    assert_eq!(transport.stops(), 2);
    assert!(transport.listener().is_none());
}

fn shutdown_waits_for_in_flight_dispatch_without_holding_facade_locks<F: Facade>() {
    let transport = FakeTransport::new();
    let facade = Arc::new(F::make_facade(&transport));
    assert!(facade.initialize());
    // The handler must accept this message, otherwise it returns before taking the facade
    // mutex and the test cannot detect stop-after-lock ordering.
    let message = F::make_dispatch_message();
    let entered = Signal::new();
    let release = Signal::new();
    let stopping = Signal::new();
    transport.set_before_dispatch({
        let entered = entered.clone();
        let release = release.clone();
        move || {
            entered.set_value();
            release.wait();
        }
    });
    transport.set_on_stop({
        let stopping = stopping.clone();
        move || stopping.set_value()
    });
    let mut dispatch = spawn_async({
        let transport = transport.clone();
        let message = message.clone();
        move || transport.emit(&message)
    });
    entered.wait();
    let mut shutdown = spawn_async({
        let facade = facade.clone();
        move || facade.shutdown()
    });
    stopping.wait();
    assert!(!shutdown.wait_for(Duration::from_millis(0)));
    release.set_value();
    assert!(dispatch.get());
    shutdown.get();
    assert!(transport.listener().is_none());
    assert!(!transport.emit(&message));
}

fn failed_start_preserves_the_lenders_queued_messages<F: Facade>() {
    let transport = FakeTransport::new();
    let message = Arc::new(Message::new());
    transport.push_queued_message(message.clone());
    transport.set_start_result(Result::NETWORK_ERROR);
    let facade = F::make_facade(&transport);
    assert!(!facade.initialize());
    assert_eq!(facade.get_transport_result(), Result::NETWORK_ERROR);
    assert_eq!(transport.queued_messages_len(), 1);
    assert!(transport.receive_message().is_some_and(|received| Arc::ptr_eq(&received, &message)));
}

fn failed_start_still_running_agrees_with_stop<F: Facade>() {
    let transport = FakeTransport::new();
    let facade = F::make_facade(&transport);
    transport.set_start_result(Result::NETWORK_ERROR);
    transport.set_remain_running_on_stop(true);
    assert!(!facade.initialize());
    // Backend stop() returned SUCCESS while still running, so both stop() and
    // get_transport_result() report INVALID_STATE rather than the start error.
    assert_eq!(facade.get_transport_result(), Result::INVALID_STATE);
    transport.set_remain_running_on_stop(false);
    facade.shutdown();
    assert_eq!(facade.get_transport_result(), Result::SUCCESS);
}

/// The C++ `TYPED_TEST_SUITE(TransportInjectionTest, Facades, FacadeNames)`, for one
/// facade.
macro_rules! transport_injection_test {
    ($name:ident, $facade:ty) => {
        mod $name {
            use super::*;

            #[test]
            fn construction_does_not_touch_borrowed_transport() {
                super::construction_does_not_touch_borrowed_transport::<$facade>();
            }

            #[test]
            fn reattaches_on_restart_and_stops_exactly_once_per_start() {
                super::reattaches_on_restart_and_stops_exactly_once_per_start::<$facade>();
            }

            #[test]
            fn failed_start_detaches_and_cleans_up_before_retry() {
                super::failed_start_detaches_and_cleans_up_before_retry::<$facade>();
            }

            #[test]
            fn rejects_active_transport_without_stealing_listener_or_stopping_it() {
                super::rejects_active_transport_without_stealing_listener_or_stopping_it::<$facade>(
                );
            }

            #[test]
            fn reports_stop_and_failed_start_cleanup_errors() {
                super::reports_stop_and_failed_start_cleanup_errors::<$facade>();
            }

            #[test]
            fn stops_before_detaching_and_releases_queued_messages_on_every_restart() {
                super::stops_before_detaching_and_releases_queued_messages_on_every_restart::<
                    $facade,
                >();
            }

            #[test]
            fn retries_stop_without_stealing_another_session() {
                super::retries_stop_without_stealing_another_session::<$facade>();
            }

            #[test]
            fn failed_start_cleanup_can_be_retried() {
                super::failed_start_cleanup_can_be_retried::<$facade>();
            }

            #[test]
            fn successful_stop_must_leave_the_backend_stopped() {
                super::successful_stop_must_leave_the_backend_stopped::<$facade>();
            }

            #[test]
            fn can_replace_facade_without_replacing_transport() {
                super::can_replace_facade_without_replacing_transport::<$facade>();
            }

            #[test]
            fn shutdown_waits_for_in_flight_dispatch_without_holding_facade_locks() {
                super::shutdown_waits_for_in_flight_dispatch_without_holding_facade_locks::<
                    $facade,
                >();
            }

            #[test]
            fn failed_start_preserves_the_lenders_queued_messages() {
                super::failed_start_preserves_the_lenders_queued_messages::<$facade>();
            }

            #[test]
            fn failed_start_still_running_agrees_with_stop() {
                super::failed_start_still_running_agrees_with_stop::<$facade>();
            }
        }
    };
}

transport_injection_test!(rpc_client, RpcClient);
transport_injection_test!(rpc_server, RpcServer);

#[test]
fn rpc_client_uses_injected_transport_and_correlates_response() {
    let transport = FakeTransport::new();
    let client = RpcClient::with_transport(7, transport.clone(), 0x01);
    assert!(client.initialize());
    client.set_remote_endpoint(&peer());
    let replied = Arc::new(AtomicBool::new(false));
    let handle = client.call_method_async(
        SERVICE,
        METHOD,
        &[0x11],
        Some(Arc::new({
            let replied = replied.clone();
            move |response: &RpcResponse| {
                replied.store(true, Ordering::SeqCst);
                assert_eq!(response.result, RpcResult::SUCCESS);
                assert_eq!(response.return_values.len(), 1);
                assert_eq!(response.return_values[0], 0x22);
            }
        })),
        &RpcTimeout::default(),
    );
    assert_ne!(handle, 0);
    assert_eq!(transport.messages().len(), 1);
    assert_eq!(transport.destinations()[0], peer());
    assert_eq!(client.get_local_endpoint(), transport.get_local_endpoint());
    let request = transport.messages()[0].clone();
    let mut response = Message::with_ids(
        request.get_message_id(),
        request.get_request_id(),
        MessageType::RESPONSE,
        ReturnCode::E_OK,
    );
    response.set_payload(vec![0x22]);
    assert!(transport.emit(&Arc::new(response)));
    assert!(replied.load(Ordering::SeqCst));
    transport.set_send_result(Result::NETWORK_ERROR);
    assert!(!client.send_request_no_return(SERVICE, METHOD, &[], &peer()));
}

#[test]
fn rpc_server_replies_to_injected_sender() {
    let transport = FakeTransport::new();
    let server = RpcServer::with_transport(SERVICE, transport.clone(), 0x01);
    assert!(server.register_method(
        METHOD,
        method(|_, _, input, output| {
            *output = input.clone();
            RpcResult::SUCCESS
        }),
        MethodSemantics::REQUEST_RESPONSE,
    ));
    assert!(server.initialize());
    let mut request = Message::with_ids(
        MessageId::new(SERVICE, METHOD),
        RequestId::new(7, 3),
        MessageType::REQUEST,
        ReturnCode::E_OK,
    );
    request.set_payload(vec![0x33]);
    let request = Arc::new(request);
    assert!(transport.emit(&request));
    let messages = transport.messages();
    assert_eq!(messages.len(), 1);
    assert_eq!(messages[0].get_message_type(), MessageType::RESPONSE);
    assert_eq!(messages[0].get_request_id(), request.get_request_id());
    assert_eq!(messages[0].get_payload(), request.get_payload());
    assert_eq!(transport.destinations()[0], peer());
    assert_eq!(server.get_local_endpoint(), transport.get_local_endpoint());
}

/// The C++ `Capture` of ServerReleasesLastHandlerReferenceOutsideMethodMutex.
struct Capture {
    server: Arc<RpcServer>,
    releases: Arc<AtomicU32>,
}

impl Drop for Capture {
    fn drop(&mut self) {
        if self.server.get_registered_methods().is_empty() {
            self.releases.fetch_add(1, Ordering::SeqCst);
        }
    }
}

/// TC_RPC_HANDLER_RELEASE. Tests REQ_ARCH_002, REQ_ARCH_003.
#[test]
fn server_releases_last_handler_reference_outside_method_mutex() {
    let transport = FakeTransport::new();
    let releases = Arc::new(AtomicU32::new(0));
    let server = Arc::new(RpcServer::with_transport(SERVICE, transport.clone(), 0x01));
    let capture = Arc::new(Capture { server: server.clone(), releases: releases.clone() });
    assert!(server.register_method(
        METHOD,
        method({
            let capture = capture.clone();
            move |_, _, _, _| {
                let _capture = &capture;
                RpcResult::SUCCESS
            }
        }),
        MethodSemantics::REQUEST_RESPONSE,
    ));
    drop(capture);
    assert!(server.initialize());
    server.shutdown();
    assert_eq!(releases.load(Ordering::SeqCst), 1);
}

/// TC_RPC_SYNC_TIMEOUT_DURING_STOP. Tests REQ_ARCH_003, REQ_MSG_118.
#[test]
fn sync_timeout_cancels_while_transport_stop_is_blocked() {
    let transport = FakeTransport::new();
    let client = Arc::new(RpcClient::with_transport(7, transport.clone(), 0x01));
    assert!(client.initialize());
    let stopping = Signal::new();
    let release = Signal::new();
    transport.set_on_stop({
        let stopping = stopping.clone();
        let release = release.clone();
        move || {
            stopping.set_value();
            release.wait();
        }
    });
    let mut timeout = RpcTimeout::default();
    timeout.response_timeout = Duration::from_millis(100);
    let mut call = spawn_async({
        let client = client.clone();
        move || client.call_method_sync_to(SERVICE, METHOD, &[], &peer(), &timeout)
    });
    transport.wait_for_send();
    let mut shutdown = spawn_async({
        let client = client.clone();
        move || client.shutdown()
    });
    stopping.wait();
    let status = call.wait_for(Duration::from_secs(2));
    assert!(status);
    if status {
        assert_eq!(call.get().result, RpcResult::TIMEOUT);
    }
    release.set_value();
    shutdown.get();
    if call.valid() {
        let _ = call.get();
    }
}

/// TC_RPC_SYNC_EXTRACTED_CALLBACK_LIFETIME. Tests REQ_ARCH_003, REQ_MSG_118.
#[test]
fn sync_waiter_completes_while_unrelated_shutdown_callback_blocks() {
    let transport = FakeTransport::new();
    let client = Arc::new(RpcClient::with_transport(7, transport.clone(), 0x01));
    assert!(client.initialize());
    let mut timeout = RpcTimeout::default();
    timeout.response_timeout = Duration::from_secs(5);
    let mut sync_call = spawn_async({
        let client = client.clone();
        move || client.call_method_sync_to(SERVICE, METHOD, &[], &peer(), &timeout)
    });
    transport.wait_for_send();

    let entered = Signal::new();
    let release = Signal::new();
    let blocker = client.call_method_async_to(
        SERVICE,
        METHOD + 1,
        &[],
        Some(Arc::new({
            let entered = entered.clone();
            let release = release.clone();
            move |_: &RpcResponse| {
                entered.set_value();
                release.wait();
            }
        })),
        &peer(),
        &RpcTimeout::default(),
    );
    // The C++ goes on after a failed EXPECT_NE, and so collects the synchronous call and
    // returns when there is no blocker. A failed assertion ends the case here.
    assert_ne!(blocker, 0);
    let mut shutdown = spawn_async({
        let client = client.clone();
        move || client.shutdown()
    });
    entered.wait();
    // Synchronous completion must not wait for an unrelated application callback.
    let status = sync_call.wait_for(Duration::from_secs(1));
    assert!(status);
    if status {
        // Map iteration may have already delivered the sync shutdown completion.
        assert_eq!(sync_call.get().result, RpcResult::INTERNAL_ERROR);
    }
    release.set_value();
    shutdown.get();
    if sync_call.valid() {
        let result = sync_call.get().result;
        assert_eq!(result, RpcResult::INTERNAL_ERROR);
    }
}

#[test]
fn sync_response_already_delivered_wins_over_expired_deadline() {
    let transport = FakeTransport::new();
    let client = RpcClient::with_transport(7, transport.clone(), 0x01);
    assert!(client.initialize());
    transport.set_on_send(|transport, request| {
        let mut response = Message::with_ids(
            request.get_message_id(),
            request.get_request_id(),
            MessageType::RESPONSE,
            ReturnCode::E_OK,
        );
        response.set_payload(vec![0xAB]);
        assert!(transport.emit(&Arc::new(response)));
    });
    let mut timeout = RpcTimeout::default();
    timeout.response_timeout = Duration::from_millis(0);
    let result = client.call_method_sync_to(SERVICE, METHOD, &[], &peer(), &timeout);
    assert_eq!(result.result, RpcResult::SUCCESS);
    assert_eq!(result.return_values.len(), 1);
    assert_eq!(result.return_values[0], 0xAB);
}

#[test]
fn server_rejects_registration_during_shutdown_but_allows_it_before_restart() {
    let transport = FakeTransport::new();
    let server = Arc::new(RpcServer::with_transport(SERVICE, transport.clone(), 0x01));
    let handler = method(|_, _, _, _| RpcResult::SUCCESS);
    assert!(server.register_method(METHOD, handler.clone(), MethodSemantics::REQUEST_RESPONSE));
    assert!(server.initialize());
    transport.set_on_stop({
        let server = server.clone();
        let handler = handler.clone();
        move || {
            assert!(!server.register_method(
                METHOD + 1,
                handler.clone(),
                MethodSemantics::REQUEST_RESPONSE
            ));
        }
    });
    server.shutdown();
    assert!(server.get_registered_methods().is_empty());
    assert!(server.register_method(METHOD + 1, handler, MethodSemantics::REQUEST_RESPONSE));
    transport.clear_on_stop();
}
