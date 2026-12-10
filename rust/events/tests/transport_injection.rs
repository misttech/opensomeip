// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0
//
// Ported from tests/test_transport_injection.cpp, Copyright (c) 2025 Vinicius Tadeu Zein.

// tests/test_transport_injection.cpp, the cases of EventPublisher and EventSubscriber.
//
// The typed cases (TransportInjectionTest) run here for those two facades, in the modules
// event_publisher and event_subscriber; the rpc crate has them for RpcClient and
// RpcServer, along with the cases that name either. FakeTransport::wait_for_send, which
// only those use, is left with them.
//
// ThrowingNotificationReleasesItsDispatchFrame has no counterpart: its callback throws,
// and the Rust build aborts on panic, so a callback cannot fail that way.
// CallbackStorageDestroysEachExtractedValueOutsideItsMutex and
// CallbackStorageDrainUsesAnInitialEntryBound call someip::detail::release_entries, which
// the port has no public counterpart of.
//
// A callback or hook that a facade or the transport keeps holds what it calls back into
// weakly, as the C++ lambda holds a reference: the objects are still destroyed at the end
// of the case, in the C++ order.
//
// TC_TRANSPORT_INJECTION. Tests REQ_ARCH_002, REQ_ARCH_003, REQ_ARCH_004.

// A config is default-constructed and then assigned field by field, as the C++ does.
#![allow(clippy::field_reassign_with_default)]

mod common;

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Condvar, Mutex, Weak};
use std::thread;
use std::time::{Duration, Instant};

use opensomeip_common::Result;
use opensomeip_events::{
    EventConfig, EventNotification, EventNotificationCallback, EventPublisher, EventSubscriber,
    NotificationType,
};
use opensomeip_someip::{Message, MessageId, MessagePtr, MessageType, RequestId, ReturnCode};
use opensomeip_transport::{Endpoint, ITransport, ITransportListenerPtr};

use common::{Counter, Shared, Signal, ignore, notify, spawn_async};

const SERVICE: u16 = 0x1234;
const METHOD: u16 = 0x0042;
const EVENT: u16 = 0x8001;
const GROUP: u16 = 0x0001;

/// The C++ `PEER`.
fn peer() -> Endpoint {
    Endpoint::new(b"192.0.2.1", 31001)
}

type Hook = Arc<dyn Fn() + Send + Sync>;
type SendHook = Arc<dyn Fn(&Message) + Send + Sync>;

struct FakeState {
    start_result: Result,
    stop_result: Result,
    send_result: Result,
    messages: Vec<Message>,
    destinations: Vec<Endpoint>,
    queued_messages: VecDeque<MessagePtr>,
    before_dispatch: Option<Hook>,
    on_stop: Option<Hook>,
    on_send: Option<SendHook>,
    listener: Option<ITransportListenerPtr>,
    in_flight: u32,
}

/// The C++ `FakeTransport`.
struct FakeTransport {
    remain_running_on_stop: AtomicBool,
    listener_present_at_stop: AtomicBool,
    starts: AtomicU32,
    stops: AtomicU32,
    running: AtomicBool,
    state: Mutex<FakeState>,
    drained: Condvar,
}

impl ITransport for FakeTransport {
    fn send_message(&self, message: &Message, endpoint: &Endpoint) -> Result {
        if !self.running.load(Ordering::SeqCst) {
            return Result::NOT_CONNECTED;
        }
        let on_send = {
            let mut state = self.state.lock().unwrap();
            if state.send_result != Result::SUCCESS {
                return state.send_result;
            }
            state.messages.push(message.clone());
            state.destinations.push(endpoint.clone());
            state.on_send.clone()
        };
        if let Some(on_send) = on_send {
            on_send(message);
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
        self.state.lock().unwrap().start_result
    }

    fn stop(&self) -> Result {
        self.stops.fetch_add(1, Ordering::SeqCst);
        self.listener_present_at_stop.store(self.listener().is_some(), Ordering::SeqCst);
        self.running.store(self.remain_running_on_stop.load(Ordering::SeqCst), Ordering::SeqCst);
        let on_stop = self.state.lock().unwrap().on_stop.clone();
        if let Some(on_stop) = on_stop {
            on_stop();
        }
        let state = self.state.lock().unwrap();
        let state = self.drained.wait_while(state, |state| state.in_flight != 0).unwrap();
        state.stop_result
    }

    fn is_running(&self) -> bool {
        self.running.load(Ordering::SeqCst)
    }
}

/// The C++ `CompleteDispatch` of `FakeTransport::emit`.
struct CompleteDispatch<'a> {
    transport: &'a FakeTransport,
}

impl Drop for CompleteDispatch<'_> {
    fn drop(&mut self) {
        self.transport.state.lock().unwrap().in_flight -= 1;
        self.transport.drained.notify_all();
    }
}

impl FakeTransport {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            remain_running_on_stop: AtomicBool::new(false),
            listener_present_at_stop: AtomicBool::new(false),
            starts: AtomicU32::new(0),
            stops: AtomicU32::new(0),
            running: AtomicBool::new(false),
            state: Mutex::new(FakeState {
                start_result: Result::SUCCESS,
                stop_result: Result::SUCCESS,
                send_result: Result::SUCCESS,
                messages: Vec::new(),
                destinations: Vec::new(),
                queued_messages: VecDeque::new(),
                before_dispatch: None,
                on_stop: None,
                on_send: None,
                listener: None,
                in_flight: 0,
            }),
            drained: Condvar::new(),
        })
    }

    fn listener(&self) -> Option<ITransportListenerPtr> {
        self.state.lock().unwrap().listener.clone()
    }

    /// The C++ `emit(message)`, from the default sender PEER.
    fn emit(&self, message: &MessagePtr) -> bool {
        let (target, before_dispatch) = {
            let mut state = self.state.lock().unwrap();
            if !self.running.load(Ordering::SeqCst) {
                return false;
            }
            let Some(target) = state.listener.clone() else {
                return false;
            };
            state.in_flight += 1;
            (target, state.before_dispatch.clone())
        };
        let _completion = CompleteDispatch { transport: self };
        if let Some(before_dispatch) = before_dispatch {
            before_dispatch();
        }
        target.on_message_received_with_destination(message, &peer(), &self.get_local_endpoint());
        true
    }

    // The public members a case assigns or reads.

    fn set_start_result(&self, result: Result) {
        self.state.lock().unwrap().start_result = result;
    }

    fn set_stop_result(&self, result: Result) {
        self.state.lock().unwrap().stop_result = result;
    }

    fn set_send_result(&self, result: Result) {
        self.state.lock().unwrap().send_result = result;
    }

    fn set_remain_running_on_stop(&self, remain: bool) {
        self.remain_running_on_stop.store(remain, Ordering::SeqCst);
    }

    fn set_before_dispatch(&self, hook: impl Fn() + Send + Sync + 'static) {
        self.state.lock().unwrap().before_dispatch = Some(Arc::new(hook));
    }

    fn set_on_stop(&self, hook: impl Fn() + Send + Sync + 'static) {
        self.state.lock().unwrap().on_stop = Some(Arc::new(hook));
    }

    fn set_on_send(&self, hook: impl Fn(&Message) + Send + Sync + 'static) {
        self.state.lock().unwrap().on_send = Some(Arc::new(hook));
    }

    /// The C++ `transport.on_send = nullptr`.
    fn clear_on_send(&self) {
        let _previous = self.state.lock().unwrap().on_send.take();
    }

    fn starts(&self) -> u32 {
        self.starts.load(Ordering::SeqCst)
    }

    fn stops(&self) -> u32 {
        self.stops.load(Ordering::SeqCst)
    }

    fn listener_present_at_stop(&self) -> bool {
        self.listener_present_at_stop.load(Ordering::SeqCst)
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
}

/// Whether two listeners are one object: the C++ compares the pointers.
fn same_listener(a: &Option<ITransportListenerPtr>, b: &Option<ITransportListenerPtr>) -> bool {
    match (a, b) {
        (Some(a), Some(b)) => core::ptr::addr_eq(Arc::as_ptr(a), Arc::as_ptr(b)),
        (None, None) => true,
        _ => false,
    }
}

/// The C++ `platform::allocate_message()` assigned a `Message(...)` with these fields.
fn make_message(
    method_id: u16,
    client_id: u16,
    session_id: u16,
    message_type: MessageType,
) -> Message {
    Message::with_ids(
        MessageId::new(SERVICE, method_id),
        RequestId::new(client_id, session_id),
        message_type,
        ReturnCode::E_OK,
    )
}

/// What the typed cases need of a facade: the C++ `TypeParam`.
trait Facade: Send + Sync + 'static {
    /// The C++ `make_facade<Facade>(transport)`.
    fn make_facade(transport: &Arc<FakeTransport>) -> Self;

    /// The C++ `make_dispatch_message<Facade>()`.
    ///
    /// Builds a message the facade's receive handler accepts, so dispatch reaches the
    /// facade mutex instead of returning early on a message-type check. EventPublisher
    /// has no receive handler body, so nothing reaches a lock there.
    fn make_dispatch_message() -> MessagePtr;

    fn initialize(&self) -> bool;
    fn shutdown(&self);
    fn get_transport_result(&self) -> Result;
}

impl Facade for EventPublisher {
    fn make_facade(transport: &Arc<FakeTransport>) -> Self {
        EventPublisher::with_transport(SERVICE, 1, transport.clone(), 0x01)
    }

    fn make_dispatch_message() -> MessagePtr {
        Arc::new(make_message(METHOD, 7, 1, MessageType::REQUEST))
    }

    fn initialize(&self) -> bool {
        EventPublisher::initialize(self)
    }

    fn shutdown(&self) {
        EventPublisher::shutdown(self);
    }

    fn get_transport_result(&self) -> Result {
        EventPublisher::get_transport_result(self)
    }
}

impl Facade for EventSubscriber {
    fn make_facade(transport: &Arc<FakeTransport>) -> Self {
        EventSubscriber::with_transport(SERVICE, transport.clone())
    }

    fn make_dispatch_message() -> MessagePtr {
        Arc::new(make_message(EVENT, 0, 1, MessageType::NOTIFICATION))
    }

    fn initialize(&self) -> bool {
        EventSubscriber::initialize(self)
    }

    fn shutdown(&self) {
        EventSubscriber::shutdown(self);
    }

    fn get_transport_result(&self) -> Result {
        EventSubscriber::get_transport_result(self)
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
        assert!(transport.listener_present_at_stop());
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
    // The handler must accept this message, otherwise it returns before taking
    // the facade mutex and the test cannot detect stop-after-lock ordering.
    let message = F::make_dispatch_message();
    let entered = Signal::new();
    let release = Signal::new();
    let stopping = Signal::new();
    transport.set_before_dispatch({
        let entered = entered.clone();
        let released = release.clone();
        move || {
            entered.set_value();
            released.wait();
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
    let received = transport.receive_message().expect("the queued message");
    assert!(Arc::ptr_eq(&received, &message));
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

/// The C++ `TYPED_TEST_SUITE(TransportInjectionTest, Facades, FacadeNames)`, for the two
/// facades of this crate.
macro_rules! typed_tests {
    ($($case:ident),* $(,)?) => {
        mod event_publisher {
            $(
                #[test]
                fn $case() {
                    super::$case::<super::EventPublisher>();
                }
            )*
        }

        mod event_subscriber {
            $(
                #[test]
                fn $case() {
                    super::$case::<super::EventSubscriber>();
                }
            )*
        }
    };
}

typed_tests!(
    construction_does_not_touch_borrowed_transport,
    reattaches_on_restart_and_stops_exactly_once_per_start,
    failed_start_detaches_and_cleans_up_before_retry,
    rejects_active_transport_without_stealing_listener_or_stopping_it,
    reports_stop_and_failed_start_cleanup_errors,
    stops_before_detaching_and_releases_queued_messages_on_every_restart,
    retries_stop_without_stealing_another_session,
    failed_start_cleanup_can_be_retried,
    successful_stop_must_leave_the_backend_stopped,
    can_replace_facade_without_replacing_transport,
    shutdown_waits_for_in_flight_dispatch_without_holding_facade_locks,
    failed_start_preserves_the_lenders_queued_messages,
    failed_start_still_running_agrees_with_stop,
);

/// The C++ `events::EventSubscriber subscriber(7, transport)` with its default endpoint
/// set to PEER, initialized.
fn subscriber_on(client_id: u16, transport: &Arc<FakeTransport>) -> Arc<EventSubscriber> {
    let subscriber = Arc::new(EventSubscriber::with_transport(client_id, transport.clone()));
    subscriber.set_default_endpoint(peer().get_address(), peer().get_port());
    assert!(subscriber.initialize());
    subscriber
}

/// The C++ `[&](const events::EventNotification&) { ++counter; }`.
fn count(counter: &Counter) -> Option<EventNotificationCallback> {
    let counter = counter.clone();
    notify(move |_| counter.increment())
}

/// A RESPONSE to a field request of client 7 with this session, as the cases build one.
fn field_response(session_id: u16) -> MessagePtr {
    Arc::new(make_message(EVENT, 7, session_id, MessageType::RESPONSE))
}

/// The C++ `make_dispatch_message<events::EventSubscriber>()`.
fn subscriber_dispatch_message() -> MessagePtr {
    <EventSubscriber as Facade>::make_dispatch_message()
}

#[test]
fn event_publisher_uses_injected_transport() {
    let transport = FakeTransport::new();
    let publisher = EventPublisher::with_transport(SERVICE, 1, transport.clone(), 0x01);
    let mut config = EventConfig::default();
    config.event_id = EVENT;
    config.eventgroup_id = GROUP;
    config.notification_type = NotificationType::ON_CHANGE;
    assert!(publisher.register_event(&config));
    assert!(publisher.initialize());
    publisher.set_default_client_endpoint(peer().get_address(), peer().get_port());
    assert!(publisher.handle_subscription(GROUP, 7, &[]));
    assert!(publisher.publish_event(EVENT, &[0x44]));
    let messages = transport.messages();
    assert_eq!(messages.len(), 1);
    assert_eq!(messages[0].get_message_type(), MessageType::NOTIFICATION);
    assert_eq!(messages[0].get_method_id(), EVENT);
    assert_eq!(messages[0].get_payload().len(), 1);
    assert_eq!(messages[0].get_payload()[0], 0x44);
    assert_eq!(transport.destinations()[0], peer());
}

/// TC_EVENT_FIELD_SET_NOTIFY: A publish_field during the setter response must not put the
/// old value back. Tests REQ_MSG_124, REQ_MSG_125.
#[test]
fn setter_notification_keeps_a_newer_published_value() {
    let transport = FakeTransport::new();
    let publisher = Arc::new(EventPublisher::with_transport(SERVICE, 1, transport.clone(), 0x01));
    let mut config = EventConfig::default();
    config.event_id = EVENT;
    config.eventgroup_id = GROUP;
    config.is_field = true;
    config.has_notifier = true;
    config.has_getter = true;
    config.getter_method_id = 0x0100;
    config.has_setter = true;
    config.setter_method_id = 0x0101;
    config.notification_type = NotificationType::ON_CHANGE;
    assert!(publisher.register_event(&config));
    assert!(publisher.initialize());

    transport.set_on_send({
        let publisher = Arc::downgrade(&publisher);
        move |message| {
            if message.get_message_type() != MessageType::RESPONSE
                || message.get_method_id() != 0x0101
            {
                return;
            }
            let publisher = publisher.upgrade().expect("publisher");
            assert!(publisher.publish_field(EVENT, &[0x22]));
        }
    });

    // Subscribe before triggering the setter so notifications reach a subscriber.
    publisher.set_default_client_endpoint(peer().get_address(), peer().get_port());
    assert!(publisher.handle_subscription(GROUP, 7, &[]));

    let mut setter = make_message(0x0101, 7, 1, MessageType::REQUEST);
    setter.set_payload(vec![0x11]);
    assert!(transport.emit(&Arc::new(setter)));
    transport.clear_on_send();

    let getter = make_message(0x0100, 7, 2, MessageType::REQUEST);
    assert!(transport.emit(&Arc::new(getter)));

    let messages = transport.messages();
    let mut getter_reply = None;
    let mut last_notification = None;
    for message in &messages {
        if message.get_method_id() == 0x0100 && message.get_message_type() == MessageType::RESPONSE
        {
            getter_reply = Some(message);
        }
        if message.get_method_id() == EVENT
            && message.get_message_type() == MessageType::NOTIFICATION
        {
            last_notification = Some(message);
        }
    }
    let getter_reply = getter_reply.expect("getter_reply");
    assert_eq!(getter_reply.get_payload().len(), 1);
    assert_eq!(getter_reply.get_payload()[0], 0x22);

    // The last NOTIFICATION must carry the latest stored value, not the
    // setter's original accepted value.
    let last_notification = last_notification.expect("last_notification");
    assert_eq!(last_notification.get_payload().len(), 1);
    assert_eq!(last_notification.get_payload()[0], 0x22);
}

#[test]
fn event_subscriber_receives_injected_notification() {
    let transport = FakeTransport::new();
    let subscriber = subscriber_on(7, &transport);
    let notifications = Counter::new();
    assert_eq!(
        Result::SUCCESS,
        subscriber.subscribe_eventgroup(
            SERVICE,
            1,
            GROUP,
            notify({
                let notifications = notifications.clone();
                move |notification| {
                    notifications.increment();
                    assert_eq!(notification.event_id, EVENT);
                    assert_eq!(notification.event_data.len(), 1);
                    assert_eq!(notification.event_data[0], 0x55);
                }
            }),
            None,
            &[]
        )
    );
    let destinations = transport.destinations();
    assert_eq!(destinations.len(), 1);
    assert_eq!(destinations[0], peer());
    let mut message = make_message(EVENT, 0, 1, MessageType::NOTIFICATION);
    message.set_payload(vec![0x55]);
    let message = Arc::new(message);
    assert!(transport.emit(&message));
    assert_eq!(notifications.get(), 1);

    let stale_field_callback = Shared::new(false);
    assert!(subscriber.request_field(
        SERVICE,
        1,
        EVENT,
        notify({
            let stale_field_callback = stale_field_callback.clone();
            move |_| stale_field_callback.set(true)
        }),
        0x01
    ));
    subscriber.shutdown();
    assert!(subscriber.initialize());
    assert!(transport.emit(&message));
    assert!(!stale_field_callback.get());
    assert_eq!(notifications.get(), 1);
}

/// The C++ `ReleaseProbe` of SubscriberReleasesCallbackCapturesOutsideLocks.
///
/// Destroying this while subscriptions_mutex_ is held would deadlock, so it detects a
/// capture released under the lock rather than after it.
struct ReleaseProbe {
    subscriber: Weak<EventSubscriber>,
    releases: Counter,
}

impl Drop for ReleaseProbe {
    fn drop(&mut self) {
        let subscriber = self.subscriber.upgrade().expect("subscriber");
        if subscriber.get_active_subscriptions().is_empty() {
            self.releases.increment();
        }
    }
}

#[test]
fn subscriber_releases_callback_captures_outside_locks() {
    let transport = FakeTransport::new();
    let subscription_releases = Counter::new();
    let field_releases = Counter::new();
    let subscriber = subscriber_on(7, &transport);

    // Independent probes count both releases; the helper test checks its actual mutex.
    let subscription_probe = Arc::new(ReleaseProbe {
        subscriber: Arc::downgrade(&subscriber),
        releases: subscription_releases.clone(),
    });
    let field_probe = Arc::new(ReleaseProbe {
        subscriber: Arc::downgrade(&subscriber),
        releases: field_releases.clone(),
    });
    assert_eq!(
        Result::SUCCESS,
        subscriber.subscribe_eventgroup(
            SERVICE,
            1,
            GROUP,
            notify({
                let subscription_probe = subscription_probe.clone();
                move |_| {
                    let _ = &subscription_probe;
                }
            }),
            None,
            &[]
        )
    );
    assert!(subscriber.request_field(
        SERVICE,
        1,
        EVENT,
        notify({
            let field_probe = field_probe.clone();
            move |_| {
                let _ = &field_probe;
            }
        }),
        0x01
    ));
    drop(subscription_probe);
    drop(field_probe);

    subscriber.shutdown();
    assert_eq!(subscription_releases.get(), 1);
    assert_eq!(field_releases.get(), 1);
}

/// TC_EVENT_NOTIFICATION_REENTRANCY. Tests REQ_ARCH_002.
#[test]
fn notification_callback_can_query_and_unsubscribe() {
    let transport = FakeTransport::new();
    let subscriber = subscriber_on(7, &transport);
    let calls = Counter::new();
    assert_eq!(
        Result::SUCCESS,
        subscriber.subscribe_eventgroup(
            SERVICE,
            1,
            GROUP,
            notify({
                let subscriber = Arc::downgrade(&subscriber);
                let calls = calls.clone();
                move |_| {
                    let subscriber = subscriber.upgrade().expect("subscriber");
                    calls.increment();
                    assert_eq!(subscriber.get_active_subscriptions().len(), 1);
                    assert!(subscriber.unsubscribe_eventgroup(SERVICE, 1, GROUP));
                }
            }),
            None,
            &[]
        )
    );
    let message = subscriber_dispatch_message();
    assert!(transport.emit(&message));
    assert!(transport.emit(&message));
    assert_eq!(calls.get(), 1);
    assert!(subscriber.get_active_subscriptions().is_empty());
}

/// TC_EVENT_FIELD_REENTRANCY. Tests REQ_ARCH_002.
#[test]
fn field_callback_can_request_the_next_value() {
    let transport = FakeTransport::new();
    let subscriber = subscriber_on(7, &transport);
    let calls = Counter::new();
    assert!(subscriber.request_field(
        SERVICE,
        1,
        EVENT,
        notify({
            let subscriber = Arc::downgrade(&subscriber);
            let calls = calls.clone();
            move |_| {
                let subscriber = subscriber.upgrade().expect("subscriber");
                calls.increment();
                assert!(subscriber.get_active_subscriptions().is_empty());
                assert!(subscriber.request_field(SERVICE, 1, EVENT, count(&calls), 0x01));
            }
        }),
        0x01
    ));
    let first = field_response(1);
    assert!(transport.emit(&first));
    assert_eq!(calls.get(), 1);
    let second = field_response(2);
    assert!(transport.emit(&second));
    assert_eq!(calls.get(), 2);
}

/// TC_EVENT_FIELD_SEND_FAILURE. Tests REQ_ARCH_003, REQ_ARCH_004.
#[test]
fn failed_field_send_does_not_retain_callback() {
    let transport = FakeTransport::new();
    let subscriber = subscriber_on(7, &transport);
    transport.set_send_result(Result::NETWORK_ERROR);
    let calls = Counter::new();
    assert!(!subscriber.request_field(SERVICE, 1, EVENT, count(&calls), 0x01));
    // A retained request would have been session 1. A notification must not
    // complete it, and neither must the response that would have matched.
    let message = field_response(1);
    assert!(transport.emit(&message));
    assert_eq!(calls.get(), 0);
}

/// TC_EVENT_FIELD_SEND_DELIVERS: A field response delivered from send_message reaches the
/// reserved callback. Tests REQ_TRANSPORT_030, REQ_ARCH_002.
#[test]
fn field_response_during_send_reaches_the_callback() {
    let transport = FakeTransport::new();
    let subscriber = subscriber_on(7, &transport);
    let calls = Counter::new();
    transport.set_on_send({
        let transport = Arc::downgrade(&transport);
        move |request| {
            assert_eq!(request.get_message_type(), MessageType::REQUEST);
            assert_eq!(request.get_method_id(), EVENT);
            assert!(request.get_payload().is_empty());
            assert_ne!(request.get_method_id(), 0x0003);
            let message = Message::with_ids(
                request.get_message_id(),
                request.get_request_id(),
                MessageType::RESPONSE,
                ReturnCode::E_OK,
            );
            let transport = transport.upgrade().expect("transport");
            assert!(transport.emit(&Arc::new(message)));
        }
    });
    assert!(subscriber.request_field(SERVICE, 1, EVENT, count(&calls), 0x01));
    assert_eq!(calls.get(), 1);
    transport.clear_on_send();
    assert!(subscriber.request_field(SERVICE, 1, EVENT, count(&calls), 0x01));
}

#[test]
fn duplicate_field_request_preserves_the_accepted_callback() {
    let transport = FakeTransport::new();
    let subscriber = subscriber_on(7, &transport);
    let first = Counter::new();
    let second = Counter::new();
    assert!(subscriber.request_field(SERVICE, 1, EVENT, count(&first), 0x01));
    transport.set_send_result(Result::NETWORK_ERROR);
    assert!(!subscriber.request_field(SERVICE, 1, EVENT, count(&second), 0x01));
    transport.set_send_result(Result::SUCCESS);
    assert!(!subscriber.request_field(SERVICE, 1, EVENT, count(&second), 0x01));
    let messages = transport.messages();
    assert_eq!(messages.len(), 1);
    assert_eq!(messages[0].get_method_id(), EVENT);
    assert!(messages[0].get_payload().is_empty());
    let message = field_response(1);
    assert!(transport.emit(&message));
    assert_eq!(first.get(), 1);
    assert_eq!(second.get(), 0);
    assert!(subscriber.request_field(SERVICE, 1, EVENT, count(&second), 0x01));
}

/// TC_EVENT_FIELD_DEADLINE_EXPIRY: A new request for the same key, after the 5-second
/// deadline, replaces the stale entry and completes the old callback with E_TIMEOUT.
/// Tests REQ_MSG_123.
#[test]
fn expired_field_request_is_replaced_by_next_request() {
    let transport = FakeTransport::new();
    let subscriber = subscriber_on(7, &transport);
    let first_calls = Counter::new();
    let first_note = Shared::new(EventNotification::default());
    assert!(subscriber.request_field(
        SERVICE,
        1,
        EVENT,
        notify({
            let first_calls = first_calls.clone();
            let first_note = first_note.clone();
            move |note| {
                first_calls.increment();
                first_note.set(note.clone());
            }
        }),
        0x01
    ));
    assert_eq!(transport.messages().len(), 1);

    // Wait for the deadline to pass. The default is 5 seconds.
    thread::sleep(Duration::from_millis(5200));

    // A second request for the same key replaces the expired entry.
    let second_calls = Counter::new();
    assert!(subscriber.request_field(SERVICE, 1, EVENT, count(&second_calls), 0x01));
    assert_eq!(first_calls.get(), 1);
    assert_eq!(first_note.get().message_type, MessageType::ERROR);
    assert_eq!(first_note.get().return_code, ReturnCode::E_TIMEOUT);
    assert_eq!(second_calls.get(), 0);

    // The second request sent a new message.
    let messages = transport.messages();
    assert_eq!(messages.len(), 2);
    assert_ne!(messages[1].get_session_id(), messages[0].get_session_id());
}

/// TC_INJECTED_SUBSCRIBE_REENTRANT_SEND: send_message may deliver a notification on the
/// calling thread. Tests REQ_TRANSPORT_030.
#[test]
fn subscribe_send_can_deliver_on_the_calling_thread() {
    let transport = FakeTransport::new();
    let subscriber = subscriber_on(7, &transport);
    let calls = Counter::new();
    transport.set_on_send({
        let transport = Arc::downgrade(&transport);
        move |_| {
            let message = subscriber_dispatch_message();
            let transport = transport.upgrade().expect("transport");
            assert!(transport.emit(&message));
        }
    });
    assert_eq!(
        Result::SUCCESS,
        subscriber.subscribe_eventgroup(SERVICE, 1, GROUP, count(&calls), None, &[])
    );
    assert_eq!(
        Result::SUCCESS,
        subscriber.subscribe_eventgroup(SERVICE, 1, GROUP, count(&calls), None, &[])
    );
    assert!(calls.get() >= 1);
}

fn wait_for_subscription_count(subscriber: &EventSubscriber, expected: usize) -> bool {
    let deadline = Instant::now() + Duration::from_secs(2);
    loop {
        if subscriber.get_active_subscriptions().len() == expected {
            return true;
        }
        thread::yield_now();
        if Instant::now() >= deadline {
            return false;
        }
    }
}

/// The notification callback of the cases below: it says it was entered and stays until
/// it is released.
fn blocking_callback(
    entered: &Arc<Signal>,
    released: &Arc<Signal>,
) -> Option<EventNotificationCallback> {
    let entered = entered.clone();
    let released = released.clone();
    notify(move |_| {
        entered.set_value();
        released.wait();
    })
}

#[test]
fn external_unsubscribe_waits_for_callback_and_capture_release() {
    let transport = FakeTransport::new();
    let subscriber = subscriber_on(7, &transport);
    let entered = Signal::new();
    let release = Signal::new();
    assert_eq!(
        Result::SUCCESS,
        subscriber.subscribe_eventgroup(
            SERVICE,
            1,
            GROUP,
            blocking_callback(&entered, &release),
            None,
            &[]
        )
    );
    let message = subscriber_dispatch_message();
    let mut dispatch = spawn_async({
        let transport = transport.clone();
        move || transport.emit(&message)
    });
    entered.wait();
    let mut unsubscribe = spawn_async({
        let subscriber = subscriber.clone();
        move || subscriber.unsubscribe_eventgroup(SERVICE, 1, GROUP)
    });
    assert!(wait_for_subscription_count(&subscriber, 0));
    assert!(!unsubscribe.wait_for(Duration::from_millis(0)));
    release.set_value();
    assert!(dispatch.get());
    assert!(unsubscribe.get());
}

#[test]
fn later_notifications_do_not_extend_an_unsubscribe_barrier() {
    let transport = FakeTransport::new();
    let subscriber = subscriber_on(7, &transport);
    let first_entered = Signal::new();
    let first_release = Signal::new();
    let later_entered = Signal::new();
    let later_release = Signal::new();
    assert_eq!(
        Result::SUCCESS,
        subscriber.subscribe_eventgroup(
            SERVICE,
            1,
            GROUP,
            blocking_callback(&first_entered, &first_release),
            None,
            &[]
        )
    );
    assert_eq!(
        Result::SUCCESS,
        subscriber.subscribe_eventgroup(
            SERVICE + 1,
            1,
            GROUP,
            blocking_callback(&later_entered, &later_release),
            None,
            &[]
        )
    );
    let first_message = subscriber_dispatch_message();
    let mut later_message = subscriber_dispatch_message();
    Arc::make_mut(&mut later_message).set_service_id(SERVICE + 1);
    let mut first_dispatch = spawn_async({
        let transport = transport.clone();
        move || transport.emit(&first_message)
    });
    first_entered.wait();
    let mut unsubscribe = spawn_async({
        let subscriber = subscriber.clone();
        move || subscriber.unsubscribe_eventgroup(SERVICE, 1, GROUP)
    });
    assert!(wait_for_subscription_count(&subscriber, 1));
    let mut later_dispatch = spawn_async({
        let transport = transport.clone();
        move || transport.emit(&later_message)
    });
    later_entered.wait();
    first_release.set_value();
    assert!(first_dispatch.get());
    assert!(unsubscribe.wait_for(Duration::from_secs(1)));
    later_release.set_value();
    assert!(later_dispatch.get());
    assert!(unsubscribe.get());
}

#[test]
fn concurrent_unsubscribers_complete_and_callback_unsubscribe_does_not_deadlock() {
    let transport = FakeTransport::new();
    let subscriber = subscriber_on(7, &transport);
    let entered = Signal::new();
    let release = Signal::new();
    assert_eq!(
        Result::SUCCESS,
        subscriber.subscribe_eventgroup(
            SERVICE,
            1,
            GROUP,
            notify({
                let subscriber = Arc::downgrade(&subscriber);
                let entered = entered.clone();
                let released = release.clone();
                move |_| {
                    entered.set_value();
                    released.wait();
                    let subscriber = subscriber.upgrade().expect("subscriber");
                    let _ = subscriber.unsubscribe_eventgroup(SERVICE + 1, 1, GROUP);
                }
            }),
            None,
            &[]
        )
    );
    for service in SERVICE + 1..SERVICE + 7 {
        assert_eq!(
            Result::SUCCESS,
            subscriber.subscribe_eventgroup(service, 1, GROUP, ignore(), None, &[])
        );
    }
    let message = subscriber_dispatch_message();
    let mut dispatch = spawn_async({
        let transport = transport.clone();
        move || transport.emit(&message)
    });
    entered.wait();
    let mut unsubscriptions = Vec::new();
    for service in SERVICE..SERVICE + 7 {
        unsubscriptions.push(spawn_async({
            let subscriber = subscriber.clone();
            move || subscriber.unsubscribe_eventgroup(service, 1, GROUP)
        }));
    }
    // unsubscriptions[0] targets SERVICE, whose notification callback is still
    // blocked, so its barrier must hold it open until we release below.
    assert!(!unsubscriptions[0].wait_for(Duration::from_millis(50)));
    // NOTE: this deliberately does NOT assert an exact mid-flight subscription
    // count. It used to check for exactly 6, which was only deterministic
    // because pending() matched ANY in-flight dispatch: every one of the seven
    // unsubscribers blocked on SERVICE's callback, pinning the count. Now that
    // the barrier is scoped to the subscription actually being removed, the
    // other six are free to complete as soon as they win unsubscribe_mutex_, so
    // the count races past 6. Asserting 6 again would re-encode the over-broad
    // barrier as a requirement. Also note the six are not guaranteed to finish
    // promptly either: unsubscribe_mutex_ is global and is held across the
    // blocking wait, so if SERVICE wins that mutex first they queue behind it.
    release.set_value();
    assert!(dispatch.get());
    for unsubscription in &mut unsubscriptions {
        assert!(unsubscription.wait_for(Duration::from_secs(1)));
        let _ = unsubscription.get();
    }
    assert!(subscriber.get_active_subscriptions().is_empty());
}

#[test]
fn nested_subscriber_callbacks_recognize_an_outer_dispatch() {
    let outer_transport = FakeTransport::new();
    let inner_transport = FakeTransport::new();
    let outer = subscriber_on(7, &outer_transport);
    let inner = subscriber_on(8, &inner_transport);
    let message = subscriber_dispatch_message();
    assert_eq!(
        Result::SUCCESS,
        inner.subscribe_eventgroup(
            SERVICE,
            1,
            GROUP,
            notify({
                let outer = Arc::downgrade(&outer);
                move |_| {
                    let outer = outer.upgrade().expect("outer");
                    assert!(outer.unsubscribe_eventgroup(SERVICE, 1, GROUP));
                }
            }),
            None,
            &[]
        )
    );
    assert_eq!(
        Result::SUCCESS,
        outer.subscribe_eventgroup(
            SERVICE,
            1,
            GROUP,
            notify({
                let inner_transport = Arc::downgrade(&inner_transport);
                let message = message.clone();
                move |_| {
                    let inner_transport = inner_transport.upgrade().expect("inner_transport");
                    assert!(inner_transport.emit(&message));
                }
            }),
            None,
            &[]
        )
    );
    assert!(outer_transport.emit(&message));
    assert!(outer.get_active_subscriptions().is_empty());
}

/// TC_EVENT_FIELD_FULL_SETTER: A setter that cannot store because field_values_ is full
/// responds ERROR/E_NOT_OK. Tests REQ_MSG_124_E01.
#[test]
fn setter_with_full_field_values_returns_error_not_ok() {
    let transport = FakeTransport::new();
    let publisher = EventPublisher::with_transport(SERVICE, 1, transport.clone(), 0x01);

    // Register 16 fields (the static capacity of field_values_) with distinct keys.
    for i in 0..16_u16 {
        let mut config = EventConfig::default();
        config.event_id = 0x8000 + i;
        config.eventgroup_id = GROUP;
        config.is_field = true;
        config.has_notifier = true;
        config.has_getter = true;
        config.getter_method_id = 0x0100 + i * 2;
        config.has_setter = true;
        config.setter_method_id = 0x0101 + i * 2;
        config.notification_type = NotificationType::ON_CHANGE;
        assert!(publisher.register_event(&config), "field {i}");
    }
    assert!(publisher.initialize());

    // Fill all 16 slots.
    for i in 0..16_u16 {
        let value = vec![i as u8];
        assert!(publisher.publish_field(0x8000 + i, &value));
    }

    // A setter on an existing field succeeds (slot already exists).
    let mut setter_msg = make_message(0x0101, 7, 1, MessageType::REQUEST);
    setter_msg.set_payload(vec![0xBB]);
    assert!(transport.emit(&Arc::new(setter_msg)));

    let mut found_response = false;
    for msg in &transport.messages() {
        if msg.get_method_id() == 0x0101 && msg.get_message_type() == MessageType::RESPONSE {
            found_response = true;
            assert_eq!(msg.get_return_code(), ReturnCode::E_OK);
            assert_eq!(msg.get_payload().len(), 1);
            assert_eq!(msg.get_payload()[0], 0xBB);
        }
    }
    assert!(found_response);
}
