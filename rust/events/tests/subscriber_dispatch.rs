// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0
//
// Ported from tests/test_subscriber_dispatch.cpp, Copyright (c) 2025 Vinicius Tadeu Zein.

// tests/test_subscriber_dispatch.cpp. Every case there has a counterpart here but
// DestructorDoesNotPropagateTransportStopException: its transport throws from stop(), and
// the Rust build aborts on panic, so a transport cannot fail that way. The members of the
// C++ FakeTransport that only that case sets (start_result, stop_result,
// remain_running_on_stop, on_stop) are left out with it.
//
// A callback the subscriber keeps holds the subscriber weakly, as the C++ lambda holds a
// reference: the subscriber is still destroyed at the end of the case.
//
// Regression tests for the PR #345 review follow-ups in EventSubscriberImpl
// (src/events/event_subscriber.cpp):
//   B1 - thread_local DispatchFrame::current_frame replaced by a PAL ThreadId.
//   B4 - unsubscribe_eventgroup() barrier must not be gated on `removed`.
//   B5 - shutdown() must drain in-flight dispatches and hand off with any
//        parked external unsubscriber before tearing down.
//   S1 - the barrier must be scoped to the specific subscription, not to a
//        global dispatch ticket.
//   S2 - make_field_key() is intentionally NOT instance-scoped (a SOME/IP
//        notification carries no instance id); this is a characterization
//        test locking in that documented behavior, not a bug fix.
//   O2 - ~EventSubscriberImpl() must not let an exception from a caller's
//        ITransport::stop() escape (it is effectively noexcept).

mod common;

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use opensomeip_common::Result;
use opensomeip_events::EventSubscriber;
use opensomeip_someip::{Message, MessageId, MessagePtr, MessageType, RequestId, ReturnCode};
use opensomeip_transport::{Endpoint, ITransport, ITransportListenerPtr};

use common::{CallbackReleaseGuard, Counter, Shared, Signal, ignore, notify, spawn_async};

const SERVICE: u16 = 0x2001;
const SERVICE_B: u16 = 0x2002;
const EVENT: u16 = 0x9001;
const GROUP_A: u16 = 0x0001;
const GROUP_B: u16 = 0x0002;

/// The C++ `PEER`.
fn peer() -> Endpoint {
    Endpoint::new(b"192.0.2.10", 32001)
}

struct FakeState {
    send_result: Result,
    messages: Vec<Message>,
    destinations: Vec<Endpoint>,
    listener: Option<ITransportListenerPtr>,
}

/// The C++ `FakeTransport`. Same shape as TransportInjectionTest's FakeTransport
/// (tests/test_transport_injection.cpp), trimmed to what these tests need.
struct FakeTransport {
    running: AtomicBool,
    state: Mutex<FakeState>,
}

impl ITransport for FakeTransport {
    fn send_message(&self, message: &Message, endpoint: &Endpoint) -> Result {
        if !self.running.load(Ordering::SeqCst) {
            return Result::NOT_CONNECTED;
        }
        let mut state = self.state.lock().unwrap();
        if state.send_result != Result::SUCCESS {
            return state.send_result;
        }
        state.messages.push(message.clone());
        state.destinations.push(endpoint.clone());
        Result::SUCCESS
    }

    fn receive_message(&self) -> Option<MessagePtr> {
        None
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
        Endpoint::new(b"192.0.2.11", 32002)
    }

    fn set_listener(&self, listener: Option<ITransportListenerPtr>) {
        self.state.lock().unwrap().listener = listener;
    }

    fn start(&self) -> Result {
        self.running.store(true, Ordering::SeqCst);
        Result::SUCCESS
    }

    fn stop(&self) -> Result {
        self.running.store(false, Ordering::SeqCst);
        Result::SUCCESS
    }

    fn is_running(&self) -> bool {
        self.running.load(Ordering::SeqCst)
    }
}

impl FakeTransport {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            running: AtomicBool::new(false),
            state: Mutex::new(FakeState {
                send_result: Result::SUCCESS,
                messages: Vec::new(),
                destinations: Vec::new(),
                listener: None,
            }),
        })
    }

    fn listener(&self) -> Option<ITransportListenerPtr> {
        self.state.lock().unwrap().listener.clone()
    }

    /// The C++ `emit(message)`, from the default sender PEER.
    fn emit(&self, message: &MessagePtr) -> bool {
        let target = {
            let state = self.state.lock().unwrap();
            if !self.running.load(Ordering::SeqCst) {
                return false;
            }
            let Some(target) = state.listener.clone() else {
                return false;
            };
            target
        };
        target.on_message_received_with_destination(message, &peer(), &self.get_local_endpoint());
        true
    }

    /// The C++ `transport.send_result = result`.
    fn set_send_result(&self, result: Result) {
        self.state.lock().unwrap().send_result = result;
    }

    /// The C++ `transport.messages.size()`.
    fn messages_len(&self) -> usize {
        self.state.lock().unwrap().messages.len()
    }
}

/// The C++ `make_notification(service_id, event_id, payload_byte)`.
fn make_notification_with(service_id: u16, event_id: u16, payload_byte: u8) -> MessagePtr {
    let mut message = Message::with_ids(
        MessageId::new(service_id, event_id),
        RequestId::new(0, 1),
        MessageType::NOTIFICATION,
        ReturnCode::E_OK,
    );
    message.set_payload(vec![payload_byte]);
    Arc::new(message)
}

/// The C++ `make_notification(service_id, event_id)`: payload byte 0.
fn make_notification(service_id: u16, event_id: u16) -> MessagePtr {
    make_notification_with(service_id, event_id, 0)
}

/// A RESPONSE to a field request of client 5 with this session, as the cases build one.
fn make_response(session_id: u16) -> Message {
    Message::with_ids(
        MessageId::new(SERVICE, EVENT),
        RequestId::new(5, session_id),
        MessageType::RESPONSE,
        ReturnCode::E_OK,
    )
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

/// The C++ `events::EventSubscriber subscriber(client_id, transport)` with its default
/// endpoint set to PEER, initialized.
fn subscriber_on(client_id: u16, transport: &Arc<FakeTransport>) -> Arc<EventSubscriber> {
    let subscriber = Arc::new(EventSubscriber::with_transport(client_id, transport.clone()));
    subscriber.set_default_endpoint(peer().get_address(), peer().get_port());
    assert!(subscriber.initialize());
    subscriber
}

#[test]
fn scope_exit_releases_callback_before_joining() {
    let entered = Signal::new();
    let release = Signal::new();
    let released = release.clone();
    let mut dispatch;
    {
        let _release_guard = CallbackReleaseGuard::new(&release);
        let entered_in = entered.clone();
        dispatch = spawn_async(move || {
            entered_in.set_value();
            released.wait_for(Duration::from_secs(5))
        });
        assert!(entered.wait_for(Duration::from_secs(2)));
        // No explicit release: the same cleanup runs on assertion failure.
    }
    assert!(dispatch.wait_for(Duration::from_secs(2)));
    assert!(dispatch.get());
}

#[test]
fn missing_callback_entry_has_a_bounded_wait() {
    let entered = Signal::new();
    let release = Signal::new();
    let released = release.clone();
    let mut dispatch;
    let mut release_guard = CallbackReleaseGuard::new(&release);
    dispatch = spawn_async(|| {});
    assert!(!entered.wait_for(Duration::from_millis(20)));
    release_guard.release();
    release_guard.release();
    assert!(released.wait_for(Duration::from_millis(0)));
    assert!(dispatch.wait_for(Duration::from_secs(2)));
    dispatch.get();
}

/// TC_EVENT_UNAMBIGUOUS_SUBSCRIPTION. Tests REQ_ARCH_002.
#[test]
fn rejects_ambiguous_service_subscriptions_without_replacing_callback() {
    let transport = FakeTransport::new();
    let subscriber = subscriber_on(1, &transport);
    let original_calls = Counter::new();
    let other_calls = Counter::new();
    assert_eq!(
        Result::SUCCESS,
        subscriber.subscribe_eventgroup(
            SERVICE,
            1,
            GROUP_A,
            notify({
                let original_calls = original_calls.clone();
                move |notification| {
                    original_calls.increment();
                    assert_eq!(notification.instance_id, 1);
                }
            }),
            None,
            &[]
        )
    );
    let sent = transport.messages_len();
    let count_other = || {
        let other_calls = other_calls.clone();
        notify(move |_| other_calls.increment())
    };
    assert_eq!(
        subscriber.subscribe_eventgroup(SERVICE, 1, GROUP_B, count_other(), None, &[]),
        Result::SUBSCRIPTION_FAILED
    );
    assert_eq!(
        subscriber.subscribe_eventgroup(SERVICE, 2, GROUP_A, count_other(), None, &[]),
        Result::SUBSCRIPTION_FAILED
    );
    assert_eq!(transport.messages_len(), sent);
    assert_eq!(subscriber.get_active_subscriptions().len(), 1);
    let message = make_notification(SERVICE, EVENT);
    assert!(transport.emit(&message));
    assert_eq!(original_calls.get(), 1);
    assert_eq!(other_calls.get(), 0);

    assert_eq!(
        Result::SUCCESS,
        subscriber.subscribe_eventgroup(SERVICE, 1, GROUP_A, count_other(), None, &[])
    );
    assert!(transport.emit(&message));
    assert_eq!(original_calls.get(), 1);
    assert_eq!(other_calls.get(), 1);

    assert!(subscriber.unsubscribe_eventgroup(SERVICE, 1, GROUP_A));
    assert_eq!(
        Result::SUCCESS,
        subscriber.subscribe_eventgroup(
            SERVICE,
            2,
            GROUP_B,
            notify({
                let other_calls = other_calls.clone();
                move |notification| {
                    other_calls.increment();
                    assert_eq!(notification.instance_id, 2);
                }
            }),
            None,
            &[]
        )
    );
    assert!(transport.emit(&message));
    assert_eq!(other_calls.get(), 2);
}

#[test]
fn different_services_remain_independently_routable() {
    let transport = FakeTransport::new();
    let subscriber = subscriber_on(1, &transport);
    let first = Counter::new();
    let second = Counter::new();
    assert_eq!(
        Result::SUCCESS,
        subscriber.subscribe_eventgroup(
            SERVICE,
            1,
            GROUP_A,
            notify({
                let first = first.clone();
                move |_| first.increment()
            }),
            None,
            &[]
        )
    );
    assert_eq!(
        Result::SUCCESS,
        subscriber.subscribe_eventgroup(
            SERVICE_B,
            2,
            GROUP_B,
            notify({
                let second = second.clone();
                move |_| second.increment()
            }),
            None,
            &[]
        )
    );
    let mut message = make_notification(SERVICE, EVENT);
    assert!(transport.emit(&message));
    assert_eq!(first.get(), 1);
    assert_eq!(second.get(), 0);
    Arc::make_mut(&mut message).set_service_id(SERVICE_B);
    assert!(transport.emit(&message));
    assert_eq!(first.get(), 1);
    assert_eq!(second.get(), 1);
}

#[test]
fn failed_subscription_does_not_reserve_the_service() {
    let transport = FakeTransport::new();
    let subscriber = subscriber_on(1, &transport);
    transport.set_send_result(Result::NETWORK_ERROR);
    assert_eq!(
        subscriber.subscribe_eventgroup(SERVICE, 1, GROUP_A, ignore(), None, &[]),
        Result::NETWORK_ERROR
    );
    assert!(subscriber.get_active_subscriptions().is_empty());
    transport.set_send_result(Result::SUCCESS);
    assert_eq!(
        Result::SUCCESS,
        subscriber.subscribe_eventgroup(SERVICE, 2, GROUP_B, ignore(), None, &[])
    );
}

/// TC_EVENT_RENEWAL_KEEPS_LIVE: A failed exact-key renewal does not erase the
/// subscription already in use. Tests REQ_TRANSPORT_030.
#[test]
fn failed_renewal_keeps_the_live_subscription() {
    let transport = FakeTransport::new();
    let subscriber = subscriber_on(1, &transport);
    let calls = Counter::new();
    assert_eq!(
        Result::SUCCESS,
        subscriber.subscribe_eventgroup(
            SERVICE,
            1,
            GROUP_A,
            notify({
                let calls = calls.clone();
                move |_| calls.increment()
            }),
            None,
            &[]
        )
    );

    transport.set_send_result(Result::NETWORK_ERROR);
    assert_eq!(
        subscriber.subscribe_eventgroup(
            SERVICE,
            1,
            GROUP_A,
            notify({
                let calls = calls.clone();
                move |_| calls.add(100)
            }),
            None,
            &[]
        ),
        Result::NETWORK_ERROR
    );

    subscriber.set_default_endpoint(b"0.0.0.0", 0);
    assert_eq!(
        subscriber.subscribe_eventgroup(SERVICE, 1, GROUP_A, ignore(), None, &[]),
        Result::INVALID_ENDPOINT
    );

    let message = make_notification(SERVICE, EVENT);
    assert!(transport.emit(&message));
    assert_eq!(calls.get(), 1);
    assert_eq!(subscriber.get_active_subscriptions().len(), 1);
}

/// The notification callback of the cases below: it says it was entered and stays until
/// it is released.
fn blocking_callback(
    entered: &Arc<Signal>,
    released: &Arc<Signal>,
) -> Option<opensomeip_events::EventNotificationCallback> {
    let entered = entered.clone();
    let released = released.clone();
    notify(move |_| {
        entered.set_value();
        assert!(released.wait_for(Duration::from_secs(5)));
    })
}

// ---------------------------------------------------------------------------
// B1: DispatchFrame reentrancy is keyed on a PAL thread id, not a thread_local
// chain. This is directly observable on host as: a call to
// unsubscribe_eventgroup() for a subscription from a DIFFERENT thread than the
// one currently running that subscription's notification callback must take
// the external (blocking) path, never the reentrant one -- even though a
// dispatch for that exact subscription is active "somewhere".
// ---------------------------------------------------------------------------
#[test]
fn reentrancy_is_per_calling_thread_not_global() {
    let transport = FakeTransport::new();
    let subscriber = subscriber_on(1, &transport);

    let entered = Signal::new();
    let release = Signal::new();
    let mut dispatch;
    let mut unsubscribe;
    let mut release_guard = CallbackReleaseGuard::new(&release);
    assert_eq!(
        Result::SUCCESS,
        subscriber.subscribe_eventgroup(
            SERVICE,
            1,
            GROUP_A,
            blocking_callback(&entered, &release),
            None,
            &[]
        )
    );

    let message = make_notification(SERVICE, EVENT);
    dispatch = spawn_async({
        let transport = transport.clone();
        move || transport.emit(&message)
    });
    assert!(entered.wait_for(Duration::from_secs(2)));

    // Different thread than the one running the callback above: must be
    // treated as external and block on the barrier, not skip it as reentrant.
    unsubscribe = spawn_async({
        let subscriber = subscriber.clone();
        move || subscriber.unsubscribe_eventgroup(SERVICE, 1, GROUP_A)
    });

    assert!(
        !unsubscribe.wait_for(Duration::from_millis(200)),
        "a call from an unrelated thread must not be misidentified as reentrant"
    );

    release_guard.release();
    assert!(dispatch.wait_for(Duration::from_secs(2)));
    assert!(dispatch.get());
    assert!(unsubscribe.wait_for(Duration::from_secs(2)));
    assert!(unsubscribe.get());
}

// ---------------------------------------------------------------------------
// B4: the barrier must run whether or not this particular call erased the
// subscription. Reproduces "idempotent teardown": a callback reentrantly
// unsubscribes itself (erasing the entry) and then keeps using its captured
// state; a concurrent EXTERNAL unsubscribe() for the same, now-already-gone
// subscription must still wait for that callback to finish.
//
// Against the original code this call returns `false` immediately without
// waiting (bug); after the fix it blocks until the callback (and its
// DispatchFrame) is done.
// ---------------------------------------------------------------------------
#[test]
fn external_unsubscribe_waits_even_when_already_removed() {
    let transport = FakeTransport::new();
    let subscriber = subscriber_on(2, &transport);

    let erased = Signal::new();
    let release = Signal::new();
    let mut dispatch;
    let mut second_unsubscribe;
    let mut release_guard = CallbackReleaseGuard::new(&release);
    assert_eq!(
        Result::SUCCESS,
        subscriber.subscribe_eventgroup(
            SERVICE,
            1,
            GROUP_A,
            notify({
                let subscriber = Arc::downgrade(&subscriber);
                let erased = erased.clone();
                let released = release.clone();
                move |_| {
                    // Reentrant self-unsubscribe: erases the subscription while this
                    // DispatchFrame (and this callback's captured state) is still alive.
                    let subscriber = subscriber.upgrade().expect("subscriber");
                    assert!(subscriber.unsubscribe_eventgroup(SERVICE, 1, GROUP_A));
                    erased.set_value();
                    assert!(released.wait_for(Duration::from_secs(5)));
                }
            }),
            None,
            &[]
        )
    );

    let message = make_notification(SERVICE, EVENT);
    dispatch = spawn_async({
        let transport = transport.clone();
        move || transport.emit(&message)
    });
    assert!(erased.wait_for(Duration::from_secs(2)));
    assert!(wait_for_subscription_count(&subscriber, 0));

    // External, idempotent second unsubscribe of the same (already-gone)
    // subscription while the original callback is still running.
    second_unsubscribe = spawn_async({
        let subscriber = subscriber.clone();
        move || subscriber.unsubscribe_eventgroup(SERVICE, 1, GROUP_A)
    });

    assert!(
        !second_unsubscribe.wait_for(Duration::from_millis(200)),
        "must wait for the in-flight callback even though nothing is left to erase"
    );

    release_guard.release();
    assert!(dispatch.wait_for(Duration::from_secs(2)));
    assert!(dispatch.get());
    assert!(second_unsubscribe.wait_for(Duration::from_secs(2)));
    assert!(!second_unsubscribe.get()); // genuinely not found this time
}

// ---------------------------------------------------------------------------
// B5: shutdown() must drain any active DispatchFrame before returning (and,
// transitively, before the destructor tears down dispatch_mutex_ /
// dispatch_drained_). Against the original code shutdown() returns while the
// callback is still executing; after the fix it blocks until the callback
// completes.
// ---------------------------------------------------------------------------
#[test]
fn shutdown_drains_in_flight_dispatch_before_returning() {
    let transport = FakeTransport::new();
    let subscriber = subscriber_on(3, &transport);

    let entered = Signal::new();
    let release = Signal::new();
    let mut dispatch;
    let mut shutdown;
    let mut release_guard = CallbackReleaseGuard::new(&release);
    assert_eq!(
        Result::SUCCESS,
        subscriber.subscribe_eventgroup(
            SERVICE,
            1,
            GROUP_A,
            blocking_callback(&entered, &release),
            None,
            &[]
        )
    );

    let message = make_notification(SERVICE, EVENT);
    dispatch = spawn_async({
        let transport = transport.clone();
        move || transport.emit(&message)
    });
    assert!(entered.wait_for(Duration::from_secs(2)));

    shutdown = spawn_async({
        let subscriber = subscriber.clone();
        move || subscriber.shutdown()
    });
    assert!(
        !shutdown.wait_for(Duration::from_millis(200)),
        "shutdown() must not return while a notification callback is still running"
    );

    release_guard.release();
    assert!(dispatch.wait_for(Duration::from_secs(2)));
    assert!(dispatch.get());
    assert!(shutdown.wait_for(Duration::from_secs(2)));
    shutdown.get();
}

// ---------------------------------------------------------------------------
// S1: the barrier must be scoped to the specific subscription. Unsubscribing
// an unrelated eventgroup must not block on some other eventgroup's in-flight
// callback. Against the original code (global ticket cutoff, no key check)
// this call blocks until the unrelated callback returns; after the fix it
// completes immediately.
// ---------------------------------------------------------------------------
#[test]
fn unsubscribe_is_scoped_to_its_own_subscription() {
    let transport = FakeTransport::new();
    let subscriber = subscriber_on(4, &transport);

    let entered = Signal::new();
    let release = Signal::new();
    let mut dispatch;
    let mut unrelated_unsubscribe;
    let mut release_guard = CallbackReleaseGuard::new(&release);
    assert_eq!(
        Result::SUCCESS,
        subscriber.subscribe_eventgroup(
            SERVICE,
            1,
            GROUP_A,
            blocking_callback(&entered, &release),
            None,
            &[]
        )
    );
    assert_eq!(
        Result::SUCCESS,
        subscriber.subscribe_eventgroup(SERVICE_B, 1, GROUP_B, ignore(), None, &[])
    );

    let message = make_notification(SERVICE, EVENT);
    dispatch = spawn_async({
        let transport = transport.clone();
        move || transport.emit(&message)
    });
    assert!(entered.wait_for(Duration::from_secs(2)));

    // Unrelated subscription: must not wait on SERVICE/GROUP_A's callback.
    unrelated_unsubscribe = spawn_async({
        let subscriber = subscriber.clone();
        move || subscriber.unsubscribe_eventgroup(SERVICE_B, 1, GROUP_B)
    });
    assert!(
        unrelated_unsubscribe.wait_for(Duration::from_secs(2)),
        "an unrelated in-flight dispatch must not block this unsubscribe"
    );
    assert!(unrelated_unsubscribe.get());

    release_guard.release();
    assert!(dispatch.wait_for(Duration::from_secs(2)));
    assert!(dispatch.get());
}

/// The C++ `[&](const events::EventNotification&) { ++counter; }`.
fn count(counter: &Counter) -> Option<opensomeip_events::EventNotificationCallback> {
    let counter = counter.clone();
    notify(move |_| counter.increment())
}

// ---------------------------------------------------------------------------
// Pending field calls are keyed by (service_id, method_id), not instance_id.
// The SOME/IP header has no instance id. A notification must not complete a
// getter; only the matching RESPONSE/ERROR does. A second request for the
// same method is rejected until that response arrives.
// ---------------------------------------------------------------------------
#[test]
fn field_request_is_not_instance_scoped() {
    let transport = FakeTransport::new();
    let subscriber = subscriber_on(5, &transport);

    let calls_instance1 = Counter::new();
    let calls_instance2 = Counter::new();
    assert!(subscriber.request_field(SERVICE, 1, EVENT, count(&calls_instance1), 0x01));
    // Same service and getter method, different instance: still one pending call.
    assert!(!subscriber.request_field(SERVICE, 2, EVENT, count(&calls_instance2), 0x01));

    let notification = make_notification_with(SERVICE, EVENT, 0x77);
    assert!(transport.emit(&notification));
    assert_eq!(calls_instance1.get(), 0);

    let mut response = make_response(1);
    response.set_payload(vec![0x77]);
    assert!(transport.emit(&Arc::new(response)));
    assert_eq!(calls_instance1.get(), 1);
    assert_eq!(calls_instance2.get(), 0);

    // The getter is free again, regardless of instance_id.
    assert!(subscriber.request_field(SERVICE, 2, EVENT, count(&calls_instance2), 0x01));
}

/// TC_EVENT_FIELD_CANCEL_001: cancel_field invokes the callback with E_TIMEOUT and a new
/// request succeeds.
#[test]
fn cancel_field_invokes_timeout_and_new_request_succeeds() {
    let transport = FakeTransport::new();
    let subscriber = subscriber_on(5, &transport);

    let calls = Counter::new();
    let got_code = Shared::new(ReturnCode::E_OK);
    let got_type = Shared::new(MessageType::RESPONSE);
    assert!(subscriber.request_field(
        SERVICE,
        1,
        EVENT,
        notify({
            let calls = calls.clone();
            let got_code = got_code.clone();
            let got_type = got_type.clone();
            move |n| {
                calls.increment();
                got_code.set(n.return_code);
                got_type.set(n.message_type);
            }
        }),
        0x01
    ));

    assert!(subscriber.cancel_field(SERVICE, EVENT));
    assert_eq!(calls.get(), 1);
    assert_eq!(got_code.get(), ReturnCode::E_TIMEOUT);
    assert_eq!(got_type.get(), MessageType::ERROR);

    // New request succeeds.
    let second = Counter::new();
    assert!(subscriber.request_field(SERVICE, 1, EVENT, count(&second), 0x01));
    assert_eq!(second.get(), 0);
}

/// TC_EVENT_FIELD_CANCEL_002: A second call to cancel_field before the deadline returns
/// false.
#[test]
fn second_cancel_field_returns_false() {
    let transport = FakeTransport::new();
    let subscriber = subscriber_on(5, &transport);

    assert!(subscriber.request_field(SERVICE, 1, EVENT, ignore(), 0x01));

    assert!(subscriber.cancel_field(SERVICE, EVENT));
    assert!(!subscriber.cancel_field(SERVICE, EVENT));
}

/// TC_EVENT_FIELD_CANCEL_003: A duplicate request before deadline returns false and keeps
/// the original callback.
#[test]
fn duplicate_field_before_deadline_returns_false_keeps_original() {
    let transport = FakeTransport::new();
    let subscriber = subscriber_on(5, &transport);

    let first = Counter::new();
    let second = Counter::new();
    assert!(subscriber.request_field(SERVICE, 1, EVENT, count(&first), 0x01));
    assert!(!subscriber.request_field(SERVICE, 2, EVENT, count(&second), 0x01));

    // Complete the first request.
    let response = make_response(1);
    assert!(transport.emit(&Arc::new(response)));
    assert_eq!(first.get(), 1);
    assert_eq!(second.get(), 0);
}

/// TC_EVENT_FIELD_CONNLOST_001: on_connection_lost completes pending field callbacks with
/// E_TIMEOUT.
#[test]
fn connection_lost_completes_field_callbacks_with_timeout() {
    let transport = FakeTransport::new();
    let subscriber = subscriber_on(5, &transport);

    let calls = Counter::new();
    let got_code = Shared::new(ReturnCode::E_OK);
    assert!(subscriber.request_field(
        SERVICE,
        1,
        EVENT,
        notify({
            let calls = calls.clone();
            let got_code = got_code.clone();
            move |n| {
                calls.increment();
                got_code.set(n.return_code);
            }
        }),
        0x01
    ));

    transport.listener().expect("listener").on_connection_lost(&peer());
    assert_eq!(calls.get(), 1);
    assert_eq!(got_code.get(), ReturnCode::E_TIMEOUT);

    // A new request succeeds after connection loss.
    let second = Counter::new();
    assert!(subscriber.request_field(SERVICE, 1, EVENT, count(&second), 0x01));
}

/// TC_EVENT_FIELD_CONNLOST_002: A request created by a connection-loss callback stays
/// pending.
#[test]
fn connection_lost_leaves_requests_created_by_the_callback() {
    let transport = FakeTransport::new();
    let subscriber = subscriber_on(5, &transport);

    let first = Counter::new();
    let retry = Counter::new();
    let first_code = Shared::new(ReturnCode::E_OK);
    assert!(subscriber.request_field(
        SERVICE,
        1,
        EVENT,
        notify({
            let subscriber = Arc::downgrade(&subscriber);
            let first = first.clone();
            let retry = retry.clone();
            let first_code = first_code.clone();
            move |note| {
                first.increment();
                first_code.set(note.return_code);
                let subscriber = subscriber.upgrade().expect("subscriber");
                assert!(subscriber.request_field(SERVICE, 1, EVENT, count(&retry), 0x01));
            }
        }),
        0x01
    ));

    transport.listener().expect("listener").on_connection_lost(&peer());
    assert_eq!(first.get(), 1);
    assert_eq!(first_code.get(), ReturnCode::E_TIMEOUT);
    assert_eq!(retry.get(), 0);

    let response = make_response(2);
    assert!(transport.emit(&Arc::new(response)));
    assert_eq!(retry.get(), 1);
}
