// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0
//
// Ported from tests/test_facade_teardown.cpp and tests/callback_release_guard.h,
// Copyright (c) 2025 Vinicius Tadeu Zein.

//! The cases of tests/test_facade_teardown.cpp that use RpcServer and nothing of the
//! events module, and do not need a transport that throws.
//!
//! ShutdownGateIsReleasedOnException, RpcServerDestructorSwallowsThrowingTransportStop,
//! RpcServerDestructorSwallowsThrowOnRetryPath and
//! TransportSessionDirectTest.DestructorSwallowsThrowingStop have no counterpart: their
//! transport throws from stop(), and the Rust build aborts on panic, so a transport cannot
//! fail that way. EventPublisherDestructorSwallowsThrowingTransportStop is of the same
//! kind, and needs the events crate besides.
//! TransportSessionDirectTest.ReArmsForRetryWhenBackendStaysRunning and
//! TransportSessionDirectTest.ConcurrentStopClaimsOwnershipExactlyOnce use TransportSession
//! alone, which is of the transport crate.
//!
//! TC_FACADE_TEARDOWN. Tests REQ_ARCH_002.

mod common;

use std::sync::atomic::{AtomicBool, AtomicI32, AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use opensomeip_common::Result;
use opensomeip_platform::buffer_pool::ByteBuffer;
use opensomeip_rpc::{MethodHandler, MethodSemantics, RpcResult, RpcServer};
use opensomeip_someip::{Message, MessagePtr};
use opensomeip_transport::{
    Endpoint, ITransport, ITransportListener, ITransportListenerPtr, TransportSession,
};

use common::{Signal, spawn_async};

const SERVICE: u16 = 0x2001;

/// The C++ `on_stop`.
type Hook = Arc<dyn Fn() + Send + Sync>;

/// Minimal fake ITransport that counts and observes concurrency of stop().
///
/// `stop()` deliberately holds its "in progress" window open for a short time so that, on
/// a TransportSession with a plain `bool active_`, two concurrently racing callers are
/// very likely to both observe `active_ == true` and both reach this method at the same
/// time. `max_concurrent_stops` records whether that ever happened.
///
/// The C++ has `throw_on_stop` besides, for the cases that are not ported.
struct FakeTransport {
    start_result: Result,
    stop_result: Result,
    remain_running_on_stop: AtomicBool,
    starts: AtomicU32,
    stop_calls: AtomicU32,
    max_concurrent_stops: AtomicI32,
    on_stop: Mutex<Option<Hook>>,
    running: AtomicBool,
    in_progress: AtomicI32,
    listener: Mutex<Option<ITransportListenerPtr>>,
}

impl ITransport for FakeTransport {
    fn send_message(&self, _message: &Message, _endpoint: &Endpoint) -> Result {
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
        Endpoint::new(b"192.0.2.9", 31009)
    }

    fn set_listener(&self, listener: Option<ITransportListenerPtr>) {
        *self.listener.lock().unwrap() = listener;
    }

    fn start(&self) -> Result {
        self.starts.fetch_add(1, Ordering::SeqCst);
        self.running.store(true, Ordering::SeqCst);
        self.start_result
    }

    fn stop(&self) -> Result {
        let concurrent = self.in_progress.fetch_add(1, Ordering::SeqCst) + 1;
        self.max_concurrent_stops.fetch_max(concurrent, Ordering::SeqCst);
        // Widen the race window; a session that does not claim the stop lets a second
        // racing caller observe active_ == true and enter here concurrently.
        thread::sleep(Duration::from_millis(20));
        self.stop_calls.fetch_add(1, Ordering::SeqCst);
        let on_stop = self.on_stop.lock().unwrap().clone();
        if let Some(on_stop) = on_stop {
            on_stop();
        }
        self.running.store(self.remain_running_on_stop.load(Ordering::SeqCst), Ordering::SeqCst);
        self.in_progress.fetch_sub(1, Ordering::SeqCst);
        self.stop_result
    }

    fn is_running(&self) -> bool {
        self.running.load(Ordering::SeqCst)
    }
}

impl FakeTransport {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            start_result: Result::SUCCESS,
            stop_result: Result::SUCCESS,
            remain_running_on_stop: AtomicBool::new(false),
            starts: AtomicU32::new(0),
            stop_calls: AtomicU32::new(0),
            max_concurrent_stops: AtomicI32::new(0),
            on_stop: Mutex::new(None),
            running: AtomicBool::new(false),
            in_progress: AtomicI32::new(0),
            listener: Mutex::new(None),
        })
    }

    fn listener(&self) -> Option<ITransportListenerPtr> {
        self.listener.lock().unwrap().clone()
    }

    fn set_on_stop(&self, on_stop: impl Fn() + Send + Sync + 'static) {
        *self.on_stop.lock().unwrap() = Some(Arc::new(on_stop));
    }

    /// The C++ `transport.on_stop = nullptr`.
    fn clear_on_stop(&self) {
        *self.on_stop.lock().unwrap() = None;
    }
}

/// The C++ `ResetStopHook`.
struct ResetStopHook(Arc<FakeTransport>);

impl Drop for ResetStopHook {
    fn drop(&mut self) {
        self.0.clear_on_stop();
    }
}

/// The C++ `test::CallbackReleaseGuard` of tests/callback_release_guard.h. Setting a
/// `Signal` twice is harmless, so there is no `released_` to keep.
struct CallbackReleaseGuard(Arc<Signal>);

impl CallbackReleaseGuard {
    fn release(&self) {
        self.0.set_value();
    }
}

impl Drop for CallbackReleaseGuard {
    fn drop(&mut self) {
        self.release();
    }
}

/// A lambda given to `register_method`.
fn method(
    handler: impl Fn(u16, u16, &ByteBuffer, &mut ByteBuffer) -> RpcResult + Send + Sync + 'static,
) -> MethodHandler {
    Arc::new(handler)
}

/// TC_FACADE_CONCURRENT_SHUTDOWN. Tests REQ_ARCH_002.
///
/// Two threads calling RpcServer::shutdown() concurrently must still stop the borrowed
/// transport exactly once, and must never invoke ITransport::stop() re-entrantly.
#[test]
fn concurrent_shutdown_calls_stop_exactly_once_on_rpc_server() {
    let transport = FakeTransport::new();
    let server = RpcServer::with_transport(SERVICE, transport.clone(), 0x01);
    assert!(server.initialize());

    thread::scope(|scope| {
        let t1 = scope.spawn(|| server.shutdown());
        let t2 = scope.spawn(|| server.shutdown());
        let _ = t1.join();
        let _ = t2.join();
    });

    assert_eq!(transport.stop_calls.load(Ordering::SeqCst), 1);
    assert!(transport.max_concurrent_stops.load(Ordering::SeqCst) <= 1);
    assert!(transport.listener().is_none());
    assert!(!transport.is_running());
}

/// TC_RPC_SHUTDOWN_SERIALIZATION. Tests REQ_ARCH_002.
#[test]
fn shutdown_callers_wait_for_the_complete_teardown() {
    let transport = FakeTransport::new();
    let server = Arc::new(RpcServer::with_transport(SERVICE, transport.clone(), 0x01));
    let _reset_hook = ResetStopHook(transport.clone());
    let handler = method(|_, _, _, _| RpcResult::SUCCESS);
    assert!(server.register_method(1, handler.clone(), MethodSemantics::REQUEST_RESPONSE));
    assert!(server.initialize());
    let entered = Signal::new();
    let release = Signal::new();
    let second_entered = Signal::new();
    let release_guard = CallbackReleaseGuard(release.clone());
    transport.set_on_stop({
        let entered = entered.clone();
        let release = release.clone();
        move || {
            entered.set_value();
            assert!(release.wait_for(Duration::from_secs(5)));
        }
    });
    let mut first = spawn_async({
        let server = server.clone();
        move || server.shutdown()
    });
    assert!(entered.wait_for(Duration::from_secs(2)));
    let mut second = spawn_async({
        let server = server.clone();
        let second_entered = second_entered.clone();
        move || {
            second_entered.set_value();
            server.shutdown();
        }
    });
    assert!(second_entered.wait_for(Duration::from_secs(2)));
    assert!(!second.wait_for(Duration::from_millis(50)));
    assert!(!server.register_method(2, handler.clone(), MethodSemantics::REQUEST_RESPONSE));
    release_guard.release();
    assert!(first.wait_for(Duration::from_secs(2)));
    first.get();
    assert!(second.wait_for(Duration::from_secs(2)));
    second.get();
    assert_eq!(transport.stop_calls.load(Ordering::SeqCst), 1);
    assert!(server.get_registered_methods().is_empty());
    assert!(server.register_method(2, handler, MethodSemantics::REQUEST_RESPONSE));
    transport.clear_on_stop();
}

#[test]
fn initialization_waits_for_shutdown_cleanup() {
    let transport = FakeTransport::new();
    let server = Arc::new(RpcServer::with_transport(SERVICE, transport.clone(), 0x01));
    let _reset_hook = ResetStopHook(transport.clone());
    assert!(server.initialize());
    let entered = Signal::new();
    let release = Signal::new();
    let initialize_entered = Signal::new();
    let release_guard = CallbackReleaseGuard(release.clone());
    transport.set_on_stop({
        let entered = entered.clone();
        let release = release.clone();
        move || {
            entered.set_value();
            assert!(release.wait_for(Duration::from_secs(5)));
        }
    });
    let mut shutdown = spawn_async({
        let server = server.clone();
        move || server.shutdown()
    });
    assert!(entered.wait_for(Duration::from_secs(2)));
    let mut initialize = spawn_async({
        let server = server.clone();
        let initialize_entered = initialize_entered.clone();
        move || {
            initialize_entered.set_value();
            server.initialize()
        }
    });
    assert!(initialize_entered.wait_for(Duration::from_secs(2)));
    assert!(!initialize.wait_for(Duration::from_millis(50)));
    release_guard.release();
    assert!(shutdown.wait_for(Duration::from_secs(2)));
    shutdown.get();
    assert!(initialize.wait_for(Duration::from_secs(2)));
    assert!(initialize.get());
    assert_eq!(transport.starts.load(Ordering::SeqCst), 2);
    transport.clear_on_stop();
}

/// The C++ local `Listener` of the TransportSession cases: it does nothing.
struct NopListener;

impl ITransportListener for NopListener {
    fn on_message_received(&self, _message: MessagePtr, _sender: &Endpoint) {}
    fn on_connection_lost(&self, _endpoint: &Endpoint) {}
    fn on_connection_established(&self, _endpoint: &Endpoint) {}
    fn on_error(&self, _error: Result) {}
}

/// TransportSessionDirectTest.ReArmsForRetryWhenBackendStaysRunning.
#[test]
fn transport_session_re_arms_for_retry_when_backend_stays_running() {
    let transport = FakeTransport::new();
    let session = TransportSession::borrowed(transport.clone());

    assert_eq!(session.start(Arc::new(NopListener)), Result::SUCCESS);

    transport.remain_running_on_stop.store(true, Ordering::SeqCst);
    assert_eq!(session.stop(), Result::INVALID_STATE);
    assert_eq!(session.result(), Result::INVALID_STATE);
    // Backend still running -> session must have re-armed (retry path), so a second
    // stop() call must try again instead of being a silent no-op.
    assert_eq!(transport.stop_calls.load(Ordering::SeqCst), 1);

    transport.remain_running_on_stop.store(false, Ordering::SeqCst);
    assert_eq!(session.stop(), Result::SUCCESS);
    assert_eq!(transport.stop_calls.load(Ordering::SeqCst), 2);
    assert_eq!(session.result(), Result::SUCCESS);

    // Session is now fully stopped: a further stop() must be a true no-op.
    assert_eq!(session.stop(), Result::SUCCESS);
    assert_eq!(transport.stop_calls.load(Ordering::SeqCst), 2);
}

/// TransportSessionDirectTest.ConcurrentStopClaimsOwnershipExactlyOnce.
#[test]
fn transport_session_concurrent_stop_claims_ownership_exactly_once() {
    let transport = FakeTransport::new();
    let session = TransportSession::borrowed(transport.clone());

    assert_eq!(session.start(Arc::new(NopListener)), Result::SUCCESS);

    thread::scope(|scope| {
        scope.spawn(|| session.stop());
        scope.spawn(|| session.stop());
    });

    assert_eq!(transport.stop_calls.load(Ordering::SeqCst), 1);
    assert!(transport.max_concurrent_stops.load(Ordering::SeqCst) <= 1);
}
