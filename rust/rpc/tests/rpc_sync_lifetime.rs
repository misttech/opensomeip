// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0
//
// Ported from tests/test_rpc_sync_lifetime.cpp, Copyright (c) 2025 Vinicius Tadeu Zein.

//! tests/test_rpc_sync_lifetime.cpp. Three cases there have no counterpart here.
//! ThrowingSendUnregistersTheAsyncSubmission and
//! ShutdownSwallowsCallbackExceptionsAndCompletesAllCallbacks are about a transport or a
//! callback that throws, and the Rust build aborts on panic, so neither can fail that way.
//! RejectedPendingCallsDoNotConsumeSessionCapacity is for the static backend, which is not
//! ported.
//!
//! TC_RPC_SYNC_LIFETIME. Tests REQ_ARCH_002, REQ_ARCH_003, REQ_MSG_118.
//!
//! Regression coverage for the RpcClient review follow-ups:
//!  - B2: RpcCallHandle 0 overloaded as both sentinel and legal key (the handle-skip in
//!    submit_call).
//!  - S3: shutdown() must not rethrow out of a void public API.
//!  - S4: the response deadline must not be charged for the blocking send.
//!  - S5: sessions must be released when a pending call is resolved.
//!  - (minor) redundant erase on the success path.

// A timeout is default-constructed and then assigned field by field, as the C++ does.
#![allow(clippy::field_reassign_with_default)]

mod common;

use std::sync::atomic::{AtomicBool, AtomicU16, AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use opensomeip_common::Result;
use opensomeip_rpc::{RpcCallback, RpcClient, RpcResponse, RpcResult, RpcTimeout};
use opensomeip_someip::{Message, MessagePtr, MessageType, ReturnCode};
use opensomeip_transport::{Endpoint, ITransport, ITransportListenerPtr};

use common::spawn_async;

const SERVICE: u16 = 0x2234;
const METHOD: u16 = 0x0142;

/// The C++ `PEER`.
fn peer() -> Endpoint {
    Endpoint::new(b"192.0.2.10", 32001)
}

/// The C++ `on_send`. The C++ lambdas capture the transport by reference; here it is
/// handed to them.
type OnSend = Arc<dyn Fn(&FakeTransport, &Message) + Send + Sync>;

struct FakeState {
    messages: Vec<Message>,
    destinations: Vec<Endpoint>,
    listener: Option<ITransportListenerPtr>,
}

/// Minimal fake transport, modeled on tests/test_transport_injection.cpp's FakeTransport,
/// trimmed to what RpcClient exercises. Adds a configurable send delay so tests can
/// simulate a blocking transport send.
struct FakeTransport {
    start_result: Result,
    stop_result: Result,
    send_result: Mutex<Result>,
    remain_running_on_stop: bool,
    // The long-run test replies from on_send and does not need retained copies.
    retain_sent: AtomicBool,
    send_delay: Mutex<Duration>,
    on_send: Mutex<Option<OnSend>>,
    running: AtomicBool,
    state: Mutex<FakeState>,
}

impl ITransport for FakeTransport {
    fn send_message(&self, message: &Message, endpoint: &Endpoint) -> Result {
        let send_delay = *self.send_delay.lock().unwrap();
        if send_delay > Duration::from_millis(0) {
            thread::sleep(send_delay);
        }
        if !self.running.load(Ordering::SeqCst) {
            return Result::NOT_CONNECTED;
        }
        let send_result = *self.send_result.lock().unwrap();
        if send_result != Result::SUCCESS {
            return send_result;
        }
        if self.retain_sent.load(Ordering::SeqCst) {
            let mut state = self.state.lock().unwrap();
            state.messages.push(message.clone());
            state.destinations.push(endpoint.clone());
        }
        let on_send = self.on_send.lock().unwrap().clone();
        if let Some(on_send) = on_send {
            on_send(self, message);
        }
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
        self.start_result
    }

    fn stop(&self) -> Result {
        self.running.store(self.remain_running_on_stop, Ordering::SeqCst);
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
            send_result: Mutex::new(Result::SUCCESS),
            remain_running_on_stop: false,
            retain_sent: AtomicBool::new(true),
            send_delay: Mutex::new(Duration::from_millis(0)),
            on_send: Mutex::new(None),
            running: AtomicBool::new(false),
            state: Mutex::new(FakeState {
                messages: Vec::new(),
                destinations: Vec::new(),
                listener: None,
            }),
        })
    }

    fn set_send_result(&self, send_result: Result) {
        *self.send_result.lock().unwrap() = send_result;
    }

    fn set_on_send(&self, on_send: impl Fn(&FakeTransport, &Message) + Send + Sync + 'static) {
        *self.on_send.lock().unwrap() = Some(Arc::new(on_send));
    }

    // send_message() appends under the lock, so a test thread polling for the request to
    // go out reads under it too.
    fn sent_count(&self) -> usize {
        self.state.lock().unwrap().messages.len()
    }

    fn clear_sent_messages(&self) {
        let mut state = self.state.lock().unwrap();
        state.messages.clear();
        state.destinations.clear();
    }

    /// The C++ `emit(message)`, from `PEER`.
    fn emit(&self, message: &MessagePtr) -> bool {
        let target = {
            let state = self.state.lock().unwrap();
            if !self.running.load(Ordering::SeqCst) {
                return false;
            }
            let Some(listener) = state.listener.clone() else {
                return false;
            };
            listener
        };
        target.on_message_received_with_destination(message, &peer(), &self.get_local_endpoint());
        true
    }
}

/// The C++ `rpc::RpcClient client(7, transport)`.
fn rpc_client(transport: &Arc<FakeTransport>) -> RpcClient {
    RpcClient::with_transport(7, transport.clone(), 0x01)
}

/// A lambda given to `call_method_async`.
fn callback(callback: impl Fn(&RpcResponse) + Send + Sync + 'static) -> Option<RpcCallback> {
    Some(Arc::new(callback))
}

/// Builds and emits a RESPONSE that matches `request` on the given transport, with the
/// C++ default return code, `E_OK`.
fn reply_to(transport: &FakeTransport, request: &Message, payload: &[u8]) -> bool {
    let mut response = Message::with_ids(
        request.get_message_id(),
        request.get_request_id(),
        MessageType::RESPONSE,
        ReturnCode::E_OK,
    );
    response.set_payload_from(payload);
    transport.emit(&Arc::new(response))
}

/// TC_RPC_SYNC_HANDLE_SENTINEL. Tests REQ_ARCH_002.
///
/// B2: submit_call's failure paths must fully unregister the pending-call entry, exactly
/// as they did for real (non-zero) handles before the fix.
///
/// NOTE: the actual defect only manifests once next_call_handle_ wraps past 2^32 (the
/// (2^32)th submission produces handle 0). That path is not reachable from a unit test in
/// bounded time and RpcClientImpl exposes no public seam to force the atomic counter's
/// value, so the wrap itself is verified by code inspection only (see the handle-skip
/// logic in submit_call). This test instead pins down that the cleanup mechanics those
/// fixes rely on still behave correctly.
#[test]
fn failed_send_leaves_no_dangling_registration() {
    let transport = FakeTransport::new();
    let client = rpc_client(&transport);
    assert!(client.initialize());

    transport.set_send_result(Result::NETWORK_ERROR);
    let failed_callbacks = Arc::new(AtomicU32::new(0));
    let failed_handle = client.call_method_async_to(
        SERVICE,
        METHOD,
        &[],
        callback({
            let failed_callbacks = failed_callbacks.clone();
            move |_| {
                failed_callbacks.fetch_add(1, Ordering::SeqCst);
            }
        }),
        &peer(),
        &RpcTimeout::default(),
    );
    assert_eq!(failed_handle, 0);

    // A subsequent successful submission must not observe any trace of the failed one (no
    // leaked map entry, no leaked handle collision).
    transport.set_send_result(Result::SUCCESS);
    let ok_callbacks = Arc::new(AtomicU32::new(0));
    let ok_handle = client.call_method_async_to(
        SERVICE,
        METHOD,
        &[],
        callback({
            let ok_callbacks = ok_callbacks.clone();
            move |_| {
                ok_callbacks.fetch_add(1, Ordering::SeqCst);
            }
        }),
        &peer(),
        &RpcTimeout::default(),
    );
    assert_ne!(ok_handle, 0);
    assert!(client.cancel_call(ok_handle));
    assert_eq!(ok_callbacks.load(Ordering::SeqCst), 1);

    // If the failed submission had leaked an entry, shutdown's sweep would find and
    // complete it a second time.
    client.shutdown();
    assert_eq!(failed_callbacks.load(Ordering::SeqCst), 0);
    assert_eq!(ok_callbacks.load(Ordering::SeqCst), 1);
}

#[test]
fn shutdown_completes_pending_waiter_and_callback_together() {
    let transport = FakeTransport::new();
    let client = Arc::new(rpc_client(&transport));
    assert!(client.initialize());

    let mut timeout = RpcTimeout::default();
    timeout.response_timeout = Duration::from_secs(5);
    let mut sync_call = spawn_async({
        let client = client.clone();
        move || client.call_method_sync_to(SERVICE, METHOD, &[], &peer(), &timeout)
    });
    // Wait for the request to actually be sent before racing shutdown.
    while transport.sent_count() == 0 {
        thread::sleep(Duration::from_millis(1));
    }

    let async_invocations = Arc::new(AtomicU32::new(0));
    assert_ne!(
        client.call_method_async_to(
            SERVICE,
            METHOD + 1,
            &[],
            callback({
                let async_invocations = async_invocations.clone();
                move |response| {
                    async_invocations.fetch_add(1, Ordering::SeqCst);
                    assert_eq!(response.result, RpcResult::INTERNAL_ERROR);
                }
            }),
            &peer(),
            &RpcTimeout::default(),
        ),
        0
    );

    client.shutdown();
    assert_eq!(sync_call.get().result, RpcResult::INTERNAL_ERROR);
    assert_eq!(async_invocations.load(Ordering::SeqCst), 1);
}

/// TC_RPC_SYNC_DEADLINE_EXCLUDES_SEND. Tests REQ_ARCH_003, REQ_MSG_118.
///
/// S4: the response-timeout clock must start after the (possibly blocking) send completes,
/// not before it. Against the unfixed code, the deadline captured before a slow send has
/// already elapsed by the time submit_call returns, so the call returns TIMEOUT
/// immediately after the send with no actual wait; the fixed code must still wait out the
/// full response budget afterwards.
#[test]
fn response_timeout_clock_excludes_the_blocking_send() {
    let transport = FakeTransport::new();
    let client = rpc_client(&transport);
    assert!(client.initialize());

    let send_delay = Duration::from_millis(300);
    let response_timeout = Duration::from_millis(150);
    *transport.send_delay.lock().unwrap() = send_delay;

    let mut timeout = RpcTimeout::default();
    timeout.response_timeout = response_timeout;

    let wall_start = Instant::now();
    let result = client.call_method_sync_to(SERVICE, METHOD, &[], &peer(), &timeout);
    let wall_elapsed = wall_start.elapsed();

    assert_eq!(result.result, RpcResult::TIMEOUT);
    // Fixed behavior: total wall time is (send + full response wait).
    // Unfixed behavior: the call returns right after the send completes, i.e. wall time
    // ~= send_delay, well short of this bound.
    assert!(wall_elapsed >= send_delay + response_timeout - Duration::from_millis(20));
    // The reported elapsed time must reflect only the post-send wait.
    assert!(result.response_time < send_delay);
}

/// TC_RPC_SYNC_DEADLINE_ARBITRATION. Tests REQ_ARCH_003.
///
/// A response delivered while the deadline is already technically expired must still win,
/// and the arbitration must hold even though the clock now starts later (post-send) than
/// before the fix.
#[test]
fn response_already_delivered_still_wins_over_expired_deadline() {
    let transport = FakeTransport::new();
    let client = rpc_client(&transport);
    assert!(client.initialize());
    transport.set_on_send(|transport, request| {
        assert!(reply_to(transport, request, &[0x77]));
    });

    let mut timeout = RpcTimeout::default();
    timeout.response_timeout = Duration::from_millis(0);
    let result = client.call_method_sync_to(SERVICE, METHOD, &[], &peer(), &timeout);
    assert_eq!(result.result, RpcResult::SUCCESS);
    assert_eq!(result.return_values.len(), 1);
    assert_eq!(result.return_values[0], 0x77);
}

/// TC_RPC_SUBMIT_FAILURE_REASON. Tests REQ_ARCH_003.
///
/// submit_call returning a null handle because the client is not running must surface as
/// SERVICE_NOT_AVAILABLE, not the generic INTERNAL_ERROR the unfixed code reported for
/// every submission failure.
#[test]
fn sync_call_while_not_running_reports_service_not_available() {
    let transport = FakeTransport::new();
    let client = rpc_client(&transport);
    // Deliberately not initialized.
    let result = client.call_method_sync_to(SERVICE, METHOD, &[], &peer(), &RpcTimeout::default());
    assert_eq!(result.result, RpcResult::SERVICE_NOT_AVAILABLE);
    assert_eq!(result.response_time, Duration::from_millis(0));
}

#[test]
fn sync_call_after_shutdown_reports_service_not_available() {
    let transport = FakeTransport::new();
    let client = rpc_client(&transport);
    assert!(client.initialize());
    client.shutdown();
    let result = client.call_method_sync_to(SERVICE, METHOD, &[], &peer(), &RpcTimeout::default());
    assert_eq!(result.result, RpcResult::SERVICE_NOT_AVAILABLE);
}

/// TC_RPC_SYNC_SUCCESS_NO_LEAK. Tests REQ_ARCH_002.
///
/// Minor fix: the success path must release its own registration. Not independently
/// observable through the public API without instrumentation, so this is a baseline
/// correctness / no-hang check: many back-to-back successful synchronous calls must all
/// complete promptly and with correct payload correlation.
#[test]
fn many_sequential_sync_calls_complete_promptly() {
    let transport = FakeTransport::new();
    let client = rpc_client(&transport);
    assert!(client.initialize());
    transport.set_on_send(|transport, request| {
        let payload = request.get_payload().clone();
        assert!(reply_to(transport, request, &payload));
    });

    let mut timeout = RpcTimeout::default();
    timeout.response_timeout = Duration::from_secs(2);
    for i in 0..50_u8 {
        let result = client.call_method_sync_to(SERVICE, METHOD, &[i], &peer(), &timeout);
        assert_eq!(result.result, RpcResult::SUCCESS);
        assert_eq!(result.return_values.len(), 1);
        assert_eq!(result.return_values[0], i);
        transport.clear_sent_messages();
    }
}

#[test]
fn fire_and_forget_calls_release_their_session_ids() {
    let transport = FakeTransport::new();
    let client = rpc_client(&transport);
    assert!(client.initialize());
    transport.set_on_send(|_, request| assert_ne!(request.get_session_id(), 0));
    for _ in 0..512 {
        assert!(client.send_request_no_return(SERVICE, METHOD, &[], &peer()));
        transport.clear_sent_messages();
    }
}

/// TC_RPC_CANCEL_STILL_WORKS. Tests REQ_ARCH_002.
///
/// Sanity check that threading a session release through cancel_call's erase did not
/// disturb its existing contract.
#[test]
fn cancel_call_still_completes_callback_and_reports_unknown_handle() {
    let transport = FakeTransport::new();
    let client = rpc_client(&transport);
    assert!(client.initialize());
    let invocations = Arc::new(AtomicU32::new(0));
    let handle = client.call_method_async_to(
        SERVICE,
        METHOD,
        &[],
        callback({
            let invocations = invocations.clone();
            move |response| {
                invocations.fetch_add(1, Ordering::SeqCst);
                assert_eq!(response.result, RpcResult::INTERNAL_ERROR);
            }
        }),
        &peer(),
        &RpcTimeout::default(),
    );
    assert_ne!(handle, 0);
    assert!(client.cancel_call(handle));
    assert_eq!(invocations.load(Ordering::SeqCst), 1);
    assert!(!client.cancel_call(handle));
}

/// TC_RPC_LONG_RUN_SESSION. Tests REQ_ARCH_002, REQ_ARCH_003, REQ_MSG_118.
///
/// One client completes 65536 sequential request/response cycles.
///
/// Session ids are 16-bit and skip 0. Call 65536 is the first id after the wrap (session
/// id 1 again). The client object is not reset between calls. Replies are injected on the
/// send path so the loop does not sleep per call.
#[test]
fn sixty_five_thousand_sequential_calls_on_one_client() {
    const K_CALLS: u32 = 65536;
    const K_USABLE_SESSION_IDS: u32 = 65535;
    let transport = FakeTransport::new();
    let client = rpc_client(&transport);
    assert!(client.initialize());
    assert_eq!(client.session_count(), 0);

    transport.retain_sent.store(false, Ordering::SeqCst);
    let observed_session = Arc::new(AtomicU16::new(0));
    let replied = Arc::new(AtomicBool::new(false));
    transport.set_on_send({
        let observed_session = observed_session.clone();
        let replied = replied.clone();
        move |transport, request| {
            observed_session.store(request.get_session_id(), Ordering::SeqCst);
            let payload = request.get_payload().clone();
            replied.store(reply_to(transport, request, &payload), Ordering::SeqCst);
        }
    });

    let mut timeout = RpcTimeout::default();
    timeout.response_timeout = Duration::from_secs(1);
    let mut params = vec![0_u8];
    let mut first_session: u16 = 0;

    let loop_start = Instant::now();
    for n in 0..K_CALLS {
        params[0] = (n & 0xFF) as u8;
        replied.store(false, Ordering::SeqCst);
        observed_session.store(0, Ordering::SeqCst);
        let last_call = (n + 1) == K_CALLS;
        let call_start = Instant::now();
        let result = client.call_method_sync_to(SERVICE, METHOD, &params, &peer(), &timeout);
        let call_wall = call_start.elapsed();

        assert!(replied.load(Ordering::SeqCst), "call {}", n + 1);
        assert_eq!(result.result, RpcResult::SUCCESS, "call {}", n + 1);
        assert_eq!(result.return_values.len(), 1, "call {}", n + 1);
        assert_eq!(result.return_values[0], params[0], "call {}", n + 1);
        let expected_session = ((n % K_USABLE_SESSION_IDS) + 1) as u16;
        let observed = observed_session.load(Ordering::SeqCst);
        assert_eq!(observed, expected_session, "call {}", n + 1);
        assert_ne!(observed, 0, "call {}", n + 1);
        // A completed call must not leave its session in the table.
        assert_eq!(client.session_count(), 0, "call {}", n + 1);
        if n == 0 {
            first_session = observed;
        }
        if last_call {
            // The wrap call returns the response inside the response budget.
            // A full-table scan that blocked until timeout would fail this.
            assert!(call_wall < timeout.response_timeout);
            assert!(result.response_time < timeout.response_timeout);
            assert_eq!(observed, first_session);
        }
    }
    assert_eq!(first_session, 1);
    assert_eq!(client.session_count(), 0);
    // 65536 injected replies must not turn into 65536 one-millisecond sleeps.
    assert!(loop_start.elapsed() < Duration::from_secs(30));
    client.shutdown();
}
