// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0
//
// Ported from tests/multicast_fake.h, Copyright (c) 2025 Vinicius Tadeu Zein.

// What the SD test files share. Each file is a program of its own and uses a part of
// this.
#![allow(dead_code)]

use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Mutex, MutexGuard, PoisonError};

use opensomeip_common::Result;
use opensomeip_platform::containers::String;
use opensomeip_someip::{Message, MessagePtr};
use opensomeip_transport::{Endpoint, IMulticastTransport, ITransport, ITransportListenerPtr};

struct FakeState {
    join_result: Result,
    messages: Vec<Message>,
    destinations: Vec<Endpoint>,
    joined: Vec<String>,
    listener: Option<ITransportListenerPtr>,
}

/// ITransport that can fail multicast membership with join_result.
///
/// SD tests set join_result to MULTICAST_ERROR so join failure does not depend on a host
/// interface address.
///
/// The C++ `send_result` and `throw_on_stop` are left out: no ported case sets the
/// first, and the second needs an exception.
pub struct MulticastFake {
    pub starts: AtomicU32,
    pub stops: AtomicU32,
    running: AtomicBool,
    state: Mutex<FakeState>,
}

impl MulticastFake {
    pub fn new() -> Self {
        Self {
            starts: AtomicU32::new(0),
            stops: AtomicU32::new(0),
            running: AtomicBool::new(false),
            state: Mutex::new(FakeState {
                join_result: Result::SUCCESS,
                messages: Vec::new(),
                destinations: Vec::new(),
                joined: Vec::new(),
                listener: None,
            }),
        }
    }

    fn state(&self) -> MutexGuard<'_, FakeState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The C++ assigns the public `join_result`.
    pub fn set_join_result(&self, result: Result) {
        self.state().join_result = result;
    }

    /// The C++ public `messages`.
    pub fn messages(&self) -> Vec<Message> {
        self.state().messages.clone()
    }

    /// The C++ public `destinations`.
    pub fn destinations(&self) -> Vec<Endpoint> {
        self.state().destinations.clone()
    }

    /// The C++ public `joined`.
    pub fn joined(&self) -> Vec<String> {
        self.state().joined.clone()
    }

    /// Number of join attempts, including failures. Safe to read from the test thread.
    pub fn join_count(&self) -> usize {
        self.state().joined.len()
    }

    pub fn listener(&self) -> Option<ITransportListenerPtr> {
        self.state().listener.clone()
    }
}

impl ITransport for MulticastFake {
    fn send_message(&self, message: &Message, endpoint: &Endpoint) -> Result {
        if !self.running.load(Ordering::SeqCst) {
            return Result::NOT_CONNECTED;
        }
        let mut state = self.state();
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
        Endpoint::new(b"192.0.2.20", 30490)
    }

    fn set_listener(&self, listener: Option<ITransportListenerPtr>) {
        self.state().listener = listener;
    }

    fn start(&self) -> Result {
        self.starts.fetch_add(1, Ordering::SeqCst);
        self.running.store(true, Ordering::SeqCst);
        Result::SUCCESS
    }

    fn stop(&self) -> Result {
        self.stops.fetch_add(1, Ordering::SeqCst);
        self.running.store(false, Ordering::SeqCst);
        Result::SUCCESS
    }

    fn is_running(&self) -> bool {
        self.running.load(Ordering::SeqCst)
    }

    fn multicast_transport(&self) -> Option<&dyn IMulticastTransport> {
        Some(self)
    }
}

impl IMulticastTransport for MulticastFake {
    fn join_multicast_group(&self, multicast_address: &[u8]) -> Result {
        let mut state = self.state();
        state.joined.push(multicast_address.to_vec());
        state.join_result
    }

    fn leave_multicast_group(&self, _multicast_address: &[u8]) -> Result {
        Result::SUCCESS
    }
}

/// GoogleTest runs its cases one after another, and several of them bind the SD port
/// 30490 or join the same group. Each case that opens a socket holds this for its whole
/// body.
static TEST_LOCK: Mutex<()> = Mutex::new(());

pub fn test_lock() -> MutexGuard<'static, ()> {
    TEST_LOCK.lock().unwrap_or_else(PoisonError::into_inner)
}
