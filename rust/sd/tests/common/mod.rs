// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0
//
// Ported from tests/multicast_fake.h and tests/test_sd.cpp, Copyright (c) 2025 Vinicius
// Tadeu Zein.

// What the SD test files share. Each file is a program of its own and uses a part of
// this.
#![allow(dead_code, unused_imports, unused_macros)]
// A config or an entry is default-constructed and then assigned field by field, as the
// C++ does.
#![allow(clippy::field_reassign_with_default)]

use std::sync::atomic::{AtomicBool, AtomicU16, AtomicU32, Ordering};
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::thread::sleep;
use std::time::{Duration, Instant};

use opensomeip_common::Result;
use opensomeip_platform::containers::String;
use opensomeip_sd::{EntryType, EventGroupEntry, SdConfig, SdEntry, SdMessage};
use opensomeip_someip::{
    Message, MessageId, MessagePtr, MessageType, RequestId, ReturnCode, SOMEIP_SD_CLIENT_ID,
    SOMEIP_SD_METHOD_ID,
};
use opensomeip_transport::{
    Endpoint, IMulticastTransport, ITransport, ITransportListenerPtr, UdpTransport,
    UdpTransportConfig,
};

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

// What sd.rs and sd_events.rs share of tests/test_sd.cpp.

/// GTEST_SKIP: the case ends here without failing. The line says so on stderr.
macro_rules! skip {
    ($($arg:tt)*) => {{
        eprintln!("SKIPPED: {}", format_args!($($arg)*));
        return;
    }};
}
pub(crate) use skip;

pub fn ms(millis: u64) -> Duration {
    Duration::from_millis(millis)
}

/// The C++ `transport::UdpTransport name(transport::Endpoint("0.0.0.0", port), cfg)`.
pub fn udp_transport(port: u16, config: &UdpTransportConfig) -> UdpTransport {
    match UdpTransport::new(&Endpoint::new(b"0.0.0.0", port), config) {
        Ok(transport) => transport,
        Err(error) => panic!("UdpTransport::new failed: {error:?}"),
    }
}

/// The C++ config with only `blocking = false`.
pub fn nonblocking_config() -> UdpTransportConfig {
    let mut config = UdpTransportConfig::default();
    config.blocking = false;
    config
}

pub fn loopback(port: u16) -> Endpoint {
    Endpoint::new(b"127.0.0.1", port)
}

pub fn sd_someip_message(session_id: u16) -> Message {
    Message::with_ids(
        MessageId::new(0xFFFF, SOMEIP_SD_METHOD_ID),
        RequestId::new(SOMEIP_SD_CLIENT_ID, session_id),
        MessageType::NOTIFICATION,
        ReturnCode::E_OK,
    )
}

// The C++ fixture `SdIntegrationTest` of tests/test_sd.cpp.
// The C++ fixture counts from 40000. That is inside Linux's ephemeral range (32768 to
// 60999), so the system now and then gives one of these ports to another socket first
// and a bind fails. The cases do not depend on the value.
pub const TEST_PORT_BASE: u16 = 20000;
pub static PORT_COUNTER: AtomicU16 = AtomicU16::new(0);

pub fn get_unique_port() -> u16 {
    TEST_PORT_BASE + PORT_COUNTER.fetch_add(1, Ordering::SeqCst)
}

pub fn create_test_config(unicast_port: u16, multicast_port: u16) -> SdConfig {
    let mut config = SdConfig::default();
    config.unicast_address = b"127.0.0.1".to_vec();
    config.unicast_port = unicast_port;
    config.multicast_address = b"239.255.255.251".to_vec();
    config.multicast_port = multicast_port;
    config.initial_delay = ms(10);
    config.initial_delay_min = ms(0);
    config.initial_delay_max = ms(10);
    config.has_initial_delay_override = true;
    config.initial_delay_override_ms = 1;
    config.repetition_base = ms(100);
    config.cyclic_offer = ms(1000);
    config
}

/// The default timeout of `receive_sd_ack` and `receive_sd_message`.
pub const DEFAULT_RECEIVE: Duration = Duration::from_millis(2000);

/// Helper: receive one SOME/IP-SD message on a UDP socket and extract the first
/// EventGroupEntry from it.
///
/// Returns the entry if a SubscribeEventgroup ACK/NACK entry was received: the C++
/// `true` and its `out_entry`.
pub fn receive_sd_ack(transport: &UdpTransport, timeout: Duration) -> Option<EventGroupEntry> {
    let deadline = Instant::now() + timeout;

    while Instant::now() < deadline {
        let Some(msg) = transport.receive_message() else {
            sleep(ms(10));
            continue;
        };

        if msg.get_service_id() != 0xFFFF {
            continue;
        }

        let mut sd_msg = SdMessage::new();
        if !sd_msg.deserialize(msg.get_payload()) {
            continue;
        }

        for entry_var in sd_msg.get_entries() {
            let entry = entry_var.as_entry();
            if entry.get_type() == EntryType::SUBSCRIBE_EVENTGROUP_ACK
                && let Some(eg) = entry_var.as_event_group()
            {
                let mut out_entry = EventGroupEntry::default();
                out_entry.set_service_id(eg.get_service_id());
                out_entry.set_instance_id(eg.get_instance_id());
                out_entry.set_eventgroup_id(eg.get_eventgroup_id());
                out_entry.set_major_version(eg.get_major_version());
                out_entry.set_ttl(eg.get_ttl());
                out_entry.set_reserved_12bit(eg.get_reserved_12bit());
                out_entry.set_counter(eg.get_counter());
                return Some(out_entry);
            }
        }
    }
    None
}
