// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0
//
// Ported from tests/test_sd_injection.cpp, Copyright (c) 2025 Vinicius Tadeu Zein.

// Exclusive transport injection for service discovery.
//
// Left out:
// - SdInjection.SdFacadesUseExclusiveTransports: it needs events::EventSubscriber, and
//   the events module is not ported yet.
// - SdInjection.DestructorSwallowsThrowingTransportStop: it needs a transport whose
//   stop() throws. A Rust transport has no exception to throw, and the build aborts on
//   panic.

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};

use common::MulticastFake;
use opensomeip_common::Result;
use opensomeip_sd::{SdClient, SdConfig, SdServer};
use opensomeip_someip::{Message, MessagePtr};
use opensomeip_transport::{Endpoint, ITransport, ITransportListenerPtr};

/// The C++ `PlainFake`: a transport with no multicast membership. The listener it is
/// given is not kept, as nothing reads it.
struct PlainFake {
    starts: AtomicU32,
    stops: AtomicU32,
    running: AtomicBool,
}

impl PlainFake {
    fn new() -> Self {
        Self {
            starts: AtomicU32::new(0),
            stops: AtomicU32::new(0),
            running: AtomicBool::new(false),
        }
    }
}

impl ITransport for PlainFake {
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
        Endpoint::new(b"192.0.2.21", 30501)
    }

    fn set_listener(&self, _listener: Option<ITransportListenerPtr>) {}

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
}

fn immediate_config() -> SdConfig {
    SdConfig {
        has_initial_delay_override: true,
        initial_delay_override_ms: 0,
        ..SdConfig::default()
    }
}

/// TC_SD_INJECT_MULTICAST. Tests REQ_TRANSPORT_030.
///
/// Service discovery rejects a transport that cannot join a multicast group.
#[test]
fn rejects_transport_without_multicast() {
    let transport = Arc::new(PlainFake::new());
    let client = SdClient::with_transport(&immediate_config(), transport.clone());
    assert!(!client.initialize());
    assert_eq!(transport.starts.load(Ordering::SeqCst), 0);
    assert_eq!(transport.stops.load(Ordering::SeqCst), 0);

    let server = SdServer::with_transport(&immediate_config(), transport.clone());
    assert!(!server.initialize());
    assert_eq!(transport.starts.load(Ordering::SeqCst), 0);
}

/// TC_SD_INJECT_JOIN_FAIL. Tests REQ_TRANSPORT_030.
///
/// A failed SD join stops the client transport and can be replaced.
#[test]
fn failed_client_join_stops_the_borrowed_transport() {
    let transport = Arc::new(MulticastFake::new());
    transport.set_join_result(Result::MULTICAST_ERROR);
    let client = SdClient::with_transport(&immediate_config(), transport.clone());
    assert!(!client.initialize());
    assert_eq!(transport.starts.load(Ordering::SeqCst), 1);
    assert_eq!(transport.stops.load(Ordering::SeqCst), 1);
    assert!(transport.listener().is_none());
    assert_eq!(client.get_transport_result(), Result::SUCCESS);

    transport.set_join_result(Result::SUCCESS);
    let replacement = SdClient::with_transport(&immediate_config(), transport.clone());
    assert!(replacement.initialize());
    replacement.shutdown();
}
