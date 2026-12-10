// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0
//
// Ported from tests/test_sd_injection.cpp, Copyright (c) 2025 Vinicius Tadeu Zein.

// Exclusive transport injection for service discovery.
//
// Left out:
// - SdInjection.DestructorSwallowsThrowingTransportStop: it needs a transport whose
//   stop() throws. A Rust transport has no exception to throw, and the build aborts on
//   panic.

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::time::Duration;

use common::MulticastFake;
use opensomeip_common::Result;
use opensomeip_events::{EventNotification, EventNotificationCallback, EventSubscriber};
use opensomeip_sd::{SdClient, SdConfig, SdServer, ServiceInstance};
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

/// The address of the listener a fake holds: the C++ `listener()` pointer, `None` for
/// `nullptr`.
fn listener_of(transport: &MulticastFake) -> Option<*const ()> {
    transport.listener().map(|listener| Arc::as_ptr(&listener).cast::<()>())
}

/// The C++ `[](const events::EventNotification&) {}`.
fn ignore_notification() -> Option<EventNotificationCallback> {
    Some(Arc::new(|_: &EventNotification| {}))
}

/// TC_SD_INJECT_EXCLUSIVE. Tests REQ_TRANSPORT_030.
///
/// Each facade borrows one transport. Stopping one does not stop the others.
#[test]
fn sd_facades_use_exclusive_transports() {
    let client_net = Arc::new(MulticastFake::new());
    let server_net = Arc::new(MulticastFake::new());
    let subscriber_net = Arc::new(MulticastFake::new());
    let config = immediate_config();

    {
        let client = SdClient::with_transport(&config, client_net.clone());
        let server = SdServer::with_transport(&config, server_net.clone());
        let subscriber = EventSubscriber::with_transport(0x0007, subscriber_net.clone());
        assert_eq!(listener_of(&client_net), None);
        assert_eq!(client_net.starts.load(Ordering::SeqCst), 0);

        assert!(client.initialize());
        assert!(server.initialize());
        subscriber.set_default_endpoint(b"192.0.2.1", 30501);
        assert_eq!(
            subscriber.subscribe_eventgroup(
                0x1234,
                0x0001,
                0x0001,
                ignore_notification(),
                None,
                &[]
            ),
            Result::INVALID_STATE
        );
        assert!(subscriber.initialize());
        assert_eq!(
            subscriber.subscribe_eventgroup(
                0x1234,
                0x0001,
                0x0001,
                ignore_notification(),
                None,
                &[]
            ),
            Result::SUCCESS
        );

        assert_ne!(listener_of(&client_net), None);
        assert_ne!(listener_of(&server_net), None);
        assert_ne!(listener_of(&subscriber_net), None);
        assert_ne!(listener_of(&client_net), listener_of(&server_net));
        assert_ne!(listener_of(&client_net), listener_of(&subscriber_net));
        assert!(!client_net.joined().is_empty());
        assert_eq!(client_net.joined()[0], config.multicast_address);
        assert!(!server_net.joined().is_empty());

        let server_sent = server_net.messages().len();
        assert!(client.find_service(
            0x1234,
            Some(Arc::new(|_: &[ServiceInstance]| {})),
            Duration::from_millis(0)
        ));
        assert!(!client_net.messages().is_empty());
        assert_eq!(server_net.messages().len(), server_sent);
        assert_eq!(
            client_net.destinations().last().map(|endpoint| endpoint.get_port()),
            Some(config.multicast_port)
        );

        client.shutdown();
        assert_eq!(client_net.stops.load(Ordering::SeqCst), 1);
        assert_eq!(listener_of(&client_net), None);
        assert!(server_net.is_running());
        assert_ne!(listener_of(&server_net), None);
        assert_eq!(server_net.stops.load(Ordering::SeqCst), 0);
        assert!(subscriber_net.is_running());
        assert_eq!(subscriber_net.stops.load(Ordering::SeqCst), 0);
    }
    assert_eq!(client_net.stops.load(Ordering::SeqCst), 1);
    assert_eq!(server_net.stops.load(Ordering::SeqCst), 1);
    assert_eq!(subscriber_net.stops.load(Ordering::SeqCst), 1);

    let replacement = SdClient::with_transport(&config, client_net.clone());
    assert!(replacement.initialize());
    assert_eq!(client_net.starts.load(Ordering::SeqCst), 2);
    assert_eq!(server_net.starts.load(Ordering::SeqCst), 1);
    replacement.shutdown();
    assert_eq!(client_net.stops.load(Ordering::SeqCst), 2);
    assert_eq!(server_net.stops.load(Ordering::SeqCst), 1);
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
