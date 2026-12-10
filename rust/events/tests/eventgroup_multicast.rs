// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0
//
// Ported from tests/test_eventgroup_multicast.cpp, Copyright (c) 2025 Vinicius Tadeu Zein.

// tests/test_eventgroup_multicast.cpp. Every case there has a counterpart here.
//
// Datagram counts for eventgroup multicast threshold.
//
// Subscribers are recorded with handle_subscription, which is the server side of
// SubscribeEventgroup. Each expectation below is a recvfrom count on a raw UDP socket,
// not a callback count.
//
// GoogleTest runs the cases one after another. The cases that join the test group hold
// GROUP_LOCK.

// A config is default-constructed and then assigned field by field, as the C++ does.
#![allow(clippy::field_reassign_with_default)]

use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use opensomeip_common::Result;
use opensomeip_events::{EventConfig, EventPublisher, EventgroupConfig, NotificationType};
use opensomeip_platform::buffer_pool::ByteBuffer;
use opensomeip_platform::net::{
    self, FdSet, SO_REUSEADDR, SO_REUSEPORT, SOL_SOCKET, SOMEIP_EINTR, SOMEIP_INVALID_SOCKET,
    SockAddrIn, Socket,
};
use opensomeip_someip::{Message, MessageType};
use opensomeip_transport::{Endpoint, UdpTransport, UdpTransportConfig};

const TEST_SERVICE_ID: u16 = 0x1234;
const TEST_INSTANCE_ID: u16 = 0x0001;
const TEST_EVENTGROUP_ID: u16 = 0x0001;
const TEST_EVENT_ID: u16 = 0x8001;
const TEST_CLIENT_A: u16 = 0x0100;
const TEST_CLIENT_B: u16 = 0x0200;
const TEST_CLIENT_C: u16 = 0x0300;
const TEST_TTL_INFINITE: u32 = 0xFF_FFFF;
const TEST_INTERFACE: &[u8] = b"127.0.0.1";
const TEST_GROUP_ADDRESS: &[u8] = b"239.127.13.81";
const QUIET_WINDOW: Duration = Duration::from_millis(200);
const COLLECT_LIMIT: Duration = Duration::from_millis(1000);

/// Held by the cases that join TEST_GROUP_ADDRESS.
static GROUP_LOCK: Mutex<()> = Mutex::new(());

fn loopback_udp_config() -> UdpTransportConfig {
    let mut config = UdpTransportConfig::default();
    config.blocking = false;
    config.reuse_address = true;
    config.enable_tp = false;
    config.multicast_interface = TEST_INTERFACE.to_vec();
    config.multicast_ttl = 1;
    config
}

/// The C++ `BoundDatagram`.
struct BoundDatagram {
    fd: Socket,
    port: u16,
    last_errno: i32,
}

impl Drop for BoundDatagram {
    fn drop(&mut self) {
        self.reset();
    }
}

impl BoundDatagram {
    fn new() -> Self {
        Self { fd: SOMEIP_INVALID_SOCKET, port: 0, last_errno: 0 }
    }

    fn bind_unicast(&mut self, address: &[u8]) -> bool {
        self.open_bound(address, None)
    }

    fn bind_multicast(&mut self, group: &[u8], iface: &[u8]) -> bool {
        self.open_bound(b"0.0.0.0", Some((group, iface)))
    }

    fn port(&self) -> u16 {
        self.port
    }

    fn fd(&self) -> Socket {
        self.fd
    }

    fn last_errno(&self) -> i32 {
        self.last_errno
    }

    fn reset(&mut self) {
        if self.fd != SOMEIP_INVALID_SOCKET {
            net::close_socket(self.fd);
            self.fd = SOMEIP_INVALID_SOCKET;
        }
    }

    /// The C++ `last_errno_ = someip_socket_errno(); reset(); return false;`.
    fn fail(&mut self) -> bool {
        self.last_errno = net::socket_errno();
        self.reset();
        false
    }

    /// `group` is the C++ `group` and `iface`, which are null together.
    fn open_bound(&mut self, bind_address: &[u8], group: Option<(&[u8], &[u8])>) -> bool {
        self.reset();
        self.fd = net::udp_socket();
        if self.fd == SOMEIP_INVALID_SOCKET {
            self.last_errno = net::socket_errno();
            return false;
        }

        if net::setsockopt_int(self.fd, SOL_SOCKET, SO_REUSEADDR, 1) < 0 {
            return self.fail();
        }
        if group.is_some() {
            // Sharing the group port is optional for a single receiver.
            let _ = net::setsockopt_int(self.fd, SOL_SOCKET, SO_REUSEPORT, 1);
        }

        let addr = SockAddrIn { addr: net::inet_addr(bind_address), port: 0 };
        if net::bind_socket(self.fd, &addr) < 0 {
            return self.fail();
        }

        let Some(addr) = net::get_sock_name(self.fd) else {
            return self.fail();
        };
        self.port = addr.port;
        if self.port == 0 {
            self.reset();
            return false;
        }

        if let Some((group, iface)) = group
            && net::add_membership(self.fd, net::inet_addr(group), net::inet_addr(iface)) < 0
        {
            return self.fail();
        }

        let _ = net::enable_recv_dest(self.fd);
        if net::set_nonblocking(self.fd) < 0 {
            return self.fail();
        }
        true
    }
}

/// The C++ `SocketWatch`.
struct SocketWatch {
    fd: Socket,
    expected: usize,
    datagrams: Vec<Vec<u8>>,
    destinations: Vec<Vec<u8>>,
}

/// The C++ `{fd, expected, {}, {}}`.
fn watch(fd: Socket, expected: usize) -> SocketWatch {
    SocketWatch { fd, expected, datagrams: Vec::new(), destinations: Vec::new() }
}

fn collect_datagrams(watches: &mut [SocketWatch]) {
    for watch in watches.iter_mut() {
        watch.datagrams.clear();
        watch.destinations.clear();
    }

    let start = Instant::now();
    let limit = start + COLLECT_LIMIT;
    let mut quiet_until = start + QUIET_WINDOW;

    while Instant::now() < limit {
        let mut all_met = true;
        let mut read_fds = FdSet::new();
        let mut max_fd = 0;
        for watch in watches.iter() {
            read_fds.set(watch.fd);
            if watch.fd > max_fd {
                max_fd = watch.fd;
            }
            if watch.datagrams.len() < watch.expected {
                all_met = false;
            }
        }
        if all_met && Instant::now() >= quiet_until {
            break;
        }

        let wait = Duration::from_micros(50 * 1000);
        let nfds = max_fd + 1;
        let ready = net::select(nfds, Some(&mut read_fds), None, wait);
        if ready < 0 {
            if net::socket_errno() == SOMEIP_EINTR {
                continue;
            }
            break;
        }
        if ready == 0 {
            continue;
        }

        let mut received = false;
        for watch in watches.iter_mut() {
            if !read_fds.is_set(watch.fd) {
                continue;
            }
            loop {
                let mut buffer = [0_u8; 2048];
                let datagram = net::recv_from_with_dest(watch.fd, &mut buffer);
                if datagram.size < 0 {
                    break;
                }
                watch.datagrams.push(buffer[..datagram.size as usize].to_vec());
                // The C++ destination is empty when the system does not report it.
                watch
                    .destinations
                    .push(datagram.destination.map(net::inet_ntop).unwrap_or_default());
                received = true;
            }
        }
        if received {
            quiet_until = Instant::now() + QUIET_WINDOW;
        }
    }
}

/// The C++ `::testing::AssertionResult`: the failure message, if any.
fn datagrams_match(
    watch: &SocketWatch,
    expected: usize,
    payload: u8,
    destination: &[u8],
) -> core::result::Result<(), String> {
    if watch.datagrams.len() != expected {
        return Err(format!("recvfrom count {}, expected {expected}", watch.datagrams.len()));
    }
    for (index, bytes) in watch.datagrams.iter().enumerate() {
        let mut message = Message::new();
        if message.try_deserialize(bytes, false) != Result::SUCCESS {
            return Err(format!("datagram {index} is not SOME/IP"));
        }
        if message.get_service_id() != TEST_SERVICE_ID
            || message.get_method_id() != TEST_EVENT_ID
            || message.get_message_type() != MessageType::NOTIFICATION
        {
            return Err(format!("datagram {index} has the wrong header"));
        }
        let body = message.get_payload();
        if body.len() != 1 || body[0] != payload {
            return Err(format!("datagram {index} has the wrong payload"));
        }
        if !watch.destinations[index].is_empty() && watch.destinations[index] != destination {
            return Err(format!(
                "datagram {index} arrived for {}, expected {}",
                String::from_utf8_lossy(&watch.destinations[index]),
                String::from_utf8_lossy(destination)
            ));
        }
    }
    Ok(())
}

/// The C++ `PublisherHarness`.
struct PublisherHarness {
    publisher: EventPublisher,
}

impl PublisherHarness {
    fn new() -> Self {
        let udp = match UdpTransport::new(&Endpoint::new(TEST_INTERFACE, 0), &loopback_udp_config())
        {
            Ok(udp) => Arc::new(udp),
            Err(error) => panic!("UdpTransport::new failed: {error:?}"),
        };
        Self {
            publisher: EventPublisher::with_transport(TEST_SERVICE_ID, TEST_INSTANCE_ID, udp, 0x01),
        }
    }
}

fn register_plain_event(publisher: &EventPublisher, is_field: bool) -> bool {
    let mut config = EventConfig::default();
    config.event_id = TEST_EVENT_ID;
    config.eventgroup_id = TEST_EVENTGROUP_ID;
    config.notification_type = NotificationType::ON_CHANGE;
    config.is_field = is_field;
    publisher.register_event(&config)
}

fn configure_group(publisher: &EventPublisher, threshold: u16, group_port: u16) -> bool {
    let mut config = EventgroupConfig::default();
    config.eventgroup_id = TEST_EVENTGROUP_ID;
    config.multicast_threshold = threshold;
    config.multicast_address = TEST_GROUP_ADDRESS.to_vec();
    config.multicast_port = group_port;
    publisher.configure_eventgroup(&config)
}

fn subscribe_client(publisher: &EventPublisher, client_id: u16, port: u16) -> bool {
    publisher.set_default_client_endpoint(TEST_INTERFACE, port);
    publisher.handle_subscription_with_ttl(TEST_EVENTGROUP_ID, client_id, TEST_TTL_INFINITE, &[])
}

// The payload is built by push_back, as the C++ builds it.
#[allow(clippy::vec_init_then_push)]
fn payload_byte(value: u8) -> ByteBuffer {
    let mut payload = ByteBuffer::new();
    payload.push(value);
    payload
}

/// TC_EVT_MCAST_005: A non-zero threshold requires a caller-supplied IPv4 multicast
/// endpoint. Tests REQ_TRANSPORT_012.
#[test]
fn rejects_threshold_without_multicast_endpoint() {
    let publisher = EventPublisher::new(TEST_SERVICE_ID, TEST_INSTANCE_ID, 0x01);

    let mut missing = EventgroupConfig::default();
    missing.eventgroup_id = TEST_EVENTGROUP_ID;
    missing.multicast_threshold = 1;
    assert!(!publisher.configure_eventgroup(&missing));

    let mut unicast = EventgroupConfig::default();
    unicast.eventgroup_id = TEST_EVENTGROUP_ID;
    unicast.multicast_threshold = 2;
    unicast.multicast_address = TEST_INTERFACE.to_vec();
    unicast.multicast_port = 40000;
    assert!(!publisher.configure_eventgroup(&unicast));

    let mut no_port = EventgroupConfig::default();
    no_port.eventgroup_id = TEST_EVENTGROUP_ID;
    no_port.multicast_threshold = 1;
    no_port.multicast_address = TEST_GROUP_ADDRESS.to_vec();
    no_port.multicast_port = 0;
    assert!(!publisher.configure_eventgroup(&no_port));

    let mut unicast_only = EventgroupConfig::default();
    unicast_only.eventgroup_id = TEST_EVENTGROUP_ID;
    unicast_only.multicast_threshold = 0;
    assert!(publisher.configure_eventgroup(&unicast_only));
}

/// TC_EVT_MCAST_001: Threshold 1 is one datagram on the configured group and no unicast
/// copy. Tests REQ_TRANSPORT_012. Satisfies feat_req_someip_813.
#[test]
fn threshold_one_is_one_group_datagram() {
    let _group = GROUP_LOCK.lock().unwrap_or_else(PoisonError::into_inner);

    let mut client_a = BoundDatagram::new();
    let mut client_b = BoundDatagram::new();
    let mut group = BoundDatagram::new();
    assert!(client_a.bind_unicast(TEST_INTERFACE), "{}", client_a.last_errno());
    assert!(client_b.bind_unicast(TEST_INTERFACE), "{}", client_b.last_errno());
    assert!(group.bind_multicast(TEST_GROUP_ADDRESS, TEST_INTERFACE), "{}", group.last_errno());

    let harness = PublisherHarness::new();
    assert!(harness.publisher.initialize());
    assert!(register_plain_event(&harness.publisher, false));
    assert!(configure_group(&harness.publisher, 1, group.port()));
    assert!(subscribe_client(&harness.publisher, TEST_CLIENT_A, client_a.port()));

    const K_ONE_SUBSCRIBER: u8 = 0x11;
    assert!(harness.publisher.publish_event(TEST_EVENT_ID, &payload_byte(K_ONE_SUBSCRIBER)));

    let mut one_subscriber =
        [watch(client_a.fd(), 0), watch(client_b.fd(), 0), watch(group.fd(), 1)];
    collect_datagrams(&mut one_subscriber);
    assert_eq!(datagrams_match(&one_subscriber[0], 0, K_ONE_SUBSCRIBER, TEST_INTERFACE), Ok(()));
    assert_eq!(datagrams_match(&one_subscriber[1], 0, K_ONE_SUBSCRIBER, TEST_INTERFACE), Ok(()));
    assert_eq!(
        datagrams_match(&one_subscriber[2], 1, K_ONE_SUBSCRIBER, TEST_GROUP_ADDRESS),
        Ok(())
    );

    assert!(subscribe_client(&harness.publisher, TEST_CLIENT_B, client_b.port()));
    const K_TWO_SUBSCRIBERS: u8 = 0x12;
    assert!(harness.publisher.publish_event(TEST_EVENT_ID, &payload_byte(K_TWO_SUBSCRIBERS)));

    let mut two_subscribers =
        [watch(client_a.fd(), 0), watch(client_b.fd(), 0), watch(group.fd(), 1)];
    collect_datagrams(&mut two_subscribers);
    assert_eq!(datagrams_match(&two_subscribers[0], 0, K_TWO_SUBSCRIBERS, TEST_INTERFACE), Ok(()));
    assert_eq!(datagrams_match(&two_subscribers[1], 0, K_TWO_SUBSCRIBERS, TEST_INTERFACE), Ok(()));
    assert_eq!(
        datagrams_match(&two_subscribers[2], 1, K_TWO_SUBSCRIBERS, TEST_GROUP_ADDRESS),
        Ok(())
    );

    harness.publisher.shutdown();
}

/// TC_EVT_MCAST_002: Threshold 0 unicasts once per subscriber and does not touch the
/// group. Tests REQ_TRANSPORT_012. Satisfies feat_req_someip_813.
#[test]
fn threshold_zero_unicasts_once_per_subscriber() {
    let _group = GROUP_LOCK.lock().unwrap_or_else(PoisonError::into_inner);

    let mut client_a = BoundDatagram::new();
    let mut client_b = BoundDatagram::new();
    let mut group = BoundDatagram::new();
    assert!(client_a.bind_unicast(TEST_INTERFACE), "{}", client_a.last_errno());
    assert!(client_b.bind_unicast(TEST_INTERFACE), "{}", client_b.last_errno());
    assert!(group.bind_multicast(TEST_GROUP_ADDRESS, TEST_INTERFACE), "{}", group.last_errno());

    let harness = PublisherHarness::new();
    assert!(harness.publisher.initialize());
    assert!(register_plain_event(&harness.publisher, false));
    assert!(configure_group(&harness.publisher, 0, group.port()));
    assert!(subscribe_client(&harness.publisher, TEST_CLIENT_A, client_a.port()));

    const K_ONE: u8 = 0x21;
    assert!(harness.publisher.publish_event(TEST_EVENT_ID, &payload_byte(K_ONE)));

    let mut one_subscriber =
        [watch(client_a.fd(), 1), watch(client_b.fd(), 0), watch(group.fd(), 0)];
    collect_datagrams(&mut one_subscriber);
    assert_eq!(datagrams_match(&one_subscriber[0], 1, K_ONE, TEST_INTERFACE), Ok(()));
    assert_eq!(datagrams_match(&one_subscriber[1], 0, K_ONE, TEST_INTERFACE), Ok(()));
    assert_eq!(datagrams_match(&one_subscriber[2], 0, K_ONE, TEST_GROUP_ADDRESS), Ok(()));

    assert!(subscribe_client(&harness.publisher, TEST_CLIENT_B, client_b.port()));
    const K_TWO: u8 = 0x22;
    assert!(harness.publisher.publish_event(TEST_EVENT_ID, &payload_byte(K_TWO)));

    let mut two_subscribers =
        [watch(client_a.fd(), 1), watch(client_b.fd(), 1), watch(group.fd(), 0)];
    collect_datagrams(&mut two_subscribers);
    assert_eq!(datagrams_match(&two_subscribers[0], 1, K_TWO, TEST_INTERFACE), Ok(()));
    assert_eq!(datagrams_match(&two_subscribers[1], 1, K_TWO, TEST_INTERFACE), Ok(()));
    assert_eq!(datagrams_match(&two_subscribers[2], 0, K_TWO, TEST_GROUP_ADDRESS), Ok(()));

    harness.publisher.shutdown();
}

/// TC_EVT_MCAST_004: Threshold 2 unicasts below the count and multicasts once the count
/// is reached. Tests REQ_TRANSPORT_012. Satisfies feat_req_someip_813.
#[test]
fn threshold_above_one_switches_with_subscriber_count() {
    let _group = GROUP_LOCK.lock().unwrap_or_else(PoisonError::into_inner);

    let mut client_a = BoundDatagram::new();
    let mut client_b = BoundDatagram::new();
    let mut group = BoundDatagram::new();
    assert!(client_a.bind_unicast(TEST_INTERFACE), "{}", client_a.last_errno());
    assert!(client_b.bind_unicast(TEST_INTERFACE), "{}", client_b.last_errno());
    assert!(group.bind_multicast(TEST_GROUP_ADDRESS, TEST_INTERFACE), "{}", group.last_errno());

    let harness = PublisherHarness::new();
    assert!(harness.publisher.initialize());
    assert!(register_plain_event(&harness.publisher, false));
    assert!(configure_group(&harness.publisher, 2, group.port()));
    assert!(subscribe_client(&harness.publisher, TEST_CLIENT_A, client_a.port()));

    const K_BELOW: u8 = 0x33;
    assert!(harness.publisher.publish_event(TEST_EVENT_ID, &payload_byte(K_BELOW)));

    let mut below = [watch(client_a.fd(), 1), watch(client_b.fd(), 0), watch(group.fd(), 0)];
    collect_datagrams(&mut below);
    assert_eq!(datagrams_match(&below[0], 1, K_BELOW, TEST_INTERFACE), Ok(()));
    assert_eq!(datagrams_match(&below[1], 0, K_BELOW, TEST_INTERFACE), Ok(()));
    assert_eq!(datagrams_match(&below[2], 0, K_BELOW, TEST_GROUP_ADDRESS), Ok(()));

    assert!(subscribe_client(&harness.publisher, TEST_CLIENT_B, client_b.port()));
    const K_AT: u8 = 0x34;
    assert!(harness.publisher.publish_event(TEST_EVENT_ID, &payload_byte(K_AT)));

    let mut at_threshold = [watch(client_a.fd(), 0), watch(client_b.fd(), 0), watch(group.fd(), 1)];
    collect_datagrams(&mut at_threshold);
    assert_eq!(datagrams_match(&at_threshold[0], 0, K_AT, TEST_INTERFACE), Ok(()));
    assert_eq!(datagrams_match(&at_threshold[1], 0, K_AT, TEST_INTERFACE), Ok(()));
    assert_eq!(datagrams_match(&at_threshold[2], 1, K_AT, TEST_GROUP_ADDRESS), Ok(()));

    harness.publisher.shutdown();
}

/// TC_EVT_MCAST_006: Threshold 3 stays on unicast at two subscribers and multicasts at
/// three. Tests REQ_TRANSPORT_012. Satisfies feat_req_someip_813.
#[test]
fn threshold_three_uses_the_configured_count() {
    let _group = GROUP_LOCK.lock().unwrap_or_else(PoisonError::into_inner);

    let mut client_a = BoundDatagram::new();
    let mut client_b = BoundDatagram::new();
    let mut client_c = BoundDatagram::new();
    let mut group = BoundDatagram::new();
    assert!(client_a.bind_unicast(TEST_INTERFACE), "{}", client_a.last_errno());
    assert!(client_b.bind_unicast(TEST_INTERFACE), "{}", client_b.last_errno());
    assert!(client_c.bind_unicast(TEST_INTERFACE), "{}", client_c.last_errno());
    assert!(group.bind_multicast(TEST_GROUP_ADDRESS, TEST_INTERFACE), "{}", group.last_errno());

    let harness = PublisherHarness::new();
    assert!(harness.publisher.initialize());
    assert!(register_plain_event(&harness.publisher, false));
    assert!(configure_group(&harness.publisher, 3, group.port()));
    assert!(subscribe_client(&harness.publisher, TEST_CLIENT_A, client_a.port()));
    assert!(subscribe_client(&harness.publisher, TEST_CLIENT_B, client_b.port()));

    const K_BELOW: u8 = 0x35;
    assert!(harness.publisher.publish_event(TEST_EVENT_ID, &payload_byte(K_BELOW)));

    let mut below = [
        watch(client_a.fd(), 1),
        watch(client_b.fd(), 1),
        watch(client_c.fd(), 0),
        watch(group.fd(), 0),
    ];
    collect_datagrams(&mut below);
    assert_eq!(datagrams_match(&below[0], 1, K_BELOW, TEST_INTERFACE), Ok(()));
    assert_eq!(datagrams_match(&below[1], 1, K_BELOW, TEST_INTERFACE), Ok(()));
    assert_eq!(datagrams_match(&below[2], 0, K_BELOW, TEST_INTERFACE), Ok(()));
    assert_eq!(datagrams_match(&below[3], 0, K_BELOW, TEST_GROUP_ADDRESS), Ok(()));

    assert!(subscribe_client(&harness.publisher, TEST_CLIENT_C, client_c.port()));
    const K_AT: u8 = 0x36;
    assert!(harness.publisher.publish_event(TEST_EVENT_ID, &payload_byte(K_AT)));

    let mut at_threshold = [
        watch(client_a.fd(), 0),
        watch(client_b.fd(), 0),
        watch(client_c.fd(), 0),
        watch(group.fd(), 1),
    ];
    collect_datagrams(&mut at_threshold);
    assert_eq!(datagrams_match(&at_threshold[0], 0, K_AT, TEST_INTERFACE), Ok(()));
    assert_eq!(datagrams_match(&at_threshold[1], 0, K_AT, TEST_INTERFACE), Ok(()));
    assert_eq!(datagrams_match(&at_threshold[2], 0, K_AT, TEST_INTERFACE), Ok(()));
    assert_eq!(datagrams_match(&at_threshold[3], 1, K_AT, TEST_GROUP_ADDRESS), Ok(()));

    harness.publisher.shutdown();
}

/// TC_EVT_MCAST_003: An initial field event stays unicast when the group threshold is 1.
/// Tests REQ_TRANSPORT_012. Satisfies feat_req_someip_813.
#[test]
fn initial_field_event_stays_unicast() {
    let _group = GROUP_LOCK.lock().unwrap_or_else(PoisonError::into_inner);

    let mut client_a = BoundDatagram::new();
    let mut group = BoundDatagram::new();
    assert!(client_a.bind_unicast(TEST_INTERFACE), "{}", client_a.last_errno());
    assert!(group.bind_multicast(TEST_GROUP_ADDRESS, TEST_INTERFACE), "{}", group.last_errno());

    let harness = PublisherHarness::new();
    assert!(harness.publisher.initialize());
    assert!(register_plain_event(&harness.publisher, true));
    assert!(configure_group(&harness.publisher, 1, group.port()));

    const K_INITIAL: u8 = 0x41;
    assert!(harness.publisher.publish_field(TEST_EVENT_ID, &payload_byte(K_INITIAL)));

    let mut before_subscribe = [watch(client_a.fd(), 0), watch(group.fd(), 0)];
    collect_datagrams(&mut before_subscribe);
    assert_eq!(datagrams_match(&before_subscribe[0], 0, K_INITIAL, TEST_INTERFACE), Ok(()));
    assert_eq!(datagrams_match(&before_subscribe[1], 0, K_INITIAL, TEST_GROUP_ADDRESS), Ok(()));

    assert!(subscribe_client(&harness.publisher, TEST_CLIENT_A, client_a.port()));
    let mut initial = [watch(client_a.fd(), 1), watch(group.fd(), 0)];
    collect_datagrams(&mut initial);
    assert_eq!(datagrams_match(&initial[0], 1, K_INITIAL, TEST_INTERFACE), Ok(()));
    assert_eq!(datagrams_match(&initial[1], 0, K_INITIAL, TEST_GROUP_ADDRESS), Ok(()));

    const K_UPDATE: u8 = 0x42;
    assert!(harness.publisher.publish_event(TEST_EVENT_ID, &payload_byte(K_UPDATE)));
    let mut update = [watch(client_a.fd(), 0), watch(group.fd(), 1)];
    collect_datagrams(&mut update);
    assert_eq!(datagrams_match(&update[0], 0, K_UPDATE, TEST_INTERFACE), Ok(()));
    assert_eq!(datagrams_match(&update[1], 1, K_UPDATE, TEST_GROUP_ADDRESS), Ok(()));

    harness.publisher.shutdown();
}
