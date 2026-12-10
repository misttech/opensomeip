// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0
//
// Ported from tests/test_sd_offer_find_session.cpp, Copyright (c) 2025 Vinicius Tadeu Zein.

// UDP datagram peer for SD offer, find, and session wrap.
//
// The peer opens its own sockets and does not use the library transport. OfferService
// is sent to the multicast address the test stores in SdConfig. StopOffer is that same
// Offer entry with TTL 0. FindService for an offered instance is answered with a
// unicast Offer. After the multicast SD session counter passes 0xFFFF, the next
// datagram still parses and the reboot flag is clear. The library default multicast
// group stays 239.255.255.251.
//
// Every case there has a counterpart here. The _WIN32 branches are not ported.
// GoogleTest runs the cases one after another, and they join the same two groups, so
// each case that opens a socket holds common::test_lock for its whole body.

// A config is default-constructed and then assigned field by field, as the C++ does.
#![allow(clippy::field_reassign_with_default)]

mod common;

use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicU16, AtomicU32, Ordering};
use std::thread::sleep;
use std::time::{Duration, Instant};

use common::test_lock;
use opensomeip_platform::net::{self, FdSet, SockAddrIn};
use opensomeip_sd::{
    EntryType, MulticastState, SdConfig, SdEntry, SdMessage, SdServer, ServiceEntry,
    ServiceInstance,
};
use opensomeip_someip::{
    Message, MessageId, MessageType, RequestId, ReturnCode, SOMEIP_SD_CLIENT_ID,
    SOMEIP_SD_INTERFACE_VERSION, SOMEIP_SD_METHOD_ID, SOMEIP_SD_SERVICE_ID,
};

const K_CONFIGURED_MULTICAST: &[u8] = b"239.0.0.1";
const K_LIBRARY_DEFAULT_MULTICAST: &[u8] = b"239.255.255.251";
const K_LOOPBACK: &[u8] = b"127.0.0.1";
const K_SERVICE_ENDPOINT: &[u8] = b"127.0.0.1:30509";
const K_OFFER_SERVICE_ID: u16 = 0x1234;
const K_OFFER_INSTANCE_ID: u16 = 0x0007;
const K_OFFER_TTL_SECONDS: u32 = 30;
const K_WRAP_SERVICE_ID: u16 = 0x2222;
const K_WRAP_INSTANCE_ID: u16 = 0x0003;
const K_SESSION_WRAP_SENDS: u32 = 65536;
const K_RECEIVE_BUFFER_BYTES: i32 = 8 * 1024 * 1024;

fn ms(millis: u64) -> Duration {
    Duration::from_millis(millis)
}

/// Text for a failure message.
fn text(bytes: &[u8]) -> std::borrow::Cow<'_, str> {
    String::from_utf8_lossy(bytes)
}

struct Datagram {
    bytes: [u8; 2048],
    size: usize,
    destination: Vec<u8>,
}

impl Datagram {
    fn new() -> Self {
        Self { bytes: [0; 2048], size: 0, destination: Vec::new() }
    }

    fn data(&self) -> &[u8] {
        &self.bytes[..self.size]
    }
}

#[derive(Clone)]
struct WireSd {
    header_ok: bool,
    sd_ok: bool,
    session_id: u16,
    reboot: bool,
    has_service: bool,
    entry_type: EntryType,
    service_id: u16,
    instance_id: u16,
    ttl: u32,
    destination: Vec<u8>,
}

impl Default for WireSd {
    fn default() -> Self {
        Self {
            header_ok: false,
            sd_ok: false,
            session_id: 0,
            reboot: false,
            has_service: false,
            entry_type: EntryType::FIND_SERVICE,
            service_id: 0,
            instance_id: 0,
            ttl: 0,
            destination: Vec::new(),
        }
    }
}

struct RawUdpPeer {
    fd: net::Socket,
    port: u16,
    bound_address: Vec<u8>,
}

impl Drop for RawUdpPeer {
    fn drop(&mut self) {
        self.close();
    }
}

impl RawUdpPeer {
    fn new() -> Self {
        Self { fd: net::SOMEIP_INVALID_SOCKET, port: 0, bound_address: Vec::new() }
    }

    fn open(&mut self) -> bool {
        self.close();
        self.fd = net::udp_socket();
        self.fd != net::SOMEIP_INVALID_SOCKET
    }

    fn close(&mut self) {
        if self.fd != net::SOMEIP_INVALID_SOCKET {
            net::close_socket(self.fd);
            self.fd = net::SOMEIP_INVALID_SOCKET;
        }
    }

    fn enable_reuse(&self) -> bool {
        if net::setsockopt_int(self.fd, net::SOL_SOCKET, net::SO_REUSEADDR, 1) < 0 {
            return false;
        }
        if net::setsockopt_int(self.fd, net::SOL_SOCKET, net::SO_REUSEPORT, 1) < 0 {
            return false;
        }
        true
    }

    fn bind_to(&mut self, address: &[u8], port: u16) -> bool {
        let Some(addr) = net::inet_pton(address) else {
            return false;
        };
        if net::bind_socket(self.fd, &SockAddrIn { addr, port }) < 0 {
            return false;
        }
        let Some(bound) = net::get_sock_name(self.fd) else {
            return false;
        };
        self.port = bound.port;
        self.bound_address = address.to_vec();
        self.port != 0
    }

    fn join_group(&self, group: &[u8]) -> bool {
        let group = net::inet_addr(group);
        if net::add_membership(self.fd, group, net::inet_addr(K_LOOPBACK)) == 0 {
            return true;
        }
        net::add_membership(self.fd, group, net::INADDR_ANY) == 0
    }

    fn tune(&self) -> bool {
        let _ =
            net::setsockopt_int(self.fd, net::SOL_SOCKET, net::SO_RCVBUF, K_RECEIVE_BUFFER_BYTES);
        let _ = net::enable_recv_dest(self.fd);
        net::set_nonblocking(self.fd) == 0
    }

    fn send_to(&self, address: &[u8], port: u16, data: &[u8]) -> bool {
        let Some(addr) = net::inet_pton(address) else {
            return false;
        };
        let sent = net::send_to(self.fd, data, &SockAddrIn { addr, port });
        sent == data.len() as isize
    }

    fn wait_readable(&self, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        loop {
            let now = Instant::now();
            if now >= deadline {
                return false;
            }
            let left = ms((deadline - now).as_millis() as u64);
            let mut readable = FdSet::new();
            readable.set(self.fd);
            let ready = net::select(self.fd + 1, Some(&mut readable), None, left);
            if ready > 0 {
                return true;
            }
            if ready < 0 && net::socket_errno() == net::SOMEIP_EINTR {
                continue;
            }
            return false;
        }
    }

    fn try_recv(&self, out: &mut Datagram) -> bool {
        loop {
            let received = net::recv_from_with_dest(self.fd, &mut out.bytes);
            if received.size > 0 {
                out.size = received.size as usize;
                out.destination = received.destination.map(net::inet_ntop).unwrap_or_default();
                return true;
            }
            if net::socket_errno() == net::SOMEIP_EINTR {
                continue;
            }
            out.size = 0;
            out.destination.clear();
            return false;
        }
    }
}

/// The server is first so that it is dropped first, as the C++ destroys it first.
struct SdEndpoints {
    server: Option<SdServer>,
    offer_group: RawUdpPeer,
    other_group: RawUdpPeer,
    port: u16,
    offer_address: &'static [u8],
}

impl SdEndpoints {
    fn new() -> Self {
        Self {
            server: None,
            offer_group: RawUdpPeer::new(),
            other_group: RawUdpPeer::new(),
            port: 0,
            offer_address: K_LIBRARY_DEFAULT_MULTICAST,
        }
    }

    fn server(&self) -> &SdServer {
        self.server.as_ref().expect("prepare_endpoints made the server")
    }
}

/// The C++ `JoinThread`: sets `stop` when the case leaves, so the scope the worker runs
/// in can join it.
struct StopOnDrop<'a>(&'a AtomicBool);

impl Drop for StopOnDrop<'_> {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}

fn session_from_header(data: &[u8]) -> Option<u16> {
    if data.len() < 16 {
        return None;
    }
    Some((u16::from(data[10]) << 8) | u16::from(data[11]))
}

fn first_service(message: &SdMessage) -> Option<&ServiceEntry> {
    message.get_entries().iter().find_map(|entry| entry.as_service())
}

fn parse_datagram(datagram: &Datagram) -> WireSd {
    let mut parsed = WireSd { destination: datagram.destination.clone(), ..WireSd::default() };
    let mut message = Message::new();
    if !message.deserialize(datagram.data(), false) {
        return parsed;
    }
    parsed.header_ok = true;
    parsed.session_id = message.get_session_id();
    if message.get_service_id() != SOMEIP_SD_SERVICE_ID
        || message.get_method_id() != SOMEIP_SD_METHOD_ID
    {
        return parsed;
    }
    let mut sd_message = SdMessage::new();
    if !sd_message.deserialize(message.get_payload()) {
        return parsed;
    }
    parsed.sd_ok = true;
    parsed.reboot = sd_message.get_reboot_flag();
    if let Some(service) = first_service(&sd_message) {
        parsed.has_service = true;
        parsed.entry_type = service.get_type();
        parsed.service_id = service.get_service_id();
        parsed.instance_id = service.get_instance_id();
        parsed.ttl = service.get_ttl();
    }
    parsed
}

fn parse_bytes(bytes: &[u8]) -> WireSd {
    let mut datagram = Datagram::new();
    if bytes.len() > datagram.bytes.len() {
        return WireSd::default();
    }
    datagram.bytes[..bytes.len()].copy_from_slice(bytes);
    datagram.size = bytes.len();
    parse_datagram(&datagram)
}

fn is_live_offer(message: &WireSd, service_id: u16, instance_id: u16) -> bool {
    message.sd_ok
        && message.has_service
        && message.entry_type == EntryType::OFFER_SERVICE
        && message.ttl > 0
        && message.service_id == service_id
        && message.instance_id == instance_id
}

fn is_stop_offer(message: &WireSd, service_id: u16, instance_id: u16) -> bool {
    message.sd_ok
        && message.has_service
        && message.entry_type == EntryType::OFFER_SERVICE
        && message.ttl == 0
        && message.service_id == service_id
        && message.instance_id == instance_id
}

fn expect_bound_destination(message: &WireSd, address: &[u8]) {
    if !message.destination.is_empty() {
        assert_eq!(message.destination, address);
    }
}

fn expect_quiet(peer: &RawUdpPeer, budget: Duration) {
    if !peer.wait_readable(budget) {
        return;
    }
    let mut datagram = Datagram::new();
    if !peer.try_recv(&mut datagram) {
        return;
    }
    let parsed = parse_datagram(&datagram);
    panic!(
        "unexpected datagram on {}:{} session={} sd_ok={} service={} ttl={} dest={}",
        text(&peer.bound_address),
        peer.port,
        parsed.session_id,
        parsed.sd_ok,
        parsed.service_id,
        parsed.ttl,
        text(&parsed.destination)
    );
}

fn make_sd_config(port: u16, initial_delay_ms: u32, multicast_address: Option<&[u8]>) -> SdConfig {
    let mut config = SdConfig::default();
    config.unicast_address = K_LOOPBACK.to_vec();
    config.unicast_port = port;
    if let Some(multicast_address) = multicast_address {
        config.multicast_address = multicast_address.to_vec();
    }
    config.multicast_port = port;
    config.has_initial_delay_override = true;
    config.initial_delay_override_ms = initial_delay_ms;
    let delay = ms(u64::from(initial_delay_ms));
    config.initial_delay_min = delay;
    config.initial_delay_max = delay;
    config.initial_delay = delay;
    config.repetition_base = ms(60000);
    config.repetition_max = ms(60000);
    config.cyclic_offer = ms(60000);
    config
}

fn open_peer(peer: &mut RawUdpPeer, address: &[u8], port: u16) -> bool {
    peer.open() && peer.enable_reuse() && peer.bind_to(address, port)
}

/// ADD_FAILURE and `return false`: the caller asserts on what comes back.
fn add_failure(message: std::fmt::Arguments<'_>) -> bool {
    eprintln!("FAILURE: {message}");
    false
}

fn open_group_sockets(endpoints: &mut SdEndpoints, other_address: &[u8], port: u16) -> bool {
    if !open_peer(&mut endpoints.offer_group, endpoints.offer_address, port) {
        return add_failure(format_args!(
            "offer-group socket failed for {}, errno {}",
            text(endpoints.offer_address),
            net::socket_errno()
        ));
    }
    if port == 0 {
        endpoints.port = endpoints.offer_group.port;
    }
    if !open_peer(&mut endpoints.other_group, other_address, endpoints.port) {
        return add_failure(format_args!(
            "other-group socket failed for {}, errno {}",
            text(other_address),
            net::socket_errno()
        ));
    }
    if !endpoints.offer_group.join_group(endpoints.offer_address)
        || !endpoints.other_group.join_group(other_address)
    {
        return add_failure(format_args!("multicast join failed, errno {}", net::socket_errno()));
    }
    if !endpoints.offer_group.tune() || !endpoints.other_group.tune() {
        return add_failure(format_args!("failed to tune peer sockets"));
    }
    true
}

fn start_server(
    endpoints: &mut SdEndpoints,
    initial_delay_ms: u32,
    library_default: bool,
    offer_now: bool,
    service_id: u16,
    instance_id: u16,
    ttl_seconds: u32,
) -> bool {
    let server = endpoints.server.insert(SdServer::new(&make_sd_config(
        endpoints.port,
        initial_delay_ms,
        if library_default { None } else { Some(endpoints.offer_address) },
    )));
    if offer_now {
        let mut instance = ServiceInstance::new(service_id, instance_id, 1, 0);
        instance.ttl_seconds = ttl_seconds;
        if !server.offer_service(&instance, K_SERVICE_ENDPOINT, b"", &[]) {
            return add_failure(format_args!("offer_service failed before initialize"));
        }
    }
    if !server.initialize() {
        return add_failure(format_args!("SdServer::initialize failed on port {}", endpoints.port));
    }
    if server.multicast_state() != MulticastState::JOINED {
        return add_failure(format_args!(
            "SdServer did not join {}",
            text(endpoints.offer_address)
        ));
    }
    true
}

fn prepare_endpoints(
    endpoints: &mut SdEndpoints,
    multicast_address: Option<&'static [u8]>,
    initial_delay_ms: u32,
    offer_now: bool,
    service_id: u16,
    instance_id: u16,
    ttl_seconds: u32,
) -> bool {
    let library_default =
        multicast_address.is_none_or(|address| address == K_LIBRARY_DEFAULT_MULTICAST);
    endpoints.offer_address = match multicast_address {
        Some(address) if !library_default => address,
        _ => K_LIBRARY_DEFAULT_MULTICAST,
    };
    let other_address =
        if library_default { K_CONFIGURED_MULTICAST } else { K_LIBRARY_DEFAULT_MULTICAST };

    if !open_group_sockets(endpoints, other_address, 0) {
        return false;
    }
    start_server(
        endpoints,
        initial_delay_ms,
        library_default,
        offer_now,
        service_id,
        instance_id,
        ttl_seconds,
    )
}

fn build_find(service_id: u16, instance_id: u16) -> Vec<u8> {
    let mut entry = ServiceEntry::new(EntryType::FIND_SERVICE);
    entry.set_service_id(service_id);
    entry.set_instance_id(instance_id);
    entry.set_major_version(1);
    entry.set_minor_version(0xFFFF_FFFF);
    entry.set_ttl(3);

    let mut sd_message = SdMessage::new();
    sd_message.set_reboot(true);
    sd_message.set_unicast(true);
    sd_message.add_entry(entry);

    let mut message = Message::with_ids(
        MessageId::new(SOMEIP_SD_SERVICE_ID, SOMEIP_SD_METHOD_ID),
        RequestId::new(SOMEIP_SD_CLIENT_ID, 1),
        MessageType::NOTIFICATION,
        ReturnCode::E_OK,
    );
    message.set_interface_version(SOMEIP_SD_INTERFACE_VERSION);
    message.set_payload(sd_message.serialize());
    message.serialize()
}

/// The parsed datagram the predicate accepts, within the budget: the C++ `true` and
/// its `out`.
fn wait_until(
    peer: &RawUdpPeer,
    budget: Duration,
    predicate: impl Fn(&WireSd) -> bool,
) -> Option<WireSd> {
    let deadline = Instant::now() + budget;
    while Instant::now() < deadline {
        let left = ms(deadline.saturating_duration_since(Instant::now()).as_millis() as u64);
        if left.is_zero() {
            break;
        }
        if !peer.wait_readable(left) {
            return None;
        }
        let mut datagram = Datagram::new();
        if !peer.try_recv(&mut datagram) {
            continue;
        }
        let parsed = parse_datagram(&datagram);
        if predicate(&parsed) {
            return Some(parsed);
        }
    }
    None
}

#[derive(Default)]
struct ReadyPeers {
    unicast: bool,
    configured: bool,
    default_group: bool,
}

fn wait_peers(
    unicast: &RawUdpPeer,
    configured: &RawUdpPeer,
    default_group: &RawUdpPeer,
    timeout: Duration,
) -> ReadyPeers {
    let mut ready = ReadyPeers::default();
    let deadline = Instant::now() + timeout;
    loop {
        let now = Instant::now();
        if now >= deadline {
            return ready;
        }
        let left = ms((deadline - now).as_millis() as u64);
        let mut readable = FdSet::new();
        readable.set(unicast.fd);
        readable.set(configured.fd);
        readable.set(default_group.fd);
        let nfds = unicast.fd.max(configured.fd).max(default_group.fd) + 1;
        let result = net::select(nfds, Some(&mut readable), None, left);
        if result < 0 && net::socket_errno() == net::SOMEIP_EINTR {
            continue;
        }
        if result <= 0 {
            return ready;
        }
        ready.unicast = readable.is_set(unicast.fd);
        ready.configured = readable.is_set(configured.fd);
        ready.default_group = readable.is_set(default_group.fd);
        return ready;
    }
}

fn note_multicast_offer(
    peer: &RawUdpPeer,
    service_id: u16,
    instance_id: u16,
    any_datagram: bool,
    bad_multicast: &mut bool,
) {
    let mut datagram = Datagram::new();
    while peer.try_recv(&mut datagram) {
        if any_datagram {
            *bad_multicast = true;
            continue;
        }
        if is_live_offer(&parse_datagram(&datagram), service_id, instance_id) {
            *bad_multicast = true;
        }
    }
}

/// Address the kernel would use to reach a non-local host. That is not
/// SdConfig::unicast_address, so a reply to the config constant misses the finder.
fn choose_finder_address() -> Vec<u8> {
    let mut probe = RawUdpPeer::new();
    if !probe.open() {
        return Vec::new();
    }
    let Some(addr) = net::inet_pton(b"192.0.2.1") else {
        return Vec::new();
    };
    if net::connect_socket(probe.fd, &SockAddrIn { addr, port: 9 }) < 0 {
        return Vec::new();
    }
    let Some(local) = net::get_sock_name(probe.fd) else {
        return Vec::new();
    };
    let text = net::inet_ntop(local.addr);
    if text == b"0.0.0.0" || text == K_LOOPBACK {
        return Vec::new();
    }
    text
}

#[test]
fn library_default_multicast() {
    let config = SdConfig::default();
    assert_eq!(config.multicast_address, K_LIBRARY_DEFAULT_MULTICAST);
    assert_eq!(config.multicast_port, 30490);
    assert_ne!(K_CONFIGURED_MULTICAST, K_LIBRARY_DEFAULT_MULTICAST);
}

#[test]
fn unset_multicast_sends_offer_to_library_default() {
    let _lock = test_lock();
    let mut endpoints = SdEndpoints::new();
    assert!(prepare_endpoints(
        &mut endpoints,
        None,
        0,
        true,
        K_OFFER_SERVICE_ID,
        K_OFFER_INSTANCE_ID,
        K_OFFER_TTL_SECONDS
    ));

    let offer = wait_until(&endpoints.offer_group, ms(2000), |message| {
        is_live_offer(message, K_OFFER_SERVICE_ID, K_OFFER_INSTANCE_ID)
    });
    let Some(offer) = offer else {
        panic!(
            "OfferService with the multicast address left unset did not arrive on {}",
            text(K_LIBRARY_DEFAULT_MULTICAST)
        );
    };
    assert_eq!(offer.ttl, K_OFFER_TTL_SECONDS);
    assert_eq!(offer.service_id, K_OFFER_SERVICE_ID);
    expect_bound_destination(&offer, K_LIBRARY_DEFAULT_MULTICAST);
    expect_quiet(&endpoints.other_group, ms(100));
}

#[test]
fn offer_and_stop_use_configured_multicast() {
    let _lock = test_lock();
    let mut endpoints = SdEndpoints::new();
    assert!(prepare_endpoints(
        &mut endpoints,
        Some(K_CONFIGURED_MULTICAST),
        0,
        true,
        K_OFFER_SERVICE_ID,
        K_OFFER_INSTANCE_ID,
        K_OFFER_TTL_SECONDS
    ));

    let offer = wait_until(&endpoints.offer_group, ms(2000), |message| {
        is_live_offer(message, K_OFFER_SERVICE_ID, K_OFFER_INSTANCE_ID)
    });
    let Some(offer) = offer else {
        panic!("OfferService did not arrive on {}", text(K_CONFIGURED_MULTICAST));
    };
    assert_eq!(offer.service_id, K_OFFER_SERVICE_ID);
    assert_eq!(offer.instance_id, K_OFFER_INSTANCE_ID);
    assert_eq!(offer.ttl, K_OFFER_TTL_SECONDS);
    assert_eq!(offer.entry_type, EntryType::OFFER_SERVICE);
    expect_bound_destination(&offer, K_CONFIGURED_MULTICAST);
    expect_quiet(&endpoints.offer_group, ms(50));
    expect_quiet(&endpoints.other_group, ms(100));

    assert!(endpoints.server().stop_offer_service(K_OFFER_SERVICE_ID, K_OFFER_INSTANCE_ID));

    let stop_offer = wait_until(&endpoints.offer_group, ms(2000), |message| {
        is_stop_offer(message, K_OFFER_SERVICE_ID, K_OFFER_INSTANCE_ID)
    });
    let Some(stop_offer) = stop_offer else {
        panic!("StopOffer did not arrive on {}", text(K_CONFIGURED_MULTICAST));
    };
    assert_eq!(stop_offer.ttl, 0);
    assert_eq!(stop_offer.service_id, K_OFFER_SERVICE_ID);
    assert_eq!(stop_offer.instance_id, K_OFFER_INSTANCE_ID);
    assert!(stop_offer.sd_ok);
    expect_bound_destination(&stop_offer, K_CONFIGURED_MULTICAST);
    expect_quiet(&endpoints.other_group, ms(100));
}

#[test]
fn find_service_answer_is_unicast_offer() {
    let _lock = test_lock();
    let mut endpoints = SdEndpoints::new();
    assert!(prepare_endpoints(
        &mut endpoints,
        Some(K_CONFIGURED_MULTICAST),
        0,
        true,
        K_OFFER_SERVICE_ID,
        K_OFFER_INSTANCE_ID,
        K_OFFER_TTL_SECONDS
    ));

    let initial_offer = wait_until(&endpoints.offer_group, ms(2000), |message| {
        is_live_offer(message, K_OFFER_SERVICE_ID, K_OFFER_INSTANCE_ID)
    });
    assert!(initial_offer.is_some(), "initial OfferService missing before Find");
    expect_quiet(&endpoints.other_group, ms(50));

    let finder_address = choose_finder_address();
    assert!(
        !finder_address.is_empty(),
        "need a local address other than {} to lock the unicast reply",
        text(K_LOOPBACK)
    );
    let mut finder = RawUdpPeer::new();
    assert!(finder.open());
    assert!(
        finder.bind_to(&finder_address, 0),
        "finder bind {} errno {}",
        text(&finder_address),
        net::socket_errno()
    );
    assert!(finder.tune());

    let find_bytes = build_find(K_OFFER_SERVICE_ID, K_OFFER_INSTANCE_ID);
    assert!(!find_bytes.is_empty());
    // Address the Find at the finder address. The server socket is 0.0.0.0, so it
    // receives that datagram. On Linux a socket bound to a non-loopback address
    // cannot send to 127.0.0.1, so the finder uses the LAN address there. The
    // Offer has to come back to this source.
    assert!(
        finder.send_to(&finder_address, endpoints.port, &find_bytes),
        "Find send to {}",
        text(&finder_address)
    );

    let mut bad_multicast = false;
    let mut got_unicast = false;
    let mut finder_datagrams = 0;
    let mut unicast_offer = WireSd::default();
    let deadline = Instant::now() + ms(2000);
    while !got_unicast && Instant::now() < deadline {
        let left = ms(deadline.saturating_duration_since(Instant::now()).as_millis() as u64);
        if left.is_zero() {
            break;
        }
        let ready = wait_peers(&finder, &endpoints.offer_group, &endpoints.other_group, left);
        if !ready.unicast && !ready.configured && !ready.default_group {
            break;
        }
        if ready.configured {
            note_multicast_offer(
                &endpoints.offer_group,
                K_OFFER_SERVICE_ID,
                K_OFFER_INSTANCE_ID,
                false,
                &mut bad_multicast,
            );
        }
        if ready.default_group {
            note_multicast_offer(
                &endpoints.other_group,
                K_OFFER_SERVICE_ID,
                K_OFFER_INSTANCE_ID,
                true,
                &mut bad_multicast,
            );
        }
        if ready.unicast {
            let mut datagram = Datagram::new();
            while finder.try_recv(&mut datagram) {
                finder_datagrams += 1;
                let parsed = parse_datagram(&datagram);
                if is_live_offer(&parsed, K_OFFER_SERVICE_ID, K_OFFER_INSTANCE_ID) {
                    unicast_offer = parsed;
                    got_unicast = true;
                }
            }
        }
    }

    let quiet_deadline = Instant::now() + ms(200);
    while Instant::now() < quiet_deadline {
        let left = ms(quiet_deadline.saturating_duration_since(Instant::now()).as_millis() as u64);
        if left.is_zero() {
            break;
        }
        if endpoints.offer_group.wait_readable(left) {
            note_multicast_offer(
                &endpoints.offer_group,
                K_OFFER_SERVICE_ID,
                K_OFFER_INSTANCE_ID,
                false,
                &mut bad_multicast,
            );
        }
        if endpoints.other_group.wait_readable(ms(1)) {
            note_multicast_offer(
                &endpoints.other_group,
                K_OFFER_SERVICE_ID,
                K_OFFER_INSTANCE_ID,
                true,
                &mut bad_multicast,
            );
        }
    }

    assert!(!bad_multicast, "FindService was answered with another multicast Offer");
    assert!(
        got_unicast,
        "FindService was not answered with a unicast Offer to {} datagrams={}",
        text(&finder_address),
        finder_datagrams
    );
    assert_eq!(unicast_offer.service_id, K_OFFER_SERVICE_ID);
    assert_eq!(unicast_offer.instance_id, K_OFFER_INSTANCE_ID);
    assert_eq!(unicast_offer.ttl, K_OFFER_TTL_SECONDS);
    assert_eq!(unicast_offer.entry_type, EntryType::OFFER_SERVICE);
    assert!(unicast_offer.sd_ok);
    if !unicast_offer.destination.is_empty() {
        assert_eq!(unicast_offer.destination, finder_address);
    }
}

#[test]
fn session_wrap_next_message_parses_with_reboot_clear() {
    let _lock = test_lock();
    let mut endpoints = SdEndpoints::new();
    // Keep the offer timer from emitting its own Offer while StopOffer walks
    // the multicast session counter. OfferService and StopOffer share it.
    assert!(prepare_endpoints(
        &mut endpoints,
        Some(K_CONFIGURED_MULTICAST),
        120_000,
        false,
        K_WRAP_SERVICE_ID,
        K_WRAP_INSTANCE_ID,
        0
    ));

    let limit_bytes: Mutex<Vec<u8>> = Mutex::new(Vec::new());
    let next_bytes: Mutex<Vec<u8>> = Mutex::new(Vec::new());
    let stop = AtomicBool::new(false);
    let received = AtomicU32::new(0);
    let last_session = AtomicU16::new(0);
    let saw_limit = AtomicBool::new(false);
    let saw_next = AtomicBool::new(false);

    let mut sent: u32 = 0;
    std::thread::scope(|scope| {
        let worker = scope.spawn(|| {
            let mut previous: u16 = 0;
            let mut have_previous = false;
            let mut stored_limit = false;
            let mut stored_next = false;
            let mut consume = |datagram: &Datagram| {
                received.fetch_add(1, Ordering::Relaxed);
                let session = session_from_header(datagram.data());
                if let Some(session) = session {
                    last_session.store(session, Ordering::Relaxed);
                }
                if have_previous && previous == 0xFFFF && !stored_next {
                    *next_bytes.lock().unwrap() = datagram.data().to_vec();
                    stored_next = true;
                    saw_next.store(true, Ordering::Release);
                }
                if session == Some(0xFFFF) && !stored_limit {
                    *limit_bytes.lock().unwrap() = datagram.data().to_vec();
                    stored_limit = true;
                    saw_limit.store(true, Ordering::Release);
                }
                if let Some(session) = session {
                    previous = session;
                    have_previous = true;
                }
            };

            while !stop.load(Ordering::Acquire) {
                let mut datagram = Datagram::new();
                let mut any = false;
                while endpoints.offer_group.try_recv(&mut datagram) {
                    any = true;
                    consume(&datagram);
                }
                if !any {
                    let _ = endpoints.offer_group.wait_readable(ms(20));
                }
            }
            let mut datagram = Datagram::new();
            while endpoints.offer_group.try_recv(&mut datagram) {
                consume(&datagram);
            }
        });
        let _join = StopOnDrop(&stop);

        for _ in 0..K_SESSION_WRAP_SENDS {
            let mut instance = ServiceInstance::new(K_WRAP_SERVICE_ID, K_WRAP_INSTANCE_ID, 1, 1);
            instance.ttl_seconds = 3;
            assert!(
                endpoints.server().offer_service(&instance, K_SERVICE_ENDPOINT, b"", &[]),
                "offer_service failed after {sent} SD messages"
            );
            assert!(
                endpoints.server().stop_offer_service(K_WRAP_SERVICE_ID, K_WRAP_INSTANCE_ID),
                "stop_offer_service failed after {sent} SD messages"
            );
            sent += 1;
            if sent.is_multiple_of(256) {
                let pace_deadline = Instant::now() + Duration::from_secs(1);
                while received.load(Ordering::Relaxed) + 16 < sent && Instant::now() < pace_deadline
                {
                    sleep(ms(1));
                }
            }
        }

        // Loopback delivery of the last StopOffer can land after sendto returns.
        // Leave the receiver running until that datagram is counted.
        let drain_deadline = Instant::now() + Duration::from_secs(2);
        while received.load(Ordering::Acquire) < sent && Instant::now() < drain_deadline {
            sleep(ms(1));
        }

        stop.store(true, Ordering::Release);
        worker.join().unwrap();
    });
    if saw_limit.load(Ordering::Acquire) && !saw_next.load(Ordering::Acquire) {
        let mut leftover = Datagram::new();
        if endpoints.offer_group.try_recv(&mut leftover) {
            received.fetch_add(1, Ordering::Relaxed);
            if let Some(session) = session_from_header(leftover.data()) {
                last_session.store(session, Ordering::Relaxed);
            }
            *next_bytes.lock().unwrap() = leftover.data().to_vec();
            saw_next.store(true, Ordering::Release);
        }
    }

    assert!(
        saw_limit.load(Ordering::Acquire),
        "never saw session 0xFFFF; received={} last_session={}",
        received.load(Ordering::SeqCst),
        last_session.load(Ordering::SeqCst)
    );
    let limit = parse_bytes(&limit_bytes.lock().unwrap());
    assert!(limit.header_ok);
    assert!(limit.sd_ok, "session 0xFFFF SD message did not parse");
    assert_eq!(limit.session_id, 0xFFFF);
    assert!(limit.reboot);
    assert!(is_stop_offer(&limit, K_WRAP_SERVICE_ID, K_WRAP_INSTANCE_ID));

    assert!(
        saw_next.load(Ordering::Acquire),
        "no SD message followed session 0xFFFF; received={} last_session={}",
        received.load(Ordering::SeqCst),
        last_session.load(Ordering::SeqCst)
    );
    let next = parse_bytes(&next_bytes.lock().unwrap());
    assert!(next.header_ok);
    assert!(next.sd_ok, "SD message after session wrap did not parse");
    assert_eq!(next.session_id, 1);
    assert!(!next.reboot);
    assert!(is_stop_offer(&next, K_WRAP_SERVICE_ID, K_WRAP_INSTANCE_ID));
    assert!(received.load(Ordering::SeqCst) >= K_SESSION_WRAP_SENDS);
}
