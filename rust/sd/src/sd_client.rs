// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0
//
// Ported from include/sd/sd_client.h and src/sd/sd_client.cpp,
// Copyright (c) 2025 Vinicius Tadeu Zein.

//! The Service Discovery client, ported from `sd/sd_client.h` and
//! `src/sd/sd_client.cpp`.
//!
//! The C++ bounds its tables only in the static backend. This port follows the dynamic
//! backend, so the only bound kept is the one the C++ states itself:
//! [`MAX_MULTICAST_MEMBERSHIPS`].

use alloc::collections::BTreeMap;
use alloc::sync::Arc;
use core::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use core::time::Duration;

use opensomeip_common::Result;
use opensomeip_platform::containers::{String, Vector};
use opensomeip_platform::thread::{Locked, Thread, this_thread};
use opensomeip_platform::time::{Instant, steady_now};
use opensomeip_someip::{
    Message, MessageId, MessagePtr, MessageType, RequestId, ReturnCode, SOMEIP_SD_CLIENT_ID,
    SOMEIP_SD_INTERFACE_VERSION, SOMEIP_SD_METHOD_ID,
};
use opensomeip_transport::{
    Endpoint, ITransportListener, ITransportListenerPtr, ITransportPtr, TransportSession,
};

use crate::multicast_membership::{MulticastMembership, MulticastRejoinConfig, MulticastState};
use crate::sd_message::{
    EventGroupEntry, IPv4EndpointOption, SdEntry, SdEntryStorage, SdMessage, SdOptionStorage,
    ServiceEntry, canonical_ipv6_address, sd_reboot_detected,
};
use crate::sd_server::make_sd_transport_config;
use crate::sd_session_state::SdSessionState;
use crate::sd_types::{
    EntryType, EventGroupSubscription, FindServiceCallback, SdConfig, ServiceAvailableCallback,
    ServiceInstance, ServiceUnavailableCallback, SubscriptionState, pick_initial_wait_ms,
    sd_address_in_configured_subnet,
};

/// Bound equals max eventgroup subscriptions so a peer cannot grow membership tracking
/// beyond what `subscribe_eventgroup` already admits.
const MAX_MULTICAST_MEMBERSHIPS: usize = 32;

/// Statistics about SD operations.
#[allow(missing_docs)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Statistics {
    pub find_requests_sent: u32,
    pub services_found: u32,
    pub services_lost: u32,
    pub subscriptions_active: u32,
    pub eventgroup_subscriptions: u32,
}

/// SOME/IP Service Discovery Client.
///
/// This client allows applications to discover available services and subscribe to
/// event groups using the SOME/IP-SD protocol.
pub struct SdClient {
    inner: Arc<SdClientImpl>,
}

impl SdClient {
    /// A client with a UDP transport of its own and private session counters.
    pub fn new(config: &SdConfig) -> Self {
        Self::build(config, None, None)
    }

    /// Borrow an exclusive, stopped transport instead of creating UDP.
    ///
    /// The supplied transport owns the local bind. It must implement multicast
    /// membership, and be stopped with no listener. The client manages start/stop.
    pub fn with_transport(config: &SdConfig, transport: ITransportPtr) -> Self {
        Self::build(config, Some(transport), None)
    }

    /// Borrow shared session counters for this source address.
    ///
    /// Co-located SdClient and SdServer on one source address must share one
    /// SdSessionState even when they use two sockets. Use [`new`](Self::new) to keep a
    /// private counter.
    pub fn with_sessions(config: &SdConfig, sessions: Arc<SdSessionState>) -> Self {
        Self::build(config, None, Some(sessions))
    }

    /// Borrow a transport and shared session counters.
    pub fn with_transport_and_sessions(
        config: &SdConfig,
        transport: ITransportPtr,
        sessions: Arc<SdSessionState>,
    ) -> Self {
        Self::build(config, Some(transport), Some(sessions))
    }

    fn build(
        config: &SdConfig,
        transport: Option<ITransportPtr>,
        sessions: Option<Arc<SdSessionState>>,
    ) -> Self {
        let transport_session = match transport {
            Some(transport) => TransportSession::borrowed(transport),
            None => TransportSession::with_config(
                &Endpoint::new(b"0.0.0.0", config.multicast_port),
                &make_sd_transport_config(config),
            )
            .expect("0.0.0.0 is a valid endpoint"),
        };
        Self {
            inner: Arc::new(SdClientImpl {
                config: config.clone(),
                transport_session,
                service_subscriptions: Locked::new(BTreeMap::new()),
                services: Locked::new(Services::default()),
                finds: Locked::new(Finds::default()),
                next_request_id: AtomicU32::new(1),
                running: AtomicBool::new(false),
                maintenance_thread: Locked::new(Thread::new()),
                eventgroup_subscriptions: Locked::new(BTreeMap::new()),
                memberships: Locked::new(Memberships::default()),
                // A client given no counters keeps private ones.
                sessions: sessions.unwrap_or_else(|| Arc::new(SdSessionState::new())),
                initial_wait_until: Locked::new(steady_now()),
            }),
        }
    }

    /// Initialize the SD client. Returns true on success, false on failure.
    pub fn initialize(&self) -> bool {
        SdClientImpl::initialize(&self.inner)
    }

    /// Result of the last transport start/stop: `SUCCESS` initially, otherwise the last
    /// lifecycle outcome.
    pub fn get_transport_result(&self) -> Result {
        self.inner.transport_session.result()
    }

    /// Aggregate local eventgroup multicast membership state.
    ///
    /// Reported independently of subscription acceptance: a peer may have acknowledged
    /// a SubscribeEventgroup while the local membership required to receive those
    /// events failed.
    ///
    /// Implements REQ_TRANSPORT_011_E01.
    pub fn eventgroup_multicast_state(&self) -> MulticastState {
        let memberships = self.inner.memberships.lock();
        let mut any_exhausted = memberships.capacity_exhausted;
        for entry in &memberships.entries {
            match entry.membership.state() {
                MulticastState::RETRYING => return MulticastState::RETRYING,
                MulticastState::EXHAUSTED => any_exhausted = true,
                _ => {}
            }
        }
        if any_exhausted { MulticastState::EXHAUSTED } else { MulticastState::JOINED }
    }

    /// Shutdown the SD client.
    pub fn shutdown(&self) {
        self.inner.shutdown();
    }

    /// Find available service instances.
    ///
    /// `callback` is invoked with the found services, or with none after `timeout`
    /// (zero = the default of 5 s). Returns true if the search was initiated, false on
    /// error.
    pub fn find_service(
        &self,
        service_id: u16,
        callback: Option<FindServiceCallback>,
        timeout: Duration,
    ) -> bool {
        self.inner.find_service(service_id, callback, timeout)
    }

    /// Subscribe to service availability notifications. Returns true if the
    /// subscription was made, false if the service already had one.
    ///
    /// Implements REQ_SD_114, REQ_SD_116.
    pub fn subscribe_service(
        &self,
        service_id: u16,
        available_callback: Option<ServiceAvailableCallback>,
        unavailable_callback: Option<ServiceUnavailableCallback>,
    ) -> bool {
        let mut subscriptions = self.inner.service_subscriptions.lock();
        // Check if already subscribed
        if subscriptions.contains_key(&service_id) {
            return false;
        }
        subscriptions
            .insert(service_id, ServiceSubscription { available_callback, unavailable_callback });
        true
    }

    /// Unsubscribe from service availability notifications. Returns true if
    /// unsubscribed, false if not found.
    ///
    /// Implements REQ_SD_114, REQ_SD_116, REQ_SD_116_E01, REQ_SD_116_E02.
    pub fn unsubscribe_service(&self, service_id: u16) -> bool {
        self.inner.service_subscriptions.lock().remove(&service_id).is_some()
    }

    /// Subscribe to event group.
    ///
    /// The eventgroup major version is the major version of the cached offer for this
    /// service instance. The IPv4 endpoint option advertises this client's SD socket:
    /// the configured unicast address and the SD transport's local port, protocol UDP
    /// (0x11). A daemon that receives events on another UDP port uses
    /// [`subscribe_eventgroup_to`](Self::subscribe_eventgroup_to). Returns true if the
    /// subscription request was sent, false on error.
    pub fn subscribe_eventgroup(
        &self,
        service_id: u16,
        instance_id: u16,
        eventgroup_id: u16,
    ) -> bool {
        self.inner.subscribe_eventgroup(service_id, instance_id, eventgroup_id)
    }

    /// Subscribe to event group and name the UDP socket that receives events: the C++
    /// overload that takes an event endpoint.
    ///
    /// The IPv4 endpoint option carries `event_endpoint`'s address and port, protocol
    /// UDP (0x11). The port is the assigned event-socket port; port 0 is rejected and
    /// nothing is stored. `event_endpoint` is the event socket, not the SD socket.
    /// Returns true if the subscription request was sent, false on error.
    pub fn subscribe_eventgroup_to(
        &self,
        service_id: u16,
        instance_id: u16,
        eventgroup_id: u16,
        event_endpoint: &Endpoint,
    ) -> bool {
        self.inner.subscribe_eventgroup_to(service_id, instance_id, eventgroup_id, event_endpoint)
    }

    /// Unsubscribe from event group. Returns true if the unsubscription request was
    /// sent, false on error.
    pub fn unsubscribe_eventgroup(
        &self,
        service_id: u16,
        instance_id: u16,
        eventgroup_id: u16,
    ) -> bool {
        self.inner.unsubscribe_eventgroup(service_id, instance_id, eventgroup_id)
    }

    /// Query eventgroup subscription state: `PENDING_ACK` after Subscribe is sent,
    /// `SUBSCRIBED` after Ack (TTL>0), `REJECTED` after Nack (TTL=0), `REQUESTED` if
    /// never subscribed.
    pub fn get_eventgroup_subscription_state(
        &self,
        service_id: u16,
        instance_id: u16,
        eventgroup_id: u16,
    ) -> SubscriptionState {
        let key = eventgroup_key(service_id, instance_id, eventgroup_id);
        match self.inner.eventgroup_subscriptions.lock().get(&key) {
            Some(subscription) => subscription.state,
            None => SubscriptionState::REQUESTED,
        }
    }

    /// Get currently available services; `service_id` 0 = all services.
    pub fn get_available_services(&self, service_id: u16) -> Vector<ServiceInstance> {
        let services = self.inner.services.lock();
        services
            .available
            .iter()
            .filter(|service| service_id == 0 || service.service_id == service_id)
            .cloned()
            .collect()
    }

    /// Check if client is initialized and ready for SD operations.
    pub fn is_ready(&self) -> bool {
        self.inner.running() && self.inner.transport_session.get().is_connected()
    }

    /// Get client statistics. As in the C++, they are not tracked yet.
    pub fn get_statistics(&self) -> Statistics {
        Statistics::default()
    }
}

impl Drop for SdClient {
    fn drop(&mut self) {
        self.inner.shutdown();
    }
}

struct ServiceSubscription {
    available_callback: Option<ServiceAvailableCallback>,
    unavailable_callback: Option<ServiceUnavailableCallback>,
}

struct PendingFind {
    service_id: u16,
    callback: Option<FindServiceCallback>,
    start_time: Instant,
    timeout: Duration,
}

struct CachedService {
    instance: ServiceInstance,
    received_time: Instant,
    /// Last SD message from this server advertised explicit initial-data control.
    explicit_initial_data: bool,
}

/// One reception stream (multicast or unicast) on an SD endpoint.
#[derive(Clone, Copy, Default)]
struct SdSessionObservation {
    seen: bool,
    last_session_id: u16,
    reboot_flag: bool,
}

/// Reboot state for one SD endpoint. The two streams have independent session
/// counters, so they must not share an observation.
#[derive(Clone, Copy, Default)]
struct RebootChannel {
    unicast: SdSessionObservation,
    multicast: SdSessionObservation,
}

/// What `available_services_mutex_` guards in the C++.
#[derive(Default)]
struct Services {
    available: Vector<ServiceInstance>,
    cached: BTreeMap<u64, CachedService>,
    sd_unicast_endpoints: BTreeMap<u64, Endpoint>,
    reboot_channels: BTreeMap<String, RebootChannel>,
}

impl Services {
    fn remove_available(&mut self, service_id: u16, instance_id: u16) {
        self.available
            .retain(|svc| !(svc.service_id == service_id && svc.instance_id == instance_id));
    }

    /// Drop every cached offer that still names this SD endpoint, and return them.
    ///
    /// The stored unicast address stays until replay finishes; the caller then drops
    /// it so a later offer can reuse the slot.
    ///
    /// Implements REQ_SD_171. Satisfies feat_req_someipsd_764, feat_req_someipsd_765,
    /// feat_req_someipsd_872.
    fn take_cached_services_for_channel(&mut self, peer: &Endpoint) -> Vector<ServiceInstance> {
        let channel = sd_channel_key(peer.get_address(), peer.get_port());
        let keys: Vector<u64> = self
            .sd_unicast_endpoints
            .iter()
            .filter(|(_, endpoint)| {
                sd_channel_key(endpoint.get_address(), endpoint.get_port()) == channel
            })
            .map(|(key, _)| *key)
            .collect();
        let mut removed = Vector::new();
        for key in keys {
            let instance = match self.cached.remove(&key) {
                Some(cached) => cached.instance,
                None => ServiceInstance::new((key >> 16) as u16, (key & 0xFFFF) as u16, 0, 0),
            };
            self.remove_available(instance.service_id, instance.instance_id);
            removed.push(instance);
        }
        removed
    }

    /// Records this datagram's session and reboot flag, and tells whether they show
    /// that the peer rebooted.
    ///
    /// Implements REQ_SD_1084, REQ_SD_311. Satisfies feat_req_someipsd_1084.
    fn note_reboot_channel(
        &mut self,
        peer: &Endpoint,
        session: u16,
        reboot_flag: bool,
        via_multicast: bool,
    ) -> bool {
        let key = sd_channel_key(peer.get_address(), peer.get_port());
        let channel = self.reboot_channels.entry(key).or_default();
        let (slot, other) = if via_multicast {
            (&mut channel.multicast, &mut channel.unicast)
        } else {
            (&mut channel.unicast, &mut channel.multicast)
        };
        let detected = slot.seen
            && sd_reboot_detected(
                true,
                slot.reboot_flag,
                slot.last_session_id,
                reboot_flag,
                session,
            );
        *slot = SdSessionObservation { seen: true, last_session_id: session, reboot_flag };
        if detected {
            // This reboot already clears the peer. The other stream's next datagram is
            // the first observation after that, not a second clear.
            *other = SdSessionObservation::default();
        }
        detected
    }
}

/// What `pending_finds_mutex_` guards in the C++.
#[derive(Default)]
struct Finds {
    pending: BTreeMap<u32, PendingFind>,
    /// Service ids of the Finds held back for the initial wait.
    messages: Vector<u16>,
}

struct OwnedMulticastMembership {
    group: String,
    membership: MulticastMembership,
    owner_count: u8,
}

/// What `multicast_memberships_mutex_` guards in the C++.
#[derive(Default)]
struct Memberships {
    entries: Vector<OwnedMulticastMembership>,
    capacity_exhausted: bool,
}

fn sd_channel_key(address: &[u8], port: u16) -> String {
    let mut key = canonical_ipv6_address(address);
    key.push(b':');
    key.extend_from_slice(alloc::format!("{port}").as_bytes());
    key
}

/// Put back the subscription a failed replacement overwrote.
///
/// The caller holds the subscription lock. Erasing that record would also drop
/// multicast ownership the peer still has, and a later StopSubscribe would name the
/// cached offer major. A record inserted by this send has an empty multicast group, so
/// erasing it releases nothing.
fn restore_or_erase_subscription(
    subscriptions: &mut BTreeMap<u64, EventGroupSubscription>,
    key: u64,
    prior: Option<EventGroupSubscription>,
) {
    match prior {
        Some(prior) => subscriptions.insert(key, prior),
        None => subscriptions.remove(&key),
    };
}

static REPLAY_BEFORE_COMMIT_HOOK: Locked<Option<fn()>> = Locked::new(None);

/// Test seam: `hook` runs during reboot replay, before each Subscribe is committed and
/// without the subscription lock. `None` removes it.
#[doc(hidden)]
pub fn set_replay_before_commit_hook(hook: Option<fn()>) {
    *REPLAY_BEFORE_COMMIT_HOOK.lock() = hook;
}

const fn make_service_key(service_id: u16, instance_id: u16) -> u64 {
    ((service_id as u64) << 16) | instance_id as u64
}

const fn eventgroup_key(service_id: u16, instance_id: u16, eventgroup_id: u16) -> u64 {
    ((service_id as u64) << 32) | ((instance_id as u64) << 16) | eventgroup_id as u64
}

/// Service Discovery Client implementation.
///
/// Implements REQ_ARCH_001, REQ_ARCH_002. Satisfies feat_req_someipsd_100,
/// feat_req_someipsd_101, feat_req_someipsd_102.
struct SdClientImpl {
    config: SdConfig,
    transport_session: TransportSession,
    service_subscriptions: Locked<BTreeMap<u16, ServiceSubscription>>,
    services: Locked<Services>,
    finds: Locked<Finds>,
    next_request_id: AtomicU32,
    running: AtomicBool,
    maintenance_thread: Locked<Thread>,
    eventgroup_subscriptions: Locked<BTreeMap<u64, EventGroupSubscription>>,
    memberships: Locked<Memberships>,
    sessions: Arc<SdSessionState>,
    initial_wait_until: Locked<Instant>,
}

impl SdClientImpl {
    fn running(&self) -> bool {
        self.running.load(Ordering::Acquire)
    }

    fn in_initial_wait(&self) -> bool {
        steady_now() < *self.initial_wait_until.lock()
    }

    /// Implements REQ_SD_080, REQ_SD_081, REQ_SD_082, REQ_SD_083, REQ_SD_084.
    fn initialize(this: &Arc<Self>) -> bool {
        if this.running() {
            return true;
        }

        // A borrowed transport must be able to join the SD multicast group.
        if this.transport_session.multicast().is_none() {
            return false;
        }
        let listener: ITransportListenerPtr = this.clone();
        if this.transport_session.start(listener) != Result::SUCCESS {
            return false;
        }

        // Deliberately fail closed here, unlike SdServer. A client that cannot receive
        // SD multicast cannot discover anything, and initialize() returning false is
        // already an explicit, caller-visible failure.
        if this.join_group(&this.config.multicast_address) != Result::SUCCESS {
            this.transport_session.stop();
            return false;
        }

        this.running.store(true, Ordering::Release);
        *this.initial_wait_until.lock() =
            steady_now() + Duration::from_millis(u64::from(pick_initial_wait_ms(&this.config)));
        Self::start_maintenance_loop(this);
        true
    }

    /// Implements REQ_SD_090, REQ_SD_091, REQ_SD_092, REQ_SD_093, REQ_SD_094.
    fn shutdown(&self) {
        if !self.running() {
            self.transport_session.stop();
            return;
        }

        self.running.store(false, Ordering::Release);
        self.maintenance_thread.lock().join();

        self.service_subscriptions.lock().clear();
        self.eventgroup_subscriptions.lock().clear();

        self.clear_all_multicast_memberships();
        let _ = self.leave_group(&self.config.multicast_address);
        self.transport_session.stop();
    }

    /// Implements REQ_SD_100, REQ_SD_101, REQ_SD_102, REQ_SD_103, REQ_SD_127,
    /// REQ_SD_131, REQ_SD_210, REQ_SD_211, REQ_SD_212.
    fn find_service(
        &self,
        service_id: u16,
        callback: Option<FindServiceCallback>,
        timeout: Duration,
    ) -> bool {
        if !self.running() {
            return false;
        }

        let request_id = self.next_request_id.fetch_add(1, Ordering::SeqCst);
        self.finds.lock().pending.insert(
            request_id,
            PendingFind {
                service_id,
                callback,
                start_time: steady_now(),
                timeout: if timeout.is_zero() { Duration::from_millis(5000) } else { timeout },
            },
        );

        // Stamp at dispatch. A Find queued for the initial wait must not take a session
        // id that a co-located sender can pass before the Find goes out. Queue the
        // service id only.
        if self.in_initial_wait() {
            self.finds.lock().messages.push(service_id);
            return true;
        }

        if !self.transmit_find(service_id) {
            self.finds.lock().pending.remove(&request_id);
            return false;
        }

        true
    }

    fn subscribe_eventgroup(&self, service_id: u16, instance_id: u16, eventgroup_id: u16) -> bool {
        // This overload still advertises the SD socket. Callers that receive events
        // elsewhere pass that socket to subscribe_eventgroup_to.
        let sd_socket = Endpoint::new(
            &self.config.unicast_address,
            self.transport_session.get().get_local_endpoint().get_port(),
        );
        self.subscribe_eventgroup_to(service_id, instance_id, eventgroup_id, &sd_socket)
    }

    /// Implements REQ_SD_120_E01, REQ_SD_123_E01, REQ_SD_211, REQ_SD_230, REQ_SD_231,
    /// REQ_SD_232, REQ_SD_234, REQ_SD_240, REQ_SD_241, REQ_SD_270, REQ_SD_818,
    /// REQ_SD_331. Satisfies feat_req_someipsd_818, feat_req_someipsd_322,
    /// feat_req_someipsd_1191, feat_req_someipsd_1192.
    fn subscribe_eventgroup_to(
        &self,
        service_id: u16,
        instance_id: u16,
        eventgroup_id: u16,
        event_endpoint: &Endpoint,
    ) -> bool {
        if !self.running() {
            return false;
        }
        // The option is IPv4. An unencodable address would otherwise be sent as 0.0.0.0.
        // Port 0 is an unbound socket. The server nacks it, so do not store it.
        if !event_endpoint.is_ipv4() || event_endpoint.get_port() == 0 {
            return false;
        }
        self.commit_eventgroup_subscribe(
            service_id,
            instance_id,
            eventgroup_id,
            Some(event_endpoint),
        )
    }

    fn commit_eventgroup_subscribe(
        &self,
        service_id: u16,
        instance_id: u16,
        eventgroup_id: u16,
        replacement: Option<&Endpoint>,
    ) -> bool {
        if !self.running() {
            return false;
        }

        let Some(sd_unicast) = self.lookup_sd_unicast(service_id, instance_id) else {
            return false;
        };

        let key = eventgroup_key(service_id, instance_id, eventgroup_id);
        // The success path already has a cached offer (lookup_sd_unicast). Subscribe
        // major version is that offer's major, not a fixed 0x01. Reboot replay runs
        // after the cache is taken and before the new offer is stored, so a live
        // subscription remains the major source.
        let (offered_major, peer_explicit) = {
            let services = self.services.lock();
            match services.cached.get(&make_service_key(service_id, instance_id)) {
                Some(cached) => (Some(cached.instance.major_version), cached.explicit_initial_data),
                None => (None, false),
            }
        };
        let mut request_initial = true;
        let mut legacy_missed_ack = false;
        // StopSubscribe names the subscription already stored. A newer offer must not
        // invent a second major for that stop entry.
        let mut stop_major = offered_major.unwrap_or(0);
        // Offer state is taken above and released before this lock. commit_unicast_send
        // then takes the session counters' lock and not this one. Holding this lock
        // through the send keeps the endpoint option and the stored socket the same: a
        // later subscribe waits, and a replay cannot transmit an endpoint it copied
        // before that subscribe.
        let mut subscriptions = self.eventgroup_subscriptions.lock();
        // Cap at membership bound so an admitted subscription cannot outgrow the
        // memberships.
        if subscriptions.len() >= MAX_MULTICAST_MEMBERSHIPS && !subscriptions.contains_key(&key) {
            return false;
        }
        // Replay names the socket stored now. Marking requested makes the initial-data
        // decision below ask for events after a reboot.
        if replacement.is_none() {
            let Some(existing) = subscriptions.get_mut(&key) else {
                return false;
            };
            existing.state = SubscriptionState::REQUESTED;
        }
        let mut sub = EventGroupSubscription::new(service_id, instance_id, eventgroup_id);
        sub.ttl_seconds = 3600;
        sub.state = SubscriptionState::PENDING_ACK;
        // Preserve prior multicast ownership across replay / resubscribe so a later ACK
        // does not double-acquire the same group.
        let prior = subscriptions.get(&key).cloned();
        if let Some(stored) = &prior {
            stop_major = stored.major_version;
            sub.multicast_group = stored.multicast_group.clone();
            let ttl_alive = stored.ttl_seconds > 0
                && steady_now().duration_since(stored.timestamp)
                    < Duration::from_secs(u64::from(stored.ttl_seconds));
            // An active subscription is not asked for initial events again. Pending,
            // rejected, requested (including post-reboot), and expired subscriptions do
            // request them.
            if stored.state == SubscriptionState::SUBSCRIBED && ttl_alive {
                request_initial = false;
            } else if stored.state == SubscriptionState::PENDING_ACK && !peer_explicit {
                // A legacy server ignores the Initial Data Requested bit and treats a
                // repeated Subscribe as a renewal. Stop + Subscribe in the same datagram
                // makes the repetition a new subscription.
                legacy_missed_ack = true;
            }
        }
        sub.event_endpoint = match (replacement, &prior) {
            (Some(replacement), _) => replacement.clone(),
            (None, Some(stored)) => stored.event_endpoint.clone(),
            (None, None) => return false,
        };
        let advertised = sub.event_endpoint.clone();
        let subscribe_major = match offered_major {
            Some(major) => major,
            None if prior.is_some() => stop_major,
            None => return false,
        };
        sub.major_version = subscribe_major;
        subscriptions.insert(key, sub);

        let mut subscribe_entry = EventGroupEntry::new(EntryType::SUBSCRIBE_EVENTGROUP);
        subscribe_entry.set_service_id(service_id);
        subscribe_entry.set_instance_id(instance_id);
        subscribe_entry.set_eventgroup_id(eventgroup_id);
        subscribe_entry.set_major_version(subscribe_major);
        subscribe_entry.set_ttl(3600);
        subscribe_entry.set_initial_data_requested(request_initial);

        // A legacy StopSubscribe must name the socket already registered. When that
        // socket changed, it is option 0 and the new Subscribe is option 1. An unchanged
        // socket stays a single shared option.
        let prior_endpoint = prior
            .as_ref()
            .map(|stored| stored.event_endpoint.clone())
            .filter(|stored| legacy_missed_ack && *stored != advertised);
        subscribe_entry.set_index1(if prior_endpoint.is_some() { 1 } else { 0 });
        subscribe_entry.set_num_opts1(1);

        let mut sd_message = SdMessage::new();
        if legacy_missed_ack {
            let mut stop_entry = EventGroupEntry::new(EntryType::STOP_SUBSCRIBE_EVENTGROUP);
            stop_entry.set_service_id(service_id);
            stop_entry.set_instance_id(instance_id);
            stop_entry.set_eventgroup_id(eventgroup_id);
            stop_entry.set_major_version(stop_major);
            stop_entry.set_ttl(0);
            stop_entry.set_index1(0);
            stop_entry.set_num_opts1(1);
            if !sd_message.add_entry(stop_entry) {
                restore_or_erase_subscription(&mut subscriptions, key, prior);
                return false;
            }
        }
        if !sd_message.add_entry(subscribe_entry) {
            restore_or_erase_subscription(&mut subscriptions, key, prior);
            return false;
        }

        if let Some(prior_endpoint) = &prior_endpoint {
            let mut prior_option = IPv4EndpointOption::new();
            prior_option.set_ipv4_address_from_string(prior_endpoint.get_address());
            prior_option.set_port(prior_endpoint.get_port());
            prior_option.set_protocol(0x11); // UDP
            sd_message.add_option(prior_option);
        }
        let mut endpoint_option = IPv4EndpointOption::new();
        endpoint_option.set_ipv4_address_from_string(advertised.get_address());
        endpoint_option.set_port(advertised.get_port());
        endpoint_option.set_protocol(0x11); // UDP
        sd_message.add_option(endpoint_option);

        if self.commit_unicast_send(&mut sd_message, &sd_unicast) == 0 {
            restore_or_erase_subscription(&mut subscriptions, key, prior);
            return false;
        }
        true
    }

    /// Implements REQ_SD_120_E01, REQ_SD_123_E01, REQ_SD_230, REQ_SD_231, REQ_SD_232,
    /// REQ_SD_234, REQ_SD_240, REQ_SD_818. Satisfies feat_req_someipsd_818.
    fn unsubscribe_eventgroup(
        &self,
        service_id: u16,
        instance_id: u16,
        eventgroup_id: u16,
    ) -> bool {
        if !self.running() {
            return false;
        }

        let Some(sd_unicast) = self.lookup_sd_unicast(service_id, instance_id) else {
            return false;
        };

        // The live subscription is the source for StopSubscribe. Fall back to the
        // cached offer only when no subscription was stored.
        let key = eventgroup_key(service_id, instance_id, eventgroup_id);
        let stored = self.eventgroup_subscriptions.lock().get(&key).map(|sub| sub.major_version);
        let stop_major = stored.or_else(|| {
            let services = self.services.lock();
            services
                .cached
                .get(&make_service_key(service_id, instance_id))
                .map(|cached| cached.instance.major_version)
        });
        let Some(stop_major) = stop_major else {
            return false;
        };

        let mut unsubscribe_entry = EventGroupEntry::new(EntryType::STOP_SUBSCRIBE_EVENTGROUP);
        unsubscribe_entry.set_service_id(service_id);
        unsubscribe_entry.set_instance_id(instance_id);
        unsubscribe_entry.set_eventgroup_id(eventgroup_id);
        unsubscribe_entry.set_major_version(stop_major);
        unsubscribe_entry.set_ttl(0); // TTL = 0 means unsubscribe

        let mut sd_message = SdMessage::new();
        sd_message.add_entry(unsubscribe_entry);

        let sent = self.commit_unicast_send(&mut sd_message, &sd_unicast) != 0;
        if sent {
            self.erase_eventgroup_subscription(key);
        }
        sent
    }

    fn start_maintenance_loop(this: &Arc<Self>) {
        let mut maintenance_thread = this.maintenance_thread.lock();
        if maintenance_thread.joinable() {
            return;
        }
        let client = Arc::clone(this);
        *maintenance_thread = Thread::spawn(move || {
            while client.running() {
                this_thread::sleep_for(Duration::from_millis(20));
                if !client.running() {
                    break;
                }
                client.flush_pending_finds();
                client.process_find_timeouts();
                client.process_ttl_expiry();
                client.retry_pending_multicast_joins();
            }
        });
    }

    fn process_find_timeouts(&self) {
        let mut timed_out_cbs = Vector::new();
        {
            let mut finds = self.finds.lock();
            let now = steady_now();
            finds.pending.retain(|_, find| {
                let elapsed =
                    Duration::from_millis(now.duration_since(find.start_time).as_millis() as u64);
                if elapsed < find.timeout {
                    return true;
                }
                timed_out_cbs.extend(find.callback.take());
                false
            });
        }
        for cb in timed_out_cbs {
            cb(&[]);
        }
    }

    fn process_ttl_expiry(&self) {
        let mut expired = Vector::new();
        {
            let mut services = self.services.lock();
            let now = steady_now();
            services.cached.retain(|_, cached| {
                let ttl = cached.instance.ttl_seconds;
                if ttl > 0 && now.duration_since(cached.received_time).as_secs() >= u64::from(ttl) {
                    expired.push(cached.instance.clone());
                    return false;
                }
                true
            });
            for instance in &expired {
                services.remove_available(instance.service_id, instance.instance_id);
            }
        }
        for instance in &expired {
            if let Some(unavail_cb) = self.unavailable_callback(instance.service_id) {
                unavail_cb(instance);
            }
        }
    }

    fn unavailable_callback(&self, service_id: u16) -> Option<ServiceUnavailableCallback> {
        self.service_subscriptions.lock().get(&service_id)?.unavailable_callback.clone()
    }

    fn rejoin_config(&self) -> MulticastRejoinConfig {
        MulticastRejoinConfig {
            max_attempts: self.config.multicast_rejoin_max_attempts,
            interval: self.config.multicast_rejoin_interval,
        }
    }

    fn join_group(&self, group: &[u8]) -> Result {
        match self.transport_session.multicast() {
            Some(multicast) => multicast.join_multicast_group(group),
            None => Result::NOT_IMPLEMENTED,
        }
    }

    fn leave_group(&self, group: &[u8]) -> Result {
        match self.transport_session.multicast() {
            Some(multicast) => multicast.leave_multicast_group(group),
            None => Result::NOT_IMPLEMENTED,
        }
    }

    /// Erase a subscription record and release any multicast ownership it held.
    fn erase_eventgroup_subscription(&self, key: u64) {
        let removed = self.eventgroup_subscriptions.lock().remove(&key);
        if let Some(subscription) = removed
            && !subscription.multicast_group.is_empty()
        {
            self.release_multicast_membership(&subscription.multicast_group);
        }
    }

    /// Acquire ownership of a group and attempt join; bounded capacity.
    ///
    /// Implements REQ_TRANSPORT_011_E01, REQ_TRANSPORT_011_E03.
    fn acquire_multicast_membership(&self, group: &[u8]) {
        let mut memberships = self.memberships.lock();
        let index = match memberships.entries.iter().position(|entry| entry.group == group) {
            Some(index) => {
                let entry = &mut memberships.entries[index];
                entry.owner_count += 1;
                // Joined, or already tracked: do not reset the attempt budget on
                // duplicate owners.
                if entry.membership.state() == MulticastState::JOINED
                    || entry.membership.is_retrying()
                    || entry.membership.state() == MulticastState::EXHAUSTED
                {
                    return;
                }
                index
            }
            None => {
                if memberships.entries.len() >= MAX_MULTICAST_MEMBERSHIPS {
                    // Bound equals max eventgroup subscriptions; never grow unbounded.
                    memberships.capacity_exhausted = true;
                    return;
                }
                memberships.entries.push(OwnedMulticastMembership {
                    group: group.to_vec(),
                    membership: MulticastMembership::new(),
                    owner_count: 1,
                });
                memberships.entries.len() - 1
            }
        };
        let entry = &mut memberships.entries[index];
        if self.join_group(group) == Result::SUCCESS {
            entry.membership.note_join_success();
        } else {
            entry.membership.note_join_failure(&self.rejoin_config(), steady_now());
        }
    }

    /// Release one owner; leave and cancel when the last owner unsubscribes.
    ///
    /// Implements REQ_TRANSPORT_011_E03.
    fn release_multicast_membership(&self, group: &[u8]) {
        let mut memberships = self.memberships.lock();
        let Some(index) = memberships.entries.iter().position(|entry| entry.group == group) else {
            return;
        };
        let entry = &mut memberships.entries[index];
        entry.owner_count = entry.owner_count.saturating_sub(1);
        if entry.owner_count == 0 {
            let _ = self.leave_group(group);
            memberships.entries.remove(index);
            if memberships.entries.len() < MAX_MULTICAST_MEMBERSHIPS {
                memberships.capacity_exhausted = false;
            }
        }
    }

    fn clear_all_multicast_memberships(&self) {
        let mut memberships = self.memberships.lock();
        for entry in &memberships.entries {
            let _ = self.leave_group(&entry.group);
        }
        memberships.entries.clear();
        memberships.capacity_exhausted = false;
    }

    /// Implements REQ_TRANSPORT_011_E03.
    fn retry_pending_multicast_joins(&self) {
        let mut memberships = self.memberships.lock();
        let now = steady_now();
        let cfg = self.rejoin_config();
        for entry in &mut memberships.entries {
            if !entry.membership.due(now) {
                continue;
            }
            let ok = self.join_group(&entry.group) == Result::SUCCESS;
            entry.membership.note_rejoin_result(ok, &cfg, now);
        }
    }

    /// True when this datagram arrived on the SD multicast group.
    ///
    /// An empty destination means the stack could not report it. Those datagrams share
    /// the unicast observation.
    fn received_via_multicast(&self, destination: &Endpoint) -> bool {
        !destination.get_address().is_empty()
            && (destination.is_multicast()
                || *destination.get_address() == self.config.multicast_address)
    }

    /// Implements REQ_SD_119, REQ_SD_120, REQ_SD_171, REQ_SD_311, REQ_SD_331,
    /// REQ_SD_1084.
    fn process_sd_entries(&self, message: &SdMessage, sender: &Endpoint, destination: &Endpoint) {
        // Session and reboot flag are message-scoped. Recording them once avoids a
        // second offer in the same datagram looking like a session reuse. The same
        // record clears every cached service on that endpoint, so a SubscribeAck or a
        // later offer does not have to rediscover the reboot.
        let sd_endpoint = if sender.is_ipv6() {
            message.ipv6_sd_endpoint()
        } else {
            message
                .ipv4_sd_endpoint()
                .filter(|(sd_address, _)| sd_address_in_configured_subnet(&self.config, sd_address))
        };
        let sd_peer = match sd_endpoint {
            Some((sd_address, sd_port)) => Endpoint::new(&sd_address, sd_port),
            None => sender.clone(),
        };
        let mut channel_rebooted = false;
        let mut rebooted_services = Vector::new();
        {
            let mut services = self.services.lock();
            if services.note_reboot_channel(
                &sd_peer,
                message.get_session_id(),
                message.get_reboot_flag(),
                self.received_via_multicast(destination),
            ) {
                channel_rebooted = true;
                rebooted_services = services.take_cached_services_for_channel(&sd_peer);
            }
        }
        for instance in &rebooted_services {
            self.handle_remote_reboot(instance);
        }
        if channel_rebooted {
            let mut services = self.services.lock();
            for instance in &rebooted_services {
                services
                    .sd_unicast_endpoints
                    .remove(&make_service_key(instance.service_id, instance.instance_id));
            }
        }

        for entry_var in message.get_entries() {
            if message.entry_references_endpoint_outside_subnet(entry_var.as_entry(), &self.config)
            {
                continue;
            }
            match (entry_var.as_entry().get_type(), entry_var) {
                (EntryType::OFFER_SERVICE, SdEntryStorage::Service(se)) => {
                    if se.get_ttl() == 0 {
                        self.handle_service_stop_offer(se);
                    } else {
                        // Services already cleared above must not reboot again. An
                        // offer whose cache names a different endpoint still follows
                        // this datagram's channel.
                        let already_rebooted = rebooted_services.iter().any(|inst| {
                            inst.service_id == se.get_service_id()
                                && inst.instance_id == se.get_instance_id()
                        });
                        self.handle_service_offer(
                            se,
                            message,
                            &sd_peer,
                            channel_rebooted && !already_rebooted,
                        );
                    }
                }
                (EntryType::SUBSCRIBE_EVENTGROUP_ACK, SdEntryStorage::EventGroup(eg)) => {
                    self.handle_subscribe_ack_nack(eg, message);
                }
                _ => {}
            }
        }
    }

    /// Implements REQ_SD_160, REQ_SD_161, REQ_SD_211, REQ_SD_230, REQ_SD_234,
    /// REQ_SD_240, REQ_SD_346, REQ_SD_348, REQ_SD_1084, REQ_SD_343. Satisfies
    /// feat_req_someipsd_1084, feat_req_someipsd_1114.
    fn handle_service_offer(
        &self,
        entry: &ServiceEntry,
        message: &SdMessage,
        sd_peer: &Endpoint,
        rebooted: bool,
    ) {
        let mut instance = ServiceInstance {
            service_id: entry.get_service_id(),
            instance_id: entry.get_instance_id(),
            major_version: entry.get_major_version(),
            minor_version: entry.get_minor_version(),
            ttl_seconds: entry.get_ttl(),
            ..ServiceInstance::default()
        };

        // Extract the application endpoint. An entry that references an SD Endpoint
        // Option is ignored for this address; 0x24 and 0x26 are not service ports. Both
        // runs are wire indexes. Run 1 wins. Run 2 supplies the endpoint when run 1 does
        // not hold one, including when run 1 is a skipped option.
        if !message.entry_references_ipv4_sd_endpoint(entry)
            && !message.entry_references_ipv6_sd_endpoint(entry)
        {
            let first_ipv4 = |index: u8, count: u8| {
                (0..usize::from(count)).find_map(|i| {
                    match message.option_at_wire_index(usize::from(index) + i) {
                        Some(SdOptionStorage::IPv4Endpoint(ep)) => Some(ep),
                        _ => None,
                    }
                })
            };
            let endpoint = first_ipv4(entry.get_index1(), entry.get_num_opts1())
                .or_else(|| first_ipv4(entry.get_index2(), entry.get_num_opts2()));
            if let Some(ep) = endpoint {
                instance.ip_address = ep.get_ipv4_address_string();
                instance.port = ep.get_port();
                instance.protocol = ep.get_protocol();
            }
        }

        {
            let mut services = self.services.lock();
            let key = make_service_key(instance.service_id, instance.instance_id);
            services.sd_unicast_endpoints.insert(key, sd_peer.clone());

            if rebooted {
                services.remove_available(instance.service_id, instance.instance_id);
                services.cached.remove(&key);
            }

            let known = services.available.iter_mut().find(|svc| {
                svc.service_id == instance.service_id && svc.instance_id == instance.instance_id
            });
            match known {
                Some(known) => *known = instance.clone(),
                None => services.available.push(instance.clone()),
            }
            services.cached.insert(
                key,
                CachedService {
                    instance: instance.clone(),
                    received_time: steady_now(),
                    explicit_initial_data: message.explicit_initial_data_control(),
                },
            );
        }

        if rebooted {
            self.handle_remote_reboot(&instance);
        }

        let avail_cb = {
            let subscriptions = self.service_subscriptions.lock();
            subscriptions.get(&instance.service_id).and_then(|sub| sub.available_callback.clone())
        };

        let mut find_cbs = Vector::new();
        self.finds.lock().pending.retain(|_, find| {
            if find.service_id != instance.service_id {
                return true;
            }
            find_cbs.extend(find.callback.take());
            false
        });

        if let Some(avail_cb) = avail_cb {
            avail_cb(&instance);
        }
        for cb in find_cbs {
            cb(core::slice::from_ref(&instance));
        }
    }

    /// Implements REQ_SD_274.
    fn handle_service_stop_offer(&self, entry: &ServiceEntry) {
        let instance = ServiceInstance::new(entry.get_service_id(), entry.get_instance_id(), 0, 0);

        {
            let mut services = self.services.lock();
            let key = make_service_key(instance.service_id, instance.instance_id);
            services.remove_available(instance.service_id, instance.instance_id);
            services.cached.remove(&key);
            services.sd_unicast_endpoints.remove(&key);
        }

        if let Some(unavail_cb) = self.unavailable_callback(instance.service_id) {
            unavail_cb(&instance);
        }
    }

    fn submit_sd(&self, sd_message: &SdMessage, session_id: u16, destination: &Endpoint) -> bool {
        if session_id == 0 {
            return false;
        }

        let serialized = sd_message.serialize();
        if serialized.is_empty() {
            return false;
        }

        let mut someip_message = Message::with_ids(
            MessageId::new(0xFFFF, SOMEIP_SD_METHOD_ID),
            RequestId::new(SOMEIP_SD_CLIENT_ID, session_id),
            MessageType::NOTIFICATION,
            ReturnCode::E_OK,
        );
        someip_message.set_interface_version(SOMEIP_SD_INTERFACE_VERSION);
        someip_message.set_payload(serialized);
        self.transport_session.get().send_message(&someip_message, destination) == Result::SUCCESS
    }

    /// Sends to an SD peer's unicast address, and returns the session id used or 0.
    fn commit_unicast_send(&self, sd_message: &mut SdMessage, destination: &Endpoint) -> u16 {
        self.sessions.commit_unicast(
            sd_message,
            &canonical_ipv6_address(destination.get_address()),
            |sd_message, session_id| self.submit_sd(sd_message, session_id, destination),
        )
    }

    fn lookup_sd_unicast(&self, service_id: u16, instance_id: u16) -> Option<Endpoint> {
        let services = self.services.lock();
        services.sd_unicast_endpoints.get(&make_service_key(service_id, instance_id)).cloned()
    }

    fn transmit_find(&self, service_id: u16) -> bool {
        let mut find_entry = ServiceEntry::new(EntryType::FIND_SERVICE);
        find_entry.set_service_id(service_id);
        find_entry.set_instance_id(0xFFFF);
        find_entry.set_major_version(0xFF);
        find_entry.set_ttl(3);

        let mut sd_message = SdMessage::new();
        if !sd_message.add_entry(find_entry) {
            return false;
        }
        let multicast_endpoint =
            Endpoint::new(&self.config.multicast_address, self.config.multicast_port);
        self.sessions.commit_multicast(&mut sd_message, |sd_message, session_id| {
            self.submit_sd(sd_message, session_id, &multicast_endpoint)
        }) != 0
    }

    fn flush_pending_finds(&self) {
        if self.in_initial_wait() {
            return;
        }
        let to_send = core::mem::take(&mut self.finds.lock().messages);
        for service_id in to_send {
            self.transmit_find(service_id);
        }
    }

    /// Implements REQ_SD_119, REQ_SD_120.
    fn handle_subscribe_ack_nack(&self, entry: &EventGroupEntry, message: &SdMessage) {
        {
            let mut services = self.services.lock();
            let key = make_service_key(entry.get_service_id(), entry.get_instance_id());
            if let Some(cached) = services.cached.get_mut(&key) {
                cached.explicit_initial_data = message.explicit_initial_data_control();
            }
        }

        let key = eventgroup_key(
            entry.get_service_id(),
            entry.get_instance_id(),
            entry.get_eventgroup_id(),
        );
        let accepted = entry.get_ttl() > 0;
        let mut rejected_group = String::new();
        {
            let mut subscriptions = self.eventgroup_subscriptions.lock();
            let Some(subscription) = subscriptions.get_mut(&key) else {
                return;
            };
            // A delayed ACK for an older major must not accept the major now stored.
            if subscription.major_version != entry.get_major_version() {
                return;
            }
            subscription.state =
                if accepted { SubscriptionState::SUBSCRIBED } else { SubscriptionState::REJECTED };
            if !accepted {
                rejected_group = core::mem::take(&mut subscription.multicast_group);
            }
        }
        if !accepted {
            if !rejected_group.is_empty() {
                self.release_multicast_membership(&rejected_group);
            }
            return;
        }

        // Peer acceptance is recorded above and is independent of local membership. A
        // failed join must not look like delivery-ready success; ownership is tied to
        // the subscription so pending state cannot outlive unsubscribe. Reconcile any
        // group preserved across replay with the ACK: a multicast option replaces
        // ownership, while a unicast ACK (no multicast option) must release the prior
        // group so retries cannot outlive the delivery mode.
        let multicast_option = message
            .get_options()
            .iter()
            .skip(usize::from(entry.get_index1()))
            .take(usize::from(entry.get_num_opts1()))
            .find_map(|option| match option {
                SdOptionStorage::IPv4Multicast(mc) => Some(mc),
                _ => None,
            });
        if let Some(mc) = multicast_option {
            let group = mc.get_ipv4_address_string();
            let previous_group = match self.eventgroup_subscriptions.lock().get(&key) {
                Some(subscription) => subscription.multicast_group.clone(),
                None => return,
            };
            if previous_group != group {
                // Join may block; keep the subscriptions lock released. Acquire the
                // new group before publishing it on the subscription so a concurrent
                // unsubscribe cannot release a slot that was never acquired, and
                // cannot drop the prior group until ownership of the new group is
                // confirmed. Re-check after the join: only publish when the record
                // still holds previous_group; otherwise release.
                self.acquire_multicast_membership(&group);
                let published = {
                    let mut subscriptions = self.eventgroup_subscriptions.lock();
                    match subscriptions.get_mut(&key) {
                        Some(subscription) if subscription.multicast_group == previous_group => {
                            subscription.multicast_group = group.clone();
                            true
                        }
                        _ => false,
                    }
                };
                if !published {
                    self.release_multicast_membership(&group);
                } else if !previous_group.is_empty() {
                    self.release_multicast_membership(&previous_group);
                }
            }
            return;
        }

        let stale_group = match self.eventgroup_subscriptions.lock().get_mut(&key) {
            Some(subscription) => core::mem::take(&mut subscription.multicast_group),
            None => return,
        };
        if !stale_group.is_empty() {
            self.release_multicast_membership(&stale_group);
        }
    }

    /// Implements REQ_SD_340, REQ_SD_341, REQ_SD_342, REQ_SD_343, REQ_SD_344,
    /// REQ_SD_346, REQ_SD_348.
    fn handle_remote_reboot(&self, instance: &ServiceInstance) {
        if let Some(unavail_cb) = self.unavailable_callback(instance.service_id) {
            unavail_cb(instance);
        }

        // Replay the subscriptions.
        let keys: Vector<u64> = self
            .eventgroup_subscriptions
            .lock()
            .iter()
            .filter(|(_, sub)| {
                sub.service_id == instance.service_id && sub.instance_id == instance.instance_id
            })
            .map(|(key, _)| *key)
            .collect();
        for key in keys {
            // The hook runs before the Subscribe is committed and without the
            // subscription lock, so it can store a newer event socket first.
            let hook = *REPLAY_BEFORE_COMMIT_HOOK.lock();
            if let Some(hook) = hook {
                hook();
            }
            // None keeps the endpoint stored when this Subscribe is committed.
            self.commit_eventgroup_subscribe(
                (key >> 32) as u16,
                ((key >> 16) & 0xFFFF) as u16,
                (key & 0xFFFF) as u16,
                None,
            );
        }
    }
}

impl ITransportListener for SdClientImpl {
    /// Implements REQ_SD_116_E01, REQ_SD_119, REQ_SD_120, REQ_SD_120_E01,
    /// REQ_SD_123_E01, REQ_SD_311, REQ_SD_331.
    fn on_message_received(&self, message: MessagePtr, sender: &Endpoint) {
        self.on_message_received_with_destination(&message, sender, &Endpoint::new(b"", 0));
    }

    fn on_message_received_with_destination(
        &self,
        message: &MessagePtr,
        sender: &Endpoint,
        destination: &Endpoint,
    ) {
        // Check if this is an SD message (service ID 0xFFFF)
        if message.get_service_id() != 0xFFFF {
            return;
        }

        let mut sd_message = SdMessage::new();
        if !sd_message.deserialize(message.get_payload()) {
            return;
        }
        sd_message.set_session_id(message.get_session_id());

        self.process_sd_entries(&sd_message, sender, destination);
    }

    fn on_connection_lost(&self, _endpoint: &Endpoint) {
        // TODO: Handle connection loss
    }

    fn on_connection_established(&self, _endpoint: &Endpoint) {
        // TODO: Handle connection establishment
    }

    fn on_error(&self, _error: Result) {
        // TODO: Handle transport errors
    }
}
