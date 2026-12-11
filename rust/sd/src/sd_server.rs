// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0
//
// Ported from include/sd/sd_server.h and src/sd/sd_server.cpp,
// Copyright (c) 2025 Vinicius Tadeu Zein.

//! The Service Discovery server, ported from `sd/sd_server.h` and
//! `src/sd/sd_server.cpp`.

use alloc::sync::Arc;
use core::sync::atomic::{AtomicBool, Ordering};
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
    UdpTransportConfig,
};

use crate::multicast_membership::{MulticastMembership, MulticastRejoinConfig, MulticastState};
use crate::sd_message::{
    EventGroupEntry, IPv4EndpointOption, IPv4MulticastOption, SdEntry, SdEntryStorage, SdMessage,
    SdOptionStorage, ServiceEntry, canonical_ipv6_address,
};
use crate::sd_session_state::SdSessionState;
use crate::sd_types::{
    EntryType, InitialDataDelivery, OfferedEventGroup, SdConfig, ServiceInstance,
    pick_initial_wait_ms, sd_address_in_configured_subnet, sd_repetition_interval,
    sd_repetition_phase_done,
};

/// The transport configuration SD uses: the port is shared, and multicast goes out of
/// the unicast address's interface.
pub(crate) fn make_sd_transport_config(config: &SdConfig) -> UdpTransportConfig {
    UdpTransportConfig {
        reuse_port: true,
        multicast_interface: config.unicast_address.clone(),
        ..UdpTransportConfig::default()
    }
}

/// Statistics about SD operations.
#[allow(missing_docs)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Statistics {
    pub services_offered: u32,
    pub find_requests_received: u32,
    pub offers_sent: u32,
    pub subscriptions_received: u32,
    pub subscriptions_acknowledged: u32,
}

/// Called with the service, the instance, the eventgroup, the subscriber and how initial
/// data is to be delivered.
pub type SubscriptionAcceptedCallback =
    Arc<dyn Fn(u16, u16, u16, &Endpoint, InitialDataDelivery) + Send + Sync>;

/// SOME/IP Service Discovery Server.
///
/// This server allows services to offer themselves via the SOME/IP-SD protocol,
/// responding to client find requests and managing service availability.
pub struct SdServer {
    inner: Arc<SdServerImpl>,
}

impl SdServer {
    /// A server with a UDP transport of its own and private session counters.
    pub fn new(config: &SdConfig) -> Self {
        Self::build(config, None, None)
    }

    /// Borrow an exclusive, stopped transport instead of creating UDP.
    ///
    /// The supplied transport owns the local bind. It must implement multicast
    /// membership, and be stopped with no listener. The server manages start/stop.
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
            inner: Arc::new(SdServerImpl {
                config: config.clone(),
                transport_session,
                offered_services: Locked::new(Vector::new()),
                offer_timer_thread: Locked::new(Thread::new()),
                sd_multicast: Locked::new(MulticastMembership::new()),
                running: AtomicBool::new(false),
                // A server given no counters keeps private ones.
                sessions: sessions.unwrap_or_else(|| Arc::new(SdSessionState::new())),
                subscription_accepted_cb: Locked::new(None),
            }),
        }
    }

    /// Initialize the SD server. Returns true on success, false on failure.
    pub fn initialize(&self) -> bool {
        SdServerImpl::initialize(&self.inner)
    }

    /// Result of the last transport start/stop: `SUCCESS` initially, otherwise the last
    /// lifecycle outcome.
    pub fn get_transport_result(&self) -> Result {
        self.inner.transport_session.result()
    }

    /// Shutdown the SD server.
    pub fn shutdown(&self) {
        self.inner.shutdown();
    }

    /// Offer a service instance.
    ///
    /// `unicast_endpoint` is the instance's `address:port`; `multicast_endpoint` is
    /// optional (empty for none); `eventgroup_ids` are the event groups offered by this
    /// service (empty = accept all). Returns true if the service is offered, false on
    /// error.
    pub fn offer_service(
        &self,
        instance: &ServiceInstance,
        unicast_endpoint: &[u8],
        multicast_endpoint: &[u8],
        eventgroup_ids: &[u16],
    ) -> bool {
        self.inner.offer_service(instance, unicast_endpoint, multicast_endpoint, eventgroup_ids)
    }

    /// Stop offering a service instance. Returns true if the service was stopped, false
    /// if not found.
    pub fn stop_offer_service(&self, service_id: u16, instance_id: u16) -> bool {
        self.inner.stop_offer_service(service_id, instance_id)
    }

    /// Update service TTL. Returns true if updated, false if the service is not found.
    pub fn update_service_ttl(&self, service_id: u16, instance_id: u16, ttl_seconds: u32) -> bool {
        self.inner.update_service_ttl(service_id, instance_id, ttl_seconds)
    }

    /// Handle event group subscription request from the client at `client_address`,
    /// acknowledging it or not. Returns true if handled, false on error.
    pub fn handle_eventgroup_subscription(
        &self,
        service_id: u16,
        instance_id: u16,
        eventgroup_id: u16,
        client_address: &[u8],
        acknowledge: bool,
    ) -> bool {
        self.inner.handle_eventgroup_subscription(
            service_id,
            instance_id,
            eventgroup_id,
            client_address,
            acknowledge,
            3600,
        )
    }

    /// Get currently offered services.
    pub fn get_offered_services(&self) -> Vector<ServiceInstance> {
        self.inner.offered_services.lock().iter().map(|service| service.instance.clone()).collect()
    }

    /// Check if server is initialized and ready for SD operations.
    pub fn is_ready(&self) -> bool {
        self.inner.running() && self.inner.transport_session.get().is_connected()
    }

    /// Local SD multicast membership state.
    ///
    /// Joined after a successful join. Retrying when the join failed and bounded
    /// re-attempts are in progress. Exhausted when they ran out: the server is running
    /// but cannot receive multicast SD.
    ///
    /// Implements REQ_TRANSPORT_011_E01.
    pub fn multicast_state(&self) -> MulticastState {
        self.inner.sd_multicast.lock().state()
    }

    /// Get server statistics. As in the C++, they are not tracked yet.
    pub fn get_statistics(&self) -> Statistics {
        Statistics::default()
    }

    /// Invoked after a SubscribeEventgroupAck is sent for an accepted subscription.
    ///
    /// The callback's last argument is the resolved initial-event decision: legacy
    /// peers use `DEFAULT` (send only for a new subscription); a peer that advertises
    /// explicit initial-data control uses `REQUESTED` or `SUPPRESSED`.
    pub fn set_subscription_accepted_callback(&self, callback: SubscriptionAcceptedCallback) {
        let _previous = self.inner.subscription_accepted_cb.lock().replace(callback);
    }
}

impl Drop for SdServer {
    fn drop(&mut self) {
        self.inner.shutdown();
    }
}

#[derive(Clone, Debug)]
struct OfferedService {
    instance: ServiceInstance,
    unicast_endpoint: String,
    multicast_endpoint: String,
    last_offer_time: Instant,
    initial_offer_due: Instant,
    initial_offer_sent: bool,
    repetition_index: u8,
    in_main_phase: bool,
    eventgroups: Vector<OfferedEventGroup>,
}

impl OfferedService {
    fn is(&self, service_id: u16, instance_id: u16) -> bool {
        self.instance.service_id == service_id && self.instance.instance_id == instance_id
    }
}

/// An `address:port` string's parts: a dotted IPv4 address of four numbers up to 255,
/// and a port from 1 to 65535.
pub(crate) fn parse_endpoint_string(endpoint_str: &[u8]) -> Option<(String, u16)> {
    let colon_pos = endpoint_str.iter().position(|c| *c == b':').filter(|pos| *pos != 0)?;
    let (ip_str, port_str) = (&endpoint_str[..colon_pos], &endpoint_str[colon_pos + 1..]);

    if port_str.is_empty() || !port_str.iter().all(u8::is_ascii_digit) {
        return None;
    }
    let mut port_val: u32 = 0;
    for c in port_str {
        port_val = port_val * 10 + u32::from(c - b'0');
        if port_val > 65535 {
            return None;
        }
    }
    if port_val == 0 {
        return None;
    }

    let mut octet_count = 0;
    let mut octet_val: Option<u32> = None;
    for c in ip_str {
        if *c == b'.' {
            if octet_val.is_none_or(|val| val > 255) {
                return None;
            }
            octet_count += 1;
            octet_val = None;
        } else if c.is_ascii_digit() {
            octet_val =
                Some(octet_val.map_or(0, |val| val.saturating_mul(10)) + u32::from(c - b'0'));
        } else {
            return None;
        }
    }
    if octet_val.is_none_or(|val| val > 255) || octet_count != 3 {
        return None;
    }

    Some((ip_str.to_vec(), port_val as u16))
}

/// Service Discovery Server implementation.
///
/// Implements REQ_ARCH_001, REQ_ARCH_002. Satisfies feat_req_someipsd_200,
/// feat_req_someipsd_201, feat_req_someipsd_202.
struct SdServerImpl {
    config: SdConfig,
    transport_session: TransportSession,
    offered_services: Locked<Vector<OfferedService>>,
    offer_timer_thread: Locked<Thread>,
    sd_multicast: Locked<MulticastMembership>,
    running: AtomicBool,
    sessions: Arc<SdSessionState>,
    subscription_accepted_cb: Locked<Option<SubscriptionAcceptedCallback>>,
}

impl SdServerImpl {
    fn running(&self) -> bool {
        self.running.load(Ordering::Acquire)
    }

    /// Implements REQ_SD_080, REQ_SD_080_E01, REQ_SD_081, REQ_SD_082, REQ_SD_083,
    /// REQ_SD_083_E01, REQ_SD_084.
    fn initialize(this: &Arc<Self>) -> bool {
        if this.running() {
            return true;
        }

        if this.transport_session.multicast().is_none() {
            return false;
        }
        let listener: ITransportListenerPtr = this.clone();
        if this.transport_session.start(listener) != Result::SUCCESS {
            return false;
        }

        // Join multicast group for SD messages. Failure is not fatal — the server still
        // answers unicast SD — but it must be visible and re-attempted by the offer
        // timer rather than reported as a healthy start.
        {
            let mut sd_multicast = this.sd_multicast.lock();
            if this.join_multicast_group() {
                sd_multicast.note_join_success();
            } else {
                sd_multicast.note_join_failure(&this.rejoin_config(), steady_now());
            }
        }

        this.running.store(true, Ordering::Release);

        // Start offer timer
        Self::start_offer_timer(this);

        true
    }

    /// Implements REQ_SD_090, REQ_SD_091, REQ_SD_092, REQ_SD_093, REQ_SD_094.
    fn shutdown(&self) {
        if !self.running() {
            self.transport_session.stop();
            return;
        }

        self.running.store(false, Ordering::Release);

        // Stop offer timer
        self.offer_timer_thread.lock().join();

        // Send stop offer messages for all services
        for service in self.offered_services.lock().iter() {
            self.send_service_stop_offer(service);
        }

        // Clear offered services. The C++ keeps this lock until the transport has
        // stopped, which waits for the receive thread, which may itself be waiting for
        // this lock to answer a Find. It is released here before the transport stops.
        self.offered_services.lock().clear();

        // Leave multicast group (cancels any pending re-attempt)
        self.leave_multicast_group();
        self.transport_session.stop();
    }

    /// Implements REQ_SD_100, REQ_SD_101, REQ_SD_102, REQ_SD_103, REQ_SD_110,
    /// REQ_SD_111, REQ_SD_112, REQ_SD_113, REQ_SD_130, REQ_SD_140, REQ_SD_141,
    /// REQ_SD_142, REQ_SD_150, REQ_SD_151, REQ_SD_152.
    fn offer_service(
        &self,
        instance: &ServiceInstance,
        unicast_endpoint: &[u8],
        multicast_endpoint: &[u8],
        eventgroup_ids: &[u16],
    ) -> bool {
        if !unicast_endpoint.is_empty() && parse_endpoint_string(unicast_endpoint).is_none() {
            return false;
        }

        let mut offered_services = self.offered_services.lock();

        if offered_services.iter().any(|svc| svc.is(instance.service_id, instance.instance_id)) {
            return false;
        }

        // Check service list limit (REQ_SD_040_E01)
        if offered_services.len() >= self.config.max_services && !offered_services.is_empty() {
            // Evict oldest service (LRU policy)
            offered_services.remove(0);
        }

        let mut offered_instance = instance.clone();
        if offered_instance.ttl_seconds == 0 {
            let default_ttl_s = (self.config.ttl.as_millis() / 1000) as u32;
            if default_ttl_s == 0 {
                return false;
            }
            offered_instance.ttl_seconds = default_ttl_s;
        }
        let last_offer_time = steady_now();
        offered_services.push(OfferedService {
            instance: offered_instance,
            unicast_endpoint: unicast_endpoint.to_vec(),
            multicast_endpoint: multicast_endpoint.to_vec(),
            last_offer_time,
            initial_offer_due: last_offer_time
                + Duration::from_millis(u64::from(pick_initial_wait_ms(&self.config))),
            initial_offer_sent: false,
            repetition_index: 0,
            in_main_phase: false,
            eventgroups: eventgroup_ids
                .iter()
                .map(|eg_id| OfferedEventGroup { eventgroup_id: *eg_id })
                .collect(),
        });

        true
    }

    /// Implements REQ_SD_220, REQ_SD_221, REQ_SD_222, REQ_SD_223, REQ_SD_250,
    /// REQ_SD_251, REQ_SD_260.
    fn stop_offer_service(&self, service_id: u16, instance_id: u16) -> bool {
        let mut offered_services = self.offered_services.lock();

        let Some(index) = offered_services.iter().position(|svc| svc.is(service_id, instance_id))
        else {
            return false;
        };

        // Send stop offer message
        self.send_service_stop_offer(&offered_services[index]);

        offered_services.remove(index);
        true
    }

    /// Implements REQ_SD_270, REQ_SD_272, REQ_SD_273.
    fn update_service_ttl(&self, service_id: u16, instance_id: u16, ttl_seconds: u32) -> bool {
        let mut offered_services = self.offered_services.lock();
        match offered_services.iter_mut().find(|svc| svc.is(service_id, instance_id)) {
            Some(service) => {
                service.instance.ttl_seconds = ttl_seconds;
                true
            }
            None => false,
        }
    }

    /// Implements REQ_SD_115, REQ_SD_115_E01, REQ_SD_115_E02, REQ_SD_117, REQ_SD_118,
    /// REQ_SD_119, REQ_SD_119_E01, REQ_SD_272.
    fn handle_eventgroup_subscription(
        &self,
        service_id: u16,
        instance_id: u16,
        eventgroup_id: u16,
        client_address: &[u8],
        acknowledge: bool,
        ttl_seconds: u32,
    ) -> bool {
        let mut request = EventGroupEntry::new(EntryType::SUBSCRIBE_EVENTGROUP);
        request.set_service_id(service_id);
        request.set_instance_id(instance_id);
        request.set_eventgroup_id(eventgroup_id);
        request.set_major_version(0x01);
        request.set_ttl(ttl_seconds);

        let client_ep = if client_address.contains(&b':') {
            let Some((client_ip, client_port)) = parse_endpoint_string(client_address) else {
                return false;
            };
            Endpoint::new(&client_ip, client_port)
        } else {
            Endpoint::new(client_address, self.config.unicast_port)
        };
        self.send_subscribe_response(
            &request,
            &client_ep,
            acknowledge,
            ttl_seconds,
            &client_ep,
            InitialDataDelivery::DEFAULT,
        )
    }

    fn rejoin_config(&self) -> MulticastRejoinConfig {
        MulticastRejoinConfig {
            max_attempts: self.config.multicast_rejoin_max_attempts,
            interval: self.config.multicast_rejoin_interval,
        }
    }

    fn join_multicast_group(&self) -> bool {
        match self.transport_session.multicast() {
            Some(multicast) => {
                multicast.join_multicast_group(&self.config.multicast_address) == Result::SUCCESS
            }
            None => false,
        }
    }

    fn leave_multicast_group(&self) {
        if let Some(multicast) = self.transport_session.multicast() {
            let _ = multicast.leave_multicast_group(&self.config.multicast_address);
        }
        self.sd_multicast.lock().cancel();
    }

    /// Implements REQ_TRANSPORT_011_E03.
    fn retry_multicast_join_if_pending(&self) {
        let mut sd_multicast = self.sd_multicast.lock();
        if !sd_multicast.is_retrying() {
            return;
        }
        let now = steady_now();
        if !sd_multicast.due(now) {
            return;
        }
        let ok = self.join_multicast_group();
        sd_multicast.note_rejoin_result(ok, &self.rejoin_config(), now);
    }

    /// Implements REQ_SD_250, REQ_SD_251, REQ_SD_260.
    fn start_offer_timer(this: &Arc<Self>) {
        let mut offer_timer_thread = this.offer_timer_thread.lock();
        if offer_timer_thread.joinable() {
            return;
        }
        let server = Arc::clone(this);
        *offer_timer_thread = Thread::spawn(move || {
            while server.running() {
                server.retry_multicast_join_if_pending();
                let mut sleep_time = server.send_due_offers();
                if let Some(until) = server.sd_multicast.lock().time_until_retry(steady_now())
                    && until < sleep_time
                {
                    sleep_time = until;
                }
                if !server.running() {
                    break;
                }
                this_thread::sleep_for(sleep_time);
            }
        });
    }

    /// Sends each offer that is due, and returns how long to sleep before the next one
    /// is.
    ///
    /// Implements REQ_SD_111, REQ_SD_112, REQ_SD_250, REQ_SD_251, REQ_SD_260.
    fn send_due_offers(&self) -> Duration {
        const IDLE_SLEEP: Duration = Duration::from_millis(500);
        let truncate = |duration: Duration| Duration::from_millis(duration.as_millis() as u64);
        let config = &self.config;

        let mut offered_services = self.offered_services.lock();
        let mut next_wakeup = IDLE_SLEEP;
        let now = steady_now();

        for service in offered_services.iter_mut() {
            if !service.initial_offer_sent {
                if now >= service.initial_offer_due {
                    self.send_service_offer(service);
                    service.last_offer_time = now;
                    service.initial_offer_sent = true;
                    if sd_repetition_phase_done(config, 0) {
                        service.in_main_phase = true;
                        next_wakeup = next_wakeup.min(config.cyclic_offer);
                    } else {
                        next_wakeup = next_wakeup
                            .min(sd_repetition_interval(config, service.repetition_index));
                    }
                } else {
                    let remaining = truncate(service.initial_offer_due.duration_since(now));
                    next_wakeup = next_wakeup.min(remaining);
                }
                continue;
            }

            let time_since_last_offer = truncate(now.duration_since(service.last_offer_time));

            if !service.in_main_phase {
                let delay = sd_repetition_interval(config, service.repetition_index);
                if time_since_last_offer >= delay {
                    self.send_service_offer(service);
                    service.last_offer_time = now;
                    service.repetition_index = service.repetition_index.saturating_add(1);
                    if sd_repetition_phase_done(config, service.repetition_index) {
                        service.in_main_phase = true;
                        next_wakeup = next_wakeup.min(config.cyclic_offer);
                    } else {
                        next_wakeup = next_wakeup
                            .min(sd_repetition_interval(config, service.repetition_index));
                    }
                } else {
                    next_wakeup = next_wakeup.min(delay - time_since_last_offer);
                }
                continue;
            }

            if time_since_last_offer >= config.cyclic_offer {
                self.send_service_offer(service);
                service.last_offer_time = now;
                next_wakeup = next_wakeup.min(config.cyclic_offer);
            } else {
                next_wakeup = next_wakeup.min(config.cyclic_offer - time_since_last_offer);
            }
        }

        next_wakeup.max(Duration::from_millis(1))
    }

    /// An SD message with one service entry for `service` and its endpoint option, or
    /// `None` if the service's endpoint does not parse.
    fn service_message(
        service: &OfferedService,
        entry_type: EntryType,
        ttl: u32,
    ) -> Option<SdMessage> {
        let mut entry = ServiceEntry::new(entry_type);
        entry.set_service_id(service.instance.service_id);
        entry.set_instance_id(service.instance.instance_id);
        entry.set_major_version(service.instance.major_version);
        entry.set_minor_version(service.instance.minor_version);
        entry.set_ttl(ttl);
        entry.set_index1(0);
        entry.set_num_opts1(1);

        let mut sd_message = SdMessage::new();
        sd_message.add_entry(entry);

        let (ep_ip, ep_port) = parse_endpoint_string(&service.unicast_endpoint)?;
        let mut endpoint_option = IPv4EndpointOption::new();
        endpoint_option.set_ipv4_address_from_string(&ep_ip);
        endpoint_option.set_port(ep_port);
        endpoint_option.set_protocol(service.instance.protocol);
        sd_message.add_option(endpoint_option);
        Some(sd_message)
    }

    fn multicast_endpoint(&self) -> Endpoint {
        Endpoint::new(&self.config.multicast_address, self.config.multicast_port)
    }

    /// Implements REQ_SD_110, REQ_SD_111, REQ_SD_112, REQ_SD_113, REQ_SD_130,
    /// REQ_SD_140, REQ_SD_141, REQ_SD_142, REQ_SD_150, REQ_SD_151, REQ_SD_152.
    fn send_service_offer(&self, service: &OfferedService) {
        if service.instance.ttl_seconds == 0 {
            return;
        }
        // Create offer service entry
        let Some(mut sd_message) =
            Self::service_message(service, EntryType::OFFER_SERVICE, service.instance.ttl_seconds)
        else {
            return;
        };
        self.commit_multicast_send(&mut sd_message, &self.multicast_endpoint());
    }

    /// Implements REQ_SD_220, REQ_SD_221, REQ_SD_222, REQ_SD_223.
    fn send_service_stop_offer(&self, service: &OfferedService) {
        // Same entry as the Offer this stops, except TTL is 0 (TTL = 0 means stop
        // offering). The endpoint option is the one Offer attached (address, port,
        // instance protocol).
        let Some(mut sd_message) = Self::service_message(service, EntryType::STOP_OFFER_SERVICE, 0)
        else {
            return;
        };
        self.commit_multicast_send(&mut sd_message, &self.multicast_endpoint());
    }

    /// Implements REQ_SD_300, REQ_SD_312, REQ_SD_818, REQ_SD_1084, REQ_SD_343.
    /// Satisfies feat_req_someipsd_1084, feat_req_someipsd_1151.
    fn process_sd_entries(&self, message: &SdMessage, sender: &Endpoint, via_multicast: bool) {
        let sd_endpoint = if sender.is_ipv6() {
            message.ipv6_sd_endpoint()
        } else {
            message
                .ipv4_sd_endpoint()
                .filter(|(sd_address, _)| sd_address_in_configured_subnet(&self.config, sd_address))
        };
        let reply_to = match sd_endpoint {
            Some((sd_address, sd_port)) => Endpoint::new(&sd_address, sd_port),
            None => sender.clone(),
        };

        for entry_var in message.get_entries() {
            if message.entry_references_endpoint_outside_subnet(entry_var.as_entry(), &self.config)
            {
                continue;
            }
            match (entry_var.as_entry().get_type(), entry_var) {
                (EntryType::FIND_SERVICE, SdEntryStorage::Service(se)) => {
                    self.handle_find_service(se, &reply_to);
                }
                (EntryType::SUBSCRIBE_EVENTGROUP, SdEntryStorage::EventGroup(eg))
                    if !via_multicast =>
                {
                    self.handle_eventgroup_subscription_request(eg, message, sender, &reply_to);
                }
                _ => {}
            }
        }
    }

    /// Implements REQ_SD_330, REQ_SD_341, REQ_SD_342, REQ_SD_343, REQ_SD_344,
    /// REQ_SD_345.
    fn handle_find_service(&self, find_entry: &ServiceEntry, sender: &Endpoint) {
        let offered_services = self.offered_services.lock();

        // Check if we offer the requested service
        let offered = offered_services.iter().find(|service| {
            service.instance.service_id == find_entry.get_service_id()
                && (find_entry.get_instance_id() == 0xFFFF // Any instance
                    || service.instance.instance_id == find_entry.get_instance_id())
        });
        if let Some(service) = offered {
            // Send unicast offer to the finder
            self.send_service_offer_to_client(service, sender);
        }
    }

    /// Implements REQ_SD_347, REQ_SD_349, REQ_SD_350, REQ_SD_351, REQ_SD_352,
    /// REQ_SD_353, REQ_SD_354, REQ_SD_848, REQ_SD_1084. Satisfies
    /// feat_req_someipsd_848, feat_req_someipsd_1084.
    fn handle_eventgroup_subscription_request(
        &self,
        subscription_entry: &EventGroupEntry,
        message: &SdMessage,
        sender: &Endpoint,
        reply_to: &Endpoint,
    ) {
        let service_id = subscription_entry.get_service_id();
        let instance_id = subscription_entry.get_instance_id();
        let eventgroup_id = subscription_entry.get_eventgroup_id();
        let ttl = subscription_entry.get_ttl();

        if message.entry_references_ipv4_sd_endpoint(subscription_entry)
            || message.entry_references_ipv6_sd_endpoint(subscription_entry)
        {
            self.send_subscribe_nack(subscription_entry, reply_to);
            return;
        }

        if ttl == 0 {
            // Stop subscribe
            self.send_subscribe_response(
                subscription_entry,
                reply_to,
                true,
                0,
                reply_to,
                InitialDataDelivery::DEFAULT,
            );
            return;
        }

        let nack = {
            let offered_services = self.offered_services.lock();
            match offered_services.iter().find(|svc| svc.is(service_id, instance_id)) {
                None => true,
                Some(service) => {
                    let eventgroup_found =
                        service.eventgroups.iter().any(|eg| eg.eventgroup_id == eventgroup_id);
                    !eventgroup_found && !service.eventgroups.is_empty()
                }
            }
        };

        if nack {
            self.send_subscribe_nack(subscription_entry, reply_to);
            return;
        }

        let mut event_ip = sender.get_address().clone();
        let mut event_port = sender.get_port();
        let mut have_udp = false;
        let mut have_tcp = false;
        let mut have_event_endpoint = false;
        let mut has_conflicting_options = false;

        // Entry indexes are wire indexes. A skipped option must not make the next stored
        // option look like the one the entry named.
        let runs = [
            (subscription_entry.get_index1(), subscription_entry.get_num_opts1()),
            (subscription_entry.get_index2(), subscription_entry.get_num_opts2()),
        ];
        'runs: for (index, run) in runs {
            for i in 0..usize::from(run) {
                let Some(SdOptionStorage::IPv4Endpoint(ep)) =
                    message.option_at_wire_index(usize::from(index) + i)
                else {
                    continue;
                };
                let proto = ep.get_protocol();
                let seen = match proto {
                    0x11 => &mut have_udp,
                    0x06 => &mut have_tcp,
                    _ => {
                        has_conflicting_options = true;
                        break 'runs;
                    }
                };
                if *seen {
                    has_conflicting_options = true;
                    break 'runs;
                }
                *seen = true;
                // Prefer UDP as the event-delivery endpoint when both are present.
                if !have_event_endpoint || proto == 0x11 {
                    event_ip = ep.get_ipv4_address_string();
                    event_port = ep.get_port();
                    have_event_endpoint = true;
                }
            }
        }

        if has_conflicting_options {
            self.send_subscribe_nack(subscription_entry, reply_to);
            return;
        }

        if event_port == 0 {
            self.send_subscribe_nack(subscription_entry, reply_to);
            return;
        }

        let delivery = if !message.explicit_initial_data_control() {
            InitialDataDelivery::DEFAULT
        } else if subscription_entry.get_initial_data_requested() {
            InitialDataDelivery::REQUESTED
        } else {
            InitialDataDelivery::SUPPRESSED
        };
        self.send_subscribe_response(
            subscription_entry,
            reply_to,
            true,
            ttl,
            &Endpoint::new(&event_ip, event_port),
            delivery,
        );
    }

    fn send_subscribe_nack(&self, entry: &EventGroupEntry, client: &Endpoint) {
        self.send_subscribe_response(entry, client, false, 0, client, InitialDataDelivery::DEFAULT);
    }

    /// Implements REQ_SD_272, REQ_SD_1084, REQ_SD_331. Satisfies
    /// feat_req_someipsd_1084, feat_req_someipsd_1188, feat_req_someipsd_1194.
    fn send_subscribe_response(
        &self,
        request: &EventGroupEntry,
        reply_to: &Endpoint,
        acknowledge: bool,
        ttl_seconds: u32,
        event_endpoint: &Endpoint,
        initial_data: InitialDataDelivery,
    ) -> bool {
        let mut response_entry = EventGroupEntry::new(if acknowledge {
            EntryType::SUBSCRIBE_EVENTGROUP_ACK
        } else {
            EntryType::SUBSCRIBE_EVENTGROUP_NACK
        });
        response_entry.set_service_id(request.get_service_id());
        response_entry.set_instance_id(request.get_instance_id());
        response_entry.set_eventgroup_id(request.get_eventgroup_id());
        response_entry.set_major_version(request.get_major_version());
        response_entry.set_reserved_12bit(request.get_reserved_12bit());
        response_entry.set_counter(request.get_counter());
        response_entry.set_ttl(if acknowledge { ttl_seconds } else { 0 });

        let mut response_message = SdMessage::new();

        let eventgroup_multicast = {
            let offered_services = self.offered_services.lock();
            offered_services
                .iter()
                .find(|svc| svc.is(request.get_service_id(), request.get_instance_id()))
                .map(|service| service.multicast_endpoint.clone())
                .unwrap_or_default()
        };

        let multicast = if acknowledge && ttl_seconds > 0 && !eventgroup_multicast.is_empty() {
            parse_endpoint_string(&eventgroup_multicast)
        } else {
            None
        };
        match multicast {
            Some((mc_ip, mc_port)) => {
                let mut multicast_option = IPv4MulticastOption::new();
                multicast_option.set_ipv4_address_from_string(&mc_ip);
                multicast_option.set_port(mc_port);
                multicast_option.set_protocol(0x11);
                response_entry.set_index1(0);
                response_entry.set_num_opts1(1);
                response_message.add_entry(response_entry);
                response_message.add_option(multicast_option);
            }
            None => {
                response_message.add_entry(response_entry);
            }
        }

        let session_id =
            self.commit_unicast_send(&mut response_message, reply_to.get_address(), reply_to);
        if session_id == 0 {
            return false;
        }

        if acknowledge && ttl_seconds > 0 {
            let cb = self.subscription_accepted_cb.lock().clone();
            if let Some(cb) = cb {
                cb(
                    request.get_service_id(),
                    request.get_instance_id(),
                    request.get_eventgroup_id(),
                    event_endpoint,
                    initial_data,
                );
            }
        }

        true
    }

    /// Implements REQ_SD_280, REQ_SD_283.
    fn send_service_offer_to_client(&self, service: &OfferedService, client: &Endpoint) {
        if service.instance.ttl_seconds == 0 {
            return;
        }
        let Some(mut sd_message) =
            Self::service_message(service, EntryType::OFFER_SERVICE, service.instance.ttl_seconds)
        else {
            return;
        };
        self.commit_unicast_send(&mut sd_message, client.get_address(), client);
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

    fn commit_multicast_send(&self, sd_message: &mut SdMessage, destination: &Endpoint) -> u16 {
        self.sessions.commit_multicast(sd_message, |sd_message, session_id| {
            self.submit_sd(sd_message, session_id, destination)
        })
    }

    fn commit_unicast_send(
        &self,
        sd_message: &mut SdMessage,
        peer: &[u8],
        destination: &Endpoint,
    ) -> u16 {
        let key = canonical_ipv6_address(peer);
        self.sessions.commit_unicast(sd_message, &key, |sd_message, session_id| {
            self.submit_sd(sd_message, session_id, destination)
        })
    }
}

impl ITransportListener for SdServerImpl {
    /// Implements REQ_SD_290, REQ_SD_292, REQ_SD_818. Satisfies feat_req_someipsd_818.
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

        // Parse SD message
        let mut sd_message = SdMessage::new();
        if !sd_message.deserialize(message.get_payload()) {
            return;
        }

        let dest_unknown = destination.get_address().is_empty();
        // Unknown dest (Win32/lwIP/Zephyr without PKTINFO) is treated as unicast so
        // Subscribe still works on those backends. Multicast Subscribe is ignored only
        // when the destination is known to be the SD multicast group.
        let via_multicast = !dest_unknown
            && (destination.is_multicast()
                || *destination.get_address() == self.config.multicast_address);

        // Process SD entries
        self.process_sd_entries(&sd_message, sender, via_multicast);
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
