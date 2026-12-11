// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0
//
// Ported from include/sd/sd_types.h and the timing and subnet functions of
// src/sd/sd_message.cpp,
// Copyright (c) 2025 Vinicius Tadeu Zein.

//! The types of SOME/IP Service Discovery, ported from `sd/sd_types.h`.

use alloc::sync::Arc;
use alloc::vec::Vec;
use core::time::Duration;

use opensomeip_platform::containers::{String, Vector};
use opensomeip_platform::net;
use opensomeip_platform::thread::{Locked, ThreadId, this_thread};
use opensomeip_platform::time::{Instant, steady_now};
use opensomeip_transport::Endpoint;

/// The type of an SD entry: one byte, which several names share.
///
/// Implements REQ_SD_242.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
#[repr(transparent)]
pub struct EntryType(pub u8);

#[allow(missing_docs)]
impl EntryType {
    /// Client searching for service.
    pub const FIND_SERVICE: EntryType = EntryType(0x00);
    /// Service offering itself.
    pub const OFFER_SERVICE: EntryType = EntryType(0x01);
    /// Service stopping offer (with TTL=0).
    pub const STOP_OFFER_SERVICE: EntryType = EntryType(0x01);
    pub const REQUEST_SUBSCRIBE_EVENTGROUP: EntryType = EntryType(0x06);
    pub const SUBSCRIBE_EVENTGROUP: EntryType = EntryType(0x06);
    pub const STOP_SUBSCRIBE_EVENTGROUP: EntryType = EntryType(0x06);
    pub const SUBSCRIBE_EVENTGROUP_ACK: EntryType = EntryType(0x07);
    pub const SUBSCRIBE_EVENTGROUP_NACK: EntryType = EntryType(0x07);
}

/// The type of an SD option: one byte, read from the wire as it is.
///
/// Implements REQ_SD_121, REQ_SD_124.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[repr(transparent)]
pub struct OptionType(pub u8);

#[allow(missing_docs)]
impl OptionType {
    pub const CONFIGURATION: OptionType = OptionType(0x01);
    pub const LOAD_BALANCING: OptionType = OptionType(0x02);
    pub const IPV4_ENDPOINT: OptionType = OptionType(0x04);
    pub const IPV6_ENDPOINT: OptionType = OptionType(0x06);
    pub const IPV4_MULTICAST: OptionType = OptionType(0x14);
    pub const IPV6_MULTICAST: OptionType = OptionType(0x16);
    pub const IPV4_SD_ENDPOINT: OptionType = OptionType(0x24);
    pub const IPV6_SD_ENDPOINT: OptionType = OptionType(0x26);
}

/// What an SD operation reports. Implements REQ_SD_340.
#[allow(non_camel_case_types, clippy::upper_case_acronyms, missing_docs)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum SdResult {
    SUCCESS,
    SERVICE_NOT_FOUND,
    SERVICE_ALREADY_EXISTS,
    NETWORK_ERROR,
    TIMEOUT,
    INVALID_PARAMETERS,
}

/// One instance of a service, and where it is reached.
///
/// Implements REQ_MSG_110, REQ_SD_293, REQ_SD_356.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ServiceInstance {
    /// The service.
    pub service_id: u16,
    /// The instance of the service.
    pub instance_id: u16,
    /// The interface's major version.
    pub major_version: u8,
    /// The interface's minor version.
    pub minor_version: u32,
    /// The address the instance is reached at.
    pub ip_address: String,
    /// The port the instance is reached at.
    pub port: u16,
    /// Default to UDP (0x11).
    pub protocol: u8,
    /// Time to live.
    pub ttl_seconds: u32,
}

impl Default for ServiceInstance {
    fn default() -> Self {
        Self::new(0, 0, 0, 0)
    }
}

impl ServiceInstance {
    /// An instance with no address yet.
    pub const fn new(svc_id: u16, inst_id: u16, maj_ver: u8, min_ver: u32) -> Self {
        Self {
            service_id: svc_id,
            instance_id: inst_id,
            major_version: maj_ver,
            minor_version: min_ver,
            ip_address: String::new(),
            port: 0,
            protocol: 0x11,
            ttl_seconds: 0,
        }
    }
}

/// A group of a service's events.
///
/// Implements REQ_MSG_113, REQ_SD_271, REQ_SD_355.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct EventGroup {
    /// The eventgroup.
    pub eventgroup_id: u16,
    /// The interface's major version.
    pub major_version: u8,
    /// The interface's minor version.
    pub minor_version: u8,
    /// The events in the group.
    pub event_ids: Vector<u16>,
}

impl EventGroup {
    /// A group with no events yet.
    pub const fn new(eg_id: u16, maj_ver: u8, min_ver: u8) -> Self {
        Self {
            eventgroup_id: eg_id,
            major_version: maj_ver,
            minor_version: min_ver,
            event_ids: Vector::new(),
        }
    }
}

/// How service discovery is configured.
///
/// Implements REQ_SD_131, REQ_SD_180, REQ_SD_281, REQ_SD_310, REQ_COMPAT_030.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SdConfig {
    /// Deployment default SD multicast group.
    pub multicast_address: String,
    /// Specified SOME/IP SD port.
    pub multicast_port: u16,
    /// Local unicast address.
    pub unicast_address: String,
    /// Auto-assign port.
    pub unicast_port: u16,
    /// Initial Wait Phase minimum.
    pub initial_delay_min: Duration,
    /// Initial Wait Phase maximum.
    pub initial_delay_max: Duration,
    /// Source-compat alias of `initial_delay_max`.
    pub initial_delay: Duration,
    /// Base repetition interval.
    pub repetition_base: Duration,
    /// Max repetition interval (1 hour).
    pub repetition_max: Duration,
    /// Exponential backoff multiplier.
    pub repetition_multiplier: u8,
    /// Cyclic offer interval (30s).
    pub cyclic_offer: Duration,
    /// Default TTL (1 hour, stored as milliseconds).
    pub ttl: Duration,
    /// Maximum number of services to track.
    pub max_services: usize,
    /// When true, `pick_initial_wait_ms()` returns `initial_delay_override_ms` exactly.
    pub has_initial_delay_override: bool,
    /// The Initial Wait delay, when overridden.
    pub initial_delay_override_ms: u32,
    /// Bounded re-attempts after a failed multicast join (0 disables re-attempt). Counts
    /// re-attempts only; the initial join is not included. REQ_TRANSPORT_016_E01
    /// establishes the same bounded shape for TCP reconnect.
    pub multicast_rejoin_max_attempts: u8,
    /// Minimum wall-clock spacing between re-attempts. SD periodic loops tick faster
    /// than a link typically comes up, so attempts are spaced by time.
    pub multicast_rejoin_interval: Duration,
    /// IPv4 subnet for endpoint and SD-endpoint checks. Prefix 0 leaves the check off
    /// so existing deployments keep accepting every address.
    pub sd_subnet_address: String,
    /// The prefix length of `sd_subnet_address`, 1-32, or 0 for no check.
    pub sd_subnet_prefix: u8,
}

impl Default for SdConfig {
    fn default() -> Self {
        Self {
            multicast_address: b"239.255.255.251".to_vec(),
            multicast_port: 30490,
            unicast_address: b"127.0.0.1".to_vec(),
            unicast_port: 0,
            initial_delay_min: Duration::from_millis(0),
            initial_delay_max: Duration::from_millis(100),
            initial_delay: Duration::from_millis(100),
            repetition_base: Duration::from_millis(2000),
            repetition_max: Duration::from_millis(3_600_000),
            repetition_multiplier: 2,
            cyclic_offer: Duration::from_millis(30000),
            ttl: Duration::from_millis(3_600_000),
            max_services: 100,
            has_initial_delay_override: false,
            initial_delay_override_ms: 0,
            multicast_rejoin_max_attempts: 5,
            multicast_rejoin_interval: Duration::from_millis(1000),
            sd_subnet_address: String::new(),
            sd_subnet_prefix: 0,
        }
    }
}

/// True when the SD subnet check is off, or when `address` is inside it.
///
/// Prefix 0 means the check is not configured. A configured check compares IPv4
/// addresses with the prefix mask from feat_req_someipsd_1136.
///
/// Implements REQ_SD_357.
pub fn sd_address_in_configured_subnet(config: &SdConfig, address: &[u8]) -> bool {
    if config.sd_subnet_prefix == 0 {
        return true;
    }
    if config.sd_subnet_prefix > 32 {
        return false;
    }
    let (Some(subnet), Some(candidate)) =
        (net::inet_pton(&config.sd_subnet_address), net::inet_pton(address))
    else {
        return false;
    };
    // The prefix is 1..32, so the shift stays below 32.
    let mask = u32::MAX << (32 - u32::from(config.sd_subnet_prefix));
    (u32::from_be(subnet) & mask) == (u32::from_be(candidate) & mask)
}

/// The C++ keeps the generator's state in a `thread_local`, so each thread draws its
/// own sequence from the same seed. `core` has no thread-locals, so the states are kept
/// here by thread.
static LCG_STATES: Locked<Vec<(ThreadId, u32)>> = Locked::new(Vec::new());

/// The calling thread's next draw: a linear congruential generator seeded with
/// 0xA5A5A5A5 on each thread.
fn next_lcg() -> u32 {
    let id = this_thread::get_id();
    let mut states = LCG_STATES.lock();
    let index = match states.iter().position(|(thread, _)| *thread == id) {
        Some(index) => index,
        None => {
            states.push((id, 0xA5A5_A5A5));
            states.len() - 1
        }
    };
    let state = &mut states[index].1;
    *state = state.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
    *state
}

fn millis_u32(duration: Duration) -> u32 {
    duration.as_millis() as u32
}

/// Pick the Initial Wait delay in milliseconds.
///
/// Uses [`initial_delay_min`, `initial_delay_max`]. If the legacy `initial_delay` field
/// differs from `initial_delay_max`, it replaces the max so callers that only set
/// `initial_delay` (including values below 100ms) are honored.
/// `has_initial_delay_override` returns `initial_delay_override_ms` exactly.
pub fn pick_initial_wait_ms(config: &SdConfig) -> u32 {
    if config.has_initial_delay_override {
        return config.initial_delay_override_ms;
    }

    let mut min_ms = millis_u32(config.initial_delay_min);
    let mut max_ms = millis_u32(config.initial_delay_max);
    if config.initial_delay != config.initial_delay_max {
        max_ms = millis_u32(config.initial_delay);
    }
    if min_ms > max_ms {
        core::mem::swap(&mut min_ms, &mut max_ms);
    }
    if min_ms == max_ms {
        return min_ms;
    }

    let lcg_state = next_lcg();
    // Inclusive width is 2^32 when min is 0 and max is UINT32_MAX. A uint32 span wraps
    // to 0 there, and modulo by zero is undefined.
    let span = u64::from(max_ms) - u64::from(min_ms) + 1;
    min_ms.wrapping_add((u64::from(lcg_state) % span) as u32)
}

/// Delay before the next Offer during the repetition phase.
///
/// Interval is `repetition_base * multiplier^index`, capped at `repetition_max`.
///
/// Implements REQ_SD_111.
pub fn sd_repetition_interval(config: &SdConfig, repetition_index: u8) -> Duration {
    let mut delay = config.repetition_base;
    let multiplier: u32 =
        if config.repetition_multiplier == 0 { 2 } else { u32::from(config.repetition_multiplier) };
    for _ in 0..repetition_index {
        if delay >= config.repetition_max {
            return config.repetition_max;
        }
        if multiplier > 1 && delay > config.repetition_max / multiplier {
            return config.repetition_max;
        }
        delay *= multiplier;
    }
    delay.min(config.repetition_max)
}

/// True when the next repetition interval has reached the cyclic phase.
///
/// Implements REQ_SD_111, REQ_SD_112.
pub fn sd_repetition_phase_done(config: &SdConfig, next_index: u8) -> bool {
    sd_repetition_interval(config, next_index) >= config.cyclic_offer
}

// Service discovery callback types

/// Called when a service instance becomes available.
pub type ServiceAvailableCallback = Arc<dyn Fn(&ServiceInstance) + Send + Sync>;
/// Called when a service instance becomes unavailable.
pub type ServiceUnavailableCallback = Arc<dyn Fn(&ServiceInstance) + Send + Sync>;
/// Called with the instances a search found.
pub type FindServiceCallback = Arc<dyn Fn(&[ServiceInstance]) + Send + Sync>;

/// How far a subscription is. Implements REQ_SD_271.
#[allow(non_camel_case_types, clippy::upper_case_acronyms, missing_docs)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[repr(u8)]
pub enum SubscriptionState {
    #[default]
    REQUESTED,
    SUBSCRIBED,
    PENDING_ACK,
    REJECTED,
}

/// How a server should deliver field initial events for one Subscribe.
///
/// Default: the peer did not advertise explicit initial-data control, so the subscriber
/// uses the legacy rule (send on a new subscription only). Requested / Suppressed: the
/// peer advertised support and set or cleared the per-entry Initial Data Requested flag.
#[allow(clippy::upper_case_acronyms, missing_docs)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[repr(u8)]
pub enum InitialDataDelivery {
    #[default]
    DEFAULT,
    REQUESTED,
    SUPPRESSED,
}

/// SD Session ID counter per SOME/IP-SD spec.
///
/// Session IDs start at 0x0001, increment per message, and wrap from 0xFFFF back to
/// 0x0001 (0x0000 is never emitted). The reboot flag is true until the first wrap, then
/// false.
///
/// Sample `reboot_flag()` before `next()` when stamping a message so the 0xFFFF
/// datagram still carries Reboot=1.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SdSessionIdCounter {
    next_id: u16,
    wrapped: bool,
}

impl Default for SdSessionIdCounter {
    fn default() -> Self {
        Self::new()
    }
}

impl SdSessionIdCounter {
    /// A counter that starts at 0x0001.
    pub const fn new() -> Self {
        Self { next_id: 1, wrapped: false }
    }

    /// A counter that starts at `start`, or at 0x0001 for zero.
    pub const fn starting_at(start: u16) -> Self {
        Self { next_id: if start == 0 { 1 } else { start }, wrapped: false }
    }

    /// The session ID to use now; the counter moves on.
    #[allow(clippy::should_implement_trait)]
    pub fn next(&mut self) -> u16 {
        let val = self.next_id;
        if self.next_id == 0xFFFF {
            self.next_id = 1;
            self.wrapped = true;
        } else {
            self.next_id += 1;
        }
        val
    }

    /// The session ID `next()` would give.
    pub const fn current(&self) -> u16 {
        self.next_id
    }

    /// True until the counter first wraps.
    pub const fn reboot_flag(&self) -> bool {
        !self.wrapped
    }
}

/// Event group subscription info.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EventGroupSubscription {
    /// The service.
    pub service_id: u16,
    /// The instance of the service.
    pub instance_id: u16,
    /// The eventgroup subscribed to.
    pub eventgroup_id: u16,
    /// The interface's major version.
    pub major_version: u8,
    /// How far the subscription is.
    pub state: SubscriptionState,
    /// How long the subscription lasts.
    pub ttl_seconds: u32,
    /// When the subscription was made or last renewed.
    pub timestamp: Instant,
    /// Eventgroup multicast group from SubscribeEventgroupAck; empty when unicast.
    pub multicast_group: String,
    /// UDP socket advertised in the Subscribe endpoint option.
    pub event_endpoint: Endpoint,
}

impl Default for EventGroupSubscription {
    fn default() -> Self {
        Self::new(0, 0, 0)
    }
}

impl EventGroupSubscription {
    /// A subscription requested now.
    pub fn new(svc_id: u16, inst_id: u16, eg_id: u16) -> Self {
        Self {
            service_id: svc_id,
            instance_id: inst_id,
            eventgroup_id: eg_id,
            major_version: 0,
            state: SubscriptionState::REQUESTED,
            ttl_seconds: 0,
            timestamp: steady_now(),
            multicast_group: String::new(),
            event_endpoint: Endpoint::default(),
        }
    }
}

/// Offered event group definition for subscription validation.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct OfferedEventGroup {
    /// The eventgroup offered.
    pub eventgroup_id: u16,
}
