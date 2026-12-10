// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0
//
// Ported from include/events/event_types.h, Copyright (c) 2025 Vinicius Tadeu Zein.

//! Event types, ported from `events/event_types.h`.

use alloc::sync::Arc;
use core::time::Duration;

use opensomeip_platform::buffer_pool::ByteBuffer;
use opensomeip_platform::containers::String;
use opensomeip_platform::time::{Instant, steady_now};
use opensomeip_someip::{MessageType, ReturnCode};

/// Event reliability types.
#[allow(clippy::upper_case_acronyms)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[repr(u8)]
pub enum Reliability {
    #[allow(missing_docs)]
    #[default]
    UNKNOWN,
    /// UDP-based, best-effort delivery.
    UNRELIABLE,
    /// TCP-based, guaranteed delivery.
    RELIABLE,
}

/// Event notification types.
#[allow(non_camel_case_types, clippy::upper_case_acronyms)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[repr(u8)]
pub enum NotificationType {
    #[allow(missing_docs)]
    #[default]
    UNKNOWN,
    /// Regular periodic notifications.
    PERIODIC,
    /// Notifications when value changes.
    ON_CHANGE,
    /// Notifications with filter criteria.
    ON_CHANGE_WITH_FILTER,
    /// Client polls for updates.
    POLLING,
}

/// Event result codes.
#[allow(non_camel_case_types, clippy::upper_case_acronyms, missing_docs)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum EventResult {
    SUCCESS,
    EVENT_NOT_FOUND,
    SUBSCRIPTION_FAILED,
    NETWORK_ERROR,
    TIMEOUT,
    INVALID_PARAMETERS,
    NOT_AUTHORIZED,
}

/// Event subscription state.
#[allow(clippy::upper_case_acronyms, missing_docs)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[repr(u8)]
pub enum SubscriptionState {
    #[default]
    REQUESTED,
    SUBSCRIBED,
    PENDING,
    REJECTED,
    EXPIRED,
}

/// Event subscription information.
#[allow(missing_docs)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EventSubscription {
    pub service_id: u16,
    pub instance_id: u16,
    pub event_id: u16,
    pub eventgroup_id: u16,
    pub state: SubscriptionState,
    pub reliability: Reliability,
    pub notification_type: NotificationType,
    /// For periodic events.
    pub cycle_time: Duration,
    pub last_notification: Instant,
}

impl EventSubscription {
    /// A requested subscription, last notified now.
    pub fn new(svc_id: u16, inst_id: u16, evt_id: u16, eg_id: u16) -> Self {
        Self {
            service_id: svc_id,
            instance_id: inst_id,
            event_id: evt_id,
            eventgroup_id: eg_id,
            state: SubscriptionState::REQUESTED,
            reliability: Reliability::UNKNOWN,
            notification_type: NotificationType::UNKNOWN,
            cycle_time: Duration::ZERO,
            last_notification: steady_now(),
        }
    }
}

impl Default for EventSubscription {
    fn default() -> Self {
        Self::new(0, 0, 0, 0)
    }
}

/// Event notification data.
#[allow(missing_docs)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EventNotification {
    pub service_id: u16,
    pub instance_id: u16,
    pub event_id: u16,
    pub client_id: u16,
    pub session_id: u16,
    pub event_data: ByteBuffer,
    pub timestamp: Instant,
    /// Message Type of a field getter/setter response. Event notifications leave the
    /// default (NOTIFICATION).
    pub message_type: MessageType,
    /// Return Code of a field getter/setter response. Event notifications leave the
    /// default (E_OK).
    pub return_code: ReturnCode,
    pub interface_version: u8,
}

impl EventNotification {
    /// A notification with no data, stamped now.
    pub fn new(svc_id: u16, inst_id: u16, evt_id: u16) -> Self {
        Self {
            service_id: svc_id,
            instance_id: inst_id,
            event_id: evt_id,
            client_id: 0,
            session_id: 0,
            event_data: ByteBuffer::new(),
            timestamp: steady_now(),
            message_type: MessageType::NOTIFICATION,
            return_code: ReturnCode::E_OK,
            interface_version: 0x01,
        }
    }
}

impl Default for EventNotification {
    fn default() -> Self {
        Self::new(0, 0, 0)
    }
}

/// Event configuration.
#[allow(missing_docs)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EventConfig {
    pub event_id: u16,
    pub eventgroup_id: u16,
    pub reliability: Reliability,
    pub notification_type: NotificationType,
    /// Default 1 second.
    pub cycle_time: Duration,
    /// true for fields, false for events.
    pub is_field: bool,
    // Field accessors. Ignored unless is_field is true. A field needs at least one of
    // getter, setter, or notifier. has_notifier defaults to true so an existing
    // is_field registration keeps event_id as the notifier event id.
    pub has_getter: bool,
    pub getter_method_id: u16,
    pub has_setter: bool,
    pub setter_method_id: u16,
    pub has_notifier: bool,
    pub event_name: String,
}

impl Default for EventConfig {
    fn default() -> Self {
        Self {
            event_id: 0,
            eventgroup_id: 0,
            reliability: Reliability::UNKNOWN,
            notification_type: NotificationType::UNKNOWN,
            cycle_time: Duration::from_millis(1000),
            is_field: false,
            has_getter: false,
            getter_method_id: 0,
            has_setter: false,
            setter_method_id: 0,
            has_notifier: true,
            event_name: String::new(),
        }
    }
}

/// Eventgroup multicast threshold.
///
/// Threshold 0 unicasts each subscriber. Threshold 1 multicasts only. Above 1, unicast
/// while the active subscriber count is below this value and send one multicast
/// datagram at and above it.
#[allow(missing_docs)]
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct EventgroupConfig {
    pub eventgroup_id: u16,
    pub multicast_threshold: u16,
    pub multicast_address: String,
    pub multicast_port: u16,
}

/// Application decision for one field setter request.
///
/// ACCEPTED stores the accepted value, which may differ from the requested bytes.
/// REJECTED leaves the stored value unchanged.
#[allow(clippy::upper_case_acronyms, missing_docs)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum FieldSetOutcome {
    ACCEPTED,
    REJECTED,
}

/// Optional setter adaptation hook.
///
/// Called without the publisher lock, with the setter method id, the requested value
/// and the value to store when the outcome is ACCEPTED.
pub type FieldSetter =
    Arc<dyn Fn(u16, &ByteBuffer, &mut ByteBuffer) -> FieldSetOutcome + Send + Sync>;

/// Event filter for selective notifications.
///
/// Filter metadata is currently stored but not evaluated during event delivery.
#[allow(missing_docs)]
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct EventFilter {
    pub event_id: u16,
    pub filter_data: ByteBuffer,
}

/// Called with each event notification received.
pub type EventNotificationCallback = Arc<dyn Fn(&EventNotification) + Send + Sync>;

/// Called with an event id and the state its subscription moved to.
pub type SubscriptionStatusCallback = Arc<dyn Fn(u16, SubscriptionState) + Send + Sync>;

/// Event publication policies.
#[allow(non_camel_case_types, clippy::upper_case_acronyms)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum PublicationPolicy {
    /// Publish immediately when value changes.
    IMMEDIATE,
    /// Publish at regular intervals.
    CYCLIC,
    /// Publish only when requested.
    ON_REQUEST,
    /// Publish when triggered by external event.
    TRIGGERED,
}
