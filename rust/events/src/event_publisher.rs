// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0
//
// Ported from include/events/event_publisher.h and src/events/event_publisher.cpp,
// Copyright (c) 2025 Vinicius Tadeu Zein.

//! The event publisher, ported from `events/event_publisher.h` and
//! `src/events/event_publisher.cpp`.
//!
//! The C++ bounds its tables only in the static backend. This port follows the dynamic
//! backend, so the checks for a full table are absent, and with them the code that
//! puts a field back when its replacement does not fit.

use alloc::collections::BTreeMap;
use alloc::sync::Arc;
use core::sync::atomic::{AtomicBool, AtomicU16, Ordering};
use core::time::Duration;

use opensomeip_common::Result;
use opensomeip_platform::buffer_pool::ByteBuffer;
use opensomeip_platform::containers::{String, Vector};
use opensomeip_platform::thread::{Locked, Thread, this_thread};
use opensomeip_platform::time::{Instant, steady_now};
use opensomeip_someip::{Message, MessageId, MessagePtr, MessageType, RequestId, ReturnCode};
use opensomeip_transport::{
    Endpoint, ITransportListener, ITransportListenerPtr, ITransportPtr, MessageRejectionHandler,
    MessageRejectionInfo, TransportProtocol, TransportSession,
};

use crate::event_types::{
    EventConfig, EventFilter, EventgroupConfig, FieldSetOutcome, FieldSetter, NotificationType,
};

const TTL_INFINITE: u32 = 0xFF_FFFF;

/// Statistics about event publications.
#[allow(missing_docs)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Statistics {
    pub events_registered: u32,
    pub notifications_sent: u32,
    pub subscriptions_active: u32,
    pub subscriptions_rejected: u32,
    pub average_publish_time: Duration,
}

/// SOME/IP Event Publisher.
///
/// This interface allows services to publish events and field notifications to
/// subscribed clients using the SOME/IP event mechanism.
pub struct EventPublisher {
    inner: Arc<EventPublisherImpl>,
}

impl EventPublisher {
    /// A publisher with a UDP transport of its own, bound to an ephemeral port.
    ///
    /// `interface_version` is the service major version stamped on success responses
    /// (0x01 in the C++ default). A request with a different version receives
    /// E_WRONG_INTERFACE_VERSION.
    pub fn new(service_id: u16, instance_id: u16, interface_version: u8) -> Self {
        let transport_session =
            TransportSession::new(&Endpoint::new(b"0.0.0.0", 0)).expect("0.0.0.0 is valid");
        Self::build(service_id, instance_id, transport_session, interface_version)
    }

    /// Borrow an exclusive, stopped transport instead of creating UDP.
    ///
    /// The publisher manages start/stop. Local binding and transport configuration
    /// belong to the supplied backend.
    pub fn with_transport(
        service_id: u16,
        instance_id: u16,
        transport: ITransportPtr,
        interface_version: u8,
    ) -> Self {
        let transport_session = TransportSession::borrowed(transport);
        Self::build(service_id, instance_id, transport_session, interface_version)
    }

    fn build(
        service_id: u16,
        instance_id: u16,
        transport_session: TransportSession,
        interface_version: u8,
    ) -> Self {
        Self {
            inner: Arc::new(EventPublisherImpl {
                service_id,
                instance_id,
                interface_version,
                transport_session,
                events: Locked::new(Events { next_field_generation: 1, ..Events::default() }),
                subscriptions: Locked::new(Subscriptions {
                    default_client_address: b"0.0.0.0".to_vec(),
                    default_client_port: 0,
                    by_eventgroup: BTreeMap::new(),
                }),
                publish_timer_thread: Locked::new(Thread::new()),
                next_session_id: AtomicU16::new(1),
                running: AtomicBool::new(false),
                rejection_handler: Locked::new(None),
            }),
        }
    }

    /// Initialize the event publisher. Returns true on success, false on failure.
    pub fn initialize(&self) -> bool {
        let inner = &self.inner;
        if inner.running() {
            return true;
        }

        let listener: ITransportListenerPtr = inner.clone();
        if inner.transport_session.start(listener) != Result::SUCCESS {
            return false;
        }

        inner.running.store(true, Ordering::Release);
        EventPublisherImpl::start_publish_timer(inner);
        true
    }

    /// Shutdown the event publisher.
    pub fn shutdown(&self) {
        self.inner.shutdown();
    }

    /// Result of the last transport start/stop (including failed-start cleanup):
    /// `SUCCESS` initially, otherwise the last lifecycle outcome; not a receive error.
    pub fn get_transport_result(&self) -> Result {
        self.inner.transport_session.result()
    }

    /// Register an event for publication. Returns true if registered successfully,
    /// false on error.
    ///
    /// A field with no getter, no setter, and no notifier is rejected. Registering the
    /// same field notifier again replaces the previous accessor ids and keeps the
    /// stored value. A notifier field and a notifier-less field cannot share an id.
    ///
    /// Implements REQ_MSG_126, REQ_MSG_125_E01.
    pub fn register_event(&self, config: &EventConfig) -> bool {
        if config.is_field && uses_reserved_method_id(config) {
            return false;
        }

        let mut events = self.inner.events.lock();
        // Notifier fields are stored by event id. Notifier-less fields are stored by
        // getter id, or setter id when there is no getter. Those keys share one map, so
        // a different kind must not replace the other. update_event_config still
        // retargets the field the caller named.
        if config.is_field
            && field_has_accessor(config)
            && let Some(existing) = events.fields.get(&field_storage_key(config))
            && existing.has_notifier != config.has_notifier
        {
            return false;
        }
        events.register_event(config)
    }

    /// Unregister an event. Returns true if unregistered, false if not found.
    pub fn unregister_event(&self, event_id: u16) -> bool {
        let mut events = self.inner.events.lock();
        let mut removed = false;
        if let Some(binding) = events.find_field(event_id) {
            if binding.has_notifier {
                events.registered.remove(&binding.notifier_event_id);
            }
            events.field_values.remove(&binding.key);
            events.unbind_field(binding.key);
            removed = true;
        }
        if events.registered.remove(&event_id).is_some() {
            events.field_values.remove(&event_id);
            removed = true;
        }
        removed
    }

    /// Update the configuration of the registered event `event_id`.
    ///
    /// Returns true if updated; false if that event is not registered, the new field
    /// has no accessor, or a new accessor id belongs to another field. Turning a field
    /// notifier off removes `event_id` and keeps the stored value on the new getter or
    /// setter.
    pub fn update_event_config(&self, event_id: u16, config: &EventConfig) -> bool {
        if config.is_field && uses_reserved_method_id(config) {
            return false;
        }

        let mut events = self.inner.events.lock();
        if !events.registered.contains_key(&event_id) {
            return false;
        }
        if config.is_field && !field_has_accessor(config) {
            return false;
        }
        let selected = events.find_field(event_id).filter(|binding| binding.key == event_id);
        if !config.is_field {
            if let Some(binding) = selected {
                events.field_values.remove(&binding.key);
                events.unbind_field(binding.key);
            }
            events.registered.insert(event_id, config.clone());
            return true;
        }
        if config.has_notifier && config.event_id != event_id {
            return false;
        }
        match selected {
            Some(selected) if field_storage_key(config) != selected.key => {
                events.retarget_field(&selected, config)
            }
            _ => events.register_event(config),
        }
    }

    /// Configure the multicast threshold for an eventgroup.
    ///
    /// Threshold 0 unicasts to each subscriber. Threshold 1 sends one multicast
    /// datagram and no unicast copy. A threshold above 1 unicasts while the active
    /// subscriber count is below it and multicasts at and above it. The multicast
    /// address and port come from `config`. Initial field events stay unicast. The
    /// library does not copy the datagram into other local processes.
    ///
    /// An unconfigured eventgroup stays at threshold 0. Returns false when a non-zero
    /// threshold has no IPv4 multicast address or the port is 0.
    ///
    /// Implements REQ_TRANSPORT_012.
    pub fn configure_eventgroup(&self, config: &EventgroupConfig) -> bool {
        if config.multicast_threshold > 0 && !multicast_endpoint_ready(config) {
            return false;
        }
        self.inner.events.lock().eventgroups.insert(config.eventgroup_id, config.clone());
        true
    }

    /// Publish an event notification. Returns true if published successfully, false on
    /// error.
    pub fn publish_event(&self, event_id: u16, data: &[u8]) -> bool {
        self.inner.publish_event(event_id, data, true)
    }

    /// Publish a field notification (immediate update). Returns true if published
    /// successfully, false on error.
    ///
    /// Implements REQ_MSG_125.
    pub fn publish_field(&self, event_id: u16, data: &[u8]) -> bool {
        let found = {
            let mut events = self.inner.events.lock();
            events.find_field(event_id).inspect(|binding| {
                events.field_values.insert(binding.key, data.to_vec());
            })
        };
        match found {
            Some(binding) => {
                if binding.has_notifier {
                    self.inner.notify_field(binding.key);
                }
                true
            }
            None => self.inner.publish_event(event_id, data, true),
        }
    }

    /// Local UDP endpoint. The port is assigned after initialize when bound to 0.
    pub fn get_local_endpoint(&self) -> Endpoint {
        self.inner.transport_session.get().get_local_endpoint()
    }

    /// Adapt or reject an incoming field setter request; `None` for no hook.
    ///
    /// When unset, the requested bytes are stored unchanged and the response payload is
    /// that value (Message Type 0x80, Return Code E_OK). ACCEPTED stores the accepted
    /// value (which may differ from the request). REJECTED leaves the stored value
    /// unchanged and answers with Message Type ERROR, Return Code E_NOT_OK, and the
    /// current value. The hook is not called while the publisher lock is held.
    pub fn set_field_setter(&self, setter: Option<FieldSetter>) {
        // The previous hook is dropped with the lock released.
        let _previous = core::mem::replace(&mut self.inner.events.lock().field_setter, setter);
    }

    /// Set the default client endpoint for subscriptions that don't provide an explicit
    /// endpoint (e.g. from SD-discovered addresses).
    pub fn set_default_client_endpoint(&self, address: &[u8], port: u16) {
        let mut subscriptions = self.inner.subscriptions.lock();
        subscriptions.default_client_address = address.to_vec();
        subscriptions.default_client_port = port;
    }

    /// Handle event subscription request, with a subscription that never expires.
    /// Returns true if the subscription was handled, false on error.
    pub fn handle_subscription(
        &self,
        eventgroup_id: u16,
        client_id: u16,
        filters: &[EventFilter],
    ) -> bool {
        self.handle_subscription_with_ttl(eventgroup_id, client_id, TTL_INFINITE, filters)
    }

    /// Handle event subscription request with explicit TTL.
    ///
    /// Per SOME/IP-SD, the server must track subscription TTL and stop sending events
    /// once the TTL expires without renewal. `ttl_seconds` 0 = StopSubscribeEventgroup
    /// (immediate removal); 0xFFFFFF = infinite (never expires).
    pub fn handle_subscription_with_ttl(
        &self,
        eventgroup_id: u16,
        client_id: u16,
        ttl_seconds: u32,
        filters: &[EventFilter],
    ) -> bool {
        self.inner.handle_subscription(eventgroup_id, client_id, ttl_seconds, filters, None)
    }

    /// Record a subscription and optionally send cached field values.
    ///
    /// `send_initial_events == false` suppresses the initial field burst even when the
    /// client is new. `true` sends it even when the client is already subscribed. The
    /// methods without this flag keep the legacy rule: send only for a new
    /// subscription.
    ///
    /// Implements REQ_SD_331, REQ_MSG_125. Satisfies feat_req_someipsd_1194.
    pub fn handle_subscription_with_initial_events(
        &self,
        eventgroup_id: u16,
        client_id: u16,
        ttl_seconds: u32,
        filters: &[EventFilter],
        send_initial_events: bool,
    ) -> bool {
        self.inner.handle_subscription(
            eventgroup_id,
            client_id,
            ttl_seconds,
            filters,
            Some(send_initial_events),
        )
    }

    /// Handle event unsubscription. Returns true if the eventgroup has subscriptions,
    /// false if not.
    pub fn handle_unsubscription(&self, eventgroup_id: u16, client_id: u16) -> bool {
        let mut subscriptions = self.inner.subscriptions.lock();
        match subscriptions.by_eventgroup.get_mut(&eventgroup_id) {
            Some(clients) => {
                clients.retain(|info| info.client_id != client_id);
                true
            }
            None => false,
        }
    }

    /// Remove subscriptions whose TTL has expired, and return how many were removed.
    ///
    /// Called automatically from the publish timer, but may also be invoked manually
    /// for deterministic testing.
    pub fn cleanup_expired_subscriptions(&self) -> usize {
        self.inner.cleanup_expired_subscriptions()
    }

    /// Get registered events.
    pub fn get_registered_events(&self) -> Vector<u16> {
        self.inner.events.lock().registered.keys().copied().collect()
    }

    /// Get the client ids of the active subscriptions for an event group.
    pub fn get_subscriptions(&self, eventgroup_id: u16) -> Vector<u16> {
        let subscriptions = self.inner.subscriptions.lock();
        match subscriptions.by_eventgroup.get(&eventgroup_id) {
            Some(clients) => clients
                .iter()
                .filter(|client| !client.is_expired())
                .map(|client| client.client_id)
                .collect(),
            None => Vector::new(),
        }
    }

    /// Check if publisher is initialized and ready for event publication.
    pub fn is_ready(&self) -> bool {
        self.inner.running() && self.inner.transport_session.get().is_connected()
    }

    /// Observe structural rejections of incoming messages; `None` for no handler.
    ///
    /// Implements REQ_TRANSPORT_026.
    pub fn set_message_rejection_handler(&self, handler: Option<MessageRejectionHandler>) {
        let _previous = core::mem::replace(&mut *self.inner.rejection_handler.lock(), handler);
    }

    /// Get publisher statistics. As in the C++, they are not tracked yet.
    pub fn get_statistics(&self) -> Statistics {
        Statistics::default()
    }
}

impl Drop for EventPublisher {
    fn drop(&mut self) {
        self.inner.shutdown();
    }
}

#[derive(Clone, Copy, Debug, Default)]
struct FieldBinding {
    key: u16,
    has_notifier: bool,
    notifier_event_id: u16,
    has_getter: bool,
    getter_method_id: u16,
    has_setter: bool,
    setter_method_id: u16,
    registration_generation: u64,
    notify_generation: u64,
    notify_in_flight: bool,
}

struct ClientInfo {
    client_id: u16,
    endpoint: Endpoint,
    /// Stored but not evaluated, as in the C++.
    #[allow(dead_code)]
    filters: Vector<EventFilter>,
    ttl_seconds: u32,
    subscribed_at: Instant,
}

impl ClientInfo {
    fn is_expired(&self) -> bool {
        if self.ttl_seconds >= TTL_INFINITE {
            return false;
        }
        steady_now().duration_since(self.subscribed_at).as_secs() >= u64::from(self.ttl_seconds)
    }
}

const fn is_reserved_method_id(id: u16) -> bool {
    id == 0x0001 || id == 0x0002
}

fn uses_reserved_method_id(config: &EventConfig) -> bool {
    (config.has_getter && is_reserved_method_id(config.getter_method_id))
        || (config.has_setter && is_reserved_method_id(config.setter_method_id))
}

fn field_has_accessor(config: &EventConfig) -> bool {
    config.has_notifier || config.has_getter || config.has_setter
}

fn accessor_ids_distinct(config: &EventConfig) -> bool {
    !(config.has_getter && config.has_setter && config.getter_method_id == config.setter_method_id
        || config.has_notifier && config.has_getter && config.event_id == config.getter_method_id
        || config.has_notifier && config.has_setter && config.event_id == config.setter_method_id)
}

fn field_storage_key(config: &EventConfig) -> u16 {
    if config.has_notifier {
        config.event_id
    } else if config.has_getter {
        config.getter_method_id
    } else {
        config.setter_method_id
    }
}

fn multicast_selected(threshold: u16, active_subscribers: usize) -> bool {
    threshold != 0 && active_subscribers >= usize::from(threshold)
}

fn multicast_endpoint(config: &EventgroupConfig) -> Endpoint {
    Endpoint::with_protocol(
        &config.multicast_address,
        config.multicast_port,
        TransportProtocol::MULTICAST_UDP,
    )
}

fn multicast_endpoint_ready(config: &EventgroupConfig) -> bool {
    !config.multicast_address.is_empty()
        && config.multicast_port != 0
        && multicast_endpoint(config).is_multicast()
}

/// What `events_mutex_` guards in the C++.
#[derive(Default)]
struct Events {
    registered: BTreeMap<u16, EventConfig>,
    eventgroups: BTreeMap<u16, EventgroupConfig>,
    field_values: BTreeMap<u16, ByteBuffer>,
    fields: BTreeMap<u16, FieldBinding>,
    getter_index: BTreeMap<u16, u16>,
    setter_index: BTreeMap<u16, u16>,
    field_setter: Option<FieldSetter>,
    next_field_generation: u64,
    last_publish_times: BTreeMap<u16, Instant>,
}

impl Events {
    /// Whether an event, a field or an accessor has this id, other than those of the
    /// field stored under `ignore`.
    fn id_in_use(&self, id: u16, ignore: Option<u16>) -> bool {
        let taken_by = |owner: Option<u16>| owner.is_some_and(|owner| ignore != Some(owner));
        taken_by(self.fields.contains_key(&id).then_some(id))
            || taken_by(self.getter_index.get(&id).copied())
            || taken_by(self.setter_index.get(&id).copied())
            || taken_by(self.registered.contains_key(&id).then_some(id))
    }

    fn accessors_available(&self, config: &EventConfig, ignore: Option<u16>) -> bool {
        accessor_ids_distinct(config)
            && !(config.has_notifier && self.id_in_use(config.event_id, ignore))
            && !(config.has_getter && self.id_in_use(config.getter_method_id, ignore))
            && !(config.has_setter && self.id_in_use(config.setter_method_id, ignore))
    }

    fn unbind_field(&mut self, key: u16) {
        let Some(binding) = self.fields.remove(&key) else {
            return;
        };
        if binding.has_getter {
            self.getter_index.remove(&binding.getter_method_id);
        }
        if binding.has_setter {
            self.setter_index.remove(&binding.setter_method_id);
        }
    }

    fn bind_field(&mut self, config: &EventConfig) {
        let key = field_storage_key(config);
        let binding = FieldBinding {
            key,
            has_notifier: config.has_notifier,
            notifier_event_id: config.event_id,
            has_getter: config.has_getter,
            getter_method_id: config.getter_method_id,
            has_setter: config.has_setter,
            setter_method_id: config.setter_method_id,
            registration_generation: self.next_field_generation,
            notify_generation: 0,
            notify_in_flight: false,
        };
        self.next_field_generation += 1;
        self.fields.insert(key, binding);
        if config.has_getter {
            self.getter_index.insert(config.getter_method_id, key);
        }
        if config.has_setter {
            self.setter_index.insert(config.setter_method_id, key);
        }
    }

    /// The field stored under this id, or whose getter or setter has it.
    fn find_field(&self, id: u16) -> Option<FieldBinding> {
        let by_index = |index: &BTreeMap<u16, u16>| {
            index.get(&id).and_then(|key| self.fields.get(key)).copied()
        };
        self.fields
            .get(&id)
            .copied()
            .or_else(|| by_index(&self.getter_index))
            .or_else(|| by_index(&self.setter_index))
    }

    /// The field with this setter, if it is still the one registered.
    fn find_setter_field(&self, method_id: u16) -> Option<FieldBinding> {
        self.find_field(method_id)
            .filter(|binding| binding.has_setter && binding.setter_method_id == method_id)
    }

    /// Replaces the field `selected` by `config`, which is stored under another key,
    /// and keeps its value.
    fn retarget_field(&mut self, selected: &FieldBinding, config: &EventConfig) -> bool {
        if !self.accessors_available(config, Some(selected.key)) {
            return false;
        }
        let new_key = field_storage_key(config);
        if new_key != selected.key && self.fields.contains_key(&new_key) {
            return false;
        }

        let saved_value = self.field_values.remove(&selected.key);
        self.unbind_field(selected.key);
        if selected.has_notifier {
            self.registered.remove(&selected.notifier_event_id);
        }

        self.bind_field(config);
        if let Some(saved_value) = saved_value {
            self.field_values.insert(new_key, saved_value);
        }
        if config.has_notifier {
            self.registered.insert(config.event_id, config.clone());
        }
        true
    }

    fn register_event(&mut self, config: &EventConfig) -> bool {
        if !config.is_field {
            if self.id_in_use(config.event_id, None) {
                return false;
            }
            self.registered.insert(config.event_id, config.clone());
            return true;
        }

        if !field_has_accessor(config) {
            return false;
        }

        let new_key = field_storage_key(config);
        let mut replacing = None;
        if config.has_notifier {
            let is_field = self.fields.contains_key(&config.event_id);
            if !is_field && self.registered.get(&config.event_id).is_some_and(|e| !e.is_field) {
                return false;
            }
            if is_field {
                replacing = Some(config.event_id);
            }
        }
        if replacing.is_none() && self.fields.contains_key(&new_key) {
            replacing = Some(new_key);
        }

        if !self.accessors_available(config, replacing) {
            return false;
        }

        if let Some(old_key) = replacing {
            let saved_value = self.field_values.get(&old_key).cloned();
            if let Some(saved_binding) = self.fields.get(&old_key).copied() {
                self.unbind_field(old_key);
                if saved_binding.has_notifier {
                    self.registered.remove(&saved_binding.notifier_event_id);
                }
            }
            if old_key != new_key {
                self.field_values.remove(&old_key);
            }
            self.bind_field(config);
            if let Some(saved_value) = saved_value {
                self.field_values.insert(new_key, saved_value);
            }
        } else {
            self.bind_field(config);
        }
        if config.has_notifier {
            self.registered.insert(config.event_id, config.clone());
        }
        true
    }
}

/// What `subscriptions_mutex_` guards in the C++.
struct Subscriptions {
    default_client_address: String,
    default_client_port: u16,
    by_eventgroup: BTreeMap<u16, Vector<ClientInfo>>,
}

impl Subscriptions {
    fn has_subscriber(&self, eventgroup_id: u16, client_id: u16) -> bool {
        self.by_eventgroup.get(&eventgroup_id).is_some_and(|clients| {
            clients.iter().any(|info| info.client_id == client_id && !info.is_expired())
        })
    }

    fn handle_subscription(
        &mut self,
        eventgroup_id: u16,
        client_id: u16,
        client_endpoint: &Endpoint,
        ttl_seconds: u32,
        filters: &[EventFilter],
    ) -> bool {
        if ttl_seconds == 0 {
            let Some(clients) = self.by_eventgroup.get_mut(&eventgroup_id) else {
                return false;
            };
            let before = clients.len();
            clients.retain(|info| info.client_id != client_id);
            return clients.len() != before;
        }

        let client_info = ClientInfo {
            client_id,
            endpoint: client_endpoint.clone(),
            filters: filters.to_vec(),
            ttl_seconds,
            subscribed_at: steady_now(),
        };

        let clients = self.by_eventgroup.entry(eventgroup_id).or_default();
        match clients.iter_mut().find(|info| info.client_id == client_id) {
            Some(existing) => *existing = client_info,
            None => clients.push(client_info),
        }
        true
    }
}

/// Event Publisher implementation.
///
/// Implements REQ_ARCH_001, REQ_ARCH_002. Satisfies feat_req_someip_720,
/// feat_req_someip_721.
struct EventPublisherImpl {
    service_id: u16,
    #[allow(dead_code)]
    instance_id: u16,
    interface_version: u8,
    transport_session: TransportSession,
    events: Locked<Events>,
    subscriptions: Locked<Subscriptions>,
    publish_timer_thread: Locked<Thread>,
    next_session_id: AtomicU16,
    running: AtomicBool,
    rejection_handler: Locked<Option<MessageRejectionHandler>>,
}

impl EventPublisherImpl {
    fn running(&self) -> bool {
        self.running.load(Ordering::Acquire)
    }

    fn shutdown(&self) {
        if !self.running() {
            self.transport_session.stop();
            return;
        }

        self.running.store(false, Ordering::Release);
        self.publish_timer_thread.lock().join();
        self.transport_session.stop();

        // The setter hook is dropped with the lock released.
        let _previous_setter = {
            let mut events = self.events.lock();
            events.registered.clear();
            events.field_values.clear();
            events.eventgroups.clear();
            events.fields.clear();
            events.getter_index.clear();
            events.setter_index.clear();
            events.field_setter.take()
        };

        self.subscriptions.lock().by_eventgroup.clear();
    }

    /// Implements REQ_MSG_110, REQ_MSG_110_E01, REQ_MSG_119, REQ_MSG_121A,
    /// REQ_MSG_121B, REQ_MSG_121C, REQ_MSG_121_E01, REQ_MSG_121_E02, REQ_MSG_141,
    /// REQ_TRANSPORT_012. Satisfies feat_req_someip_813.
    fn publish_event(&self, event_id: u16, data: &[u8], store_field_value: bool) -> bool {
        if !self.running() {
            return false;
        }

        let (eventgroup_id, group) = {
            let mut events = self.events.lock();
            let Some(event) = events.registered.get(&event_id) else {
                return false;
            };
            let eventgroup_id = event.eventgroup_id;
            // A caller that already stored the value must not write it again.
            // Otherwise a newer publish_field lands, then this send puts the older
            // bytes back and the next getter returns the stale value.
            if store_field_value && event.is_field {
                events.field_values.insert(event_id, data.to_vec());
            }
            (eventgroup_id, events.eventgroups.get(&eventgroup_id).cloned().unwrap_or_default())
        };

        let session_id = self.next_session_id.fetch_add(1, Ordering::SeqCst);

        let targets: Vector<Endpoint> = {
            let subscriptions = self.subscriptions.lock();
            subscriptions
                .by_eventgroup
                .get(&eventgroup_id)
                .into_iter()
                .flatten()
                .filter(|client_info| !client_info.is_expired())
                .map(|client_info| client_info.endpoint.clone())
                .collect()
        };

        if multicast_selected(group.multicast_threshold, targets.len()) {
            if !multicast_endpoint_ready(&group) {
                return false;
            }
            return self.send_event_notification(
                event_id,
                session_id,
                data,
                &multicast_endpoint(&group),
            ) == Result::SUCCESS;
        }

        for ep in &targets {
            let _ = self.send_event_notification(event_id, session_id, data, ep);
        }

        true
    }

    /// `send_initial_events` of `None` is the legacy rule: send the cached field values
    /// only for a new subscription.
    fn handle_subscription(
        &self,
        eventgroup_id: u16,
        client_id: u16,
        ttl_seconds: u32,
        filters: &[EventFilter],
        send_initial_events: Option<bool>,
    ) -> bool {
        let (dest, is_new, ok) = {
            let mut subscriptions = self.subscriptions.lock();
            if subscriptions.default_client_port == 0 {
                return false;
            }
            let dest = Endpoint::new(
                &subscriptions.default_client_address,
                subscriptions.default_client_port,
            );
            let is_new = !subscriptions.has_subscriber(eventgroup_id, client_id);
            let ok = subscriptions.handle_subscription(
                eventgroup_id,
                client_id,
                &dest,
                ttl_seconds,
                filters,
            );
            (dest, is_new, ok)
        };
        if ok && send_initial_events.unwrap_or(is_new) && ttl_seconds > 0 {
            self.send_initial_fields(eventgroup_id, &dest);
        }
        ok
    }

    /// Initial field events stay unicast to the subscriber that just joined.
    ///
    /// Implements REQ_TRANSPORT_011, REQ_TRANSPORT_012. Satisfies
    /// feat_req_someip_813.
    fn send_initial_fields(&self, eventgroup_id: u16, dest: &Endpoint) {
        if !self.running() {
            return;
        }
        let pending: Vector<(u16, ByteBuffer)> = {
            let events = self.events.lock();
            events
                .registered
                .values()
                .filter(|config| config.is_field && config.eventgroup_id == eventgroup_id)
                .filter_map(|config| {
                    let value = events.field_values.get(&config.event_id)?;
                    Some((config.event_id, value.clone()))
                })
                .collect()
        };
        for (event_id, payload) in pending {
            let session_id = self.next_session_id.fetch_add(1, Ordering::SeqCst);
            let _ = self.send_event_notification(event_id, session_id, &payload, dest);
        }
    }

    fn cleanup_expired_subscriptions(&self) -> usize {
        let mut subscriptions = self.subscriptions.lock();
        let mut removed = 0;
        for clients in subscriptions.by_eventgroup.values_mut() {
            let before = clients.len();
            clients.retain(|info| !info.is_expired());
            removed += before - clients.len();
        }
        removed
    }

    fn start_publish_timer(this: &Arc<Self>) {
        let mut publish_timer_thread = this.publish_timer_thread.lock();
        if publish_timer_thread.joinable() {
            return;
        }
        let publisher = Arc::clone(this);
        *publish_timer_thread = Thread::spawn(move || {
            let mut tick_count = 0_u32;
            while publisher.running() {
                this_thread::sleep_for(Duration::from_millis(100)); // 100ms check
                if !publisher.running() {
                    break;
                }

                publisher.publish_cyclic_events();

                tick_count += 1;
                if tick_count >= 10 {
                    tick_count = 0;
                    publisher.cleanup_expired_subscriptions();
                }
            }
        });
    }

    fn publish_cyclic_events(&self) {
        let events_to_publish: Vector<u16> = {
            let mut guard = self.events.lock();
            let events = &mut *guard;
            let now = steady_now();
            let mut due = Vector::new();
            for config in events.registered.values() {
                if config.notification_type != NotificationType::PERIODIC
                    || config.cycle_time.is_zero()
                {
                    continue;
                }
                // An event never published is due: the C++ measures from the clock's
                // epoch.
                let is_due = events.last_publish_times.get(&config.event_id).is_none_or(|last| {
                    Duration::from_millis(now.duration_since(*last).as_millis() as u64)
                        >= config.cycle_time
                });
                if is_due {
                    due.push(config.event_id);
                    events.last_publish_times.insert(config.event_id, now);
                }
            }
            due
        };

        for eid in events_to_publish {
            let payload = {
                let events = self.events.lock();
                if events.registered.get(&eid).is_some_and(|event| event.is_field) {
                    // A field with no value yet is skipped.
                    events.field_values.get(&eid).cloned()
                } else {
                    Some(ByteBuffer::new())
                }
            };
            if let Some(payload) = payload {
                self.publish_event(eid, &payload, false);
            }
        }
    }

    fn send_event_notification(
        &self,
        event_id: u16,
        session_id: u16,
        event_data: &[u8],
        client_endpoint: &Endpoint,
    ) -> Result {
        // Create SOME/IP message for event notification
        let mut someip_message = Message::with_ids(
            MessageId::new(self.service_id, event_id),
            RequestId::new(0, session_id),
            MessageType::NOTIFICATION,
            ReturnCode::E_OK,
        );
        someip_message.set_payload_from(event_data);
        self.transport_session.get().send_message(&someip_message, client_endpoint)
    }

    fn send_field_result(
        &self,
        request: &Message,
        sender: &Endpoint,
        message_type: MessageType,
        code: ReturnCode,
        payload: ByteBuffer,
        stamp_configured_version: bool,
    ) {
        let mut response = Message::with_ids(
            MessageId::new(request.get_service_id(), request.get_method_id()),
            request.get_request_id(),
            message_type,
            code,
        );
        response.set_interface_version(if stamp_configured_version {
            self.interface_version
        } else {
            request.get_interface_version()
        });
        response.set_payload(payload);
        let _ = self.transport_session.get().send_message(&response, sender);
    }

    fn send_field_error(&self, request: &Message, sender: &Endpoint, code: ReturnCode) {
        self.send_field_result(request, sender, MessageType::ERROR, code, ByteBuffer::new(), false);
    }

    /// Sends the field's value to its subscribers, and again for as long as the value
    /// was published anew while a send was under way. One caller at a time sends.
    fn notify_field(&self, field_key: u16) {
        let (mut payload, notifier_id, mut sent_gen, reg_gen) = {
            let mut guard = self.events.lock();
            let events = &mut *guard;
            let Some(binding) = events.fields.get_mut(&field_key).filter(|b| b.has_notifier) else {
                return;
            };
            binding.notify_generation += 1;
            if binding.notify_in_flight {
                return;
            }
            let Some(value) = events.field_values.get(&field_key) else {
                return;
            };
            binding.notify_in_flight = true;
            (
                value.clone(),
                binding.notifier_event_id,
                binding.notify_generation,
                binding.registration_generation,
            )
        };

        loop {
            self.publish_event(notifier_id, &payload, false);
            let mut guard = self.events.lock();
            let events = &mut *guard;
            let Some(binding) = events.fields.get_mut(&field_key).filter(|b| b.has_notifier) else {
                return;
            };
            if binding.registration_generation != reg_gen {
                return;
            }
            if binding.notify_generation == sent_gen {
                binding.notify_in_flight = false;
                return;
            }
            let Some(value) = events.field_values.get(&field_key) else {
                binding.notify_in_flight = false;
                return;
            };
            payload = value.clone();
            sent_gen = binding.notify_generation;
        }
    }

    /// Implements REQ_MSG_123, REQ_MSG_123_E01, REQ_MSG_124, REQ_MSG_124_E01.
    fn handle_field_request(&self, message: &Message, sender: &Endpoint) {
        if message.get_service_id() != self.service_id {
            return;
        }
        if message.get_message_type() != MessageType::REQUEST {
            return;
        }
        let method_id = message.get_method_id();
        if is_reserved_method_id(method_id) {
            return;
        }

        // The field this method reads (`Ok`) or writes (`Err`), with its value.
        let (binding, is_getter, current, setter) = {
            let events = self.events.lock();
            let found =
                match (events.getter_index.get(&method_id), events.setter_index.get(&method_id)) {
                    (Some(key), _) => events.fields.get(key).map(|binding| (*binding, true)),
                    (None, Some(key)) => events.fields.get(key).map(|binding| (*binding, false)),
                    (None, None) => None,
                };
            match found {
                Some((binding, is_getter)) => (
                    binding,
                    is_getter,
                    events.field_values.get(&binding.key).cloned(),
                    events.field_setter.clone(),
                ),
                None => {
                    drop(events);
                    self.send_field_error(message, sender, ReturnCode::E_UNKNOWN_METHOD);
                    return;
                }
            }
        };

        if message.get_interface_version() != self.interface_version {
            self.send_field_error(message, sender, ReturnCode::E_WRONG_INTERFACE_VERSION);
            return;
        }

        if is_getter {
            if !message.get_payload().is_empty() {
                self.send_field_error(message, sender, ReturnCode::E_MALFORMED_MESSAGE);
                return;
            }
            match current {
                Some(current) => self.send_field_result(
                    message,
                    sender,
                    MessageType::RESPONSE,
                    ReturnCode::E_OK,
                    current,
                    true,
                ),
                None => self.send_field_error(message, sender, ReturnCode::E_NOT_OK),
            }
            return;
        }

        // Check the setter is still registered before calling the setter hook.
        if self.events.lock().find_setter_field(method_id).is_none() {
            self.send_field_error(message, sender, ReturnCode::E_UNKNOWN_METHOD);
            return;
        }

        let mut accepted = message.get_payload().clone();
        let outcome = match setter {
            Some(setter) => setter(method_id, message.get_payload(), &mut accepted),
            None => FieldSetOutcome::ACCEPTED,
        };

        if outcome == FieldSetOutcome::REJECTED {
            let latest = self.events.lock().field_values.get(&binding.key).cloned();
            self.send_field_result(
                message,
                sender,
                MessageType::ERROR,
                ReturnCode::E_NOT_OK,
                latest.unwrap_or_default(),
                false,
            );
            return;
        }

        // The field, if it is still the registration the request was checked against,
        // and whether the value changed.
        let stored = {
            let mut events = self.events.lock();
            events
                .find_setter_field(method_id)
                .filter(|latest| latest.registration_generation == binding.registration_generation)
                .map(|latest| {
                    let previous = events.field_values.insert(latest.key, accepted.clone());
                    (latest, previous.as_ref() != Some(&accepted))
                })
        };

        let Some((latest_binding, changed)) = stored else {
            self.send_field_error(message, sender, ReturnCode::E_NOT_OK);
            return;
        };

        self.send_field_result(
            message,
            sender,
            MessageType::RESPONSE,
            ReturnCode::E_OK,
            accepted,
            true,
        );

        if latest_binding.has_notifier && changed {
            self.notify_field(latest_binding.key);
        }
    }
}

impl ITransportListener for EventPublisherImpl {
    fn on_message_received(&self, message: MessagePtr, sender: &Endpoint) {
        self.handle_field_request(&message, sender);
    }

    fn on_connection_lost(&self, endpoint: &Endpoint) {
        // Handle client disconnection
        let mut subscriptions = self.subscriptions.lock();
        for clients in subscriptions.by_eventgroup.values_mut() {
            clients.retain(|info| info.endpoint != *endpoint);
        }
    }

    fn on_connection_established(&self, _endpoint: &Endpoint) {
        // Handle new client connections
    }

    fn on_error(&self, _error: Result) {
        // Handle transport errors
    }

    /// Implements REQ_TRANSPORT_026.
    fn on_message_rejected(&self, info: &MessageRejectionInfo) {
        let handler = self.rejection_handler.lock().clone();
        if let Some(handler) = handler {
            handler(info);
        }
    }
}
