// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0
//
// Ported from include/events/event_subscriber.h, src/events/event_subscriber.cpp and
// src/common/callback_storage.h, Copyright (c) 2025 Vinicius Tadeu Zein.

//! The event subscriber, ported from `events/event_subscriber.h` and
//! `src/events/event_subscriber.cpp`.
//!
//! The C++ bounds its tables, and the number of expired field requests it completes in
//! one pass, only in the static backend. This port follows the dynamic backend: no
//! table is full, and one pass completes every expired request.
//!
//! The C++ keys its tables by text built from the ids. The keys here are the ids.

use alloc::collections::BTreeMap;
use alloc::sync::Arc;
use core::sync::atomic::{AtomicBool, Ordering};
use core::time::Duration;

use opensomeip_common::Result;
use opensomeip_platform::containers::{String, Vector};
use opensomeip_platform::thread::{ConditionVariable, Locked, ThreadId, this_thread};
use opensomeip_platform::time::{Instant, steady_now};
use opensomeip_someip::{Message, MessageId, MessagePtr, MessageType, RequestId, ReturnCode};
use opensomeip_transport::{
    Endpoint, ITransportListener, ITransportListenerPtr, ITransportPtr, MessageRejectionHandler,
    MessageRejectionInfo, TransportSession,
};

use crate::event_types::{
    EventFilter, EventNotification, EventNotificationCallback, EventSubscription,
    SubscriptionState, SubscriptionStatusCallback,
};

/// A pending field request expires after this long (the same default as
/// `RpcTimeout::response_timeout`).
const FIELD_REQUEST_TIMEOUT: Duration = Duration::from_secs(5);

/// Maps a service id and an instance id to the service's endpoint.
pub type EndpointResolver = Arc<dyn Fn(u16, u16) -> Endpoint + Send + Sync>;

/// Statistics about event subscriptions.
#[allow(missing_docs)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Statistics {
    pub subscriptions_active: u32,
    pub notifications_received: u32,
    pub subscription_requests_sent: u32,
    pub subscription_responses_received: u32,
    pub average_response_time: Duration,
}

/// SOME/IP Event Subscriber.
///
/// This interface allows clients to subscribe to events and field notifications from
/// services and receive notifications when events occur.
pub struct EventSubscriber {
    inner: Arc<EventSubscriberImpl>,
}

impl EventSubscriber {
    /// A subscriber with a UDP transport of its own, bound to an ephemeral port.
    pub fn new(client_id: u16) -> Self {
        let transport_session =
            TransportSession::new(&Endpoint::new(b"0.0.0.0", 0)).expect("0.0.0.0 is valid");
        Self::build(client_id, transport_session)
    }

    /// Borrow an exclusive, stopped transport instead of creating UDP.
    ///
    /// The subscriber manages start/stop. Local binding and transport configuration
    /// belong to the supplied backend.
    pub fn with_transport(client_id: u16, transport: ITransportPtr) -> Self {
        Self::build(client_id, TransportSession::borrowed(transport))
    }

    fn build(client_id: u16, transport_session: TransportSession) -> Self {
        Self {
            inner: Arc::new(EventSubscriberImpl {
                client_id,
                transport_session,
                subscriptions: Locked::new(Subscriptions {
                    default_service_address: b"0.0.0.0".to_vec(),
                    default_service_port: 0,
                    endpoint_resolver: None,
                    by_key: BTreeMap::new(),
                }),
                fields: Locked::new(Fields {
                    requests: BTreeMap::new(),
                    next_ticket: 1,
                    next_session_id: 1,
                }),
                unsubscribe: Locked::new(()),
                dispatch: Locked::new(Dispatch::default()),
                dispatch_drained: ConditionVariable::new(),
                running: AtomicBool::new(false),
                rejection_handler: Locked::new(None),
            }),
        }
    }

    /// Initialize the event subscriber. Returns true on success, false on failure.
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
        true
    }

    /// Shutdown the event subscriber.
    ///
    /// Must not be called from a notification or field callback: shutdown waits for
    /// callback completion.
    pub fn shutdown(&self) {
        self.inner.shutdown();
    }

    /// Result of the last transport start/stop (including failed-start cleanup):
    /// `SUCCESS` initially, otherwise the last lifecycle outcome; not a receive error.
    pub fn get_transport_result(&self) -> Result {
        self.inner.transport_session.result()
    }

    /// Set the service endpoint used when no resolver is configured.
    ///
    /// Without a resolver and without this call, `subscribe_eventgroup` and
    /// `request_field` fail before send. Port 0 is not a remote application port and
    /// does not configure a destination.
    pub fn set_default_endpoint(&self, address: &[u8], port: u16) {
        let mut subscriptions = self.inner.subscriptions.lock();
        subscriptions.default_service_address = address.to_vec();
        subscriptions.default_service_port = port;
    }

    /// Local UDP endpoint. The port is assigned after initialize when bound to 0.
    pub fn get_local_endpoint(&self) -> Endpoint {
        self.inner.transport_session.get().get_local_endpoint()
    }

    /// Set a resolver function that maps (service_id, instance_id) to an endpoint;
    /// `None` for no resolver.
    pub fn set_endpoint_resolver(&self, resolver: Option<EndpointResolver>) {
        let _previous =
            core::mem::replace(&mut self.inner.subscriptions.lock().endpoint_resolver, resolver);
    }

    /// Subscribe to an event group.
    ///
    /// `filters` is stored filter metadata; it is not enforced on received
    /// notifications.
    ///
    /// Returns `SUCCESS` when the request was sent and the subscription was published;
    /// `INVALID_ENDPOINT` when the destination is unresolved; `SUBSCRIPTION_FAILED` when
    /// another instance/eventgroup of the same service is already subscribed;
    /// `INVALID_STATE` when the subscriber is not running; otherwise the transport send
    /// result. A failed exact-key renewal leaves the previous subscription in place.
    ///
    /// Only one (instance_id, eventgroup_id) per service_id is supported by this
    /// subscriber. Wire notifications lack instance/eventgroup identity.
    ///
    /// Implements REQ_MSG_122, REQ_TRANSPORT_014, REQ_TRANSPORT_030.
    pub fn subscribe_eventgroup(
        &self,
        service_id: u16,
        instance_id: u16,
        eventgroup_id: u16,
        notification_callback: Option<EventNotificationCallback>,
        status_callback: Option<SubscriptionStatusCallback>,
        filters: &[EventFilter],
    ) -> Result {
        self.inner.subscribe_eventgroup(
            service_id,
            instance_id,
            eventgroup_id,
            notification_callback,
            status_callback,
            filters,
        )
    }

    /// Unsubscribe from an event group. Returns true if this eventgroup was subscribed.
    ///
    /// An external call always waits for the notification dispatch, if any, that is
    /// currently delivering this exact subscription, whether or not this call is the
    /// one that erased it. The wait is scoped to this subscription only. External calls
    /// serialize across this subscriber.
    ///
    /// A call made from this subscriber's own notification callback (reentrant,
    /// detected per thread) skips the wait to avoid self-deadlock.
    ///
    /// Reentrancy is detected per calling thread, not per call stack. Calling this for
    /// a subscription from a different thread that a notification callback of that same
    /// subscription is blocked on deadlocks, and is prohibited.
    pub fn unsubscribe_eventgroup(
        &self,
        service_id: u16,
        instance_id: u16,
        eventgroup_id: u16,
    ) -> bool {
        self.inner.unsubscribe_eventgroup((service_id, instance_id, eventgroup_id))
    }

    /// Read a field with a getter request/response.
    ///
    /// Sends Message Type REQUEST (0x00) to `getter_method_id` with an empty payload.
    /// The callback receives the response. `instance_id` is not present on the wire; it
    /// is reported back on the callback and selects the destination.
    ///
    /// Returns true if the request was sent, false if the remote destination is
    /// unresolved, this getter is already pending, or the send fails. A pending entry
    /// expires after 5 seconds; the next request for that key completes the old
    /// callback with E_TIMEOUT and sends the new request. Pending getters are keyed by
    /// (service_id, getter_method_id), not instance.
    ///
    /// Implements REQ_MSG_123, REQ_TRANSPORT_014.
    pub fn request_field(
        &self,
        service_id: u16,
        instance_id: u16,
        getter_method_id: u16,
        callback: Option<EventNotificationCallback>,
        interface_version: u8,
    ) -> bool {
        self.inner.send_field_request(
            service_id,
            instance_id,
            getter_method_id,
            &[],
            callback,
            interface_version,
        )
    }

    /// Write a field with a setter request/response.
    ///
    /// Sends Message Type REQUEST (0x00) to `setter_method_id` with `value` as payload.
    /// The callback receives the value the server stored, or an error return code when
    /// the server rejects the write. Returns as `request_field` does.
    ///
    /// Implements REQ_MSG_124, REQ_TRANSPORT_014.
    pub fn set_field(
        &self,
        service_id: u16,
        instance_id: u16,
        setter_method_id: u16,
        value: &[u8],
        callback: Option<EventNotificationCallback>,
        interface_version: u8,
    ) -> bool {
        self.inner.send_field_request(
            service_id,
            instance_id,
            setter_method_id,
            value,
            callback,
            interface_version,
        )
    }

    /// Cancel a pending field request.
    ///
    /// If a getter or setter request is pending for the given key, it is removed and
    /// its callback is invoked outside the lock with `ReturnCode::E_TIMEOUT` and
    /// `MessageType::ERROR`. Returns true if an entry was cancelled, false if nothing
    /// was pending.
    pub fn cancel_field(&self, service_id: u16, method_id: u16) -> bool {
        let inner = &self.inner;
        let removed = inner.fields.lock().requests.remove(&(service_id, method_id));
        let Some(request) = removed else {
            return false;
        };
        inner.fire_expired_fields(Vector::from([inner.timed_out(request)]));
        true
    }

    /// Store event filter metadata (not enforced on received notifications). Returns
    /// true if the filters were updated, false if the eventgroup is not subscribed.
    pub fn set_event_filters(
        &self,
        service_id: u16,
        instance_id: u16,
        eventgroup_id: u16,
        filters: &[EventFilter],
    ) -> bool {
        let mut subscriptions = self.inner.subscriptions.lock();
        match subscriptions.by_key.get_mut(&(service_id, instance_id, eventgroup_id)) {
            Some(sub_info) => {
                sub_info.filters = filters.to_vec();
                true
            }
            None => false,
        }
    }

    /// Get active subscriptions.
    pub fn get_active_subscriptions(&self) -> Vector<EventSubscription> {
        let subscriptions = self.inner.subscriptions.lock();
        subscriptions.by_key.values().map(|sub_info| sub_info.subscription.clone()).collect()
    }

    /// Get subscription status for an event group.
    pub fn get_subscription_status(
        &self,
        service_id: u16,
        instance_id: u16,
        eventgroup_id: u16,
    ) -> SubscriptionState {
        let subscriptions = self.inner.subscriptions.lock();
        match subscriptions.by_key.get(&(service_id, instance_id, eventgroup_id)) {
            Some(sub_info) => sub_info.subscription.state,
            None => SubscriptionState::REQUESTED,
        }
    }

    /// Check if subscriber is initialized and ready for event subscriptions.
    pub fn is_ready(&self) -> bool {
        self.inner.running() && self.inner.transport_session.get().is_connected()
    }

    /// Observe structural rejections of incoming messages; `None` for no handler.
    ///
    /// Implements REQ_TRANSPORT_026.
    pub fn set_message_rejection_handler(&self, handler: Option<MessageRejectionHandler>) {
        let _previous = core::mem::replace(&mut *self.inner.rejection_handler.lock(), handler);
    }

    /// Get subscriber statistics. As in the C++, they are not tracked yet.
    pub fn get_statistics(&self) -> Statistics {
        Statistics::default()
    }
}

impl Drop for EventSubscriber {
    fn drop(&mut self) {
        self.inner.shutdown();
    }
}

/// Service id, instance id and eventgroup id.
type SubscriptionKey = (u16, u16, u16);

/// Service id and getter or setter method id. Instance id is not in the SOME/IP header,
/// so the response is matched on service, method, and session.
type FieldKey = (u16, u16);

struct SubscriptionInfo {
    subscription: EventSubscription,
    notification_callback: Option<EventNotificationCallback>,
    /// Stored but never called, as in the C++.
    #[allow(dead_code)]
    status_callback: Option<SubscriptionStatusCallback>,
    /// Stored but not evaluated, as in the C++.
    #[allow(dead_code)]
    filters: Vector<EventFilter>,
}

/// What `subscriptions_mutex_` guards in the C++.
struct Subscriptions {
    default_service_address: String,
    default_service_port: u16,
    endpoint_resolver: Option<EndpointResolver>,
    by_key: BTreeMap<SubscriptionKey, SubscriptionInfo>,
}

impl Subscriptions {
    fn resolve_service_endpoint(&self, service_id: u16, instance_id: u16) -> Endpoint {
        if let Some(resolver) = &self.endpoint_resolver {
            return resolver(service_id, instance_id);
        }
        // No resolver and no set_default_endpoint(): unresolved. Do not substitute a
        // fixed application port or the SD port.
        if self.default_service_address == b"0.0.0.0" && self.default_service_port == 0 {
            return Endpoint::unresolved();
        }
        Endpoint::new(&self.default_service_address, self.default_service_port)
    }

    /// Whether the service has a subscription under another key.
    fn service_subscribed_elsewhere(&self, key: SubscriptionKey) -> bool {
        self.by_key.keys().any(|other| other.0 == key.0 && *other != key)
    }
}

struct FieldRequest {
    ticket: u64,
    session_id: u16,
    instance_id: u16,
    service_id: u16,
    method_id: u16,
    callback: Option<EventNotificationCallback>,
    deadline: Instant,
}

/// What `field_requests_mutex_` guards in the C++.
struct Fields {
    requests: BTreeMap<FieldKey, FieldRequest>,
    next_ticket: u64,
    next_session_id: u16,
}

/// A field request to complete with a timeout: its callback and what to call it with.
type ExpiredField = (Option<EventNotificationCallback>, EventNotification);

/// One callback being delivered.
struct ActiveDispatch {
    ticket: u64,
    thread: ThreadId,
    /// The subscription this notification matched, if any.
    matched_key: Option<SubscriptionKey>,
}

/// What `dispatch_mutex_` guards in the C++.
#[derive(Default)]
struct Dispatch {
    active: Vector<ActiveDispatch>,
    next_ticket: u64,
}

/// Marks a callback as being delivered, from its creation to its drop.
struct DispatchFrame<'a> {
    owner: &'a EventSubscriberImpl,
    ticket: u64,
}

impl<'a> DispatchFrame<'a> {
    fn new(owner: &'a EventSubscriberImpl) -> Self {
        let mut dispatch = owner.dispatch.lock();
        dispatch.next_ticket += 1;
        let ticket = dispatch.next_ticket;
        dispatch.active.push(ActiveDispatch {
            ticket,
            thread: this_thread::get_id(),
            matched_key: None,
        });
        Self { owner, ticket }
    }

    /// Record the subscription key this notification matched, if any.
    fn set_matched_key(&self, key: Option<SubscriptionKey>) {
        let mut dispatch = self.owner.dispatch.lock();
        if let Some(frame) = dispatch.active.iter_mut().find(|frame| frame.ticket == self.ticket) {
            frame.matched_key = key;
        }
    }
}

impl Drop for DispatchFrame<'_> {
    fn drop(&mut self) {
        let mut dispatch = self.owner.dispatch.lock();
        dispatch.active.retain(|frame| frame.ticket != self.ticket);
        // notify_all(): shutdown() and an external unsubscribe() can both be parked on
        // dispatch_drained at the same time; notify_one() could wake the wrong one and
        // leave the other stuck.
        self.owner.dispatch_drained.notify_all();
    }
}

/// A remote application destination has a valid address and a non-zero port.
///
/// An unresolved endpoint is invalid and must not be sent to. Port 0 is an ephemeral
/// local bind, not a remote application port.
///
/// Implements REQ_TRANSPORT_014.
fn is_resolved_remote_destination(endpoint: &Endpoint) -> bool {
    endpoint.is_valid() && endpoint.get_port() != 0
}

/// Event Subscriber implementation.
///
/// Implements REQ_ARCH_001, REQ_ARCH_002. Satisfies feat_req_someip_730,
/// feat_req_someip_731.
struct EventSubscriberImpl {
    client_id: u16,
    transport_session: TransportSession,
    subscriptions: Locked<Subscriptions>,
    fields: Locked<Fields>,
    /// One external unsubscribe at a time.
    unsubscribe: Locked<()>,
    dispatch: Locked<Dispatch>,
    dispatch_drained: ConditionVariable,
    running: AtomicBool,
    rejection_handler: Locked<Option<MessageRejectionHandler>>,
}

impl EventSubscriberImpl {
    fn running(&self) -> bool {
        self.running.load(Ordering::Acquire)
    }

    fn shutdown(&self) {
        if !self.running() {
            self.transport_session.stop();
            return;
        }

        self.running.store(false, Ordering::Release);
        // Guarantees no NEW DispatchFrame is admitted after this returns.
        self.transport_session.stop();

        // Drain any DispatchFrame still running a notification callback.
        self.dispatch
            .lock()
            .wait_pred(&self.dispatch_drained, |dispatch| dispatch.active.is_empty());
        // Hand off with any external unsubscribe_eventgroup() call: it holds the
        // unsubscribe lock for the entirety of its own wait, so acquiring (and
        // immediately releasing) it here proves none is still in flight before the
        // subscriptions and field requests are torn down.
        drop(self.unsubscribe.lock());

        // Release the entries one at a time, each dropped with the lock released, since
        // what a callback captured may take the lock again when it is dropped. This is
        // `release_entries` of `src/common/callback_storage.h`.
        while let Some(released) = { self.subscriptions.lock().by_key.pop_first() } {
            drop(released);
        }
        while let Some(released) = { self.fields.lock().requests.pop_first() } {
            drop(released);
        }
    }

    /// The message of a subscribe (method 0x0001) or unsubscribe (method 0x0002)
    /// request for an eventgroup.
    fn eventgroup_request(&self, service_id: u16, method_id: u16, eventgroup_id: u16) -> Message {
        let mut message = Message::with_ids(
            MessageId::new(service_id, method_id),
            RequestId::new(self.client_id, method_id),
            MessageType::REQUEST,
            ReturnCode::E_OK,
        );
        message.set_payload_from(&eventgroup_id.to_be_bytes());
        message
    }

    fn subscribe_eventgroup(
        &self,
        service_id: u16,
        instance_id: u16,
        eventgroup_id: u16,
        notification_callback: Option<EventNotificationCallback>,
        status_callback: Option<SubscriptionStatusCallback>,
        filters: &[EventFilter],
    ) -> Result {
        if !self.running() {
            return Result::INVALID_STATE;
        }

        let key = (service_id, instance_id, eventgroup_id);
        let sub_info = SubscriptionInfo {
            subscription: EventSubscription::new(service_id, instance_id, 0, eventgroup_id),
            notification_callback,
            status_callback,
            filters: filters.to_vec(),
        };

        let (service_endpoint, renewing) = {
            // Admission only. The new entry is published after resolve and send both
            // succeed, and this lock is not held across send_message.
            let subscriptions = self.subscriptions.lock();
            if !self.running() {
                return Result::INVALID_STATE;
            }
            if subscriptions.service_subscribed_elsewhere(key) {
                return Result::SUBSCRIPTION_FAILED;
            }
            let renewing = subscriptions.by_key.contains_key(&key);
            let service_endpoint = subscriptions.resolve_service_endpoint(service_id, instance_id);
            // Unresolved destinations fail before send. Do not target the SD port and
            // do not erase a live exact-key subscription.
            if !is_resolved_remote_destination(&service_endpoint) {
                return Result::INVALID_ENDPOINT;
            }
            (service_endpoint, renewing)
        };

        let subscription_msg = self.eventgroup_request(service_id, 0x0001, eventgroup_id);
        let send_result =
            self.transport_session.get().send_message(&subscription_msg, &service_endpoint);
        if send_result != Result::SUCCESS {
            return send_result;
        }

        // What this replaces is dropped with the lock released.
        let _replaced = {
            let mut subscriptions = self.subscriptions.lock();
            if !self.running() {
                return Result::INVALID_STATE;
            }
            if subscriptions.service_subscribed_elsewhere(key) {
                return Result::SUBSCRIPTION_FAILED;
            }
            if renewing && !subscriptions.by_key.contains_key(&key) {
                // Removed while the renewal was in flight. Do not resurrect it.
                return Result::INVALID_STATE;
            }
            subscriptions.by_key.insert(key, sub_info)
        };
        Result::SUCCESS
    }

    fn unsubscribe_eventgroup(&self, key: SubscriptionKey) -> bool {
        // True if the calling thread is already inside a dispatch for this subscriber,
        // i.e. this call comes from one of its callbacks.
        let reentrant = {
            let self_thread = this_thread::get_id();
            self.dispatch.lock().active.iter().any(|frame| frame.thread == self_thread)
        };
        if reentrant {
            return self.remove_subscription(key).0;
        }

        // One external waiter at a time.
        let _unsubscribe = self.unsubscribe.lock();
        let (removed, cutoff) = self.remove_subscription(key);

        // Always wait, whether or not this call actually erased the entry: a reentrant
        // call from this subscription's own callback may have erased it moments ago
        // while its DispatchFrame is still on the stack, and that callback's captured
        // state must not be freed out from under it. A frame still active that was
        // admitted at or before the cutoff and matched this key is waited for.
        self.dispatch.lock().wait_pred(&self.dispatch_drained, |dispatch| {
            !dispatch
                .active
                .iter()
                .any(|frame| frame.ticket <= cutoff && frame.matched_key == Some(key))
        });
        removed
    }

    /// Removes the subscription and sends the unsubscribe request. Returns whether the
    /// subscription was there, and the dispatch ticket current at its removal.
    fn remove_subscription(&self, key: SubscriptionKey) -> (bool, u64) {
        let (service_id, instance_id, eventgroup_id) = key;
        let (removed, service_endpoint, cutoff) = {
            let mut subscriptions = self.subscriptions.lock();
            let mut removed = None;
            let mut service_endpoint = None;
            if self.running()
                && let Some(sub_info) = subscriptions.by_key.remove(&key)
            {
                removed = Some(sub_info);
                // Best-effort: the unsubscribe message is sent when the endpoint
                // resolves, but the local subscription is erased either way so a
                // subscription whose service never resolves a port isn't stuck forever
                // (it was never reachable to notify in the first place).
                let endpoint = subscriptions.resolve_service_endpoint(service_id, instance_id);
                service_endpoint = Some(endpoint).filter(is_resolved_remote_destination);
            }
            // Keep removal and cutoff sampling atomic with respect to resubscription.
            // Dispatch never holds the dispatch lock while acquiring the subscriptions
            // lock.
            let cutoff = self.dispatch.lock().next_ticket;
            (removed, service_endpoint, cutoff)
        };

        // Send after releasing the subscriptions lock. An injected transport may
        // deliver on this thread, and the listener takes that lock.
        if let Some(service_endpoint) = service_endpoint {
            let unsubscription_msg = self.eventgroup_request(service_id, 0x0002, eventgroup_id);
            let _ =
                self.transport_session.get().send_message(&unsubscription_msg, &service_endpoint);
        }

        (removed.is_some(), cutoff)
    }

    /// The completion of a field request that got no response.
    fn timed_out(&self, request: FieldRequest) -> ExpiredField {
        let mut notification =
            EventNotification::new(request.service_id, request.instance_id, request.method_id);
        notification.client_id = self.client_id;
        notification.session_id = request.session_id;
        notification.message_type = MessageType::ERROR;
        notification.return_code = ReturnCode::E_TIMEOUT;
        (request.callback, notification)
    }

    /// Removes the field requests `select` picks, as completions with a timeout.
    fn take_fields(
        &self,
        fields: &mut Fields,
        select: impl Fn(&FieldRequest) -> bool,
    ) -> Vector<ExpiredField> {
        let keys: Vector<FieldKey> = fields
            .requests
            .iter()
            .filter(|(_, request)| select(request))
            .map(|(key, _)| *key)
            .collect();
        keys.iter()
            .filter_map(|key| fields.requests.remove(key))
            .map(|request| self.timed_out(request))
            .collect()
    }

    fn fire_expired_fields(&self, expired: Vector<ExpiredField>) {
        for (callback, notification) in expired {
            if let Some(callback) = callback {
                let _dispatch = DispatchFrame::new(self);
                callback(&notification);
            }
        }
    }

    fn send_field_request(
        &self,
        service_id: u16,
        instance_id: u16,
        method_id: u16,
        payload: &[u8],
        callback: Option<EventNotificationCallback>,
        interface_version: u8,
    ) -> bool {
        if !self.running() {
            return false;
        }

        let service_endpoint =
            self.subscriptions.lock().resolve_service_endpoint(service_id, instance_id);
        if !is_resolved_remote_destination(&service_endpoint) {
            return false;
        }

        let key = (service_id, method_id);
        let (ticket, session_id, expired) = {
            let mut fields = self.fields.lock();
            if !self.running() {
                return false;
            }
            let mut expired = Vector::new();
            if let Some(existing) = fields.requests.get(&key) {
                if steady_now() < existing.deadline {
                    return false;
                }
                expired.extend(fields.requests.remove(&key).map(|request| self.timed_out(request)));
            }

            let ticket = fields.next_ticket;
            fields.next_ticket += 1;
            let session_id = fields.next_session_id;
            fields.next_session_id = if session_id == 0xFFFF { 1 } else { session_id + 1 };

            fields.requests.insert(
                key,
                FieldRequest {
                    ticket,
                    session_id,
                    instance_id,
                    service_id,
                    method_id,
                    callback,
                    deadline: steady_now() + FIELD_REQUEST_TIMEOUT,
                },
            );
            (ticket, session_id, expired)
        };

        self.fire_expired_fields(expired);

        let mut field_msg = Message::with_ids(
            MessageId::new(service_id, method_id),
            RequestId::new(self.client_id, session_id),
            MessageType::REQUEST,
            ReturnCode::E_OK,
        );
        field_msg.set_interface_version(interface_version);
        field_msg.set_payload_from(payload);
        if self.transport_session.get().send_message(&field_msg, &service_endpoint)
            != Result::SUCCESS
        {
            // The entry, if it is still this request's, is dropped with the lock
            // released.
            let _removed = {
                let mut fields = self.fields.lock();
                match fields.requests.get(&key) {
                    Some(request) if request.ticket == ticket => fields.requests.remove(&key),
                    _ => None,
                }
            };
            return false;
        }

        true
    }

    fn handle_field_response(&self, message: &Message) {
        if message.get_client_id() != self.client_id {
            return;
        }

        let key = (message.get_service_id(), message.get_method_id());
        let (answered, expired) = {
            let mut fields = self.fields.lock();
            let answered = match fields.requests.get(&key) {
                Some(request) if request.session_id == message.get_session_id() => {
                    fields.requests.remove(&key)
                }
                _ => None,
            };
            let now = steady_now();
            let expired = self.take_fields(&mut fields, |request| now >= request.deadline);
            (answered, expired)
        };

        self.fire_expired_fields(expired);

        if let Some(request) = answered
            && let Some(callback) = request.callback
        {
            let mut notification = EventNotification::new(
                message.get_service_id(),
                request.instance_id,
                message.get_method_id(),
            );
            notification.client_id = message.get_client_id();
            notification.session_id = message.get_session_id();
            notification.event_data = message.get_payload().clone();
            notification.message_type = message.get_message_type();
            notification.return_code = message.get_return_code();
            notification.interface_version = message.get_interface_version();

            let _dispatch = DispatchFrame::new(self);
            callback(&notification);
        }
    }
}

impl ITransportListener for EventSubscriberImpl {
    fn on_message_received(&self, message: MessagePtr, _sender: &Endpoint) {
        let message_type = message.get_message_type();
        if message_type == MessageType::RESPONSE || message_type == MessageType::ERROR {
            self.handle_field_response(&message);
            return;
        }

        if message_type != MessageType::NOTIFICATION {
            return;
        }

        // Registered before the snapshot below; dropped after the callback returns.
        let dispatch = DispatchFrame::new(self);

        let service_id = message.get_service_id();
        // Event ID is in method ID field for notifications
        let event_id = message.get_method_id();

        let matched = {
            let mut subscriptions = self.subscriptions.lock();
            let matched = subscriptions
                .by_key
                .iter_mut()
                .find(|(_, sub_info)| sub_info.subscription.service_id == service_id)
                .map(|(key, sub_info)| {
                    let mut notification = EventNotification::new(
                        service_id,
                        sub_info.subscription.instance_id,
                        event_id,
                    );
                    notification.client_id = message.get_client_id();
                    notification.session_id = message.get_session_id();
                    sub_info.subscription.state = SubscriptionState::SUBSCRIBED;
                    sub_info.subscription.last_notification = steady_now();
                    (*key, notification, sub_info.notification_callback.clone())
                });
            // Publish the key while the subscriptions lock is STILL held. This is
            // load-bearing, not tidiness: remove_subscription() holds this same lock
            // across both the erase and the cutoff read, so publishing here makes "this
            // frame snapshotted the callback" and "unsubscribe chose a cutoff" strictly
            // ordered. Publishing after the unlock leaves a window where a frame that
            // already copied the callback still has no key, so unsubscribe sees nothing
            // pending and returns, the caller frees the captured state, and the callback
            // then runs against it. Left empty when no subscription matched, so a real
            // unsubscribe key never accidentally matches this frame. Lock order
            // subscriptions -> dispatch matches remove_subscription(); no other path
            // takes them the other way round.
            dispatch.set_matched_key(matched.as_ref().map(|(key, _, _)| *key));
            matched
        };

        if let Some((_, mut notification, Some(notification_callback))) = matched {
            notification.event_data = message.get_payload().clone();
            notification_callback(&notification);
        }
    }

    fn on_connection_lost(&self, _endpoint: &Endpoint) {
        {
            let mut subscriptions = self.subscriptions.lock();
            for sub_info in subscriptions.by_key.values_mut() {
                if sub_info.subscription.state == SubscriptionState::SUBSCRIBED {
                    sub_info.subscription.state = SubscriptionState::PENDING;
                }
            }
        }

        // Requests created by a completion callback are past this ticket and stay
        // queued. Draining them here would time out a retry immediately and could loop
        // if that retry's callback requests again.
        let batch = {
            let mut fields = self.fields.lock();
            let cutoff_ticket = fields.next_ticket;
            self.take_fields(&mut fields, |request| request.ticket < cutoff_ticket)
        };
        self.fire_expired_fields(batch);
    }

    fn on_connection_established(&self, _endpoint: &Endpoint) {
        // Handle service reconnection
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
