// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! Port of OpenSOME/IP's `src/events`: events and fields.
//!
//! - [`event_types`]: the event configuration, notifications and subscriptions.
//! - [`event_publisher`]: publishing events and fields to subscribed clients, and
//!   answering field getters and setters.
//! - [`event_subscriber`]: subscribing to eventgroups, and reading and writing fields.

#![no_std]
#![deny(unsafe_op_in_unsafe_fn)]
#![warn(missing_docs)]

extern crate alloc;

pub mod event_publisher;
pub mod event_subscriber;
pub mod event_types;

pub use event_publisher::EventPublisher;
pub use event_subscriber::{EndpointResolver, EventSubscriber};
pub use event_types::*;
