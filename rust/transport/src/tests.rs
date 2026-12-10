// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

extern crate std;

mod endpoint;
mod event_driven_tcp_transport;
mod event_driven_udp_transport;
mod service_demux;
mod tcp_transport;
mod udp_transport;

/// The basic E2E profile keeps one counter for each data ID in the process, and
/// GoogleTest runs its cases one after another. Each case here that protects a message
/// holds this, whichever transport it tests.
static E2E_TEST_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());
