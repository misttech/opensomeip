// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0
//
// Ported from tests/test_facade_teardown.cpp, Copyright (c) 2025 Vinicius Tadeu Zein.

// tests/test_facade_teardown.cpp has one case of this crate, and it has no counterpart:
// EventPublisherDestructorSwallowsThrowingTransportStop destroys a publisher whose
// transport throws from stop(), and the Rust build aborts on panic, so a transport cannot
// fail that way.
//
// The cases that drive RpcServer are with the rpc crate. ReArmsForRetryWhenBackendStaysRunning
// and ConcurrentStopClaimsOwnershipExactlyOnce (TransportSessionDirectTest) drive
// opensomeip_transport::TransportSession alone, and belong with the transport crate.
