// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! Port of OpenSOME/IP's `src/rpc`: method calls over SOME/IP.
//!
//! - [`rpc_types`]: result codes, timeouts, the request and response records.
//! - [`rpc_client`]: calling methods, and waiting for or being called with the answer.
//! - [`rpc_server`]: registering method handlers and answering requests.

#![no_std]
#![deny(unsafe_op_in_unsafe_fn)]
#![warn(missing_docs)]

extern crate alloc;

pub mod rpc_client;
pub mod rpc_server;
pub mod rpc_types;

pub use rpc_client::RpcClient;
pub use rpc_server::{MethodHandler, RpcServer};
pub use rpc_types::*;

pub use opensomeip_transport::MessageRejectionHandler;
