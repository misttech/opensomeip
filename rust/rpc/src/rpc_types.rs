// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0
//
// Ported from include/rpc/rpc_types.h, Copyright (c) 2025 Vinicius Tadeu Zein.

//! RPC types, ported from `rpc/rpc_types.h`.

use alloc::sync::Arc;
use core::time::Duration;

use opensomeip_platform::buffer_pool::ByteBuffer;

/// RPC call result codes.
#[allow(non_camel_case_types, clippy::upper_case_acronyms, missing_docs)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum RpcResult {
    SUCCESS,
    TIMEOUT,
    NETWORK_ERROR,
    INVALID_PARAMETERS,
    METHOD_NOT_FOUND,
    SERVICE_NOT_AVAILABLE,
    /// Response IV doesn't match configured major.
    WRONG_INTERFACE_VERSION,
    INTERNAL_ERROR,
}

/// RPC call handle for tracking asynchronous calls.
pub type RpcCallHandle = u32;

/// Method ID type for RPC calls.
pub type MethodId = u16;

/// Default unicast port for application RPC (not the SD port 30490).
pub const SOMEIP_DEFAULT_RPC_PORT: u16 = 30501;

/// Method call semantics advertised by `RpcServer::register_method`.
#[allow(non_camel_case_types, missing_docs)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[repr(u8)]
pub enum MethodSemantics {
    #[default]
    REQUEST_RESPONSE,
    FIRE_AND_FORGET,
}

/// Timeout configuration for RPC calls.
#[allow(missing_docs)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RpcTimeout {
    pub request_timeout: Duration,
    pub response_timeout: Duration,
}

impl Default for RpcTimeout {
    /// 1 second for the request and 5 seconds for the response.
    fn default() -> Self {
        Self {
            request_timeout: Duration::from_millis(1000),
            response_timeout: Duration::from_millis(5000),
        }
    }
}

/// RPC request context.
#[allow(missing_docs)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RpcRequest {
    pub service_id: u16,
    pub method_id: MethodId,
    pub client_id: u16,
    pub session_id: u16,
    pub parameters: ByteBuffer,
    pub timeout: RpcTimeout,
}

impl RpcRequest {
    /// A request with no parameters and the default timeout.
    pub fn new(svc_id: u16, meth_id: MethodId, cli_id: u16, sess_id: u16) -> Self {
        Self {
            service_id: svc_id,
            method_id: meth_id,
            client_id: cli_id,
            session_id: sess_id,
            parameters: ByteBuffer::new(),
            timeout: RpcTimeout::default(),
        }
    }
}

/// RPC response context.
#[allow(missing_docs)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RpcResponse {
    pub service_id: u16,
    pub method_id: MethodId,
    pub client_id: u16,
    pub session_id: u16,
    pub result: RpcResult,
    pub return_values: ByteBuffer,
}

impl RpcResponse {
    /// A response with no return values.
    pub const fn new(
        svc_id: u16,
        meth_id: MethodId,
        cli_id: u16,
        sess_id: u16,
        res: RpcResult,
    ) -> Self {
        Self {
            service_id: svc_id,
            method_id: meth_id,
            client_id: cli_id,
            session_id: sess_id,
            result: res,
            return_values: ByteBuffer::new(),
        }
    }
}

/// Asynchronous RPC completion callback.
pub type RpcCallback = Arc<dyn Fn(&RpcResponse) + Send + Sync>;

/// Synchronous RPC call result.
#[allow(missing_docs)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RpcSyncResult {
    pub result: RpcResult,
    pub return_values: ByteBuffer,
    pub response_time: Duration,
}
