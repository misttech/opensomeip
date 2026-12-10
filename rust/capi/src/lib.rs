// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0
//
// Ported from src/capi/*.cpp, Copyright (c) 2025 Vinicius Tadeu Zein.

//! Port of OpenSOME/IP's `src/capi`: the C API declared in
//! `include/capi/opensomeip.h`, over the Rust stack.
//!
//! The header is the contract, and this crate exports its symbols with its types. Each
//! function here is the function of the same name in `src/capi`.
//!
//! # Safety
//!
//! Every exported function is `unsafe` for the reasons a C function is: the caller
//! keeps the header's rules.
//!
//! - A handle is null, or came from this library's `_create` (or `_receive`) function
//!   and has not been destroyed.
//! - A pointer to a value is null, or points to a live value of its type. An output
//!   pointer points to writable storage.
//! - A data pointer with a length is null only where the header allows it, and
//!   otherwise points to that many readable (or writable) bytes.
//! - A callback is called with the `user_data` it was registered with, on a library
//!   thread, until its registration ends; `user_data` must be usable from that thread.
//!
//! A null handle or required pointer gives `INVALID_ARGUMENT`. Nothing unwinds across
//! the boundary: the build aborts on panic.

#![deny(unsafe_op_in_unsafe_fn)]
#![allow(non_camel_case_types, clippy::missing_safety_doc)]

use core::ffi::{c_char, c_int, c_void};
use core::time::Duration;
use std::sync::Arc;

use opensomeip_common::Result;
use opensomeip_e2e::{E2EConfig, E2EProtection};
use opensomeip_events::{EventConfig, EventNotification, EventPublisher, EventSubscriber};
use opensomeip_rpc::{
    RpcClient, RpcResponse, RpcResult, RpcServer, RpcTimeout, SOMEIP_DEFAULT_RPC_PORT,
};
use opensomeip_sd::{SdClient, SdConfig, SdServer, ServiceInstance};
use opensomeip_serialization::{Deserializer, Serializer};
use opensomeip_someip::{Message, MessageType, ReturnCode};
use opensomeip_tp::{TpConfig, TpManager, TpMessageType, TpResult, TpSegment, TpSegmentVector};
use opensomeip_transport::{
    Endpoint, ITransport, TcpTransport, TcpTransportConfig, TransportProtocol, UdpTransport,
    UdpTransportConfig,
};

/// `OPENSOMEIP_CAPI_VERSION_MAJOR`.
pub const OPENSOMEIP_CAPI_VERSION_MAJOR: u32 = 0;
/// `OPENSOMEIP_CAPI_VERSION_MINOR`.
pub const OPENSOMEIP_CAPI_VERSION_MINOR: u32 = 1;
/// `OPENSOMEIP_CAPI_VERSION_PATCH`.
pub const OPENSOMEIP_CAPI_VERSION_PATCH: u32 = 0;

/// The C enum of result codes; its values are those of [`Result`].
pub type opensomeip_result_t = u32;
/// The C enum of message types; its values are those of [`MessageType`].
pub type opensomeip_message_type_t = u32;
/// The C enum of return codes; its values are those of [`ReturnCode`].
pub type opensomeip_return_code_t = u32;
/// The C enum of transport protocols: 0 is UDP, 1 is TCP.
pub type opensomeip_transport_protocol_t = u32;

const SUCCESS: opensomeip_result_t = Result::SUCCESS as u32;
const TIMEOUT: opensomeip_result_t = Result::TIMEOUT as u32;
const NETWORK_ERROR: opensomeip_result_t = Result::NETWORK_ERROR as u32;
const INVALID_METHOD_ID: opensomeip_result_t = Result::INVALID_METHOD_ID as u32;
const SERVICE_UNAVAILABLE: opensomeip_result_t = Result::SERVICE_UNAVAILABLE as u32;
const BUFFER_OVERFLOW: opensomeip_result_t = Result::BUFFER_OVERFLOW as u32;
const INVALID_ARGUMENT: opensomeip_result_t = Result::INVALID_ARGUMENT as u32;
const INTERNAL_ERROR: opensomeip_result_t = Result::INTERNAL_ERROR as u32;
const INVALID_STATE: opensomeip_result_t = Result::INVALID_STATE as u32;

const OPENSOMEIP_TRANSPORT_UDP: opensomeip_transport_protocol_t = 0;
const OPENSOMEIP_TRANSPORT_TCP: opensomeip_transport_protocol_t = 1;

/// Maximum response payload size (bytes) for a single RPC method handler.
pub const OPENSOMEIP_RPC_METHOD_MAX_RESPONSE: usize = 4096;

/// `opensomeip_message_t`.
pub type opensomeip_message_t = Message;
/// `opensomeip_serializer_t`.
pub type opensomeip_serializer_t = Serializer;
/// `opensomeip_deserializer_t`.
pub type opensomeip_deserializer_t = Deserializer;
/// `opensomeip_udp_transport_t`.
pub type opensomeip_udp_transport_t = UdpTransport;
/// `opensomeip_tcp_transport_t`.
pub type opensomeip_tcp_transport_t = TcpTransport;
/// `opensomeip_rpc_client_t`.
pub type opensomeip_rpc_client_t = RpcClient;
/// `opensomeip_rpc_server_t`.
pub type opensomeip_rpc_server_t = RpcServer;
/// `opensomeip_sd_client_t`.
pub type opensomeip_sd_client_t = SdClient;
/// `opensomeip_sd_server_t`.
pub type opensomeip_sd_server_t = SdServer;
/// `opensomeip_event_publisher_t`.
pub type opensomeip_event_publisher_t = EventPublisher;
/// `opensomeip_event_subscriber_t`.
pub type opensomeip_event_subscriber_t = EventSubscriber;
/// `opensomeip_tp_manager_t`.
pub type opensomeip_tp_manager_t = TpManager;
/// `opensomeip_e2e_t`.
pub type opensomeip_e2e_t = E2EProtection;

/// Network endpoint (C-friendly POD).
#[repr(C)]
#[derive(Clone, Copy)]
pub struct opensomeip_endpoint_t {
    /// The address, as text ended by a NUL.
    pub address: [c_char; 64],
    /// The port.
    pub port: u16,
    /// UDP or TCP.
    pub protocol: opensomeip_transport_protocol_t,
}

/// RPC async completion callback.
pub type opensomeip_rpc_callback_t =
    Option<unsafe extern "C" fn(opensomeip_result_t, *const u8, usize, *mut c_void)>;

/// RPC method handler (server side). On entry `*output_len` is the capacity of
/// `output_data`; on return it is the number of bytes written.
pub type opensomeip_method_handler_t = Option<
    unsafe extern "C" fn(
        u16,
        u16,
        *const u8,
        usize,
        *mut u8,
        *mut usize,
        *mut c_void,
    ) -> opensomeip_result_t,
>;

/// SD service-found callback.
pub type opensomeip_sd_found_callback_t =
    Option<unsafe extern "C" fn(u16, u16, *const opensomeip_endpoint_t, *mut c_void)>;

/// SD service availability callback.
pub type opensomeip_sd_availability_callback_t =
    Option<unsafe extern "C" fn(u16, u16, c_int, *mut c_void)>;

/// Event notification callback.
pub type opensomeip_event_callback_t =
    Option<unsafe extern "C" fn(u16, u16, u16, *const u8, usize, *mut c_void)>;

/// The `user_data` of a callback, which the caller says may be used from the library's
/// threads.
#[derive(Clone, Copy)]
struct UserData(*mut c_void);

// SAFETY: the header's contract: `user_data` is passed back to the callback on a library
// thread, and the caller provides one that allows it.
unsafe impl Send for UserData {}
// SAFETY: as for `Send`.
unsafe impl Sync for UserData {}

impl UserData {
    fn get(self) -> *mut c_void {
        self.0
    }
}

/// The handle or value a pointer names, or `INVALID_ARGUMENT` from the function if the
/// pointer is null.
macro_rules! arg {
    ($ptr:expr) => {
        // SAFETY: the crate's contract: the pointer is null or points to a live value.
        match unsafe { $ptr.as_ref() } {
            Some(value) => value,
            None => return INVALID_ARGUMENT,
        }
    };
}

/// As [`arg!`], for a handle that is changed or an output that is written.
macro_rules! arg_mut {
    ($ptr:expr) => {
        // SAFETY: the crate's contract: the pointer is null or points to a live value
        // that nothing else uses during the call.
        match unsafe { $ptr.as_mut() } {
            Some(value) => value,
            None => return INVALID_ARGUMENT,
        }
    };
}

/// The bytes a data pointer and a length name, or `INVALID_ARGUMENT` from the function
/// if the pointer is null and the length is not zero.
macro_rules! bytes {
    ($data:expr, $len:expr) => {
        if $len == 0 {
            &[][..]
        } else if $data.is_null() {
            return INVALID_ARGUMENT;
        } else {
            // SAFETY: the crate's contract: a data pointer that is not null points to
            // `len` readable bytes.
            unsafe { core::slice::from_raw_parts($data, $len) }
        }
    };
}

/// Stores a new handle through `out`.
macro_rules! create {
    ($out:expr, $value:expr) => {{
        let out = arg_mut!($out);
        *out = Box::into_raw(Box::new($value));
        SUCCESS
    }};
}

/// Stores a new handle through `out`, or null and `INTERNAL_ERROR` if the object could
/// not be made, which is where the C++ constructor throws.
macro_rules! try_create {
    ($out:expr, $value:expr) => {{
        let out = arg_mut!($out);
        match $value {
            Ok(value) => {
                *out = Box::into_raw(Box::new(value));
                SUCCESS
            }
            Err(_) => {
                *out = core::ptr::null_mut();
                INTERNAL_ERROR
            }
        }
    }};
}

/// Frees a handle.
macro_rules! destroy {
    ($ptr:expr) => {{
        if $ptr.is_null() {
            return INVALID_ARGUMENT;
        }
        // SAFETY: the crate's contract: a handle that is not null came from
        // `Box::into_raw` in a `_create` function and is not used again.
        drop(unsafe { Box::from_raw($ptr) });
        SUCCESS
    }};
}

/// Copies `src` to the caller's buffer. `*out_len` is the buffer's capacity on entry and
/// the size of `src` on return, also when the buffer is too small.
unsafe fn copy_out(src: &[u8], buf: *mut u8, out_len: &mut usize) -> opensomeip_result_t {
    if *out_len < src.len() {
        *out_len = src.len();
        return BUFFER_OVERFLOW;
    }
    if !src.is_empty() {
        if buf.is_null() {
            return INVALID_ARGUMENT;
        }
        // SAFETY: `buf` is not null, so by the crate's contract it has room for the
        // capacity the caller gave, which is at least `src.len()`.
        unsafe { core::ptr::copy_nonoverlapping(src.as_ptr(), buf, src.len()) };
    }
    *out_len = src.len();
    SUCCESS
}

const fn ok_or(ok: bool, error: opensomeip_result_t) -> opensomeip_result_t {
    if ok { SUCCESS } else { error }
}

fn to_endpoint(ep: &opensomeip_endpoint_t) -> Endpoint {
    let address: Vec<u8> = ep.address.iter().map(|c| *c as u8).take_while(|c| *c != 0).collect();
    let protocol = if ep.protocol == OPENSOMEIP_TRANSPORT_TCP {
        TransportProtocol::TCP
    } else {
        TransportProtocol::UDP
    };
    Endpoint::with_protocol(&address, ep.port, protocol)
}

/// An endpoint with this address, cut to 63 bytes, and port, and UDP.
fn c_endpoint(address: &[u8], port: u16) -> opensomeip_endpoint_t {
    let mut out =
        opensomeip_endpoint_t { address: [0; 64], port, protocol: OPENSOMEIP_TRANSPORT_UDP };
    for (to, from) in out.address.iter_mut().zip(address.iter().take(63)) {
        *to = *from as c_char;
    }
    out
}

// ─── Version ───────────────────────────────────────────────────────────────────────────

/// Implements REQ_CAPI_005.
#[unsafe(no_mangle)]
pub extern "C" fn opensomeip_capi_version() -> u32 {
    (OPENSOMEIP_CAPI_VERSION_MAJOR << 16)
        | (OPENSOMEIP_CAPI_VERSION_MINOR << 8)
        | OPENSOMEIP_CAPI_VERSION_PATCH
}

// ─── Message ───────────────────────────────────────────────────────────────────────────
// Implements REQ_CAPI_002, REQ_CAPI_003, REQ_CAPI_007, REQ_CAPI_008.

#[unsafe(no_mangle)]
pub unsafe extern "C" fn opensomeip_message_create(
    out_msg: *mut *mut opensomeip_message_t,
) -> opensomeip_result_t {
    create!(out_msg, Message::new())
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn opensomeip_message_destroy(
    msg: *mut opensomeip_message_t,
) -> opensomeip_result_t {
    destroy!(msg)
}

/// A setter and a getter of one header field of a message.
macro_rules! message_field {
    ($set:ident, $get:ident, $ty:ty, |$msg:ident, $value:ident| $write:expr, $read:expr) => {
        #[unsafe(no_mangle)]
        pub unsafe extern "C" fn $set(
            msg: *mut opensomeip_message_t,
            $value: $ty,
        ) -> opensomeip_result_t {
            let $msg = arg_mut!(msg);
            $write;
            SUCCESS
        }

        #[unsafe(no_mangle)]
        pub unsafe extern "C" fn $get(
            msg: *const opensomeip_message_t,
            out: *mut $ty,
        ) -> opensomeip_result_t {
            let $msg = arg!(msg);
            *arg_mut!(out) = $read;
            SUCCESS
        }
    };
}

message_field!(
    opensomeip_message_set_service_id,
    opensomeip_message_get_service_id,
    u16,
    |msg, value| msg.set_service_id(value),
    msg.get_service_id()
);
message_field!(
    opensomeip_message_set_method_id,
    opensomeip_message_get_method_id,
    u16,
    |msg, value| msg.set_method_id(value),
    msg.get_method_id()
);
message_field!(
    opensomeip_message_set_client_id,
    opensomeip_message_get_client_id,
    u16,
    |msg, value| msg.set_client_id(value),
    msg.get_client_id()
);
message_field!(
    opensomeip_message_set_session_id,
    opensomeip_message_get_session_id,
    u16,
    |msg, value| msg.set_session_id(value),
    msg.get_session_id()
);
message_field!(
    opensomeip_message_set_protocol_version,
    opensomeip_message_get_protocol_version,
    u8,
    |msg, value| msg.set_protocol_version(value),
    msg.get_protocol_version()
);
message_field!(
    opensomeip_message_set_interface_version,
    opensomeip_message_get_interface_version,
    u8,
    |msg, value| msg.set_interface_version(value),
    msg.get_interface_version()
);
message_field!(
    opensomeip_message_set_message_type,
    opensomeip_message_get_message_type,
    opensomeip_message_type_t,
    |msg, value| msg.set_message_type(MessageType(value as u8)),
    u32::from(msg.get_message_type().0)
);
message_field!(
    opensomeip_message_set_return_code,
    opensomeip_message_get_return_code,
    opensomeip_return_code_t,
    |msg, value| msg.set_return_code(ReturnCode(value as u8)),
    u32::from(msg.get_return_code().0)
);

/// Copies data into internal payload buffer.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn opensomeip_message_set_payload(
    msg: *mut opensomeip_message_t,
    data: *const u8,
    len: usize,
) -> opensomeip_result_t {
    let msg = arg_mut!(msg);
    msg.set_payload_from(bytes!(data, len));
    SUCCESS
}

/// Copies payload into caller buffer; `*out_len` is in/out (capacity → actual).
#[unsafe(no_mangle)]
pub unsafe extern "C" fn opensomeip_message_get_payload(
    msg: *const opensomeip_message_t,
    buf: *mut u8,
    out_len: *mut usize,
) -> opensomeip_result_t {
    let msg = arg!(msg);
    let out_len = arg_mut!(out_len);
    // SAFETY: `buf` is the caller's buffer of `*out_len` bytes, or null.
    unsafe { copy_out(msg.get_payload(), buf, out_len) }
}

/// Returns payload size without copying.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn opensomeip_message_get_payload_length(
    msg: *const opensomeip_message_t,
    out_len: *mut usize,
) -> opensomeip_result_t {
    let msg = arg!(msg);
    *arg_mut!(out_len) = msg.get_payload().len();
    SUCCESS
}

/// Serialize message to wire format into caller buffer.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn opensomeip_message_serialize(
    msg: *const opensomeip_message_t,
    buf: *mut u8,
    buf_len: *mut usize,
) -> opensomeip_result_t {
    let msg = arg!(msg);
    let buf_len = arg_mut!(buf_len);
    // SAFETY: `buf` is the caller's buffer of `*buf_len` bytes, or null.
    unsafe { copy_out(&msg.serialize(), buf, buf_len) }
}

/// Deserialize wire data into message.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn opensomeip_message_deserialize(
    msg: *mut opensomeip_message_t,
    data: *const u8,
    len: usize,
) -> opensomeip_result_t {
    let msg = arg_mut!(msg);
    msg.try_deserialize(bytes!(data, len), false) as u32
}

// ─── Serializer ────────────────────────────────────────────────────────────────────────

#[unsafe(no_mangle)]
pub unsafe extern "C" fn opensomeip_serializer_create(
    out: *mut *mut opensomeip_serializer_t,
) -> opensomeip_result_t {
    create!(out, Serializer::new())
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn opensomeip_serializer_destroy(
    ser: *mut opensomeip_serializer_t,
) -> opensomeip_result_t {
    destroy!(ser)
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn opensomeip_serializer_reset(
    ser: *mut opensomeip_serializer_t,
) -> opensomeip_result_t {
    arg_mut!(ser).reset();
    SUCCESS
}

/// A function that writes one integer to a serializer.
macro_rules! serializer_write {
    ($name:ident, $ty:ty, $method:ident) => {
        #[unsafe(no_mangle)]
        pub unsafe extern "C" fn $name(
            ser: *mut opensomeip_serializer_t,
            val: $ty,
        ) -> opensomeip_result_t {
            arg_mut!(ser).$method(val);
            SUCCESS
        }
    };
}

serializer_write!(opensomeip_serializer_write_uint8, u8, serialize_uint8);
serializer_write!(opensomeip_serializer_write_uint16, u16, serialize_uint16);
serializer_write!(opensomeip_serializer_write_uint32, u32, serialize_uint32);
serializer_write!(opensomeip_serializer_write_uint64, u64, serialize_uint64);

#[unsafe(no_mangle)]
pub unsafe extern "C" fn opensomeip_serializer_write_bytes(
    ser: *mut opensomeip_serializer_t,
    data: *const u8,
    len: usize,
) -> opensomeip_result_t {
    let ser = arg_mut!(ser);
    for byte in bytes!(data, len) {
        ser.serialize_uint8(*byte);
    }
    SUCCESS
}

/// Get serialized data. `*out_len` is in/out.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn opensomeip_serializer_get_data(
    ser: *const opensomeip_serializer_t,
    buf: *mut u8,
    out_len: *mut usize,
) -> opensomeip_result_t {
    let ser = arg!(ser);
    let out_len = arg_mut!(out_len);
    // SAFETY: `buf` is the caller's buffer of `*out_len` bytes, or null.
    unsafe { copy_out(ser.get_buffer(), buf, out_len) }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn opensomeip_serializer_get_size(
    ser: *const opensomeip_serializer_t,
    out_len: *mut usize,
) -> opensomeip_result_t {
    let ser = arg!(ser);
    *arg_mut!(out_len) = ser.get_size();
    SUCCESS
}

// ─── Deserializer ──────────────────────────────────────────────────────────────────────

#[unsafe(no_mangle)]
pub unsafe extern "C" fn opensomeip_deserializer_create(
    out: *mut *mut opensomeip_deserializer_t,
    data: *const u8,
    len: usize,
) -> opensomeip_result_t {
    let out = arg_mut!(out);
    if len > 0 && data.is_null() {
        *out = core::ptr::null_mut();
        return INVALID_ARGUMENT;
    }
    *out = Box::into_raw(Box::new(Deserializer::new(bytes!(data, len).to_vec())));
    SUCCESS
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn opensomeip_deserializer_destroy(
    de: *mut opensomeip_deserializer_t,
) -> opensomeip_result_t {
    destroy!(de)
}

/// A function that reads one integer from a deserializer.
macro_rules! deserializer_read {
    ($name:ident, $ty:ty, $method:ident) => {
        #[unsafe(no_mangle)]
        pub unsafe extern "C" fn $name(
            de: *mut opensomeip_deserializer_t,
            out: *mut $ty,
        ) -> opensomeip_result_t {
            let de = arg_mut!(de);
            let out = arg_mut!(out);
            match de.$method().into_result() {
                Ok(value) => {
                    *out = value;
                    SUCCESS
                }
                Err(error) => error as u32,
            }
        }
    };
}

deserializer_read!(opensomeip_deserializer_read_uint8, u8, deserialize_uint8);
deserializer_read!(opensomeip_deserializer_read_uint16, u16, deserialize_uint16);
deserializer_read!(opensomeip_deserializer_read_uint32, u32, deserialize_uint32);
deserializer_read!(opensomeip_deserializer_read_uint64, u64, deserialize_uint64);

/// Reads up to `*len` bytes, and leaves in `*len` how many were read.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn opensomeip_deserializer_read_bytes(
    de: *mut opensomeip_deserializer_t,
    buf: *mut u8,
    len: *mut usize,
) -> opensomeip_result_t {
    let de = arg_mut!(de);
    let len = arg_mut!(len);
    let requested = *len;
    if requested > 0 && buf.is_null() {
        return INVALID_ARGUMENT;
    }
    let to_read = requested.min(de.get_remaining());
    for i in 0..to_read {
        match de.deserialize_uint8().into_result() {
            // SAFETY: `i` is below `requested`, the size of the caller's buffer.
            Ok(value) => unsafe { buf.add(i).write(value) },
            Err(error) => {
                *len = i;
                return error as u32;
            }
        }
    }
    *len = to_read;
    SUCCESS
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn opensomeip_deserializer_get_remaining(
    de: *const opensomeip_deserializer_t,
    out: *mut usize,
) -> opensomeip_result_t {
    let de = arg!(de);
    *arg_mut!(out) = de.get_remaining();
    SUCCESS
}

// ─── UDP transport ─────────────────────────────────────────────────────────────────────
// Implements REQ_CAPI_002, REQ_CAPI_003, REQ_CAPI_007, REQ_CAPI_009.

#[unsafe(no_mangle)]
pub unsafe extern "C" fn opensomeip_udp_transport_create(
    out: *mut *mut opensomeip_udp_transport_t,
    local_ep: *const opensomeip_endpoint_t,
) -> opensomeip_result_t {
    let local_ep = arg!(local_ep);
    try_create!(out, UdpTransport::new(&to_endpoint(local_ep), &UdpTransportConfig::default()))
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn opensomeip_udp_transport_destroy(
    t: *mut opensomeip_udp_transport_t,
) -> opensomeip_result_t {
    destroy!(t)
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn opensomeip_udp_transport_start(
    t: *mut opensomeip_udp_transport_t,
) -> opensomeip_result_t {
    arg!(t).start() as u32
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn opensomeip_udp_transport_stop(
    t: *mut opensomeip_udp_transport_t,
) -> opensomeip_result_t {
    arg!(t).stop() as u32
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn opensomeip_udp_transport_send(
    t: *mut opensomeip_udp_transport_t,
    msg: *const opensomeip_message_t,
    dest: *const opensomeip_endpoint_t,
) -> opensomeip_result_t {
    let (t, msg, dest) = (arg!(t), arg!(msg), arg!(dest));
    t.send_message(msg, &to_endpoint(dest)) as u32
}

/// Takes the next received message, as a new message handle the caller destroys, or
/// gives `TIMEOUT` if there is none.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn opensomeip_udp_transport_receive(
    t: *mut opensomeip_udp_transport_t,
    out_msg: *mut *mut opensomeip_message_t,
    out_sender: *mut opensomeip_endpoint_t,
) -> opensomeip_result_t {
    let t = arg!(t);
    let out_msg = arg_mut!(out_msg);
    let Some((message, sender)) = t.receive_message_with_sender() else {
        *out_msg = core::ptr::null_mut();
        return TIMEOUT;
    };
    // SAFETY: the crate's contract: `out_sender` is null or points to writable storage.
    if let Some(out_sender) = unsafe { out_sender.as_mut() } {
        *out_sender = c_endpoint(sender.get_address(), sender.get_port());
        if sender.get_protocol() == TransportProtocol::TCP {
            out_sender.protocol = OPENSOMEIP_TRANSPORT_TCP;
        }
    }
    *out_msg = Box::into_raw(Box::new((*message).clone()));
    SUCCESS
}

// ─── TCP transport ─────────────────────────────────────────────────────────────────────

#[unsafe(no_mangle)]
pub unsafe extern "C" fn opensomeip_tcp_transport_create(
    out: *mut *mut opensomeip_tcp_transport_t,
) -> opensomeip_result_t {
    create!(out, TcpTransport::new(&TcpTransportConfig::default()))
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn opensomeip_tcp_transport_destroy(
    t: *mut opensomeip_tcp_transport_t,
) -> opensomeip_result_t {
    destroy!(t)
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn opensomeip_tcp_transport_initialize(
    t: *mut opensomeip_tcp_transport_t,
    local_ep: *const opensomeip_endpoint_t,
) -> opensomeip_result_t {
    let (t, local_ep) = (arg!(t), arg!(local_ep));
    t.initialize(&to_endpoint(local_ep)) as u32
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn opensomeip_tcp_transport_start(
    t: *mut opensomeip_tcp_transport_t,
) -> opensomeip_result_t {
    arg!(t).start() as u32
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn opensomeip_tcp_transport_stop(
    t: *mut opensomeip_tcp_transport_t,
) -> opensomeip_result_t {
    arg!(t).stop() as u32
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn opensomeip_tcp_transport_connect(
    t: *mut opensomeip_tcp_transport_t,
    remote_ep: *const opensomeip_endpoint_t,
) -> opensomeip_result_t {
    let (t, remote_ep) = (arg!(t), arg!(remote_ep));
    t.connect(&to_endpoint(remote_ep)) as u32
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn opensomeip_tcp_transport_disconnect(
    t: *mut opensomeip_tcp_transport_t,
) -> opensomeip_result_t {
    arg!(t).disconnect() as u32
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn opensomeip_tcp_transport_send(
    t: *mut opensomeip_tcp_transport_t,
    msg: *const opensomeip_message_t,
    dest: *const opensomeip_endpoint_t,
) -> opensomeip_result_t {
    let (t, msg, dest) = (arg!(t), arg!(msg), arg!(dest));
    t.send_message(msg, &to_endpoint(dest)) as u32
}

// ─── RPC client ────────────────────────────────────────────────────────────────────────
// Implements REQ_CAPI_002, REQ_CAPI_003, REQ_CAPI_004, REQ_CAPI_007, REQ_CAPI_010.

const fn rpc_result(result: RpcResult) -> opensomeip_result_t {
    match result {
        RpcResult::SUCCESS => SUCCESS,
        RpcResult::TIMEOUT => TIMEOUT,
        RpcResult::NETWORK_ERROR => NETWORK_ERROR,
        RpcResult::METHOD_NOT_FOUND => INVALID_METHOD_ID,
        RpcResult::SERVICE_NOT_AVAILABLE => SERVICE_UNAVAILABLE,
        _ => INTERNAL_ERROR,
    }
}

fn rpc_timeout(timeout_ms: u32) -> RpcTimeout {
    let timeout = Duration::from_millis(u64::from(timeout_ms));
    RpcTimeout { request_timeout: timeout, response_timeout: timeout }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn opensomeip_rpc_client_create(
    out: *mut *mut opensomeip_rpc_client_t,
    client_id: u16,
) -> opensomeip_result_t {
    try_create!(out, RpcClient::new(client_id, 0x01, &Endpoint::new(b"0.0.0.0", 0)))
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn opensomeip_rpc_client_destroy(
    c: *mut opensomeip_rpc_client_t,
) -> opensomeip_result_t {
    destroy!(c)
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn opensomeip_rpc_client_initialize(
    c: *mut opensomeip_rpc_client_t,
) -> opensomeip_result_t {
    ok_or(arg!(c).initialize(), INTERNAL_ERROR)
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn opensomeip_rpc_client_shutdown(
    c: *mut opensomeip_rpc_client_t,
) -> opensomeip_result_t {
    arg!(c).shutdown();
    SUCCESS
}

/// Synchronous call. `output_data`/`output_len` are in/out (capacity → actual).
#[unsafe(no_mangle)]
pub unsafe extern "C" fn opensomeip_rpc_client_call_sync(
    c: *mut opensomeip_rpc_client_t,
    service_id: u16,
    method_id: u16,
    input_data: *const u8,
    input_len: usize,
    output_data: *mut u8,
    output_len: *mut usize,
    timeout_ms: u32,
) -> opensomeip_result_t {
    let c = arg!(c);
    let output_len = arg_mut!(output_len);
    let params = bytes!(input_data, input_len);
    let result = c.call_method_sync(service_id, method_id, params, &rpc_timeout(timeout_ms));
    if result.result != RpcResult::SUCCESS {
        return rpc_result(result.result);
    }
    // SAFETY: `output_data` is the caller's buffer of `*output_len` bytes, or null.
    unsafe { copy_out(&result.return_values, output_data, output_len) }
}

/// Asynchronous call with callback.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn opensomeip_rpc_client_call_async(
    c: *mut opensomeip_rpc_client_t,
    service_id: u16,
    method_id: u16,
    input_data: *const u8,
    input_len: usize,
    callback: opensomeip_rpc_callback_t,
    user_data: *mut c_void,
    timeout_ms: u32,
    out_handle: *mut u32,
) -> opensomeip_result_t {
    let c = arg!(c);
    let Some(cb) = callback else {
        return INVALID_ARGUMENT;
    };
    let out_handle = arg_mut!(out_handle);
    let params = bytes!(input_data, input_len);
    let ud = UserData(user_data);
    let handle = c.call_method_async(
        service_id,
        method_id,
        params,
        Some(Arc::new(move |resp: &RpcResponse| {
            let (data, len) = (resp.return_values.as_ptr(), resp.return_values.len());
            // SAFETY: the caller's callback, with the `user_data` it was given and data
            // that lives for the call.
            unsafe { cb(rpc_result(resp.result), data, len, ud.get()) };
        })),
        &rpc_timeout(timeout_ms),
    );
    *out_handle = handle;
    ok_or(handle != 0, INTERNAL_ERROR)
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn opensomeip_rpc_client_cancel(
    c: *mut opensomeip_rpc_client_t,
    handle: u32,
) -> opensomeip_result_t {
    ok_or(arg!(c).cancel_call(handle), INVALID_ARGUMENT)
}

// ─── RPC server ────────────────────────────────────────────────────────────────────────

#[unsafe(no_mangle)]
pub unsafe extern "C" fn opensomeip_rpc_server_create(
    out: *mut *mut opensomeip_rpc_server_t,
    service_id: u16,
) -> opensomeip_result_t {
    let bind_endpoint = Endpoint::new(b"127.0.0.1", SOMEIP_DEFAULT_RPC_PORT);
    try_create!(out, RpcServer::new(service_id, 0x01, &bind_endpoint))
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn opensomeip_rpc_server_destroy(
    s: *mut opensomeip_rpc_server_t,
) -> opensomeip_result_t {
    destroy!(s)
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn opensomeip_rpc_server_initialize(
    s: *mut opensomeip_rpc_server_t,
) -> opensomeip_result_t {
    ok_or(arg!(s).initialize(), INTERNAL_ERROR)
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn opensomeip_rpc_server_shutdown(
    s: *mut opensomeip_rpc_server_t,
) -> opensomeip_result_t {
    arg!(s).shutdown();
    SUCCESS
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn opensomeip_rpc_server_register_method(
    s: *mut opensomeip_rpc_server_t,
    method_id: u16,
    handler: opensomeip_method_handler_t,
    user_data: *mut c_void,
) -> opensomeip_result_t {
    let s = arg!(s);
    let Some(h) = handler else {
        return INVALID_ARGUMENT;
    };
    let ud = UserData(user_data);
    let handler =
        Arc::new(move |client_id: u16, session_id: u16, input: &Vec<u8>, output: &mut Vec<u8>| {
            let mut out_buf = [0_u8; OPENSOMEIP_RPC_METHOD_MAX_RESPONSE];
            let mut out_len = out_buf.len();
            // SAFETY: the caller's handler, with the `user_data` it was given, the request's
            // bytes, and a buffer of the capacity passed in `out_len`.
            let rc = unsafe {
                h(
                    client_id,
                    session_id,
                    input.as_ptr(),
                    input.len(),
                    out_buf.as_mut_ptr(),
                    &mut out_len,
                    ud.get(),
                )
            };
            if rc != SUCCESS || out_len > out_buf.len() {
                return RpcResult::INTERNAL_ERROR;
            }
            output.clear();
            output.extend_from_slice(&out_buf[..out_len]);
            RpcResult::SUCCESS
        });
    let registered =
        s.register_method(method_id, handler, opensomeip_rpc::MethodSemantics::REQUEST_RESPONSE);
    ok_or(registered, INVALID_STATE)
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn opensomeip_rpc_server_unregister_method(
    s: *mut opensomeip_rpc_server_t,
    method_id: u16,
) -> opensomeip_result_t {
    ok_or(arg!(s).unregister_method(method_id), INVALID_ARGUMENT)
}

// ─── Service Discovery client ──────────────────────────────────────────────────────────
// Implements REQ_CAPI_002, REQ_CAPI_003, REQ_CAPI_004, REQ_CAPI_007, REQ_CAPI_011.

#[unsafe(no_mangle)]
pub unsafe extern "C" fn opensomeip_sd_client_create(
    out: *mut *mut opensomeip_sd_client_t,
) -> opensomeip_result_t {
    create!(out, SdClient::new(&SdConfig::default()))
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn opensomeip_sd_client_destroy(
    c: *mut opensomeip_sd_client_t,
) -> opensomeip_result_t {
    destroy!(c)
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn opensomeip_sd_client_initialize(
    c: *mut opensomeip_sd_client_t,
) -> opensomeip_result_t {
    ok_or(arg!(c).initialize(), INTERNAL_ERROR)
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn opensomeip_sd_client_shutdown(
    c: *mut opensomeip_sd_client_t,
) -> opensomeip_result_t {
    arg!(c).shutdown();
    SUCCESS
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn opensomeip_sd_client_find_service(
    c: *mut opensomeip_sd_client_t,
    service_id: u16,
    callback: opensomeip_sd_found_callback_t,
    user_data: *mut c_void,
    timeout_ms: u32,
) -> opensomeip_result_t {
    let c = arg!(c);
    let Some(cb) = callback else {
        return INVALID_ARGUMENT;
    };
    let ud = UserData(user_data);
    let ok = c.find_service(
        service_id,
        Some(Arc::new(move |instances: &[ServiceInstance]| {
            for inst in instances {
                let ep = c_endpoint(&inst.ip_address, inst.port);
                // SAFETY: the caller's callback, with the `user_data` it was given and
                // an endpoint that lives for the call.
                unsafe { cb(inst.service_id, inst.instance_id, &ep, ud.get()) };
            }
        })),
        Duration::from_millis(u64::from(timeout_ms)),
    );
    ok_or(ok, INTERNAL_ERROR)
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn opensomeip_sd_client_subscribe_availability(
    c: *mut opensomeip_sd_client_t,
    service_id: u16,
    callback: opensomeip_sd_availability_callback_t,
    user_data: *mut c_void,
) -> opensomeip_result_t {
    let c = arg!(c);
    let Some(cb) = callback else {
        return INVALID_ARGUMENT;
    };
    let ud = UserData(user_data);
    let notify = move |available: c_int| {
        Arc::new(move |inst: &ServiceInstance| {
            // SAFETY: the caller's callback, with the `user_data` it was given.
            unsafe { cb(service_id, inst.instance_id, available, ud.get()) };
        })
    };
    ok_or(c.subscribe_service(service_id, Some(notify(1)), Some(notify(0))), INTERNAL_ERROR)
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn opensomeip_sd_client_subscribe_eventgroup(
    c: *mut opensomeip_sd_client_t,
    service_id: u16,
    instance_id: u16,
    eventgroup_id: u16,
) -> opensomeip_result_t {
    ok_or(arg!(c).subscribe_eventgroup(service_id, instance_id, eventgroup_id), INTERNAL_ERROR)
}

// ─── Service Discovery server ──────────────────────────────────────────────────────────

#[unsafe(no_mangle)]
pub unsafe extern "C" fn opensomeip_sd_server_create(
    out: *mut *mut opensomeip_sd_server_t,
) -> opensomeip_result_t {
    create!(out, SdServer::new(&SdConfig::default()))
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn opensomeip_sd_server_destroy(
    s: *mut opensomeip_sd_server_t,
) -> opensomeip_result_t {
    destroy!(s)
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn opensomeip_sd_server_initialize(
    s: *mut opensomeip_sd_server_t,
) -> opensomeip_result_t {
    ok_or(arg!(s).initialize(), INTERNAL_ERROR)
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn opensomeip_sd_server_shutdown(
    s: *mut opensomeip_sd_server_t,
) -> opensomeip_result_t {
    arg!(s).shutdown();
    SUCCESS
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn opensomeip_sd_server_offer_service(
    s: *mut opensomeip_sd_server_t,
    service_id: u16,
    instance_id: u16,
    endpoint: *const opensomeip_endpoint_t,
) -> opensomeip_result_t {
    let (s, endpoint) = (arg!(s), arg!(endpoint));
    let address = to_endpoint(endpoint).get_address().clone();
    let inst = ServiceInstance {
        service_id,
        instance_id,
        port: endpoint.port,
        ip_address: address.clone(),
        ..ServiceInstance::default()
    };
    let mut ep_str = address;
    ep_str.push(b':');
    ep_str.extend_from_slice(endpoint.port.to_string().as_bytes());
    ok_or(s.offer_service(&inst, &ep_str, b"", &[]), INTERNAL_ERROR)
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn opensomeip_sd_server_stop_offer(
    s: *mut opensomeip_sd_server_t,
    service_id: u16,
    instance_id: u16,
) -> opensomeip_result_t {
    ok_or(arg!(s).stop_offer_service(service_id, instance_id), INTERNAL_ERROR)
}

// ─── Event publisher ───────────────────────────────────────────────────────────────────
// Implements REQ_CAPI_002, REQ_CAPI_003, REQ_CAPI_004, REQ_CAPI_007, REQ_CAPI_012.

#[unsafe(no_mangle)]
pub unsafe extern "C" fn opensomeip_event_publisher_create(
    out: *mut *mut opensomeip_event_publisher_t,
    service_id: u16,
    instance_id: u16,
) -> opensomeip_result_t {
    create!(out, EventPublisher::new(service_id, instance_id, 0x01))
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn opensomeip_event_publisher_destroy(
    p: *mut opensomeip_event_publisher_t,
) -> opensomeip_result_t {
    destroy!(p)
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn opensomeip_event_publisher_initialize(
    p: *mut opensomeip_event_publisher_t,
) -> opensomeip_result_t {
    ok_or(arg!(p).initialize(), INTERNAL_ERROR)
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn opensomeip_event_publisher_shutdown(
    p: *mut opensomeip_event_publisher_t,
) -> opensomeip_result_t {
    arg!(p).shutdown();
    SUCCESS
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn opensomeip_event_publisher_register(
    p: *mut opensomeip_event_publisher_t,
    event_id: u16,
    eventgroup_id: u16,
) -> opensomeip_result_t {
    let config = EventConfig { event_id, eventgroup_id, ..EventConfig::default() };
    ok_or(arg!(p).register_event(&config), INTERNAL_ERROR)
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn opensomeip_event_publisher_unregister(
    p: *mut opensomeip_event_publisher_t,
    event_id: u16,
) -> opensomeip_result_t {
    ok_or(arg!(p).unregister_event(event_id), INVALID_ARGUMENT)
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn opensomeip_event_publisher_notify(
    p: *mut opensomeip_event_publisher_t,
    event_id: u16,
    data: *const u8,
    len: usize,
) -> opensomeip_result_t {
    let p = arg!(p);
    ok_or(p.publish_event(event_id, bytes!(data, len)), INTERNAL_ERROR)
}

// ─── Event subscriber ──────────────────────────────────────────────────────────────────

#[unsafe(no_mangle)]
pub unsafe extern "C" fn opensomeip_event_subscriber_create(
    out: *mut *mut opensomeip_event_subscriber_t,
    client_id: u16,
) -> opensomeip_result_t {
    create!(out, EventSubscriber::new(client_id))
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn opensomeip_event_subscriber_destroy(
    s: *mut opensomeip_event_subscriber_t,
) -> opensomeip_result_t {
    destroy!(s)
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn opensomeip_event_subscriber_initialize(
    s: *mut opensomeip_event_subscriber_t,
) -> opensomeip_result_t {
    ok_or(arg!(s).initialize(), INTERNAL_ERROR)
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn opensomeip_event_subscriber_shutdown(
    s: *mut opensomeip_event_subscriber_t,
) -> opensomeip_result_t {
    arg!(s).shutdown();
    SUCCESS
}

/// Subscribes to an eventgroup. The result is the subscriber's own: distinct subscribe
/// failures are not collapsed onto `INTERNAL_ERROR`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn opensomeip_event_subscriber_subscribe(
    s: *mut opensomeip_event_subscriber_t,
    service_id: u16,
    instance_id: u16,
    eventgroup_id: u16,
    callback: opensomeip_event_callback_t,
    user_data: *mut c_void,
) -> opensomeip_result_t {
    let s = arg!(s);
    let Some(cb) = callback else {
        return INVALID_ARGUMENT;
    };
    let ud = UserData(user_data);
    s.subscribe_eventgroup(
        service_id,
        instance_id,
        eventgroup_id,
        Some(Arc::new(move |notif: &EventNotification| {
            let (data, len) = (notif.event_data.as_ptr(), notif.event_data.len());
            // SAFETY: the caller's callback, with the `user_data` it was given and data
            // that lives for the call.
            unsafe { cb(notif.service_id, notif.instance_id, notif.event_id, data, len, ud.get()) };
        })),
        None,
        &[],
    ) as u32
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn opensomeip_event_subscriber_unsubscribe(
    s: *mut opensomeip_event_subscriber_t,
    service_id: u16,
    instance_id: u16,
    eventgroup_id: u16,
) -> opensomeip_result_t {
    ok_or(arg!(s).unsubscribe_eventgroup(service_id, instance_id, eventgroup_id), INTERNAL_ERROR)
}

// ─── TP ────────────────────────────────────────────────────────────────────────────────
// Implements REQ_CAPI_002, REQ_CAPI_003, REQ_CAPI_007, REQ_CAPI_013.

#[unsafe(no_mangle)]
pub unsafe extern "C" fn opensomeip_tp_manager_create(
    out: *mut *mut opensomeip_tp_manager_t,
) -> opensomeip_result_t {
    create!(out, TpManager::new(TpConfig::default()))
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn opensomeip_tp_manager_destroy(
    tp: *mut opensomeip_tp_manager_t,
) -> opensomeip_result_t {
    destroy!(tp)
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn opensomeip_tp_manager_initialize(
    tp: *mut opensomeip_tp_manager_t,
) -> opensomeip_result_t {
    ok_or(arg!(tp).initialize(), INTERNAL_ERROR)
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn opensomeip_tp_manager_shutdown(
    tp: *mut opensomeip_tp_manager_t,
) -> opensomeip_result_t {
    arg!(tp).shutdown();
    SUCCESS
}

/// Check if payload needs TP segmentation (`*out_needs` is 1 if yes, 0 if no).
#[unsafe(no_mangle)]
pub unsafe extern "C" fn opensomeip_tp_needs_segmentation(
    tp: *const opensomeip_tp_manager_t,
    payload: *const u8,
    len: usize,
    out_needs: *mut c_int,
) -> opensomeip_result_t {
    let tp = arg!(tp);
    let out_needs = arg_mut!(out_needs);
    let mut msg = Message::new();
    msg.set_payload_from(bytes!(payload, len));
    *out_needs = c_int::from(tp.needs_segmentation(&msg));
    SUCCESS
}

/// Segment payload. Segments are written to `out_buf`, each after its length as a
/// 4-byte integer in the machine's byte order.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn opensomeip_tp_segment(
    tp: *mut opensomeip_tp_manager_t,
    msg: *const opensomeip_message_t,
    out_buf: *mut u8,
    out_len: *mut usize,
) -> opensomeip_result_t {
    let (tp, msg) = (arg!(tp), arg!(msg));
    let out_len = arg_mut!(out_len);
    let mut segments = TpSegmentVector::new();
    if tp.segment_and_serialize(msg, &mut segments) != TpResult::SUCCESS {
        return INTERNAL_ERROR;
    }

    let mut joined = Vec::new();
    for seg in &segments {
        joined.extend_from_slice(&(seg.payload.len() as u32).to_ne_bytes());
        joined.extend_from_slice(&seg.payload);
    }
    if out_buf.is_null() {
        *out_len = joined.len();
        return BUFFER_OVERFLOW;
    }
    // SAFETY: `out_buf` is the caller's buffer of `*out_len` bytes.
    unsafe { copy_out(&joined, out_buf, out_len) }
}

/// Feed a received segment; when complete, `*complete` is set to 1 and `out_buf`
/// filled.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn opensomeip_tp_reassemble(
    tp: *mut opensomeip_tp_manager_t,
    segment_data: *const u8,
    segment_len: usize,
    out_buf: *mut u8,
    out_len: *mut usize,
    complete: *mut c_int,
) -> opensomeip_result_t {
    let tp = arg!(tp);
    let complete = arg_mut!(complete);
    let out_len = arg_mut!(out_len);
    let segment_data = bytes!(segment_data, segment_len);
    let Ok(segment_length) = u16::try_from(segment_len) else {
        return INVALID_ARGUMENT;
    };

    let mut seg = TpSegment { payload: segment_data.to_vec(), ..TpSegment::default() };
    seg.header.segment_length = segment_length;
    seg.header.message_length = u32::from(segment_length);
    seg.header.message_type = TpMessageType::SINGLE_MESSAGE;

    let mut complete_msg = Vec::new();
    let done = tp.handle_received_segment(&seg, &mut complete_msg);
    if !done || complete_msg.is_empty() {
        *complete = 0;
        *out_len = 0;
        return SUCCESS;
    }
    if out_buf.is_null() || *out_len < complete_msg.len() {
        *complete = 0;
        *out_len = complete_msg.len();
        return BUFFER_OVERFLOW;
    }
    *complete = 1;
    // SAFETY: `out_buf` is the caller's buffer of `*out_len` bytes.
    unsafe { copy_out(&complete_msg, out_buf, out_len) }
}

// ─── E2E ───────────────────────────────────────────────────────────────────────────────

#[unsafe(no_mangle)]
pub unsafe extern "C" fn opensomeip_e2e_create(
    out: *mut *mut opensomeip_e2e_t,
) -> opensomeip_result_t {
    create!(out, E2EProtection::new())
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn opensomeip_e2e_destroy(e: *mut opensomeip_e2e_t) -> opensomeip_result_t {
    destroy!(e)
}

/// Protect a message with the default E2E layout (12-byte header, Offset 64). As in the
/// C++, `counter` is not used.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn opensomeip_e2e_protect(
    e: *mut opensomeip_e2e_t,
    msg: *mut opensomeip_message_t,
    data_id: u16,
    _counter: u32,
) -> opensomeip_result_t {
    let e = arg!(e);
    let msg = arg_mut!(msg);
    e.protect(msg, &E2EConfig { data_id, ..E2EConfig::default() }) as u32
}

/// Check E2E protection on the default layout (12-byte header, Offset 64).
#[unsafe(no_mangle)]
pub unsafe extern "C" fn opensomeip_e2e_check(
    e: *mut opensomeip_e2e_t,
    msg: *const opensomeip_message_t,
    data_id: u16,
) -> opensomeip_result_t {
    let (e, msg) = (arg!(e), arg!(msg));
    e.validate(msg, &E2EConfig { data_id, ..E2EConfig::default() }) as u32
}
