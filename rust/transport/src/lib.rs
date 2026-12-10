// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! Port of OpenSOME/IP's `src/transport`: how SOME/IP messages reach the network.
//!
//! - [`endpoint`]: an address and port.
//! - [`transport`]: the interfaces a transport and its listener implement.
//! - [`multicast_transport`]: joining and leaving multicast groups.
//! - [`message_rejection`]: what a listener is told about a message that was refused.
//! - [`udp_transport`]: the transport over UDP sockets.
//! - [`tcp_transport`]: the transport over TCP connections, as a client or a server.

#![no_std]
#![deny(unsafe_op_in_unsafe_fn)]
#![warn(missing_docs)]

extern crate alloc;

pub mod endpoint;
pub mod message_rejection;
pub mod multicast_transport;
pub mod tcp_transport;
pub mod transport;
pub mod udp_transport;

pub use endpoint::{
    Endpoint, SOMEIP_DEFAULT_TCP_ENDPOINT, SOMEIP_DEFAULT_UDP_ENDPOINT, TransportProtocol,
    someip_sd_multicast_endpoint,
};
pub use message_rejection::{
    MessageRejectionInfo, MessageRejectionStage, fill_rejection_ids,
    fill_rejection_ids_from_message,
};
pub use multicast_transport::IMulticastTransport;
pub use tcp_transport::{
    MAX_TCP_CONNECTIONS, TcpConnection, TcpConnectionState, TcpParseOutcome, TcpTransport,
    TcpTransportConfig,
};
pub use transport::{ITransport, ITransportListener, ITransportListenerPtr, ITransportPtr};
pub use udp_transport::{MulticastError, UdpTransport, UdpTransportConfig};

#[cfg(test)]
mod tests;
