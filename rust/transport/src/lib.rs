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
//! - [`service_demux`]: one socket shared by several services.
//! - [`udp_socket_adapter`], [`tcp_socket_adapter`]: the sockets an integrator supplies,
//!   and [`event_driven_udp_transport`], [`event_driven_tcp_transport`]: the transports
//!   over them.
//! - [`transport_session`]: the transport lifecycle the RPC, event and SD facades share.

#![no_std]
#![deny(unsafe_op_in_unsafe_fn)]
#![warn(missing_docs)]

extern crate alloc;

pub mod endpoint;
pub mod event_driven_tcp_transport;
pub mod event_driven_udp_transport;
pub mod message_rejection;
pub mod multicast_transport;
pub mod service_demux;
pub mod tcp_socket_adapter;
pub mod tcp_transport;
pub mod transport;
pub mod transport_session;
pub mod udp_socket_adapter;
pub mod udp_transport;

pub use endpoint::{
    Endpoint, SOMEIP_DEFAULT_TCP_ENDPOINT, SOMEIP_DEFAULT_UDP_ENDPOINT, TransportProtocol,
    someip_sd_multicast_endpoint,
};
pub use event_driven_tcp_transport::{EventDrivenTcpTransport, EventDrivenTcpTransportConfig};
pub use event_driven_udp_transport::{EventDrivenUdpTransport, EventDrivenUdpTransportConfig};
pub use message_rejection::{
    MessageRejectionHandler, MessageRejectionInfo, MessageRejectionStage, fill_rejection_ids,
    fill_rejection_ids_from_message,
};
pub use multicast_transport::IMulticastTransport;
pub use service_demux::{MAX_DEMUX_SERVICES, ServiceDemux};
pub use tcp_socket_adapter::{
    ITcpSocketAdapter, TcpConnectedCallback, TcpDisconnectedCallback, TcpReceiveCallback,
};
pub use tcp_transport::{
    MAX_TCP_CONNECTIONS, TcpConnection, TcpConnectionState, TcpParseOutcome, TcpTransport,
    TcpTransportConfig,
};
pub use transport::{ITransport, ITransportListener, ITransportListenerPtr, ITransportPtr};
pub use transport_session::TransportSession;
pub use udp_socket_adapter::{IUdpSocketAdapter, UdpReceiveCallback};
pub use udp_transport::{MulticastError, UdpTransport, UdpTransportConfig};

#[cfg(test)]
mod tests;
