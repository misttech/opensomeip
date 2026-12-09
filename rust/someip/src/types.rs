// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0
//
// Ported from include/someip/types.h and src/someip/types.cpp,
// Copyright (c) 2025 Vinicius Tadeu Zein.

//! SOME/IP type definitions, ported from `someip/types.h` and `src/someip/types.cpp`.
//!
//! Satisfies feat_req_someip_542, feat_req_someip_543.

use core::fmt;

/// SOME/IP protocol version.
pub const SOMEIP_PROTOCOL_VERSION: u8 = 0x01;

/// SOME/IP interface version.
pub const SOMEIP_INTERFACE_VERSION: u8 = 0x01;

/// SOME/IP Service Discovery service ID. Implements REQ_MSG_112.
pub const SOMEIP_SD_SERVICE_ID: u16 = 0xFFFF;

/// SOME/IP Service Discovery method ID.
pub const SOMEIP_SD_METHOD_ID: u16 = 0x8100;

/// SOME/IP Service Discovery client ID.
pub const SOMEIP_SD_CLIENT_ID: u16 = 0x0000;

/// SOME/IP Service Discovery protocol version.
pub const SOMEIP_SD_PROTOCOL_VERSION: u8 = 0x01;

/// SOME/IP Service Discovery interface version.
pub const SOMEIP_SD_INTERFACE_VERSION: u8 = 0x01;

/// SOME/IP Service Discovery message type.
pub const SOMEIP_SD_MESSAGE_TYPE: u8 = 0x02;

/// SOME/IP Service Discovery return code.
pub const SOMEIP_SD_RETURN_CODE: u8 = 0x00;

/// Message ID structure combining Service ID and Method ID. Implements REQ_MSG_111.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct MessageId {
    /// The service.
    pub service_id: u16,
    /// The method or event of the service.
    pub method_id: u16,
}

impl MessageId {
    /// The ID of `method` of `service`.
    pub const fn new(service: u16, method: u16) -> Self {
        Self { service_id: service, method_id: method }
    }

    /// The ID as the header's first four bytes hold it: service, then method.
    pub const fn to_uint32(self) -> u32 {
        ((self.service_id as u32) << 16) | self.method_id as u32
    }

    /// The ID from the header's first four bytes.
    pub const fn from_uint32(value: u32) -> Self {
        Self::new((value >> 16) as u16, (value & 0xFFFF) as u16)
    }
}

/// Request ID structure combining Client ID and Session ID.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct RequestId {
    /// The client.
    pub client_id: u16,
    /// The client's session.
    pub session_id: u16,
}

impl RequestId {
    /// The ID of `session` of `client`.
    pub const fn new(client: u16, session: u16) -> Self {
        Self { client_id: client, session_id: session }
    }

    /// The ID as the header holds it: client, then session.
    pub const fn to_uint32(self) -> u32 {
        ((self.client_id as u32) << 16) | self.session_id as u32
    }

    /// The ID from the header's four bytes.
    pub const fn from_uint32(value: u32) -> Self {
        Self::new((value >> 16) as u16, (value & 0xFFFF) as u16)
    }
}

/// Declares a one-byte code that, as in the C++, can hold any byte read from the wire:
/// the named values, their names, and the name for every other value.
macro_rules! byte_code {
    ($(#[$doc:meta])* $type:ident, unknown = $unknown:literal, {
        $($(#[$vdoc:meta])* $name:ident = $value:literal,)*
    }) => {
        $(#[$doc])*
        #[derive(Clone, Copy, PartialEq, Eq, Hash)]
        #[repr(transparent)]
        pub struct $type(pub u8);

        #[allow(missing_docs)]
        impl $type {
            $($(#[$vdoc])* pub const $name: $type = $type($value);)*

            /// The name of the value, or the C++ `to_string`'s answer for a value with
            /// none.
            pub const fn as_str(self) -> &'static str {
                match self.0 {
                    $($value => stringify!($name),)*
                    _ => $unknown,
                }
            }
        }

        impl fmt::Display for $type {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(self.as_str())
            }
        }

        impl fmt::Debug for $type {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                write!(f, "{}({:#04x})", self.as_str(), self.0)
            }
        }

        impl From<u8> for $type {
            fn from(value: u8) -> Self {
                Self(value)
            }
        }

        impl From<$type> for u8 {
            fn from(value: $type) -> u8 {
                value.0
            }
        }
    };
}

byte_code! {
    /// SOME/IP message types.
    ///
    /// The C++ `to_string(MessageType)` is [`MessageType::as_str`] and `Display`.
    /// Implements REQ_ARCH_001.
    MessageType, unknown = "UNKNOWN_MESSAGE_TYPE", {
        REQUEST = 0x00,
        REQUEST_NO_RETURN = 0x01,
        NOTIFICATION = 0x02,
        REQUEST_ACK = 0x40,
        RESPONSE = 0x80,
        ERROR = 0x81,
        RESPONSE_ACK = 0xC0,
        ERROR_ACK = 0xC1,
        TP_REQUEST = 0x20,
        TP_REQUEST_NO_RETURN = 0x21,
        TP_NOTIFICATION = 0x22,
        TP_REQUEST_ACK = 0x60,
        TP_RESPONSE = 0xA0,
        TP_ERROR = 0xA1,
        TP_RESPONSE_ACK = 0xE0,
        TP_ERROR_ACK = 0xE1,
    }
}

byte_code! {
    /// SOME/IP return codes. Implements REQ_MSG_131.
    ///
    /// The C++ `to_string(ReturnCode)` is [`ReturnCode::as_str`] and `Display`.
    ReturnCode, unknown = "UNKNOWN_RETURN_CODE", {
        E_OK = 0x00,
        E_NOT_OK = 0x01,
        E_UNKNOWN_SERVICE = 0x02,
        E_UNKNOWN_METHOD = 0x03,
        E_NOT_READY = 0x04,
        E_NOT_REACHABLE = 0x05,
        E_TIMEOUT = 0x06,
        E_WRONG_PROTOCOL_VERSION = 0x07,
        E_WRONG_INTERFACE_VERSION = 0x08,
        E_MALFORMED_MESSAGE = 0x09,
        E_WRONG_MESSAGE_TYPE = 0x0A,
        E_E2E_REPEATED = 0x0B,
        E_E2E_WRONG_SEQUENCE = 0x0C,
        E_E2E = 0x0D,
        E_E2E_NOT_AVAILABLE = 0x0E,
        E_E2E_NO_NEW_DATA = 0x0F,
    }
}

impl Default for MessageType {
    fn default() -> Self {
        MessageType::REQUEST
    }
}

impl Default for ReturnCode {
    fn default() -> Self {
        ReturnCode::E_OK
    }
}

/// TP flag in Message Type (bit 5). Implements REQ_MSG_056.
pub const MESSAGE_TYPE_TP_FLAG: u8 = 0x20;

/// Return the Message Type with TP flag (bit 5) cleared.
///
/// Implements REQ_MSG_056. Satisfies feat_req_someiptp_785.
pub const fn without_tp_flag(message_type: MessageType) -> MessageType {
    MessageType(message_type.0 & !MESSAGE_TYPE_TP_FLAG)
}

/// Check if message type indicates a request.
pub const fn is_request(message_type: MessageType) -> bool {
    matches!(without_tp_flag(message_type), MessageType::REQUEST | MessageType::REQUEST_NO_RETURN)
}

/// Check if message type indicates a response.
pub const fn is_response(message_type: MessageType) -> bool {
    matches!(
        without_tp_flag(message_type),
        MessageType::RESPONSE
            | MessageType::ERROR
            | MessageType::RESPONSE_ACK
            | MessageType::ERROR_ACK
    )
}

/// Check if message type uses TP (Transport Protocol).
///
/// Implements REQ_MSG_056. Satisfies feat_req_someip_761.
pub const fn uses_tp(message_type: MessageType) -> bool {
    message_type.0 & MESSAGE_TYPE_TP_FLAG != 0
}

/// Get the ACK variant of a message type.
pub const fn get_ack_type(message_type: MessageType) -> MessageType {
    match message_type {
        MessageType::REQUEST => MessageType::REQUEST_ACK,
        MessageType::RESPONSE => MessageType::RESPONSE_ACK,
        MessageType::ERROR => MessageType::ERROR_ACK,
        _ => message_type, // No ACK variant
    }
}

/// Check if return code indicates success.
pub const fn is_success(code: ReturnCode) -> bool {
    matches!(code, ReturnCode::E_OK)
}

// The C++ tests these through tests/test_message.cpp; the cases here pin what that file
// leaves out.
#[cfg(test)]
mod tests {
    extern crate std;

    use super::*;
    use std::format;

    #[test]
    fn ids_pack_into_the_header_word() {
        let message_id = MessageId::new(0x1234, 0x5678);
        assert_eq!(message_id.to_uint32(), 0x1234_5678);
        assert_eq!(MessageId::from_uint32(0x1234_5678), message_id);
        let request_id = RequestId::new(0x9ABC, 0xDEF0);
        assert_eq!(request_id.to_uint32(), 0x9ABC_DEF0);
        assert_eq!(RequestId::from_uint32(0x9ABC_DEF0), request_id);
        assert_eq!(MessageId::default(), MessageId::new(0, 0));
    }

    #[test]
    fn names_match_the_cpp_to_string() {
        assert_eq!(MessageType::REQUEST.as_str(), "REQUEST");
        assert_eq!(MessageType::TP_ERROR_ACK.as_str(), "TP_ERROR_ACK");
        assert_eq!(MessageType(0x50).as_str(), "UNKNOWN_MESSAGE_TYPE");
        assert_eq!(format!("{}", MessageType::ERROR), "ERROR");
        assert_eq!(ReturnCode::E_OK.as_str(), "E_OK");
        assert_eq!(ReturnCode::E_E2E_NO_NEW_DATA.as_str(), "E_E2E_NO_NEW_DATA");
        assert_eq!(ReturnCode(0x70).as_str(), "UNKNOWN_RETURN_CODE");
    }

    #[test]
    fn tp_flag_and_ack_helpers() {
        assert_eq!(without_tp_flag(MessageType::TP_REQUEST), MessageType::REQUEST);
        assert!(is_request(MessageType::TP_REQUEST_NO_RETURN));
        assert!(is_response(MessageType::TP_ERROR));
        assert!(!is_request(MessageType::NOTIFICATION));
        assert!(uses_tp(MessageType::TP_NOTIFICATION));
        assert!(!uses_tp(MessageType::NOTIFICATION));
        assert_eq!(get_ack_type(MessageType::REQUEST), MessageType::REQUEST_ACK);
        assert_eq!(get_ack_type(MessageType::RESPONSE), MessageType::RESPONSE_ACK);
        assert_eq!(get_ack_type(MessageType::ERROR), MessageType::ERROR_ACK);
        assert_eq!(get_ack_type(MessageType::NOTIFICATION), MessageType::NOTIFICATION);
        assert!(is_success(ReturnCode::E_OK));
        assert!(!is_success(ReturnCode::E_NOT_OK));
    }
}
