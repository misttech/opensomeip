// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0
//
// Ported from include/common/result.h and src/common/result.cpp,
// Copyright (c) 2025 Vinicius Tadeu Zein.

//! The result codes, ported from `include/common/result.h` and `src/common/result.cpp`.

use core::fmt;

/// Declares [`Result`] with each code's value and name once, so the enum, the names
/// [`to_string`] returns and [`Result::from_u8`] cannot disagree.
macro_rules! results {
    ($($(#[$doc:meta])* $name:ident = $value:literal,)*) => {
        /// What an operation of the stack reports.
        ///
        /// It is a status code, as in the C++ and in the C API's `opensomeip_result_t`,
        /// not `core::result::Result`: an operation returns it directly.
        ///
        /// Implements REQ_ARCH_004, REQ_ARCH_005, REQ_ARCH_006, REQ_ARCH_007.
        #[allow(non_camel_case_types, clippy::upper_case_acronyms)]
        #[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
        #[repr(u8)]
        pub enum Result {
            $($(#[$doc])* $name = $value,)*
        }

        impl Result {
            /// Every code, in the order the C++ declares them.
            pub const ALL: &'static [Result] = &[$(Result::$name,)*];

            /// The code with this value, or `None` for a value that names no code.
            pub const fn from_u8(value: u8) -> Option<Result> {
                match value {
                    $($value => Some(Result::$name),)*
                    _ => None,
                }
            }
        }

        /// Convert result code to string representation.
        ///
        /// Provides consistent error handling with descriptive error codes.
        ///
        /// Implements REQ_ARCH_004, REQ_MY_001.
        pub const fn to_string(result: Result) -> &'static str {
            match result {
                $(Result::$name => stringify!($name),)*
            }
        }
    };
}

results! {
    // Success codes
    /// The operation succeeded.
    SUCCESS = 0x00,

    // Network-related errors
    /// A network operation failed.
    NETWORK_ERROR = 0x01,
    /// The transport is not connected.
    NOT_CONNECTED = 0x02,
    /// The connection was lost.
    CONNECTION_LOST = 0x03,
    /// The peer refused the connection.
    CONNECTION_REFUSED = 0x04,
    /// The operation timed out.
    TIMEOUT = 0x05,
    /// The endpoint is not valid.
    INVALID_ENDPOINT = 0x06,
    /// A multicast operation failed.
    MULTICAST_ERROR = 0x07,

    // Protocol errors
    /// The message is not valid.
    INVALID_MESSAGE = 0x10,
    /// The message type is not valid.
    INVALID_MESSAGE_TYPE = 0x11,
    /// The service ID is not valid.
    INVALID_SERVICE_ID = 0x12,
    /// The method ID is not valid.
    INVALID_METHOD_ID = 0x13,
    /// The protocol version is not supported.
    INVALID_PROTOCOL_VERSION = 0x14,
    /// The interface version is not supported.
    INVALID_INTERFACE_VERSION = 0x15,
    /// The message is malformed.
    MALFORMED_MESSAGE = 0x16,

    // Session errors
    /// The session ID is not valid.
    INVALID_SESSION_ID = 0x20,
    /// The session expired.
    SESSION_EXPIRED = 0x21,
    /// No such session.
    SESSION_NOT_FOUND = 0x22,

    // Resource errors
    /// Memory ran out.
    OUT_OF_MEMORY = 0x30,
    /// A buffer is too small.
    BUFFER_OVERFLOW = 0x31,
    /// A resource ran out.
    RESOURCE_EXHAUSTED = 0x32,

    // Service discovery errors
    /// No such service.
    SERVICE_NOT_FOUND = 0x40,
    /// The service is not available.
    SERVICE_UNAVAILABLE = 0x41,
    /// The subscription failed.
    SUBSCRIPTION_FAILED = 0x42,

    // Safety-related errors
    /// A safety rule was violated.
    SAFETY_VIOLATION = 0x50,
    /// A fault was detected.
    FAULT_DETECTED = 0x51,
    /// Recovery failed.
    RECOVERY_FAILED = 0x52,

    // General errors
    /// The operation is not implemented.
    NOT_IMPLEMENTED = 0x60,
    /// An argument is not valid.
    INVALID_ARGUMENT = 0x61,
    /// The operation is not permitted.
    PERMISSION_DENIED = 0x62,
    /// An internal error.
    INTERNAL_ERROR = 0x63,
    /// The object is not initialized.
    NOT_INITIALIZED = 0x64,
    /// The object is in the wrong state for the operation.
    INVALID_STATE = 0x65,

    // Unknown/undefined
    /// An error with no code of its own.
    UNKNOWN_ERROR = 0xFF,
}

impl Result {
    /// The name [`to_string`] gives the code with this value, or `"UNKNOWN_RESULT"` for
    /// a value that names no code, which is what the C++ `to_string` returns for one.
    pub const fn name_of(value: u8) -> &'static str {
        match Result::from_u8(value) {
            Some(result) => to_string(result),
            None => "UNKNOWN_RESULT",
        }
    }
}

impl fmt::Display for Result {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(to_string(*self))
    }
}

/// Check if result indicates success.
///
/// Returns `true` if result is `SUCCESS`, `false` otherwise.
pub const fn is_success(result: Result) -> bool {
    matches!(result, Result::SUCCESS)
}

/// Check if result indicates an error.
///
/// Returns `true` if result is an error, `false` otherwise.
pub const fn is_error(result: Result) -> bool {
    !is_success(result)
}

// The C++ has no tests of its own for these; they pin the values and names the C API
// (`opensomeip_result_t`) and the logs depend on.
#[cfg(test)]
mod tests {
    extern crate std;

    use super::*;
    use std::format;

    #[test]
    fn values_match_the_header() {
        let expected: [(Result, u8, &str); 34] = [
            (Result::SUCCESS, 0x00, "SUCCESS"),
            (Result::NETWORK_ERROR, 0x01, "NETWORK_ERROR"),
            (Result::NOT_CONNECTED, 0x02, "NOT_CONNECTED"),
            (Result::CONNECTION_LOST, 0x03, "CONNECTION_LOST"),
            (Result::CONNECTION_REFUSED, 0x04, "CONNECTION_REFUSED"),
            (Result::TIMEOUT, 0x05, "TIMEOUT"),
            (Result::INVALID_ENDPOINT, 0x06, "INVALID_ENDPOINT"),
            (Result::MULTICAST_ERROR, 0x07, "MULTICAST_ERROR"),
            (Result::INVALID_MESSAGE, 0x10, "INVALID_MESSAGE"),
            (Result::INVALID_MESSAGE_TYPE, 0x11, "INVALID_MESSAGE_TYPE"),
            (Result::INVALID_SERVICE_ID, 0x12, "INVALID_SERVICE_ID"),
            (Result::INVALID_METHOD_ID, 0x13, "INVALID_METHOD_ID"),
            (Result::INVALID_PROTOCOL_VERSION, 0x14, "INVALID_PROTOCOL_VERSION"),
            (Result::INVALID_INTERFACE_VERSION, 0x15, "INVALID_INTERFACE_VERSION"),
            (Result::MALFORMED_MESSAGE, 0x16, "MALFORMED_MESSAGE"),
            (Result::INVALID_SESSION_ID, 0x20, "INVALID_SESSION_ID"),
            (Result::SESSION_EXPIRED, 0x21, "SESSION_EXPIRED"),
            (Result::SESSION_NOT_FOUND, 0x22, "SESSION_NOT_FOUND"),
            (Result::OUT_OF_MEMORY, 0x30, "OUT_OF_MEMORY"),
            (Result::BUFFER_OVERFLOW, 0x31, "BUFFER_OVERFLOW"),
            (Result::RESOURCE_EXHAUSTED, 0x32, "RESOURCE_EXHAUSTED"),
            (Result::SERVICE_NOT_FOUND, 0x40, "SERVICE_NOT_FOUND"),
            (Result::SERVICE_UNAVAILABLE, 0x41, "SERVICE_UNAVAILABLE"),
            (Result::SUBSCRIPTION_FAILED, 0x42, "SUBSCRIPTION_FAILED"),
            (Result::SAFETY_VIOLATION, 0x50, "SAFETY_VIOLATION"),
            (Result::FAULT_DETECTED, 0x51, "FAULT_DETECTED"),
            (Result::RECOVERY_FAILED, 0x52, "RECOVERY_FAILED"),
            (Result::NOT_IMPLEMENTED, 0x60, "NOT_IMPLEMENTED"),
            (Result::INVALID_ARGUMENT, 0x61, "INVALID_ARGUMENT"),
            (Result::PERMISSION_DENIED, 0x62, "PERMISSION_DENIED"),
            (Result::INTERNAL_ERROR, 0x63, "INTERNAL_ERROR"),
            (Result::NOT_INITIALIZED, 0x64, "NOT_INITIALIZED"),
            (Result::INVALID_STATE, 0x65, "INVALID_STATE"),
            (Result::UNKNOWN_ERROR, 0xFF, "UNKNOWN_ERROR"),
        ];
        assert_eq!(Result::ALL.len(), expected.len());
        for (result, value, name) in expected {
            assert_eq!(result as u8, value, "{name}");
            assert_eq!(to_string(result), name);
            assert_eq!(format!("{result}"), name);
            assert_eq!(Result::from_u8(value), Some(result));
        }
    }

    #[test]
    fn a_value_that_names_no_code_is_unknown_result() {
        assert_eq!(Result::from_u8(0x08), None);
        assert_eq!(Result::name_of(0x08), "UNKNOWN_RESULT");
        assert_eq!(Result::name_of(0x05), "TIMEOUT");
        let named = (0..=u8::MAX).filter(|v| Result::from_u8(*v).is_some()).count();
        assert_eq!(named, Result::ALL.len());
    }

    #[test]
    fn only_success_is_success() {
        for result in Result::ALL {
            assert_eq!(is_success(*result), *result == Result::SUCCESS);
            assert_eq!(is_error(*result), *result != Result::SUCCESS);
        }
    }
}
