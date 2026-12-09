// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

// tests/test_serialization.cpp. Every case there has a counterpart here.
//
// Tests REQ_ARCH_001, REQ_SER_001 to REQ_SER_107 and their error cases, and
// feat_req_someip_600, 601, 602, 610, 611 and 231, as the C++ file lists them.

// The float literals are the C++ file's, digit for digit.
#![allow(clippy::excessive_precision, clippy::approx_constant)]

extern crate std;

use crate::serializer::*;
use alloc::vec;
use alloc::vec::Vec;
use opensomeip_common::Result;

// Helper macro for deserialization result testing
macro_rules! expect_deserialize_success {
    ($result_expr:expr, $expected_value:expr) => {{
        let result = $result_expr;
        assert!(result.is_success(), "Deserialization failed");
        assert_eq!(*result.get_value(), $expected_value);
    }};
}

// The C++ defines EXPECT_DESERIALIZE_ERROR and never uses it; neither does this file.
#[allow(unused_macros)]
macro_rules! expect_deserialize_error {
    ($result_expr:expr, $expected_error:expr) => {{
        let result = $result_expr;
        assert!(result.is_error());
        assert_eq!(result.get_error(), $expected_error);
    }};
}

/// TC_SER_001: REQ_SER_020, REQ_SER_021.
#[test]
fn serialize_deserialize_bool() {
    let mut serializer = Serializer::new();

    // Test true
    serializer.reset();
    serializer.serialize_bool(true);
    let mut deserializer = Deserializer::new(serializer.get_buffer().clone());
    let result_true = deserializer.deserialize_bool();
    assert!(result_true.is_success());
    assert!(*result_true.get_value());

    // Test false
    serializer.reset();
    serializer.serialize_bool(false);
    deserializer = Deserializer::new(serializer.get_buffer().clone());
    let result_false = deserializer.deserialize_bool();
    assert!(result_false.is_success());
    assert!(!*result_false.get_value());
}

/// TC_SER_002: REQ_SER_001, REQ_SER_005.
#[test]
fn serialize_deserialize_uint8() {
    let mut serializer = Serializer::new();

    let test_values: [u8; 4] = [0, 1, 127, 255];

    for value in test_values {
        serializer.reset();
        serializer.serialize_uint8(value);
        let mut deserializer = Deserializer::new(serializer.get_buffer().clone());
        let result = deserializer.deserialize_uint8();
        assert!(result.is_success());
        assert_eq!(*result.get_value(), value);
    }
}

/// TC_SER_003: REQ_SER_002, REQ_SER_006.
#[test]
fn serialize_deserialize_uint16() {
    let mut serializer = Serializer::new();

    let test_values: [u16; 5] = [0, 1, 255, 65535, 12345];

    for value in test_values {
        serializer.reset();
        serializer.serialize_uint16(value);
        let mut deserializer = Deserializer::new(serializer.get_buffer().clone());
        expect_deserialize_success!(deserializer.deserialize_uint16(), value);
    }
}

/// TC_SER_004: REQ_SER_003, REQ_SER_007.
#[test]
fn serialize_deserialize_uint32() {
    let mut serializer = Serializer::new();

    let test_values: [u32; 5] = [0, 1, 65535, 4294967295, 123456789];

    for value in test_values {
        serializer.reset();
        serializer.serialize_uint32(value);
        let mut deserializer = Deserializer::new(serializer.get_buffer().clone());
        expect_deserialize_success!(deserializer.deserialize_uint32(), value);
    }
}

/// TC_SER_005: REQ_SER_040, REQ_SER_041, REQ_SER_042, REQ_SER_043, REQ_SER_044,
/// REQ_SER_045.
#[test]
fn serialize_deserialize_string() {
    let mut serializer = Serializer::new();

    let test_strings = ["", "hello", "world", "some/ip test string"];

    for str in test_strings {
        serializer.reset();
        serializer.serialize_string(str.as_bytes());
        let mut deserializer = Deserializer::new(serializer.get_buffer().clone());
        expect_deserialize_success!(deserializer.deserialize_string(), str.as_bytes());
    }
}

/// TC_SER_006: REQ_SER_060, REQ_SER_061, REQ_SER_062, REQ_SER_063.
#[test]
fn serialize_deserialize_array() {
    let mut serializer = Serializer::new();

    let test_array: Vec<u32> = vec![1, 2, 3, 4, 5];

    serializer.reset();
    serializer.serialize_array(&test_array);
    let mut deserializer = Deserializer::new(serializer.get_buffer().clone());

    // Per SOME/IP spec the length prefix is the byte length of the array data
    let length_result = deserializer.deserialize_uint32();
    assert!(length_result.is_success());
    assert_eq!(*length_result.get_value() as usize, test_array.len() * size_of::<u32>());
    let byte_length = *length_result.get_value();
    let array_length = byte_length as usize / size_of::<u32>();

    let array_result = deserializer.deserialize_array::<u32>(array_length);
    assert!(array_result.is_success());
    let result_array = array_result.get_value();
    assert_eq!(result_array.len(), test_array.len());
    for i in 0..test_array.len() {
        assert_eq!(result_array[i], test_array[i]);
    }
}

#[test]
fn complex_serialization() {
    let mut serializer = Serializer::new();

    // Serialize complex data
    serializer.serialize_uint32(0x12345678);
    serializer.serialize_string(b"SOME/IP");
    serializer.serialize_bool(true);
    serializer.serialize_uint16(0xABCD);

    // Verify buffer is not empty
    assert!(!serializer.get_buffer().is_empty());

    // Deserialize and verify
    let mut deserializer = Deserializer::new(serializer.get_buffer().clone());

    expect_deserialize_success!(deserializer.deserialize_uint32(), 0x12345678u32);
    expect_deserialize_success!(deserializer.deserialize_string(), b"SOME/IP");
    let bool_result = deserializer.deserialize_bool();
    assert!(bool_result.is_success());
    assert!(*bool_result.get_value());
    expect_deserialize_success!(deserializer.deserialize_uint16(), 0xABCD);
}

/// TC_SER_007: REQ_SER_004, REQ_SER_008.
#[test]
fn serialize_deserialize_uint64() {
    let mut serializer = Serializer::new();

    // Test boundary values and typical cases
    let test_values: [u64; 7] = [
        0, // Minimum
        1,
        0xFFFFFFFF,         // Max uint32
        0x100000000,        // Just above uint32 max
        0xFFFFFFFFFFFFFFFF, // Maximum uint64
        0x123456789ABCDEF0, // Arbitrary large value
        0x8000000000000000, // High bit set (sign bit in signed)
    ];

    for value in test_values {
        serializer.reset();
        serializer.serialize_uint64(value);

        // Verify buffer size is exactly 8 bytes
        assert_eq!(serializer.get_buffer().len(), 8);

        let mut deserializer = Deserializer::new(serializer.get_buffer().clone());
        let result = deserializer.deserialize_uint64();
        assert!(result.is_success(), "Failed for value: 0x{value:x}");
        assert_eq!(*result.get_value(), value);
    }
}

/// TC_SER_008: REQ_SER_010, REQ_SER_014.
#[test]
fn serialize_deserialize_int8() {
    let mut serializer = Serializer::new();

    let test_values: [i8; 5] = [
        0, // Zero
        1, -1,   // Small values
        127,  // Max positive
        -128, // Min negative
    ];

    for value in test_values {
        serializer.reset();
        serializer.serialize_int8(value);

        assert_eq!(serializer.get_buffer().len(), 1);

        let mut deserializer = Deserializer::new(serializer.get_buffer().clone());
        expect_deserialize_success!(deserializer.deserialize_int8(), value);
    }
}

/// TC_SER_009: REQ_SER_011, REQ_SER_015. TC_SER_015: REQ_SER_015.
#[test]
fn serialize_deserialize_int16() {
    let mut serializer = Serializer::new();

    let test_values: [i16; 7] = [
        0, // Zero
        1, -1,     // Small values
        32767,  // Max positive (0x7FFF)
        -32768, // Min negative (0x8000)
        12345, -12345, // Arbitrary values
    ];

    for value in test_values {
        serializer.reset();
        serializer.serialize_int16(value);

        assert_eq!(serializer.get_buffer().len(), 2);

        let mut deserializer = Deserializer::new(serializer.get_buffer().clone());
        expect_deserialize_success!(deserializer.deserialize_int16(), value);
    }
}

/// TC_SER_016: REQ_SER_016.
#[test]
fn serialize_deserialize_int32() {
    let mut serializer = Serializer::new();

    let test_values: [i32; 7] = [
        0, // Zero
        1,
        -1,          // Small values
        2147483647,  // Max positive (0x7FFFFFFF)
        -2147483648, // Min negative (0x80000000)
        123456789,
        -123456789, // Arbitrary values
    ];

    for value in test_values {
        serializer.reset();
        serializer.serialize_int32(value);

        assert_eq!(serializer.get_buffer().len(), 4);

        let mut deserializer = Deserializer::new(serializer.get_buffer().clone());
        expect_deserialize_success!(deserializer.deserialize_int32(), value);
    }
}

/// TC_SER_017: REQ_SER_017.
#[test]
fn serialize_deserialize_int64() {
    let mut serializer = Serializer::new();

    let test_values: [i64; 7] = [
        0, // Zero
        1,
        -1,                       // Small values
        9223372036854775807,      // Max positive
        -9223372036854775807 - 1, // Min negative
        123456789012345,
        -123456789012345, // Arbitrary values
    ];

    for value in test_values {
        serializer.reset();
        serializer.serialize_int64(value);

        assert_eq!(serializer.get_buffer().len(), 8);

        let mut deserializer = Deserializer::new(serializer.get_buffer().clone());
        expect_deserialize_success!(deserializer.deserialize_int64(), value);
    }
}

/// TC_SER_012: REQ_SER_030, REQ_SER_032.
#[test]
fn serialize_deserialize_float() {
    let mut serializer = Serializer::new();

    let test_values: [f32; 9] = [
        0.0, // Zero
        1.0,
        -1.0,          // Unit values
        3.14159265,    // Pi
        1.175494e-38,  // Near min positive normal
        3.402823e+38,  // Near max positive
        -3.402823e+38, // Near max negative
        0.000001,      // Small positive
        123456.789,    // Arbitrary
    ];

    for value in test_values {
        serializer.reset();
        serializer.serialize_float(value);

        // IEEE 754 float32 is 4 bytes
        assert_eq!(serializer.get_buffer().len(), 4);

        let mut deserializer = Deserializer::new(serializer.get_buffer().clone());
        let float_result = deserializer.deserialize_float();
        assert!(float_result.is_success());
        let result = *float_result.get_value();

        // The C++ compares approximately (EXPECT_FLOAT_EQ); the value comes back exact.
        assert_eq!(result, value, "Failed for value: {value}");
    }
}

/// TC_SER_013: REQ_SER_030, REQ_SER_032, REQ_SER_034, REQ_SER_035.
#[test]
fn serialize_deserialize_float_special_values() {
    let mut serializer = Serializer::new();

    // Test special IEEE 754 values
    let positive_infinity = f32::INFINITY;
    let negative_infinity = -f32::INFINITY;
    let nan_value = f32::NAN;

    // Positive infinity
    serializer.reset();
    serializer.serialize_float(positive_infinity);
    let mut deserializer = Deserializer::new(serializer.get_buffer().clone());
    let pos_inf_result = deserializer.deserialize_float();
    assert!(pos_inf_result.is_success());
    assert!(pos_inf_result.get_value().is_infinite());

    // Negative infinity
    serializer.reset();
    serializer.serialize_float(negative_infinity);
    deserializer = Deserializer::new(serializer.get_buffer().clone());
    let neg_inf_result = deserializer.deserialize_float();
    assert!(neg_inf_result.is_success());
    assert!(neg_inf_result.get_value().is_infinite());
    assert!(*neg_inf_result.get_value() < 0.0);

    // NaN (note: NaN != NaN, so we check with isnan)
    serializer.reset();
    serializer.serialize_float(nan_value);
    deserializer = Deserializer::new(serializer.get_buffer().clone());
    let nan_result = deserializer.deserialize_float();
    assert!(nan_result.is_success());
    assert!(nan_result.get_value().is_nan());
}

/// TC_SER_014: REQ_SER_031, REQ_SER_033.
#[test]
fn serialize_deserialize_double() {
    let mut serializer = Serializer::new();

    let test_values: [f64; 9] = [
        0.0, // Zero
        1.0,
        -1.0,                     // Unit values
        3.141592653589793,        // Pi with more precision
        2.2250738585072014e-308,  // Near min positive normal
        1.7976931348623157e+308,  // Near max positive
        -1.7976931348623157e+308, // Near max negative
        0.000000000001,           // Small positive
        123456789.123456789,      // Arbitrary with precision
    ];

    for value in test_values {
        serializer.reset();
        serializer.serialize_double(value);

        // IEEE 754 float64 (double) is 8 bytes
        assert_eq!(serializer.get_buffer().len(), 8);

        let mut deserializer = Deserializer::new(serializer.get_buffer().clone());
        let double_result = deserializer.deserialize_double();
        assert!(double_result.is_success());
        let result = *double_result.get_value();

        // The C++ compares approximately (EXPECT_DOUBLE_EQ); the value comes back exact.
        assert_eq!(result, value, "Failed for value: {value}");
    }
}

#[test]
fn serialize_deserialize_double_special_values() {
    let mut serializer = Serializer::new();

    // Test special IEEE 754 values for double
    let positive_infinity = f64::INFINITY;
    let negative_infinity = -f64::INFINITY;
    let nan_value = f64::NAN;

    // Positive infinity
    serializer.reset();
    serializer.serialize_double(positive_infinity);
    let mut deserializer = Deserializer::new(serializer.get_buffer().clone());
    let pos_inf_result = deserializer.deserialize_double();
    assert!(pos_inf_result.is_success());
    assert!(pos_inf_result.get_value().is_infinite());

    // Negative infinity
    serializer.reset();
    serializer.serialize_double(negative_infinity);
    deserializer = Deserializer::new(serializer.get_buffer().clone());
    let neg_inf_result = deserializer.deserialize_double();
    assert!(neg_inf_result.is_success());
    assert!(neg_inf_result.get_value().is_infinite());
    assert!(*neg_inf_result.get_value() < 0.0);

    // NaN
    serializer.reset();
    serializer.serialize_double(nan_value);
    deserializer = Deserializer::new(serializer.get_buffer().clone());
    let nan_result = deserializer.deserialize_double();
    assert!(nan_result.is_success());
    assert!(nan_result.get_value().is_nan());
}

// =============================================================================
// UT-SER-011: Fixed-Length Array Serialization (feat_req_someip_241)
// =============================================================================
#[test]
fn serialize_deserialize_uint8_array() {
    let mut serializer = Serializer::new();

    let test_array: Vec<u8> = vec![0x01, 0x02, 0x03, 0x04, 0x05, 0xFE, 0xFF];

    serializer.reset();
    serializer.serialize_array(&test_array);

    let mut deserializer = Deserializer::new(serializer.get_buffer().clone());
    let length_result = deserializer.deserialize_uint32();
    assert!(length_result.is_success());
    let byte_length = *length_result.get_value();
    assert_eq!(byte_length as usize, test_array.len() * size_of::<u8>());
    let length = byte_length as usize / size_of::<u8>();

    let array_result = deserializer.deserialize_array::<u8>(length);
    assert!(array_result.is_success());
    let result = array_result.get_value();
    assert_eq!(*result, test_array);
}

#[test]
fn serialize_deserialize_int16_array() {
    let mut serializer = Serializer::new();

    let test_array: Vec<i16> = vec![-32768, -1, 0, 1, 32767, 12345];

    serializer.reset();
    serializer.serialize_array(&test_array);

    let mut deserializer = Deserializer::new(serializer.get_buffer().clone());
    let length_result = deserializer.deserialize_uint32();
    assert!(length_result.is_success());
    let byte_length = *length_result.get_value();
    assert_eq!(byte_length as usize, test_array.len() * size_of::<i16>());
    let length = byte_length as usize / size_of::<i16>();

    let array_result = deserializer.deserialize_array::<i16>(length);
    assert!(array_result.is_success());
    let result = array_result.get_value();
    assert_eq!(*result, test_array);
}

#[test]
fn serialize_deserialize_float_array() {
    let mut serializer = Serializer::new();

    let test_array: Vec<f32> = vec![0.0, 1.0, -1.0, 3.14159, 1000000.5];

    serializer.reset();
    serializer.serialize_array(&test_array);

    let mut deserializer = Deserializer::new(serializer.get_buffer().clone());
    let length_result = deserializer.deserialize_uint32();
    assert!(length_result.is_success());
    let byte_length = *length_result.get_value();
    assert_eq!(byte_length as usize, test_array.len() * size_of::<f32>());
    let length = byte_length as usize / size_of::<f32>();

    let array_result = deserializer.deserialize_array::<f32>(length);
    assert!(array_result.is_success());
    let result = array_result.get_value();
    assert_eq!(result.len(), test_array.len());
    for i in 0..test_array.len() {
        assert_eq!(result[i], test_array[i]);
    }
}

#[test]
fn serialize_deserialize_empty_array() {
    let mut serializer = Serializer::new();

    let empty_array: Vec<u32> = Vec::new();

    serializer.reset();
    serializer.serialize_array(&empty_array);

    let mut deserializer = Deserializer::new(serializer.get_buffer().clone());
    let length_result = deserializer.deserialize_uint32();
    assert!(length_result.is_success());
    let byte_length = *length_result.get_value();
    assert_eq!(byte_length, 0);

    let array_result =
        deserializer.deserialize_array::<u32>(byte_length as usize / size_of::<u32>());
    assert!(array_result.is_success());
    let result = array_result.get_value();
    assert!(result.is_empty());
}

// =============================================================================
// UT-SER-012: Dynamic-Length Array with String Elements
// =============================================================================
#[test]
fn serialize_deserialize_string_array() {
    let mut serializer = Serializer::new();

    let test_array: Vec<Vec<u8>> =
        vec![b"hello".to_vec(), b"world".to_vec(), b"SOME/IP".to_vec(), b"".to_vec()];

    serializer.reset();
    serializer.serialize_array(&test_array);

    let mut deserializer = Deserializer::new(serializer.get_buffer().clone());
    let length_result = deserializer.deserialize_uint32();
    assert!(length_result.is_success());
    let byte_length = *length_result.get_value();
    assert_eq!(
        byte_length as usize,
        serializer.get_size() - size_of::<u32>(),
        "Byte length prefix must equal total serialized element data size"
    );

    let array_result = deserializer.deserialize_array::<Vec<u8>>(test_array.len());
    assert!(array_result.is_success());
    let result = array_result.get_value();
    assert_eq!(*result, test_array);
}

// =============================================================================
// Big-Endian Byte Order Verification (feat_req_someip_42)
// =============================================================================
#[test]
fn verify_big_endian_uint16() {
    let mut serializer = Serializer::new();

    // 0x1234 should serialize as [0x12, 0x34] in big-endian
    serializer.serialize_uint16(0x1234);

    let buffer = serializer.get_buffer();
    assert_eq!(buffer.len(), 2);
    assert_eq!(buffer[0], 0x12); // High byte first
    assert_eq!(buffer[1], 0x34); // Low byte second
}

#[test]
fn verify_big_endian_uint32() {
    let mut serializer = Serializer::new();

    // 0x12345678 should serialize as [0x12, 0x34, 0x56, 0x78] in big-endian
    serializer.serialize_uint32(0x12345678);

    let buffer = serializer.get_buffer();
    assert_eq!(buffer.len(), 4);
    assert_eq!(buffer[0], 0x12);
    assert_eq!(buffer[1], 0x34);
    assert_eq!(buffer[2], 0x56);
    assert_eq!(buffer[3], 0x78);
}

#[test]
fn verify_big_endian_uint64() {
    let mut serializer = Serializer::new();

    // 0x0102030405060708 should serialize as [0x01, 0x02, ..., 0x08] in big-endian
    serializer.serialize_uint64(0x0102030405060708);

    let buffer = serializer.get_buffer();
    assert_eq!(buffer.len(), 8);
    assert_eq!(buffer[0], 0x01);
    assert_eq!(buffer[1], 0x02);
    assert_eq!(buffer[2], 0x03);
    assert_eq!(buffer[3], 0x04);
    assert_eq!(buffer[4], 0x05);
    assert_eq!(buffer[5], 0x06);
    assert_eq!(buffer[6], 0x07);
    assert_eq!(buffer[7], 0x08);
}

#[test]
fn verify_big_endian_negative_int16() {
    let mut serializer = Serializer::new();

    // -1 (0xFFFF) should serialize as [0xFF, 0xFF] in big-endian
    serializer.serialize_int16(-1);

    let buffer = serializer.get_buffer();
    assert_eq!(buffer.len(), 2);
    assert_eq!(buffer[0], 0xFF);
    assert_eq!(buffer[1], 0xFF);
}

/// TC_SER_020: REQ_SER_050, REQ_SER_051, REQ_SER_052.
#[test]
fn align_to_4_bytes() {
    let mut serializer = Serializer::new();

    // Serialize 1 byte, then align to 4
    serializer.serialize_uint8(0x12);
    assert_eq!(serializer.get_size(), 1);

    serializer.align_to(4);
    assert_eq!(serializer.get_size(), 4); // Should be padded to 4 bytes

    // Verify padding is zeros
    let buffer = serializer.get_buffer();
    assert_eq!(buffer[0], 0x12);
    assert_eq!(buffer[1], 0x00); // Padding
    assert_eq!(buffer[2], 0x00); // Padding
    assert_eq!(buffer[3], 0x00); // Padding
}

/// TC_SER_021: REQ_SER_050, REQ_SER_051, REQ_SER_052.
#[test]
fn align_to_8_bytes() {
    let mut serializer = Serializer::new();

    // Serialize 3 bytes, then align to 8
    serializer.serialize_uint8(0x01);
    serializer.serialize_uint8(0x02);
    serializer.serialize_uint8(0x03);
    assert_eq!(serializer.get_size(), 3);

    serializer.align_to(8);
    assert_eq!(serializer.get_size(), 8); // Should be padded to 8 bytes
}

#[test]
fn align_already_aligned() {
    let mut serializer = Serializer::new();

    // Serialize 4 bytes, then align to 4 (should do nothing)
    serializer.serialize_uint32(0x12345678);
    assert_eq!(serializer.get_size(), 4);

    serializer.align_to(4);
    assert_eq!(serializer.get_size(), 4); // No change
}

#[test]
fn deserializer_align() {
    let mut serializer = Serializer::new();

    // Create buffer: [0x12, pad, pad, pad, 0x56, 0x78, 0x9A, 0xBC]
    serializer.serialize_uint8(0x12);
    serializer.align_to(4);
    serializer.serialize_uint32(0x56789ABC);

    let mut deserializer = Deserializer::new(serializer.get_buffer().clone());

    let byte_result = deserializer.deserialize_uint8();
    assert!(byte_result.is_success());
    let byte_val = *byte_result.get_value();
    assert_eq!(byte_val, 0x12);

    deserializer.align_to(4); // Skip padding

    let int_result = deserializer.deserialize_uint32();
    assert!(int_result.is_success());
    let int_val = *int_result.get_value();
    assert_eq!(int_val, 0x56789ABC);
}

// =============================================================================
// Boolean Low Bit Only (feat_req_someip_817)
// =============================================================================
#[test]
fn boolean_uses_lowest_bit_only() {
    let mut serializer = Serializer::new();

    // True should serialize as 0x01
    serializer.serialize_bool(true);
    assert_eq!(serializer.get_buffer()[0], 0x01);

    serializer.reset();

    // False should serialize as 0x00
    serializer.serialize_bool(false);
    assert_eq!(serializer.get_buffer()[0], 0x00);
}

// =============================================================================
// Deserializer Position and Navigation Tests
// =============================================================================
#[test]
fn deserializer_position_tracking() {
    let mut serializer = Serializer::new();
    serializer.serialize_uint32(0x12345678);
    serializer.serialize_uint16(0xABCD);
    serializer.serialize_uint8(0xFF);

    let mut deserializer = Deserializer::new(serializer.get_buffer().clone());

    assert_eq!(deserializer.get_position(), 0);
    assert_eq!(deserializer.get_remaining(), 7);

    let dummy32 = deserializer.deserialize_uint32();
    assert!(dummy32.is_success());
    assert_eq!(deserializer.get_position(), 4);
    assert_eq!(deserializer.get_remaining(), 3);

    let dummy16 = deserializer.deserialize_uint16();
    assert!(dummy16.is_success());
    assert_eq!(deserializer.get_position(), 6);
    assert_eq!(deserializer.get_remaining(), 1);

    let dummy8 = deserializer.deserialize_uint8();
    assert!(dummy8.is_success());
    assert_eq!(deserializer.get_position(), 7);
    assert_eq!(deserializer.get_remaining(), 0);
}

#[test]
fn deserializer_skip() {
    let mut serializer = Serializer::new();
    serializer.serialize_uint32(0x11111111);
    serializer.serialize_uint32(0x22222222);
    serializer.serialize_uint32(0x33333333);

    let mut deserializer = Deserializer::new(serializer.get_buffer().clone());

    deserializer.skip(4); // Skip first uint32
    expect_deserialize_success!(deserializer.deserialize_uint32(), 0x22222222u32);

    deserializer.skip(4); // Skip last uint32
    assert_eq!(deserializer.get_remaining(), 0);
}

#[test]
fn deserializer_set_position() {
    let mut serializer = Serializer::new();
    serializer.serialize_uint32(0x11111111);
    serializer.serialize_uint32(0x22222222);
    serializer.serialize_uint32(0x33333333);

    let mut deserializer = Deserializer::new(serializer.get_buffer().clone());

    // Jump to third uint32
    assert!(deserializer.set_position(8));
    expect_deserialize_success!(deserializer.deserialize_uint32(), 0x33333333u32);

    // Jump back to first
    assert!(deserializer.set_position(0));
    expect_deserialize_success!(deserializer.deserialize_uint32(), 0x11111111u32);

    // Invalid position should fail
    assert!(!deserializer.set_position(100));
}

#[test]
fn deserializer_reset() {
    let mut serializer = Serializer::new();
    serializer.serialize_uint32(0x12345678);

    let mut deserializer = Deserializer::new(serializer.get_buffer().clone());

    let reset_result = deserializer.deserialize_uint32();
    assert!(reset_result.is_success());
    assert_eq!(deserializer.get_position(), 4);

    deserializer.reset();
    assert_eq!(deserializer.get_position(), 0);
    expect_deserialize_success!(deserializer.deserialize_uint32(), 0x12345678u32);
}

// =============================================================================
// Complex Nested Serialization Scenario
// =============================================================================
#[test]
fn nested_data_structure() {
    let mut serializer = Serializer::new();

    // Simulate a complex struct:
    // - uint16 id
    // - uint32 timestamp
    // - float temperature
    // - bool active
    // - string name
    // - array<uint8> data

    serializer.serialize_uint16(0x1234); // id
    serializer.serialize_uint32(1702500000); // timestamp (unix)
    serializer.serialize_float(25.5); // temperature
    serializer.serialize_bool(true); // active
    serializer.serialize_string(b"Sensor01"); // name
    let data: Vec<u8> = vec![0xAA, 0xBB, 0xCC, 0xDD];
    serializer.serialize_array(&data); // data

    // Deserialize and verify
    let mut deserializer = Deserializer::new(serializer.get_buffer().clone());

    expect_deserialize_success!(deserializer.deserialize_uint16(), 0x1234u16);
    expect_deserialize_success!(deserializer.deserialize_uint32(), 1702500000u32);
    let float_result = deserializer.deserialize_float();
    assert!(float_result.is_success());
    assert_eq!(*float_result.get_value(), 25.5);
    let bool_result = deserializer.deserialize_bool();
    assert!(bool_result.is_success());
    assert!(*bool_result.get_value());
    expect_deserialize_success!(deserializer.deserialize_string(), b"Sensor01");

    let data_len_result = deserializer.deserialize_uint32();
    assert!(data_len_result.is_success());
    assert_eq!(*data_len_result.get_value(), 4);
    let data_len = *data_len_result.get_value();
    let array_result = deserializer.deserialize_array::<u8>(data_len as usize);
    assert!(array_result.is_success());
    let result_data = array_result.get_value();
    assert_eq!(*result_data, data);

    assert_eq!(deserializer.get_remaining(), 0);
}

// =============================================================================
// Buffer Move Semantics Test
// =============================================================================
#[test]
fn move_buffer() {
    let mut serializer = Serializer::new();
    serializer.serialize_uint32(0x12345678);
    serializer.serialize_uint32(0xABCDEF01);

    // Get size before move
    let size_before = serializer.get_size();
    assert_eq!(size_before, 8);

    let moved_buffer = serializer.move_buffer();

    assert_eq!(moved_buffer.len(), 8);

    // Verify contents
    let mut deserializer = Deserializer::new(moved_buffer.clone());
    expect_deserialize_success!(deserializer.deserialize_uint32(), 0x12345678u32);
    expect_deserialize_success!(deserializer.deserialize_uint32(), 0xABCDEF01u32);
}

/// TC_SER_030: REQ_SER_005_E01, REQ_SER_006_E01, REQ_SER_007_E01, REQ_SER_008_E01,
/// REQ_SER_070, REQ_SER_071, REQ_SER_072.
#[test]
fn deserialization_error_handling() {
    // Test that errors can be distinguished from valid data
    let mut serializer = Serializer::new();
    serializer.serialize_bool(true); // 1 byte of valid data

    let buffer = serializer.get_buffer().clone();
    assert_eq!(buffer.len(), 1);

    let mut deserializer = Deserializer::new(buffer.clone());

    // Valid deserialization should work
    let bool_result = deserializer.deserialize_bool();
    assert!(bool_result.is_success());
    assert!(*bool_result.get_value());

    // Attempting to read more data should fail with MALFORMED_MESSAGE
    let error_result = deserializer.deserialize_uint32(); // Need 4 bytes, only 0 left
    assert!(error_result.is_error());
    assert_eq!(error_result.get_error(), Result::MALFORMED_MESSAGE);

    // Demonstrate that this fixes the original issue:
    // Before: deserialize_bool() returned false for both "valid false" and "insufficient data"
    // After: We can distinguish between success with false value vs error
    let mut false_serializer = Serializer::new();
    false_serializer.serialize_bool(false); // 1 byte: valid false

    let mut false_deserializer = Deserializer::new(false_serializer.get_buffer().clone());
    let false_result = false_deserializer.deserialize_bool();

    // This should be success with false value, not an error
    assert!(false_result.is_success());
    assert!(!*false_result.get_value()); // Valid false, not error

    // If we try to read more, we get error
    let false_error = false_deserializer.deserialize_uint32();
    assert!(false_error.is_error());
    assert_eq!(false_error.get_error(), Result::MALFORMED_MESSAGE);
}

/// TC_SER_E01: REQ_SER_051_E01.
#[test]
fn string_length_exceeds_buffer() {
    let mut serializer = Serializer::new();
    serializer.serialize_uint32(1000);
    let partial_data: Vec<u8> = vec![b'A'; 50];
    for b in partial_data {
        serializer.serialize_uint8(b);
    }

    // deserialize_string() reads the length prefix internally,
    // so give it a fresh deserializer at offset 0
    let mut deserializer = Deserializer::new(serializer.get_buffer().clone());
    let string_result = deserializer.deserialize_string();
    assert!(string_result.is_error());
}

/// TC_SER_E02: REQ_SER_043_E02.
#[test]
fn dynamic_array_length_overflow() {
    let malicious: Vec<u8> = vec![0xFF, 0xFF, 0xFF, 0xFF];
    let mut deserializer = Deserializer::new(malicious.clone());
    let length_result = deserializer.deserialize_uint32();
    assert!(length_result.is_success());

    let array_result = deserializer.deserialize_array::<u32>(*length_result.get_value() as usize);
    assert!(array_result.is_error(), "Should reject array with length 0xFFFFFFFF");
}

/// TC_SER_E03: REQ_SER_042_E01.
#[test]
fn fixed_array_insufficient_buffer() {
    #[rustfmt::skip]
    let small_buffer: Vec<u8> = vec![0x00, 0x00, 0x00, 0x01,
                                     0x00, 0x00, 0x00, 0x02,
                                     0x00, 0x00, 0x00, 0x03,
                                     0x00, 0x00, 0x00, 0x04];
    let mut deserializer = Deserializer::new(small_buffer.clone());
    let result = deserializer.deserialize_array::<u32>(5);
    assert!(result.is_error(), "Should fail: need 5 uint32s but only 4 available");
}

/// TC_SER_E04: REQ_SER_034_E01.
#[test]
#[allow(clippy::eq_op)] // The C++ checks NaN != NaN in so many words.
fn float_nan_preservation() {
    let mut serializer = Serializer::new();
    let nan_val = f32::NAN;

    serializer.serialize_float(nan_val);
    let mut deserializer = Deserializer::new(serializer.get_buffer().clone());
    let result = deserializer.deserialize_float();
    assert!(result.is_success());
    assert!(result.get_value().is_nan(), "NaN should be preserved");
    assert!(result.get_value() != result.get_value(), "NaN != NaN must hold");
}

/// TC_SER_E05: REQ_SER_073_E01.
#[test]
fn read_from_empty_buffer() {
    let mut deserializer = Deserializer::new(Vec::new());
    let result = deserializer.deserialize_uint32();
    assert!(result.is_error());
    assert_eq!(result.get_error(), Result::MALFORMED_MESSAGE);
}

/// TC_SER_E06: REQ_SER_080_E01.
#[test]
fn alignment_exceeds_buffer() {
    let small_buffer: Vec<u8> = vec![0; 4];
    let mut deserializer = Deserializer::new(small_buffer.clone());
    deserializer.deserialize_uint8();
    deserializer.deserialize_uint8();
    deserializer.deserialize_uint8();

    deserializer.align_to(8);
    let read_result = deserializer.deserialize_uint32();
    assert!(
        read_result.is_error(),
        "Alignment to 8 at position 3 in 4-byte buffer should leave no room for further reads"
    );
}

/// TC_SER_E07: REQ_SER_010_E01.
#[test]
fn signed_integer_boundary() {
    let mut serializer = Serializer::new();
    serializer.serialize_int8(127);
    serializer.serialize_int8(-128);

    let mut deserializer = Deserializer::new(serializer.get_buffer().clone());
    let max_result = deserializer.deserialize_int8();
    assert!(max_result.is_success());
    assert_eq!(*max_result.get_value(), 127);

    let min_result = deserializer.deserialize_int8();
    assert!(min_result.is_success());
    assert_eq!(*min_result.get_value(), -128);
}

/// TC_SER_E07b: REQ_SER_010_E01.
#[test]
fn signed_integer_overflow() {
    // Write a value that can't fit in int8 using int16 serialization
    let mut serializer = Serializer::new();
    serializer.serialize_int16(200); // 200 > 127 — out of int8 range

    let _deserializer = Deserializer::new(serializer.get_buffer().clone());
    // Read as int8 — only reads 1 byte; the high byte of 200 (0x00C8) is 0x00,
    // so reading a single byte yields 0x00, which is valid int8.
    // Instead, push a raw byte 0x80 (128 unsigned = -128 signed), which IS valid.
    // True overflow testing requires an explicit range-check API, which
    // this serializer doesn't have. Verify boundary byte 0x80 reads as -128.
    let mut deser2 = Deserializer::new(vec![0x80]);
    let result = deser2.deserialize_int8();
    assert!(result.is_success());
    assert_eq!(*result.get_value(), -128);
}

/// TC_SER_E08: REQ_SER_056_E01.
#[test]
fn string_embedded_null() {
    let mut serializer = Serializer::new();
    let with_null: &[u8; 11] = b"hello\0world";
    serializer.serialize_string(with_null);

    let mut deserializer = Deserializer::new(serializer.get_buffer().clone());
    let result = deserializer.deserialize_string();
    assert!(result.is_success());
}

/// TC_SER_STRING_BOM_001: feat_req_someip_662, feat_req_someip_800, feat_req_someip_687.
/// Wire format: `[len=8][BOM EF BB BF]["test"][00]`.
#[test]
fn string_wire_format_with_bom_and_nul() {
    let mut serializer = Serializer::new();
    serializer.serialize_string(b"test");

    let buf = serializer.get_buffer();
    // Length field (u32 BE): BOM(3) + "test"(4) + NUL(1) = 8
    assert_eq!(buf.len(), 4 + 8); // 4-byte length + 8 bytes payload
    // Length = 0x00000008
    assert_eq!(buf[0], 0x00);
    assert_eq!(buf[1], 0x00);
    assert_eq!(buf[2], 0x00);
    assert_eq!(buf[3], 0x08);
    // BOM
    assert_eq!(buf[4], 0xEF);
    assert_eq!(buf[5], 0xBB);
    assert_eq!(buf[6], 0xBF);
    // "test"
    assert_eq!(buf[7], b't');
    assert_eq!(buf[8], b'e');
    assert_eq!(buf[9], b's');
    assert_eq!(buf[10], b't');
    // NUL
    assert_eq!(buf[11], 0x00);
}

/// TC_SER_STRING_BOM_002: feat_req_someip_662, feat_req_someip_800, feat_req_someip_687.
/// Empty string wire format: `[len=4][BOM EF BB BF][00]`.
#[test]
fn empty_string_wire_format() {
    let mut serializer = Serializer::new();
    serializer.serialize_string(b"");

    let buf = serializer.get_buffer();
    // Length = BOM(3) + NUL(1) = 4
    assert_eq!(buf.len(), 4 + 4);
    assert_eq!(buf[0], 0x00);
    assert_eq!(buf[1], 0x00);
    assert_eq!(buf[2], 0x00);
    assert_eq!(buf[3], 0x04);
    assert_eq!(buf[4], 0xEF);
    assert_eq!(buf[5], 0xBB);
    assert_eq!(buf[6], 0xBF);
    assert_eq!(buf[7], 0x00);
}

/// TC_SER_STRING_BOM_003: feat_req_someip_666.
#[test]
fn deserialize_string_missing_bom_rejected() {
    // Wire: [len=5][no BOM: 0x41 0x42 0x43 0x44][0x00]
    #[rustfmt::skip]
    let bad_wire: Vec<u8> = vec![
        0x00, 0x00, 0x00, 0x05,
        0x41, 0x42, 0x43, 0x44, 0x00,
    ];
    let mut deserializer = Deserializer::new(bad_wire.clone());
    let result = deserializer.deserialize_string();
    assert!(result.is_error());
    assert_eq!(result.get_error(), Result::MALFORMED_MESSAGE);
}

/// TC_SER_STRING_BOM_004: feat_req_someip_687.
#[test]
fn deserialize_string_missing_nul_rejected() {
    // Wire: [len=7][BOM EF BB BF]["test"] — no NUL
    #[rustfmt::skip]
    let no_nul: Vec<u8> = vec![
        0x00, 0x00, 0x00, 0x07,
        0xEF, 0xBB, 0xBF, b't', b'e', b's', b't',
    ];
    let mut deserializer = Deserializer::new(no_nul.clone());
    let result = deserializer.deserialize_string();
    assert!(result.is_error());
    assert_eq!(result.get_error(), Result::MALFORMED_MESSAGE);
}

/// TC_SER_STRING_BOM_005: feat_req_someip_562.
#[test]
fn string_no_unconditional_padding() {
    let mut serializer = Serializer::new();
    serializer.serialize_string(b"hi"); // BOM(3)+"hi"(2)+NUL(1) = 6
    // Total: 4 (len) + 6 (payload) = 10 bytes — NOT padded to 12
    assert_eq!(serializer.get_size(), 10);
}

/// TC_SER_E09: REQ_SER_080_E02.
#[test]
fn multiple_alignments() {
    let mut serializer = Serializer::new();
    for i in 0..50i32 {
        serializer.serialize_uint8((i & 0xFF) as u8);
        serializer.align_to(4);
    }
    assert!(!serializer.get_buffer().is_empty());
}

/// TC_SER_E10: REQ_SER_090_E01.
#[test]
fn enum_boundary_values() {
    // A C++ enum holds any value of its underlying type after a cast, so this is a
    // one-byte struct with named constants (rust/PORTING.md, rule 12).
    #[derive(Debug, PartialEq)]
    struct TestEnum(u8);
    impl TestEnum {
        const MIN: TestEnum = TestEnum(0);
        const MAX: TestEnum = TestEnum(255);
    }

    let mut serializer = Serializer::new();
    serializer.serialize_uint8(TestEnum::MIN.0);
    serializer.serialize_uint8(TestEnum::MAX.0);

    let mut deserializer = Deserializer::new(serializer.get_buffer().clone());
    let min_result = deserializer.deserialize_uint8();
    assert!(min_result.is_success());
    assert_eq!(TestEnum(*min_result.get_value()), TestEnum::MIN);

    let max_result = deserializer.deserialize_uint8();
    assert!(max_result.is_success());
    assert_eq!(TestEnum(*max_result.get_value()), TestEnum::MAX);
}

/// TC_SER_E11: REQ_SER_040_E02.
#[test]
fn deeply_nested_array() {
    // Build nested arrays by writing length-prefixed sub-arrays.
    // Each level: serialize_uint32(remaining_bytes) then the inner content.
    // 10 nesting levels, innermost contains a single uint32.
    let mut serializer = Serializer::new();
    const DEPTH: u32 = 10;
    // Inner payload: 4 bytes for a uint32
    // Each nesting adds 4 bytes for the length prefix
    // Total size = 4 * (depth + 1) = 44 bytes
    for i in 0..DEPTH {
        let inner_size = 4 * (DEPTH - i);
        serializer.serialize_uint32(inner_size);
    }
    serializer.serialize_uint32(0xDEADBEEF);

    let mut deserializer = Deserializer::new(serializer.get_buffer().clone());
    for i in 0..DEPTH {
        let len = deserializer.deserialize_uint32();
        assert!(len.is_success(), "Nesting level {i} length read failed");
    }
    let inner = deserializer.deserialize_uint32();
    assert!(inner.is_success());
    assert_eq!(*inner.get_value(), 0xDEADBEEF);

    let extra = deserializer.deserialize_uint32();
    assert!(extra.is_error(), "Should fail after buffer exhaustion");
}

// =============================================================================
// Regression tests for spec-compliance bugs
// =============================================================================

/// TC_SER_REG_001: serialize_array length prefix must be byte count, not element count.
///
/// Regression: serialize_array wrote element count but deserialize_dynamic_array
/// interpreted the prefix as byte count, causing incorrect deserialization
/// for types where sizeof(T) > 1.
#[test]
fn array_length_prefix_is_byte_count() {
    let mut serializer = Serializer::new();
    let array: Vec<u32> = vec![0x11111111, 0x22222222, 0x33333333];

    serializer.serialize_array(&array);
    let buf = serializer.get_buffer();

    // First 4 bytes are the length prefix (big-endian uint32)
    assert!(buf.len() >= 4);
    let length_prefix = ((buf[0] as u32) << 24)
        | ((buf[1] as u32) << 16)
        | ((buf[2] as u32) << 8)
        | (buf[3] as u32);

    assert_eq!(
        length_prefix as usize,
        3 * size_of::<u32>(),
        "Length prefix must be byte count (12), not element count (3)"
    );
}

/// TC_SER_REG_002: deserialize_dynamic_array correctly interprets byte-length prefix.
#[test]
fn dynamic_array_round_trip() {
    let mut serializer = Serializer::new();
    let original: Vec<u16> = vec![0x1111, 0x2222, 0x3333, 0x4444];

    serializer.serialize_array(&original);
    let mut deserializer = Deserializer::new(serializer.get_buffer().clone());

    let result = deserializer.deserialize_dynamic_array::<u16>();
    assert!(result.is_success());
    let recovered = result.get_value();
    assert_eq!(*recovered, original);
}

/// TC_SER_REG_003: uint64 serialization produces correct big-endian wire bytes.
///
/// Regression: the old code used a byte-swap pattern that assumed
/// little-endian host, breaking on big-endian targets. The new code
/// uses portable MSB-first extraction.
#[test]
fn uint64_big_endian_wire_bytes() {
    let mut serializer = Serializer::new();
    serializer.serialize_uint64(0x0102030405060708);

    let buf = serializer.get_buffer();
    assert_eq!(buf.len(), 8);
    assert_eq!(buf[0], 0x01);
    assert_eq!(buf[1], 0x02);
    assert_eq!(buf[2], 0x03);
    assert_eq!(buf[3], 0x04);
    assert_eq!(buf[4], 0x05);
    assert_eq!(buf[5], 0x06);
    assert_eq!(buf[6], 0x07);
    assert_eq!(buf[7], 0x08);
}

/// TC_SER_REG_004: uint64 deserialization from known big-endian bytes.
#[test]
fn uint64_deserialize_from_big_endian() {
    let be_bytes: Vec<u8> = vec![0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08];
    let mut deserializer = Deserializer::new(be_bytes.clone());
    let result = deserializer.deserialize_uint64();
    assert!(result.is_success());
    assert_eq!(*result.get_value(), 0x0102030405060708);
}

/// TC_SER_REG_005: int64 round-trip preserves negative values.
#[test]
fn int64_negative_round_trip() {
    let mut serializer = Serializer::new();
    serializer.serialize_int64(-1);
    serializer.serialize_int64(i64::MIN);
    serializer.serialize_int64(i64::MAX);

    let mut deserializer = Deserializer::new(serializer.get_buffer().clone());
    expect_deserialize_success!(deserializer.deserialize_int64(), -1i64);
    expect_deserialize_success!(deserializer.deserialize_int64(), i64::MIN);
    expect_deserialize_success!(deserializer.deserialize_int64(), i64::MAX);
}

/// TC_SER_REG_006: serialize_array + deserialize_dynamic_array for uint8_t.
#[test]
fn dynamic_array_uint8_round_trip() {
    let mut serializer = Serializer::new();
    let original: Vec<u8> = vec![0xAA, 0xBB, 0xCC];

    serializer.serialize_array(&original);
    let mut deserializer = Deserializer::new(serializer.get_buffer().clone());

    let result = deserializer.deserialize_dynamic_array::<u8>();
    assert!(result.is_success());
    assert_eq!(*result.get_value(), original);
}
