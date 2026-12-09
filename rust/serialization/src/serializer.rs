// Copyright 2026 Mist Tecnologia LTDA. All rights reserved.
// SPDX-License-Identifier: Apache-2.0
//
// Ported from include/serialization/serializer.h and src/serialization/serializer.cpp,
// Copyright (c) 2025 Vinicius Tadeu Zein.

//! The serializer and deserializer, ported from `serialization/serializer.h` and
//! `src/serialization/serializer.cpp`.

use opensomeip_common::Result;
use opensomeip_platform::buffer_pool::ByteBuffer;
use opensomeip_platform::containers::{String, Vector};

/// Result of a deserialization operation.
///
/// It either contains the successfully deserialized value, or indicates an error
/// condition (e.g., insufficient data). [`into_result`](Self::into_result) gives the
/// standard type.
#[derive(Clone, Debug, PartialEq)]
pub struct DeserializationResult<T> {
    value: Option<T>,
    error: Result,
}

impl<T> Default for DeserializationResult<T> {
    /// No value, and `NOT_INITIALIZED`: what the C++ default constructor leaves.
    fn default() -> Self {
        Self { value: None, error: Result::NOT_INITIALIZED }
    }
}

impl<T> DeserializationResult<T> {
    /// Create a successful result with a value.
    pub fn success(value: T) -> Self {
        Self { value: Some(value), error: Result::SUCCESS }
    }

    /// Create an error result.
    pub fn error(error_code: Result) -> Self {
        Self { value: None, error: error_code }
    }

    /// Check if the operation was successful.
    pub fn is_success(&self) -> bool {
        self.error == Result::SUCCESS
    }

    /// Check if the operation failed.
    pub fn is_error(&self) -> bool {
        self.error != Result::SUCCESS
    }

    /// Get the error code (only valid if `is_error()` returns true).
    pub fn get_error(&self) -> Result {
        self.error
    }

    /// Get the value (only valid if `is_success()` returns true). Aborts if there is
    /// none, as the C++ does.
    pub fn get_value(&self) -> &T {
        match &self.value {
            Some(value) => value,
            None => no_value(),
        }
    }

    /// Get the value with move semantics (only valid if `is_success()` returns true).
    /// Aborts if there is none, as the C++ does.
    pub fn move_value(self) -> T {
        match self.value {
            Some(value) => value,
            None => no_value(),
        }
    }

    /// The value, or the error code.
    pub fn into_result(self) -> core::result::Result<T, Result> {
        self.value.ok_or(self.error)
    }
}

/// The C++ calls `std::abort()`; the build aborts on panic.
#[cold]
fn no_value() -> ! {
    panic!("DeserializationResult holds no value")
}

/// A type an array may hold: the types the C++ `serialize_array` and `deserialize_array`
/// templates accept. Any other element type fails to compile, as it does there.
pub trait Element: Sized {
    /// What `sizeof(T)` is in the C++ build. `deserialize_dynamic_array` divides the
    /// array's byte length by it.
    const SIZE_OF: usize;

    /// Appends the value to `serializer`.
    fn serialize(&self, serializer: &mut Serializer);

    /// Reads a value from `deserializer`.
    fn deserialize(deserializer: &mut Deserializer) -> DeserializationResult<Self>;
}

macro_rules! element {
    ($type:ty, $size:expr, $serialize:ident, $deserialize:ident) => {
        impl Element for $type {
            const SIZE_OF: usize = $size;

            fn serialize(&self, serializer: &mut Serializer) {
                serializer.$serialize(*self);
            }

            fn deserialize(deserializer: &mut Deserializer) -> DeserializationResult<Self> {
                deserializer.$deserialize()
            }
        }
    };
}

element!(bool, 1, serialize_bool, deserialize_bool);
element!(u8, 1, serialize_uint8, deserialize_uint8);
element!(u16, 2, serialize_uint16, deserialize_uint16);
element!(u32, 4, serialize_uint32, deserialize_uint32);
element!(u64, 8, serialize_uint64, deserialize_uint64);
element!(i8, 1, serialize_int8, deserialize_int8);
element!(i16, 2, serialize_int16, deserialize_int16);
element!(i32, 4, serialize_int32, deserialize_int32);
element!(i64, 8, serialize_int64, deserialize_int64);
element!(f32, 4, serialize_float, deserialize_float);
element!(f64, 8, serialize_double, deserialize_double);

impl Element for String {
    /// `sizeof(std::string)` in libstdc++: a pointer, a length, and sixteen bytes of
    /// inline storage. A dynamic array of strings is accepted only when its byte length
    /// is a multiple of this, which is what the C++ does, whatever it meant to do.
    const SIZE_OF: usize = 2 * size_of::<usize>() + 16;

    fn serialize(&self, serializer: &mut Serializer) {
        serializer.serialize_string(self);
    }

    fn deserialize(deserializer: &mut Deserializer) -> DeserializationResult<Self> {
        deserializer.deserialize_string()
    }
}

/// SOME/IP data serializer.
///
/// This class provides serialization capabilities for SOME/IP data types following the
/// SOME/IP serialization rules (big-endian, aligned).
///
/// Satisfies feat_req_someip_600, feat_req_someip_601, feat_req_someip_602,
/// feat_req_someip_231.
#[derive(Debug)]
pub struct Serializer {
    buffer: ByteBuffer,
}

impl Default for Serializer {
    fn default() -> Self {
        Self::new()
    }
}

impl Serializer {
    /// Constructor.
    pub fn new() -> Self {
        Self { buffer: ByteBuffer::with_capacity(1024) } // Pre-allocate reasonable size
    }

    /// Reset the serializer (clear buffer).
    pub fn reset(&mut self) {
        self.buffer.clear();
    }

    // Basic type serialization

    /// Serialize boolean value. Implements REQ_SER_020.
    pub fn serialize_bool(&mut self, value: bool) {
        self.buffer.push(if value { 0x01 } else { 0x00 });
    }

    /// Serialize uint8 value (single byte, no endian conversion).
    /// Implements REQ_SER_001, REQ_SER_001_E01.
    pub fn serialize_uint8(&mut self, value: u8) {
        self.buffer.push(value);
    }

    /// Serialize uint16 value in Big Endian byte order.
    /// Implements REQ_SER_002, REQ_SER_002_E01.
    pub fn serialize_uint16(&mut self, value: u16) {
        self.buffer.extend_from_slice(&value.to_be_bytes());
    }

    /// Serialize uint32 value in Big Endian byte order.
    /// Implements REQ_SER_003, REQ_SER_003_E01.
    pub fn serialize_uint32(&mut self, value: u32) {
        self.buffer.extend_from_slice(&value.to_be_bytes());
    }

    /// Serialize uint64 value in Big Endian byte order.
    /// Implements REQ_SER_004, REQ_SER_004_E01.
    pub fn serialize_uint64(&mut self, value: u64) {
        self.buffer.extend_from_slice(&value.to_be_bytes());
    }

    /// Serialize int8 value (single byte, two's complement).
    /// Implements REQ_SER_010, REQ_SER_010_E01.
    pub fn serialize_int8(&mut self, value: i8) {
        self.buffer.push(value as u8);
    }

    /// Serialize int16 value in Big Endian byte order. Implements REQ_SER_011.
    pub fn serialize_int16(&mut self, value: i16) {
        self.buffer.extend_from_slice(&value.to_be_bytes());
    }

    /// Serialize int32 value in Big Endian byte order. Implements REQ_SER_012.
    pub fn serialize_int32(&mut self, value: i32) {
        self.buffer.extend_from_slice(&value.to_be_bytes());
    }

    /// Serialize int64 value in Big Endian byte order. Implements REQ_SER_013.
    pub fn serialize_int64(&mut self, value: i64) {
        self.buffer.extend_from_slice(&value.to_be_bytes());
    }

    /// Serialize float value using IEEE 754 in Big Endian.
    /// Implements REQ_SER_030, REQ_SER_030_E01.
    pub fn serialize_float(&mut self, value: f32) {
        self.serialize_uint32(value.to_bits());
    }

    /// Serialize double value using IEEE 754 in Big Endian.
    /// Implements REQ_SER_031, REQ_SER_031_E01.
    pub fn serialize_double(&mut self, value: f64) {
        self.serialize_uint64(value.to_bits());
    }

    /// Serialize dynamic UTF-8 string per Open SOME/IP spec.
    ///
    /// Wire format: `[length u32][BOM EF BB BF][utf8 data][0x00]`. Length = BOM(3) +
    /// data + NUL(1), excludes the length field itself.
    ///
    /// Satisfies feat_req_someip_662, feat_req_someip_800, feat_req_someip_687,
    /// feat_req_someip_562. Implements REQ_SER_040, REQ_SER_041, REQ_SER_042,
    /// REQ_SER_040_E01, REQ_SER_040_E02, REQ_SER_042_E01, REQ_SER_050, REQ_SER_051,
    /// REQ_SER_050_E01, REQ_SER_050_E02.
    pub fn serialize_string(&mut self, value: &[u8]) {
        let data_len = value.len() as u32;
        let wire_length = 3u32.wrapping_add(data_len).wrapping_add(1); // BOM + data + NUL
        self.serialize_uint32(wire_length);

        // UTF-8 BOM
        self.buffer.extend_from_slice(&[0xEF, 0xBB, 0xBF]);

        // String data
        self.buffer.extend_from_slice(value);

        // NUL terminator
        self.buffer.push(0x00);
    }

    /// Array serialization: a length prefix, then each element.
    pub fn serialize_array<T: Element>(&mut self, array: &[T]) {
        // Per SOME/IP spec: length prefix is byte length of the serialized array data.
        // Write a placeholder, serialize elements, then back-fill with actual byte
        // length.
        let length_pos = self.buffer.len();
        self.serialize_uint32(0);
        let data_start = self.buffer.len();

        for element in array {
            element.serialize(self);
        }

        // Back-fill the byte length (guard against overflow beyond uint32_t). On
        // overflow, roll back the entire serialize_array call (including the
        // placeholder) so the buffer is left in its pre-call state rather than
        // containing a misleading zero-length prefix.
        let Ok(byte_length) = u32::try_from(self.buffer.len() - data_start) else {
            self.buffer.truncate(length_pos);
            return;
        };
        self.buffer[length_pos..data_start].copy_from_slice(&byte_length.to_be_bytes());
    }

    // Get serialized data

    /// What has been serialized.
    pub fn get_buffer(&self) -> &ByteBuffer {
        &self.buffer
    }

    /// Takes what has been serialized, and leaves the serializer empty.
    pub fn move_buffer(&mut self) -> ByteBuffer {
        core::mem::take(&mut self.buffer)
    }

    /// How many bytes have been serialized.
    pub fn get_size(&self) -> usize {
        self.buffer.len()
    }

    // Utility methods

    /// Align buffer to specified boundary by adding padding bytes.
    ///
    /// Implements REQ_SER_050, REQ_SER_051, REQ_SER_052, REQ_SER_080, REQ_SER_081,
    /// REQ_SER_082, REQ_SER_080_E01, REQ_SER_080_E02.
    pub fn align_to(&mut self, alignment: usize) {
        if alignment == 0 {
            return;
        }
        let padding_needed = (alignment - (self.buffer.len() % alignment)) % alignment;
        self.add_padding(padding_needed);
    }

    /// Add explicit padding bytes to buffer. Implements REQ_SER_052, REQ_SER_081.
    pub fn add_padding(&mut self, bytes: usize) {
        self.buffer.resize(self.buffer.len() + bytes, 0x00);
    }
}

/// SOME/IP data deserializer.
///
/// This class provides deserialization capabilities for SOME/IP data types following
/// the SOME/IP serialization rules.
///
/// Implements REQ_SER_005, REQ_SER_006, REQ_SER_007, REQ_SER_008, REQ_SER_014,
/// REQ_SER_015, REQ_SER_016, REQ_SER_017, REQ_SER_021, REQ_SER_022, REQ_SER_023,
/// REQ_SER_024, REQ_SER_032, REQ_SER_033, REQ_SER_034, REQ_SER_035, REQ_SER_043,
/// REQ_SER_044, REQ_SER_045, REQ_SER_046, REQ_SER_047, REQ_SER_053, REQ_SER_054,
/// REQ_SER_055, REQ_SER_056, REQ_SER_061, REQ_SER_062, REQ_SER_063, REQ_SER_071,
/// REQ_SER_072.
#[derive(Debug)]
pub struct Deserializer {
    buffer: ByteBuffer,
    position: usize,
}

impl Deserializer {
    /// Constructor with data ownership: deserializes from `data`. The C++ constructor
    /// that copies its argument is this one given a clone.
    pub fn new(data: ByteBuffer) -> Self {
        Self { buffer: data, position: 0 }
    }

    /// Reset position to beginning. Implements REQ_SER_075.
    pub fn reset(&mut self) {
        self.position = 0;
    }

    /// The next `N` bytes, or `None` if fewer remain. Nothing is consumed then.
    fn read<const N: usize>(&mut self) -> Option<[u8; N]> {
        let end = self.position.checked_add(N)?;
        let bytes = self.buffer.get(self.position..end)?.try_into().ok()?;
        self.position = end;
        Some(bytes)
    }

    /// A value read from the next `N` bytes, or `MALFORMED_MESSAGE` if fewer remain.
    fn value<T, const N: usize>(&mut self, from: fn([u8; N]) -> T) -> DeserializationResult<T> {
        match self.read() {
            Some(bytes) => DeserializationResult::success(from(bytes)),
            None => DeserializationResult::error(Result::MALFORMED_MESSAGE),
        }
    }

    // Basic type deserialization

    /// Deserialize boolean value. Implements REQ_SER_021, REQ_SER_020_E01.
    pub fn deserialize_bool(&mut self) -> DeserializationResult<bool> {
        self.value(|[byte]| byte != 0x00)
    }

    /// Deserialize uint8 value. Implements REQ_SER_005, REQ_SER_005_E01.
    pub fn deserialize_uint8(&mut self) -> DeserializationResult<u8> {
        self.value(u8::from_be_bytes)
    }

    /// Deserialize uint16 value from Big Endian. Implements REQ_SER_006,
    /// REQ_SER_006_E01.
    pub fn deserialize_uint16(&mut self) -> DeserializationResult<u16> {
        self.value(u16::from_be_bytes)
    }

    /// Deserialize uint32 value from Big Endian. Implements REQ_SER_007,
    /// REQ_SER_007_E01.
    pub fn deserialize_uint32(&mut self) -> DeserializationResult<u32> {
        self.value(u32::from_be_bytes)
    }

    /// Deserialize uint64 value from Big Endian. Implements REQ_SER_008,
    /// REQ_SER_008_E01.
    pub fn deserialize_uint64(&mut self) -> DeserializationResult<u64> {
        self.value(u64::from_be_bytes)
    }

    /// Deserialize int8 value.
    pub fn deserialize_int8(&mut self) -> DeserializationResult<i8> {
        self.value(i8::from_be_bytes)
    }

    /// Deserialize int16 value from Big Endian. Implements REQ_SER_015.
    pub fn deserialize_int16(&mut self) -> DeserializationResult<i16> {
        self.value(i16::from_be_bytes)
    }

    /// Deserialize int32 value from Big Endian. Implements REQ_SER_016.
    pub fn deserialize_int32(&mut self) -> DeserializationResult<i32> {
        self.value(i32::from_be_bytes)
    }

    /// Deserialize int64 value from Big Endian. Implements REQ_SER_017.
    pub fn deserialize_int64(&mut self) -> DeserializationResult<i64> {
        self.value(i64::from_be_bytes)
    }

    /// Deserialize float value from IEEE 754 Big Endian. Implements REQ_SER_032,
    /// REQ_SER_032_E01.
    pub fn deserialize_float(&mut self) -> DeserializationResult<f32> {
        self.value(f32::from_be_bytes)
    }

    /// Deserialize double value from IEEE 754 Big Endian. Implements REQ_SER_033,
    /// REQ_SER_033_E01.
    pub fn deserialize_double(&mut self) -> DeserializationResult<f64> {
        self.value(f64::from_be_bytes)
    }

    /// Deserialize dynamic UTF-8 string per Open SOME/IP spec.
    ///
    /// Wire format: `[length u32][BOM EF BB BF][utf8 data][0x00]`. Length = BOM(3) +
    /// data + NUL(1), excludes the length field itself. The data is not checked to be
    /// UTF-8, as in the C++.
    ///
    /// Satisfies feat_req_someip_662, feat_req_someip_800, feat_req_someip_687,
    /// feat_req_someip_666, feat_req_someip_562. Implements REQ_SER_043, REQ_SER_044,
    /// REQ_SER_045, REQ_SER_043_E01, REQ_SER_047_E01.
    pub fn deserialize_string(&mut self) -> DeserializationResult<String> {
        let length_result = self.deserialize_uint32();
        if length_result.is_error() {
            return DeserializationResult::error(length_result.get_error());
        }
        let length = length_result.move_value() as usize;

        // Minimum: BOM(3) + NUL(1) = 4 bytes
        if length < 4 {
            return DeserializationResult::error(Result::MALFORMED_MESSAGE);
        }

        if self.position > self.buffer.len() || length > self.buffer.len() - self.position {
            return DeserializationResult::error(Result::MALFORMED_MESSAGE);
        }
        let field = &self.buffer[self.position..self.position + length];

        // Validate UTF-8 BOM (feat_req_someip_666)
        if field[..3] != [0xEF, 0xBB, 0xBF] {
            return DeserializationResult::error(Result::MALFORMED_MESSAGE);
        }

        // Validate trailing NUL (feat_req_someip_687)
        if field[length - 1] != 0x00 {
            return DeserializationResult::error(Result::MALFORMED_MESSAGE);
        }

        // Extract string data: skip BOM(3), exclude trailing NUL(1)
        let result = field[3..length - 1].to_vec();
        self.position += length;

        DeserializationResult::success(result)
    }

    /// Array deserialization: `length` elements.
    pub fn deserialize_array<T: Element>(
        &mut self,
        length: usize,
    ) -> DeserializationResult<Vector<T>> {
        // The C++ refuses a length above the vector's max_size().
        if length > isize::MAX as usize / size_of::<T>().max(1) {
            return DeserializationResult::error(Result::MALFORMED_MESSAGE);
        }

        let mut result = Vector::new();
        for _ in 0..length {
            let element_result = T::deserialize(self);
            if element_result.is_error() {
                return DeserializationResult::error(element_result.get_error());
            }
            result.push(element_result.move_value());
        }

        DeserializationResult::success(result)
    }

    /// Dynamic array deserialization with length validation.
    pub fn deserialize_dynamic_array<T: Element>(&mut self) -> DeserializationResult<Vector<T>> {
        // Read length prefix (in bytes)
        let length_result = self.deserialize_uint32();
        if length_result.is_error() {
            return DeserializationResult::error(length_result.get_error());
        }
        let byte_length = length_result.move_value() as usize;

        // Validate that byte length is multiple of element size (REQ_SER_082_E01)
        if !byte_length.is_multiple_of(T::SIZE_OF) {
            return DeserializationResult::error(Result::MALFORMED_MESSAGE);
        }

        // Deserialize array elements
        self.deserialize_array(byte_length / T::SIZE_OF)
    }

    // Status and navigation

    /// Whether the position is within the data.
    pub fn is_valid(&self) -> bool {
        self.position <= self.buffer.len()
    }

    /// Where the next read starts.
    pub fn get_position(&self) -> usize {
        self.position
    }

    /// How many bytes are left to read. Implements REQ_SER_074.
    pub fn get_remaining(&self) -> usize {
        self.buffer.len() - self.position
    }

    /// Set deserializer position (bounds-checked). Implements REQ_SER_073.
    pub fn set_position(&mut self, pos: usize) -> bool {
        let valid = pos <= self.buffer.len();
        if valid {
            self.position = pos;
        }
        valid
    }

    /// Moves the position on by `bytes`, or to the end if fewer remain.
    pub fn skip(&mut self, bytes: usize) {
        self.position = self.position.saturating_add(bytes).min(self.buffer.len());
    }

    // Utility methods

    /// Align deserializer position to specified boundary.
    /// Implements REQ_SER_080, REQ_SER_081, REQ_SER_082.
    pub fn align_to(&mut self, alignment: usize) {
        if alignment == 0 {
            return;
        }
        let padding = (alignment - (self.position % alignment)) % alignment;
        self.skip(padding);
    }
}
