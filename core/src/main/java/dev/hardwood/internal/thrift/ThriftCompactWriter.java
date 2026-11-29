/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.thrift;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;

import dev.hardwood.internal.encoding.Uleb128;

/// Writer for Thrift Compact Protocol, the inverse of [ThriftCompactReader].
/// Reference: https://github.com/apache/thrift/blob/master/doc/specs/thrift-compact-protocol.md
public class ThriftCompactWriter {

    private static final int INITIAL_CAPACITY = 64;

    private byte[] buffer = new byte[INITIAL_CAPACITY];
    private int length;
    private short lastFieldId = 0;

    /// Write a field header. Field ids within a struct must be written in
    /// increasing order so the compact short-form delta encoding applies.
    ///
    /// @param fieldId the Thrift field id
    /// @param type the field type
    public void writeFieldBegin(int fieldId, ThriftCompactConstants.FieldType type) {
        int delta = fieldId - lastFieldId;
        if (delta > 0 && delta <= 15) {
            write((delta << 4) | type.code());
        }
        else {
            write(type.code());
            writeZigzag(fieldId);
        }
        lastFieldId = (short) fieldId;
    }

    /// Write a boolean field. A boolean field carries no payload in the compact protocol:
    /// the value is the field header's type code, so the header is the whole field.
    ///
    /// @param fieldId the Thrift field id
    /// @param value the boolean value
    public void writeBool(int fieldId, boolean value) {
        writeFieldBegin(fieldId, value
                ? ThriftCompactConstants.FieldType.BOOLEAN_TRUE
                : ThriftCompactConstants.FieldType.BOOLEAN_FALSE);
    }

    /// Write the STOP marker that terminates a struct's fields.
    public void writeFieldStop() {
        write(ThriftCompactConstants.STOP);
    }

    /// Write a list header.
    ///
    /// @param size number of elements
    /// @param elementType the element type
    public void writeListBegin(int size, ThriftCompactConstants.ElementType elementType) {
        if (size < ThriftCompactConstants.LONG_FORM_SIZE) {
            write((size << 4) | elementType.code());
        }
        else {
            write((ThriftCompactConstants.LONG_FORM_SIZE << 4) | elementType.code());
            writeVarint(size);
        }
    }

    /// Write an i8 value (no field header). An i8 is a single plain byte, not a zigzag
    /// varint, so [#writeI32] cannot stand in for it.
    public void writeByte(byte value) {
        write(value);
    }

    /// Write a zigzag-encoded i32 value (no field header).
    public void writeI32(int value) {
        writeZigzag(value);
    }

    /// Write a zigzag-encoded i64 value (no field header).
    public void writeI64(long value) {
        writeZigzag(value);
    }

    /// Write a length-prefixed binary value (no field header).
    public void writeBinary(byte[] value) {
        writeVarint(value.length);
        ensureCapacity(value.length);
        System.arraycopy(value, 0, buffer, length, value.length);
        length += value.length;
    }

    /// Write a length-prefixed UTF-8 string value (no field header).
    public void writeString(String value) {
        writeBinary(value.getBytes(StandardCharsets.UTF_8));
    }

    /// Save the current last field id and reset it for writing a nested struct,
    /// mirroring [ThriftCompactReader#pushFieldIdContext].
    public short pushFieldIdContext() {
        short saved = lastFieldId;
        lastFieldId = 0;
        return saved;
    }

    /// Restore the last field id after writing a nested struct.
    public void popFieldIdContext(short savedFieldId) {
        lastFieldId = savedFieldId;
    }

    /// Returns the serialized bytes written so far.
    public byte[] toByteArray() {
        return Arrays.copyOf(buffer, length);
    }

    /// Returns the number of bytes written so far.
    public int size() {
        return length;
    }

    private void writeZigzag(long value) {
        writeVarint((value << 1) ^ (value >> 63));
    }

    private void writeVarint(long value) {
        ensureCapacity(Uleb128.MAX_BYTES);
        length = Uleb128.write(value, buffer, length);
    }

    private void write(int b) {
        ensureCapacity(1);
        buffer[length++] = (byte) b;
    }

    private void ensureCapacity(int extra) {
        if (extra > buffer.length - length) {
            buffer = Arrays.copyOf(buffer, Math.max(Math.addExact(length, extra), buffer.length * 2));
        }
    }
}
