/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.encoding;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;

import dev.hardwood.metadata.Encoding;

/// Encoder for the PLAIN encoding, the layout the reader's `PLAIN` value readers
/// (`NumericPageValues.plain`, `BinaryPageValues.plain`) read in place.
///
/// Fixed-width values are written little-endian at their width, `FLOAT` and `DOUBLE` as their
/// IEEE-754 bits; booleans are bit-packed, eight to a byte, least-significant bit first; a
/// `BYTE_ARRAY` value is a 4-byte little-endian length followed by its bytes, and a
/// `FIXED_LEN_BYTE_ARRAY` value its bytes alone. A dictionary page body is the dictionary's
/// entries in this encoding, which the `byte[][]` forms write for a binary dictionary.
///
/// Holds no state, so one instance serves every column.
public final class PlainEncoder implements ValueEncoder {

    public static final PlainEncoder INSTANCE = new PlainEncoder();

    private PlainEncoder() {
    }

    @Override
    public Encoding encoding() {
        return Encoding.PLAIN;
    }

    @Override
    public void encodeInts(int[] values, int from, int count, ByteArrayBuilder out) {
        littleEndian(out, fixedWidthLength(count, Integer.BYTES)).asIntBuffer().put(values, from, count);
    }

    @Override
    public void encodeLongs(long[] values, int from, int count, ByteArrayBuilder out) {
        littleEndian(out, fixedWidthLength(count, Long.BYTES)).asLongBuffer().put(values, from, count);
    }

    @Override
    public void encodeFloats(float[] values, int from, int count, ByteArrayBuilder out) {
        littleEndian(out, fixedWidthLength(count, Float.BYTES)).asFloatBuffer().put(values, from, count);
    }

    @Override
    public void encodeDoubles(double[] values, int from, int count, ByteArrayBuilder out) {
        littleEndian(out, fixedWidthLength(count, Double.BYTES)).asDoubleBuffer().put(values, from, count);
    }

    /// The output restarts the run at bit 0 of its first byte, because a page's value section
    /// begins on a byte boundary wherever the page was cut.
    @Override
    public void encodeBooleans(long[] values, int from, int count, ByteArrayBuilder out) {
        ByteBuffer dest = littleEndian(out, (count + Byte.SIZE - 1) / Byte.SIZE);
        int i = 0;
        for (; count - i >= Long.SIZE; i += Long.SIZE) {
            dest.putLong(bits(values, from + i, Long.SIZE));
        }
        if (i < count) {
            long tail = bits(values, from + i, count - i);
            while (dest.hasRemaining()) {
                dest.put((byte) tail);
                tail >>>= Byte.SIZE;
            }
        }
    }

    /// The `count` bits of `values` from bit `from`, 1 to 64 of them, in the low bits of the
    /// result; the bits above them are zero.
    private static long bits(long[] values, int from, int count) {
        int word = from >>> 6;
        int shift = from & 63;
        long bits = values[word] >>> shift;
        if (shift + count > Long.SIZE) {
            bits |= values[word + 1] << -shift;
        }
        return bits & (-1L >>> -count);
    }

    @Override
    public void encodeByteArrays(byte[] data, int[] offsets, int from, int count, ByteArrayBuilder out) {
        int at = out.reserve(Math.toIntExact((long) Integer.BYTES * count + offsets[from + count] - offsets[from]));
        byte[] dest = out.array();
        for (int i = 0; i < count; i++) {
            int start = offsets[from + i];
            int valueLength = offsets[from + i + 1] - start;
            writeIntLittleEndian(dest, at, valueLength);
            at += Integer.BYTES;
            System.arraycopy(data, start, dest, at, valueLength);
            at += valueLength;
        }
    }

    @Override
    public void encodeFixedLenByteArrays(byte[] data, int[] offsets, int typeLength, int from, int count,
                                         ByteArrayBuilder out) {
        int at = out.reserve(fixedWidthLength(count, typeLength));
        byte[] dest = out.array();
        for (int i = 0; i < count; i++) {
            int start = offsets[from + i];
            int valueLength = offsets[from + i + 1] - start;
            requireTypeLength(valueLength, typeLength);
            System.arraycopy(data, start, dest, at, valueLength);
            at += valueLength;
        }
    }

    /// Appends the first `count` of `values` as `BYTE_ARRAY` values.
    public void encodeByteArrays(byte[][] values, int count, ByteArrayBuilder out) {
        long length = 0;
        for (int i = 0; i < count; i++) {
            length += Integer.BYTES + values[i].length;
        }
        int at = out.reserve(Math.toIntExact(length));
        byte[] dest = out.array();
        for (int i = 0; i < count; i++) {
            byte[] value = values[i];
            writeIntLittleEndian(dest, at, value.length);
            at += Integer.BYTES;
            System.arraycopy(value, 0, dest, at, value.length);
            at += value.length;
        }
    }

    /// Appends the first `count` of `values` as `FIXED_LEN_BYTE_ARRAY` values.
    ///
    /// @throws IllegalArgumentException if a value is not `typeLength` bytes long
    public void encodeFixedLenByteArrays(byte[][] values, int count, int typeLength, ByteArrayBuilder out) {
        int at = out.reserve(fixedWidthLength(count, typeLength));
        byte[] dest = out.array();
        for (int i = 0; i < count; i++) {
            byte[] value = values[i];
            requireTypeLength(value.length, typeLength);
            System.arraycopy(value, 0, dest, at, value.length);
            at += value.length;
        }
    }

    private static void requireTypeLength(int valueLength, int typeLength) {
        if (valueLength != typeLength) {
            throw new IllegalArgumentException("FIXED_LEN_BYTE_ARRAY value has length " + valueLength
                    + " but the column's type length is " + typeLength);
        }
    }

    /// Writes `value` little-endian at `at`, the length prefix form a `BYTE_ARRAY` value carries.
    private static void writeIntLittleEndian(byte[] dest, int at, int value) {
        dest[at] = (byte) value;
        dest[at + 1] = (byte) (value >>> 8);
        dest[at + 2] = (byte) (value >>> 16);
        dest[at + 3] = (byte) (value >>> 24);
    }

    /// The bytes `count` values of `width` bytes each take.
    ///
    /// @throws ArithmeticException if that overflows an `int`
    static int fixedWidthLength(int count, int width) {
        return Math.multiplyExact(count, width);
    }

    /// A little-endian view of `length` bytes reserved at the end of `out`.
    private static ByteBuffer littleEndian(ByteArrayBuilder out, int length) {
        // The offset into a local before the array: reserving may replace it.
        int at = out.reserve(length);
        return ByteBuffer.wrap(out.array(), at, length).order(ByteOrder.LITTLE_ENDIAN);
    }
}
