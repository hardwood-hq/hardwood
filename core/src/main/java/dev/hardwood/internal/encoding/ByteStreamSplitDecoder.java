/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.encoding;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteOrder;

import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.reader.ParquetReadException;

/// Decoder for BYTE_STREAM_SPLIT, the layout [ByteStreamSplitEncoder] writes: byte `b` of value
/// `i` sits at `at + b * stride + i`, where `stride` is the number of values the streams hold.
///
/// The static methods read values where they lie in the page and keep no state, so a reader can
/// start at any value; an instance reads a page's values in order through them, as a
/// [ValueDecoder]. Every method reads only bytes of the values it is asked for, nothing past them.
public final class ByteStreamSplitDecoder implements ValueDecoder {

    private static final VarHandle LONG = MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.LITTLE_ENDIAN);

    /// The masks of a transpose's three stages: every other byte, every other two bytes, every
    /// other four bytes.
    private static final long BYTES_1 = 0x00FF00FF00FF00FFL;
    private static final long BYTES_2 = 0x0000FFFF0000FFFFL;
    private static final long BYTES_4 = 0x00000000FFFFFFFFL;

    private final byte[] data;
    private final int at;
    private final int stride;
    /// The values read or passed over so far.
    private int pos;

    private ByteStreamSplitDecoder(byte[] data, int at, int stride) {
        this.data = data;
        this.at = at;
        this.stride = stride;
    }

    /// A decoder of the `nonNull` values of a fixed-width numeric `type` in the value section
    /// `[offset, limit)` of `data`: byte `b` of value `i` at `offset + b * nonNull + i`.
    ///
    /// @throws ParquetReadException if the section does not hold exactly those values
    public static ByteStreamSplitDecoder of(PhysicalType type, int nonNull, byte[] data, int offset, int limit) {
        long bytes = (long) nonNull * PlainDecoder.width(type);
        if (bytes != limit - offset) {
            throw new ParquetReadException("BYTE_STREAM_SPLIT value section holds " + (limit - offset)
                    + " bytes, not the " + bytes + " of its " + nonNull + " " + type + " values");
        }
        return new ByteStreamSplitDecoder(data, offset, Math.max(1, nonNull));
    }

    @Override
    public void readInts(int[] out, int destPos, int n) {
        decodeInts(data, at + pos, stride, out, destPos, n);
        pos += n;
    }

    @Override
    public void readLongs(long[] out, int destPos, int n) {
        decodeLongs(data, at + pos, stride, out, destPos, n);
        pos += n;
    }

    @Override
    public void readFloats(float[] out, int destPos, int n) {
        decodeFloats(data, at + pos, stride, out, destPos, n);
        pos += n;
    }

    @Override
    public void readDoubles(double[] out, int destPos, int n) {
        decodeDoubles(data, at + pos, stride, out, destPos, n);
        pos += n;
    }

    @Override
    public void skip(int n) {
        pos += n;
    }

    @Override
    public ByteStreamSplitDecoder copy() {
        return new ByteStreamSplitDecoder(data, at, stride);
    }

    /// The value at index `i` of four byte streams `stride` apart from `at`, little-endian.
    private static int decodeInt(byte[] data, int at, int stride, int i) {
        int b = at + i;
        return (data[b] & 0xFF)
                | (data[b + stride] & 0xFF) << 8
                | (data[b + 2 * stride] & 0xFF) << 16
                | (data[b + 3 * stride] & 0xFF) << 24;
    }

    /// The value at index `i` of eight byte streams `stride` apart from `at`, little-endian.
    private static long decodeLong(byte[] data, int at, int stride, int i) {
        int b = at + i;
        return (data[b] & 0xFFL)
                | (data[b + stride] & 0xFFL) << 8
                | (data[b + 2 * stride] & 0xFFL) << 16
                | (data[b + 3 * stride] & 0xFFL) << 24
                | (data[b + 4 * stride] & 0xFFL) << 32
                | (data[b + 5 * stride] & 0xFFL) << 40
                | (data[b + 6 * stride] & 0xFFL) << 48
                | (data[b + 7 * stride] & 0xFFL) << 56;
    }

    /// Writes values `[0, n)` of `width` byte streams `stride` apart from `at` end to end into
    /// `dest` from `destOffset`, `width` bytes each: the layout `PLAIN` gives them.
    public static void decodeFixed(byte[] data, int at, int stride, int width, int n, byte[] dest, int destOffset) {
        for (int b = 0; b < width; b++) {
            int from = at + b * stride;
            int to = destOffset + b;
            for (int v = 0; v < n; v++) {
                dest[to + v * width] = data[from + v];
            }
        }
    }

    /// The bits a transpose stage swaps between words `a` and `b`: the blocks of `a` at the odd
    /// positions of `mask`'s pattern against those of `b` at its even ones, `shift` bits apart.
    /// The stage is `a ^= t << shift` and `b ^= t`.
    private static long swapped(long a, long b, int shift, long mask) {
        return ((a >>> shift) ^ b) & mask;
    }

    // The bulk methods below write values `[0, length)` of the streams from `at` to `out` from
    // `destPos`, with one loop per type so that nothing is dispatched per value. Eight values at a
    // time, the streams are read as one word each and transposed in registers: word `k` holds byte
    // `k` of the eight values, and after the transpose word `j` holds value `j` (of four streams,
    // the low half of word `j` value `j` and the high half value `j + 4`). Each word read lies
    // within its stream's bytes of the run; the values left over after the last eight are put
    // together a byte at a time.

    /// Writes `length` `INT32` values to `out` from `destPos`.
    public static void decodeInts(byte[] data, int at, int stride, int[] out, int destPos, int length) {
        int i = 0;
        for (; i + Long.BYTES <= length; i += Long.BYTES) {
            int p = at + i;
            long w0 = (long) LONG.get(data, p);
            long w1 = (long) LONG.get(data, p + stride);
            long w2 = (long) LONG.get(data, p + 2 * stride);
            long w3 = (long) LONG.get(data, p + 3 * stride);
            long t = swapped(w0, w1, 8, BYTES_1); w0 ^= t << 8; w1 ^= t;
            t = swapped(w2, w3, 8, BYTES_1); w2 ^= t << 8; w3 ^= t;
            t = swapped(w0, w2, 16, BYTES_2); w0 ^= t << 16; w2 ^= t;
            t = swapped(w1, w3, 16, BYTES_2); w1 ^= t << 16; w3 ^= t;
            int d = destPos + i;
            out[d] = (int) w0;
            out[d + 1] = (int) w1;
            out[d + 2] = (int) w2;
            out[d + 3] = (int) w3;
            out[d + 4] = (int) (w0 >>> 32);
            out[d + 5] = (int) (w1 >>> 32);
            out[d + 6] = (int) (w2 >>> 32);
            out[d + 7] = (int) (w3 >>> 32);
        }
        for (; i < length; i++) {
            out[destPos + i] = decodeInt(data, at, stride, i);
        }
    }

    /// Writes `length` `FLOAT` values to `out` from `destPos`.
    public static void decodeFloats(byte[] data, int at, int stride, float[] out, int destPos, int length) {
        int i = 0;
        for (; i + Long.BYTES <= length; i += Long.BYTES) {
            int p = at + i;
            long w0 = (long) LONG.get(data, p);
            long w1 = (long) LONG.get(data, p + stride);
            long w2 = (long) LONG.get(data, p + 2 * stride);
            long w3 = (long) LONG.get(data, p + 3 * stride);
            long t = swapped(w0, w1, 8, BYTES_1); w0 ^= t << 8; w1 ^= t;
            t = swapped(w2, w3, 8, BYTES_1); w2 ^= t << 8; w3 ^= t;
            t = swapped(w0, w2, 16, BYTES_2); w0 ^= t << 16; w2 ^= t;
            t = swapped(w1, w3, 16, BYTES_2); w1 ^= t << 16; w3 ^= t;
            int d = destPos + i;
            out[d] = Float.intBitsToFloat((int) w0);
            out[d + 1] = Float.intBitsToFloat((int) w1);
            out[d + 2] = Float.intBitsToFloat((int) w2);
            out[d + 3] = Float.intBitsToFloat((int) w3);
            out[d + 4] = Float.intBitsToFloat((int) (w0 >>> 32));
            out[d + 5] = Float.intBitsToFloat((int) (w1 >>> 32));
            out[d + 6] = Float.intBitsToFloat((int) (w2 >>> 32));
            out[d + 7] = Float.intBitsToFloat((int) (w3 >>> 32));
        }
        for (; i < length; i++) {
            out[destPos + i] = Float.intBitsToFloat(decodeInt(data, at, stride, i));
        }
    }

    /// Writes `length` `INT64` values to `out` from `destPos`.
    public static void decodeLongs(byte[] data, int at, int stride, long[] out, int destPos, int length) {
        int i = 0;
        for (; i + Long.BYTES <= length; i += Long.BYTES) {
            int p = at + i;
            long w0 = (long) LONG.get(data, p);
            long w1 = (long) LONG.get(data, p += stride);
            long w2 = (long) LONG.get(data, p += stride);
            long w3 = (long) LONG.get(data, p += stride);
            long w4 = (long) LONG.get(data, p += stride);
            long w5 = (long) LONG.get(data, p += stride);
            long w6 = (long) LONG.get(data, p += stride);
            long w7 = (long) LONG.get(data, p + stride);
            long t = swapped(w0, w1, 8, BYTES_1); w0 ^= t << 8; w1 ^= t;
            t = swapped(w2, w3, 8, BYTES_1); w2 ^= t << 8; w3 ^= t;
            t = swapped(w4, w5, 8, BYTES_1); w4 ^= t << 8; w5 ^= t;
            t = swapped(w6, w7, 8, BYTES_1); w6 ^= t << 8; w7 ^= t;
            t = swapped(w0, w2, 16, BYTES_2); w0 ^= t << 16; w2 ^= t;
            t = swapped(w1, w3, 16, BYTES_2); w1 ^= t << 16; w3 ^= t;
            t = swapped(w4, w6, 16, BYTES_2); w4 ^= t << 16; w6 ^= t;
            t = swapped(w5, w7, 16, BYTES_2); w5 ^= t << 16; w7 ^= t;
            t = swapped(w0, w4, 32, BYTES_4); w0 ^= t << 32; w4 ^= t;
            t = swapped(w1, w5, 32, BYTES_4); w1 ^= t << 32; w5 ^= t;
            t = swapped(w2, w6, 32, BYTES_4); w2 ^= t << 32; w6 ^= t;
            t = swapped(w3, w7, 32, BYTES_4); w3 ^= t << 32; w7 ^= t;
            int d = destPos + i;
            out[d] = w0;
            out[d + 1] = w1;
            out[d + 2] = w2;
            out[d + 3] = w3;
            out[d + 4] = w4;
            out[d + 5] = w5;
            out[d + 6] = w6;
            out[d + 7] = w7;
        }
        for (; i < length; i++) {
            out[destPos + i] = decodeLong(data, at, stride, i);
        }
    }

    /// Writes `length` `DOUBLE` values to `out` from `destPos`.
    public static void decodeDoubles(byte[] data, int at, int stride, double[] out, int destPos, int length) {
        int i = 0;
        for (; i + Long.BYTES <= length; i += Long.BYTES) {
            int p = at + i;
            long w0 = (long) LONG.get(data, p);
            long w1 = (long) LONG.get(data, p += stride);
            long w2 = (long) LONG.get(data, p += stride);
            long w3 = (long) LONG.get(data, p += stride);
            long w4 = (long) LONG.get(data, p += stride);
            long w5 = (long) LONG.get(data, p += stride);
            long w6 = (long) LONG.get(data, p += stride);
            long w7 = (long) LONG.get(data, p + stride);
            long t = swapped(w0, w1, 8, BYTES_1); w0 ^= t << 8; w1 ^= t;
            t = swapped(w2, w3, 8, BYTES_1); w2 ^= t << 8; w3 ^= t;
            t = swapped(w4, w5, 8, BYTES_1); w4 ^= t << 8; w5 ^= t;
            t = swapped(w6, w7, 8, BYTES_1); w6 ^= t << 8; w7 ^= t;
            t = swapped(w0, w2, 16, BYTES_2); w0 ^= t << 16; w2 ^= t;
            t = swapped(w1, w3, 16, BYTES_2); w1 ^= t << 16; w3 ^= t;
            t = swapped(w4, w6, 16, BYTES_2); w4 ^= t << 16; w6 ^= t;
            t = swapped(w5, w7, 16, BYTES_2); w5 ^= t << 16; w7 ^= t;
            t = swapped(w0, w4, 32, BYTES_4); w0 ^= t << 32; w4 ^= t;
            t = swapped(w1, w5, 32, BYTES_4); w1 ^= t << 32; w5 ^= t;
            t = swapped(w2, w6, 32, BYTES_4); w2 ^= t << 32; w6 ^= t;
            t = swapped(w3, w7, 32, BYTES_4); w3 ^= t << 32; w7 ^= t;
            int d = destPos + i;
            out[d] = Double.longBitsToDouble(w0);
            out[d + 1] = Double.longBitsToDouble(w1);
            out[d + 2] = Double.longBitsToDouble(w2);
            out[d + 3] = Double.longBitsToDouble(w3);
            out[d + 4] = Double.longBitsToDouble(w4);
            out[d + 5] = Double.longBitsToDouble(w5);
            out[d + 6] = Double.longBitsToDouble(w6);
            out[d + 7] = Double.longBitsToDouble(w7);
        }
        for (; i < length; i++) {
            out[destPos + i] = Double.longBitsToDouble(decodeLong(data, at, stride, i));
        }
    }
}
