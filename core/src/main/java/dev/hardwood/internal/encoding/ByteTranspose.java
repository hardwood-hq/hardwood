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

/// Transposes blocks of bytes held in `long` words, the operation between values and their
/// `BYTE_STREAM_SPLIT` streams: of eight values of eight bytes each, word `k` of the result holds
/// byte `k` of every value. The transpose is its own inverse, so it serves both directions.
final class ByteTranspose {

    private static final VarHandle LONG = MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.LITTLE_ENDIAN);

    /// The masks of a transpose's three stages: every other byte, every other two bytes, every
    /// other four bytes.
    static final long BYTES_1 = 0x00FF00FF00FF00FFL;
    static final long BYTES_2 = 0x0000FFFF0000FFFFL;
    static final long BYTES_4 = 0x00000000FFFFFFFFL;

    private ByteTranspose() {
    }

    /// The bits a transpose stage swaps between words `a` and `b`: the blocks of `a` at the odd
    /// positions of `mask`'s pattern against those of `b` at its even ones, `shift` bits apart.
    /// The stage is `a ^= t << shift` and `b ^= t`.
    static long swapped(long a, long b, int shift, long mask) {
        return ((a >>> shift) ^ b) & mask;
    }

    /// The low halves of `a` and `b`, that of `a` in the low half of the result.
    static long lowHalves(long a, long b) {
        return a & BYTES_4 | b << 32;
    }

    /// The high halves of `a` and `b`, that of `a` in the low half of the result.
    static long highHalves(long a, long b) {
        return a >>> 32 | b & ~BYTES_4;
    }

    /// Transposes eight values of four bytes each, value `j` in the low half of word `j` and value
    /// `j + 4` in its high half, and writes byte `k` of the eight, in order, as the eight bytes of
    /// `dest` from `at + k * stride`.
    static void scatter(long w0, long w1, long w2, long w3, byte[] dest, int at, int stride) {
        long t = swapped(w0, w1, 8, BYTES_1); w0 ^= t << 8; w1 ^= t;
        t = swapped(w2, w3, 8, BYTES_1); w2 ^= t << 8; w3 ^= t;
        t = swapped(w0, w2, 16, BYTES_2); w0 ^= t << 16; w2 ^= t;
        t = swapped(w1, w3, 16, BYTES_2); w1 ^= t << 16; w3 ^= t;
        LONG.set(dest, at, w0);
        LONG.set(dest, at + stride, w1);
        LONG.set(dest, at + 2 * stride, w2);
        LONG.set(dest, at + 3 * stride, w3);
    }

    /// Writes byte `k` of the eight values of eight bytes each `v0` to `v7`, in order, as the eight
    /// bytes of `dest` from `at + k * stride`.
    static void scatter(long v0, long v1, long v2, long v3, long v4, long v5, long v6, long v7,
                        byte[] dest, int at, int stride) {
        scatter(lowHalves(v0, v4), lowHalves(v1, v5), lowHalves(v2, v6), lowHalves(v3, v7), dest, at, stride);
        scatter(highHalves(v0, v4), highHalves(v1, v5), highHalves(v2, v6), highHalves(v3, v7), dest,
                at + 4 * stride, stride);
    }

    /// Transposes the block of eight rows of eight bytes, row `j` in `source` from
    /// `from + j * sourceStride`, into eight rows in `dest`, row `k` from `at + k * stride`.
    static void block(byte[] source, int from, int sourceStride, byte[] dest, int at, int stride) {
        scatter((long) LONG.get(source, from),
                (long) LONG.get(source, from + sourceStride),
                (long) LONG.get(source, from + 2 * sourceStride),
                (long) LONG.get(source, from + 3 * sourceStride),
                (long) LONG.get(source, from + 4 * sourceStride),
                (long) LONG.get(source, from + 5 * sourceStride),
                (long) LONG.get(source, from + 6 * sourceStride),
                (long) LONG.get(source, from + 7 * sourceStride),
                dest, at, stride);
    }

    /// Transposes `rows` rows of `columns` bytes, row `j` in `source` from `from + j * sourceStride`,
    /// into `columns` rows of `rows` bytes in `dest`, row `k` from `at + k * stride`: in blocks of
    /// eight by eight, and a byte at a time for the rows and columns left over after the last eight.
    static void transpose(byte[] source, int from, int sourceStride, int rows, int columns, byte[] dest, int at,
                          int stride) {
        int blockRows = rows & -Long.BYTES;
        int blockColumns = columns & -Long.BYTES;
        for (int k = 0; k < blockColumns; k += Long.BYTES) {
            for (int j = 0; j < blockRows; j += Long.BYTES) {
                block(source, from + j * sourceStride + k, sourceStride, dest, at + k * stride + j, stride);
            }
        }
        for (int k = 0; k < columns; k++) {
            for (int j = k < blockColumns ? blockRows : 0; j < rows; j++) {
                dest[at + k * stride + j] = source[from + j * sourceStride + k];
            }
        }
    }
}
