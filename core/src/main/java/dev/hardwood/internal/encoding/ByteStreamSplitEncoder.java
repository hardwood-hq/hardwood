/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.encoding;

import dev.hardwood.metadata.Encoding;

/// Encoder for BYTE_STREAM_SPLIT, the layout [ByteStreamSplitDecoder] reads in place.
///
/// A value's K bytes are scattered across K streams, stream `k` holding byte `k` of every value
/// in turn, and the streams are written one after another. The encoded length is exactly the
/// plain length — this encoding changes no page's size at all.
///
/// What it changes is what the codec afterwards can do. Neighbouring floating-point values
/// typically agree in their exponent and high mantissa bits and differ in the low ones, so a
/// stream of like-positioned bytes is far more repetitive than the interleaved values are. Its
/// whole payoff is therefore a property of the compression that follows it, which is why it is
/// asked for rather than chosen by measurement.
///
/// Holds no state, so one instance serves every column.
public final class ByteStreamSplitEncoder implements ValueEncoder {

    public static final ByteStreamSplitEncoder INSTANCE = new ByteStreamSplitEncoder();

    private ByteStreamSplitEncoder() {
    }

    @Override
    public Encoding encoding() {
        return Encoding.BYTE_STREAM_SPLIT;
    }

    /// Stream `k` holds byte `k` of each value little-endian, which is byte `k` of what `PLAIN`
    /// would have written.
    @Override
    public void encodeInts(int[] values, int from, int count, ByteArrayBuilder out) {
        int at = out.reserve(PlainEncoder.fixedWidthLength(count, Integer.BYTES));
        byte[] dest = out.array();
        for (int i = 0; i < count; i++) {
            int value = values[from + i];
            for (int k = 0; k < Integer.BYTES; k++) {
                dest[at + k * count + i] = (byte) (value >>> (Byte.SIZE * k));
            }
        }
    }

    @Override
    public void encodeLongs(long[] values, int from, int count, ByteArrayBuilder out) {
        int at = out.reserve(PlainEncoder.fixedWidthLength(count, Long.BYTES));
        byte[] dest = out.array();
        for (int i = 0; i < count; i++) {
            long value = values[from + i];
            for (int k = 0; k < Long.BYTES; k++) {
                dest[at + k * count + i] = (byte) (value >>> (Byte.SIZE * k));
            }
        }
    }

    /// The bits are taken raw, so a `NaN` keeps the payload it was written with rather than a
    /// canonical one.
    @Override
    public void encodeFloats(float[] values, int from, int count, ByteArrayBuilder out) {
        int at = out.reserve(PlainEncoder.fixedWidthLength(count, Float.BYTES));
        byte[] dest = out.array();
        for (int i = 0; i < count; i++) {
            int value = Float.floatToRawIntBits(values[from + i]);
            for (int k = 0; k < Float.BYTES; k++) {
                dest[at + k * count + i] = (byte) (value >>> (Byte.SIZE * k));
            }
        }
    }

    /// Takes the bits raw, as [#encodeFloats] does.
    @Override
    public void encodeDoubles(double[] values, int from, int count, ByteArrayBuilder out) {
        int at = out.reserve(PlainEncoder.fixedWidthLength(count, Double.BYTES));
        byte[] dest = out.array();
        for (int i = 0; i < count; i++) {
            long value = Double.doubleToRawLongBits(values[from + i]);
            for (int k = 0; k < Double.BYTES; k++) {
                dest[at + k * count + i] = (byte) (value >>> (Byte.SIZE * k));
            }
        }
    }

    /// Every value being `typeLength` bytes and stored end to end, the range is one contiguous
    /// run from `offsets[from]`, which the streams are read from directly.
    @Override
    public void encodeFixedLenByteArrays(byte[] data, int[] offsets, int typeLength, int from, int count,
                                         ByteArrayBuilder out) {
        int at = out.reserve(PlainEncoder.fixedWidthLength(count, typeLength));
        byte[] dest = out.array();
        int start = offsets[from];
        for (int k = 0; k < typeLength; k++) {
            int stream = at + k * count;
            int source = start + k;
            for (int i = 0; i < count; i++) {
                dest[stream + i] = data[source];
                source += typeLength;
            }
        }
    }
}
