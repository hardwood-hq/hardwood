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
/// Values are scattered eight at a time ([ByteTranspose]), those left over after the last eight a
/// byte at a time. Of a `FIXED_LEN_BYTE_ARRAY`, only whole groups of eight streams are; the
/// remaining streams are written a byte at a time.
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
        int i = 0;
        for (; i + Long.BYTES <= count; i += Long.BYTES) {
            int v = from + i;
            ByteTranspose.scatter(
                    ByteTranspose.lowHalves(values[v], values[v + 4]),
                    ByteTranspose.lowHalves(values[v + 1], values[v + 5]),
                    ByteTranspose.lowHalves(values[v + 2], values[v + 6]),
                    ByteTranspose.lowHalves(values[v + 3], values[v + 7]),
                    dest, at + i, count);
        }
        for (; i < count; i++) {
            scatterValue(values[from + i], Integer.BYTES, dest, at + i, count);
        }
    }

    @Override
    public void encodeLongs(long[] values, int from, int count, ByteArrayBuilder out) {
        int at = out.reserve(PlainEncoder.fixedWidthLength(count, Long.BYTES));
        byte[] dest = out.array();
        int i = 0;
        for (; i + Long.BYTES <= count; i += Long.BYTES) {
            int v = from + i;
            ByteTranspose.scatter(
                    values[v], values[v + 1],
                    values[v + 2], values[v + 3],
                    values[v + 4], values[v + 5],
                    values[v + 6], values[v + 7],
                    dest, at + i, count);
        }
        for (; i < count; i++) {
            scatterValue(values[from + i], Long.BYTES, dest, at + i, count);
        }
    }

    /// The bits are taken raw, so a `NaN` keeps the payload it was written with rather than a
    /// canonical one.
    @Override
    public void encodeFloats(float[] values, int from, int count, ByteArrayBuilder out) {
        int at = out.reserve(PlainEncoder.fixedWidthLength(count, Float.BYTES));
        byte[] dest = out.array();
        int i = 0;
        for (; i + Long.BYTES <= count; i += Long.BYTES) {
            int v = from + i;
            ByteTranspose.scatter(
                    ByteTranspose.lowHalves(Float.floatToRawIntBits(values[v]), Float.floatToRawIntBits(values[v + 4])),
                    ByteTranspose.lowHalves(Float.floatToRawIntBits(values[v + 1]), Float.floatToRawIntBits(values[v + 5])),
                    ByteTranspose.lowHalves(Float.floatToRawIntBits(values[v + 2]), Float.floatToRawIntBits(values[v + 6])),
                    ByteTranspose.lowHalves(Float.floatToRawIntBits(values[v + 3]), Float.floatToRawIntBits(values[v + 7])),
                    dest, at + i, count);
        }
        for (; i < count; i++) {
            scatterValue(Float.floatToRawIntBits(values[from + i]), Float.BYTES, dest, at + i, count);
        }
    }

    /// Takes the bits raw, as [#encodeFloats] does.
    @Override
    public void encodeDoubles(double[] values, int from, int count, ByteArrayBuilder out) {
        int at = out.reserve(PlainEncoder.fixedWidthLength(count, Double.BYTES));
        byte[] dest = out.array();
        int i = 0;
        for (; i + Long.BYTES <= count; i += Long.BYTES) {
            int v = from + i;
            ByteTranspose.scatter(
                    Double.doubleToRawLongBits(values[v]), Double.doubleToRawLongBits(values[v + 1]),
                    Double.doubleToRawLongBits(values[v + 2]), Double.doubleToRawLongBits(values[v + 3]),
                    Double.doubleToRawLongBits(values[v + 4]), Double.doubleToRawLongBits(values[v + 5]),
                    Double.doubleToRawLongBits(values[v + 6]), Double.doubleToRawLongBits(values[v + 7]),
                    dest, at + i, count);
        }
        for (; i < count; i++) {
            scatterValue(Double.doubleToRawLongBits(values[from + i]), Double.BYTES, dest, at + i, count);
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
        int transposed = typeLength & -Long.BYTES;
        if (transposed > 0) {
            ByteTranspose.transpose(data, start, typeLength, count, transposed, dest, at, count);
        }
        // The streams after the last eight, one at a time: a transpose of fewer gains nothing
        for (int k = transposed; k < typeLength; k++) {
            int stream = at + k * count;
            int source = start + k;
            for (int i = 0; i < count; i++) {
                dest[stream + i] = data[source];
                source += typeLength;
            }
        }
    }

    /// Writes byte `k` of the `width` low bytes of `value` at `at + k * stride`.
    private static void scatterValue(long value, int width, byte[] dest, int at, int stride) {
        for (int k = 0; k < width; k++) {
            dest[at + k * stride] = (byte) (value >>> (Byte.SIZE * k));
        }
    }
}
