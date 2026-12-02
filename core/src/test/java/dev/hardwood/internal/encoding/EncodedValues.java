/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.encoding;

import java.util.Arrays;

/// Value sections built through the [ValueEncoder] implementations, as arrays of their own, for
/// tests that hand a decoder a page body.
public final class EncodedValues {

    private EncodedValues() {
    }

    public static byte[] plainInts(int[] values, int from, int count) {
        ByteArrayBuilder out = new ByteArrayBuilder();
        PlainEncoder.INSTANCE.encodeInts(values, from, count, out);
        return bytes(out);
    }

    public static byte[] plainLongs(long[] values, int from, int count) {
        ByteArrayBuilder out = new ByteArrayBuilder();
        PlainEncoder.INSTANCE.encodeLongs(values, from, count, out);
        return bytes(out);
    }

    public static byte[] plainFloats(float[] values, int from, int count) {
        ByteArrayBuilder out = new ByteArrayBuilder();
        PlainEncoder.INSTANCE.encodeFloats(values, from, count, out);
        return bytes(out);
    }

    public static byte[] plainDoubles(double[] values, int from, int count) {
        ByteArrayBuilder out = new ByteArrayBuilder();
        PlainEncoder.INSTANCE.encodeDoubles(values, from, count, out);
        return bytes(out);
    }

    public static byte[] plainBooleans(boolean[] values, int from, int count) {
        long[] bits = new long[(count + Long.SIZE - 1) / Long.SIZE];
        for (int i = 0; i < count; i++) {
            if (values[from + i]) {
                bits[i >>> 6] |= 1L << i;
            }
        }
        ByteArrayBuilder out = new ByteArrayBuilder();
        PlainEncoder.INSTANCE.encodeBooleans(bits, 0, count, out);
        return bytes(out);
    }

    public static byte[] plainByteArrays(byte[] data, int[] offsets, int from, int count) {
        ByteArrayBuilder out = new ByteArrayBuilder();
        PlainEncoder.INSTANCE.encodeByteArrays(data, offsets, from, count, out);
        return bytes(out);
    }

    public static byte[] plainFixedLenByteArrays(byte[][] values, int count, int typeLength) {
        ByteArrayBuilder out = new ByteArrayBuilder();
        PlainEncoder.INSTANCE.encodeFixedLenByteArrays(values, count, typeLength, out);
        return bytes(out);
    }

    /// `count` values of `width` bytes held end to end in `data` from `from`, split.
    public static byte[] byteStreamSplit(byte[] data, int from, int count, int width) {
        int[] offsets = new int[count + 1];
        for (int i = 0; i <= count; i++) {
            offsets[i] = from + i * width;
        }
        ByteArrayBuilder out = new ByteArrayBuilder();
        ByteStreamSplitEncoder.INSTANCE.encodeFixedLenByteArrays(data, offsets, width, 0, count, out);
        return bytes(out);
    }

    public static byte[] byteStreamSplitInts(int[] values, int from, int count) {
        ByteArrayBuilder out = new ByteArrayBuilder();
        ByteStreamSplitEncoder.INSTANCE.encodeInts(values, from, count, out);
        return bytes(out);
    }

    public static byte[] byteStreamSplitLongs(long[] values, int from, int count) {
        ByteArrayBuilder out = new ByteArrayBuilder();
        ByteStreamSplitEncoder.INSTANCE.encodeLongs(values, from, count, out);
        return bytes(out);
    }

    public static byte[] byteStreamSplitFloats(float[] values, int from, int count) {
        ByteArrayBuilder out = new ByteArrayBuilder();
        ByteStreamSplitEncoder.INSTANCE.encodeFloats(values, from, count, out);
        return bytes(out);
    }

    public static byte[] byteStreamSplitDoubles(double[] values, int from, int count) {
        ByteArrayBuilder out = new ByteArrayBuilder();
        ByteStreamSplitEncoder.INSTANCE.encodeDoubles(values, from, count, out);
        return bytes(out);
    }

    public static byte[] deltaInts(int[] values, int from, int count) {
        ByteArrayBuilder out = new ByteArrayBuilder();
        new DeltaBinaryPackedEncoder().encodeInts(values, from, count, out);
        return bytes(out);
    }

    public static byte[] deltaLongs(long[] values, int from, int count) {
        ByteArrayBuilder out = new ByteArrayBuilder();
        new DeltaBinaryPackedEncoder().encodeLongs(values, from, count, out);
        return bytes(out);
    }

    public static byte[] deltaLengthByteArrays(byte[] data, int[] offsets, int from, int count) {
        ByteArrayBuilder out = new ByteArrayBuilder();
        new DeltaLengthByteArrayEncoder().encodeByteArrays(data, offsets, from, count, out);
        return bytes(out);
    }

    public static byte[] deltaByteArrays(byte[] data, int[] offsets, int from, int count) {
        ByteArrayBuilder out = new ByteArrayBuilder();
        new DeltaByteArrayEncoder().encodeByteArrays(data, offsets, from, count, out);
        return bytes(out);
    }

    /// `values` as one ALP page, its preset chosen from all of them.
    public static byte[] alpDoubles(double[] values, int count) {
        AlpEncoder encoder = new AlpEncoder(Double.BYTES);
        encoder.prepareDoubles(values, count);
        ByteArrayBuilder out = new ByteArrayBuilder();
        encoder.encodeDoubles(values, 0, count, out);
        return bytes(out);
    }

    /// `values` as one ALP page, its preset chosen from all of them.
    public static byte[] alpFloats(float[] values, int count) {
        AlpEncoder encoder = new AlpEncoder(Float.BYTES);
        encoder.prepareFloats(values, count);
        ByteArrayBuilder out = new ByteArrayBuilder();
        encoder.encodeFloats(values, 0, count, out);
        return bytes(out);
    }

    public static byte[] bytes(ByteArrayBuilder out) {
        return Arrays.copyOf(out.array(), out.length());
    }
}
