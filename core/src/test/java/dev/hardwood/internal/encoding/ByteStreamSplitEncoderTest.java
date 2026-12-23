/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.encoding;

import java.io.IOException;
import java.util.Arrays;
import java.util.Random;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import dev.hardwood.internal.reader.decode.ReferencePageDecoder;
import dev.hardwood.metadata.Encoding;
import dev.hardwood.metadata.PhysicalType;

import static org.assertj.core.api.Assertions.assertThat;

/// [ByteStreamSplitEncoder] against [ReferencePageDecoder], at every byte width the encoding
/// applies to, and over the floating-point values whose bit patterns are special: `NaN`, the
/// infinities, and both signed zeros.
///
/// The encoding moves no bits, so what it can get wrong is *where* each byte lands — a defect
/// invisible in a size check and visible only in a value that comes back wrong.
class ByteStreamSplitEncoderTest {

    @Test
    void roundTripsFloatEdgeValues() throws IOException {
        // -0.0 differs from 0.0 in one bit of one stream, and NaN's payload sits in the low
        // bytes, so a split that misplaced a stream would return a value that still looks
        // plausible — a quiet NaN, or a zero of the wrong sign.
        float[] values = { 0.0f, -0.0f, Float.NaN, Float.POSITIVE_INFINITY, Float.NEGATIVE_INFINITY,
                Float.MIN_VALUE, Float.MAX_VALUE, -Float.MAX_VALUE, 1.0f, -1.0f };

        float[] read = roundTripFloats(values);

        for (int i = 0; i < values.length; i++) {
            assertThat(Float.floatToRawIntBits(read[i]))
                    .as("value %d (%s) survives bit for bit", i, values[i])
                    .isEqualTo(Float.floatToRawIntBits(values[i]));
        }
    }

    @Test
    void roundTripsDoubleEdgeValues() throws IOException {
        double[] values = { 0.0, -0.0, Double.NaN, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY,
                Double.MIN_VALUE, Double.MAX_VALUE, -Double.MAX_VALUE, 1.0, -1.0 };

        double[] read = roundTripDoubles(values);

        for (int i = 0; i < values.length; i++) {
            assertThat(Double.doubleToRawLongBits(read[i]))
                    .as("value %d (%s) survives bit for bit", i, values[i])
                    .isEqualTo(Double.doubleToRawLongBits(values[i]));
        }
    }

    @Test
    void roundTripsManyDoubles() throws IOException {
        // Enough values that every stream is long, which is where an off-by-one in the stream
        // stride shows up rather than cancelling out.
        double[] values = new double[1_000];
        Random random = new Random(20260821L);
        for (int i = 0; i < values.length; i++) {
            values[i] = random.nextDouble() * 1_000;
        }

        assertThat(roundTripDoubles(values)).isEqualTo(values);
    }

    @Test
    void roundTripsIntsAndLongs() throws IOException {
        // The format has allowed the integer widths since parquet-format 2.10; they are the same
        // scatter over four and eight streams.
        int[] ints = { 0, 1, -1, Integer.MAX_VALUE, Integer.MIN_VALUE, 123_456 };
        byte[] intPlain = EncodedValues.plainInts(ints, 0, ints.length);
        byte[] intSplit = EncodedValues.byteStreamSplit(intPlain, 0, ints.length, Integer.BYTES);
        int[] readInts = (int[]) split(intSplit, ints.length, PhysicalType.INT32, null);
        assertThat(readInts).containsExactly(ints);

        long[] longs = { 0L, 1L, -1L, Long.MAX_VALUE, Long.MIN_VALUE, 987_654_321L };
        byte[] longPlain = EncodedValues.plainLongs(longs, 0, longs.length);
        byte[] longSplit = EncodedValues.byteStreamSplit(longPlain, 0, longs.length, Long.BYTES);
        long[] readLongs = (long[]) split(longSplit, longs.length, PhysicalType.INT64, null);
        assertThat(readLongs).containsExactly(longs);
    }

    @Test
    void roundTripsFixedLenByteArraysAtAnOddWidth() throws IOException {
        // A width that is not a power of two, which is where a stride computed from the type
        // rather than from the declared length would go wrong.
        int width = 3;
        byte[][] values = { { 1, 2, 3 }, { 4, 5, 6 }, { 7, 8, 9 }, { (byte) 0xff, 0, (byte) 0x80 } };
        byte[] packed = new byte[values.length * width];
        for (int i = 0; i < values.length; i++) {
            System.arraycopy(values[i], 0, packed, i * width, width);
        }

        byte[] split = EncodedValues.byteStreamSplit(packed, 0, values.length, width);

        byte[][] read = (byte[][]) split(split, values.length, PhysicalType.FIXED_LEN_BYTE_ARRAY, width);
        assertThat(read).isEqualTo(values);
    }

    @Test
    void encodesOnlyTheRequestedRange() throws IOException {
        // A page is a range of the chunk's stored bytes, so the starting offset has to be
        // honoured and the values before it left out of the streams.
        double[] all = { -1.0, -2.0, 10.0, 20.0, 30.0, -3.0 };
        byte[] plain = EncodedValues.plainDoubles(all, 0, all.length);

        byte[] split = EncodedValues.byteStreamSplit(plain, 2 * Double.BYTES, 3, Double.BYTES);

        double[] read = (double[]) split(split, 3, PhysicalType.DOUBLE, null);
        assertThat(read).containsExactly(10.0, 20.0, 30.0);
    }

    @Test
    void producesExactlyThePlainSize() {
        // The encoding reorders bytes and removes none, which is why it is worth choosing only
        // alongside a codec: on its own it saves nothing at all.
        double[] values = new double[100];
        byte[] plain = EncodedValues.plainDoubles(values, 0, values.length);

        byte[] split = EncodedValues.byteStreamSplit(plain, 0, values.length, Double.BYTES);

        assertThat(split.length).isEqualTo(plain.length);
    }

    @Test
    void writesOneStreamPerBytePosition() {
        // The layout stated rather than round-tripped: stream k holds byte k of every value in
        // turn, so a two-value DOUBLE page puts the two first bytes side by side at the front.
        byte[] packed = new byte[16];
        for (int i = 0; i < 16; i++) {
            packed[i] = (byte) i;
        }

        byte[] split = EncodedValues.byteStreamSplit(packed, 0, 2, Double.BYTES);

        // Value 0 is bytes 0..7, value 1 is bytes 8..15, so stream k is {k, k + 8}.
        for (int k = 0; k < Double.BYTES; k++) {
            assertThat(split[k * 2]).as("stream %d, value 0", k).isEqualTo((byte) k);
            assertThat(split[k * 2 + 1]).as("stream %d, value 1", k).isEqualTo((byte) (k + 8));
        }
    }

    private static float[] roundTripFloats(float[] values) throws IOException {
        byte[] plain = EncodedValues.plainFloats(values, 0, values.length);
        byte[] split = EncodedValues.byteStreamSplit(plain, 0, values.length, Float.BYTES);
        return (float[]) split(split, values.length, PhysicalType.FLOAT, null);
    }

    private static double[] roundTripDoubles(double[] values) throws IOException {
        byte[] plain = EncodedValues.plainDoubles(values, 0, values.length);
        byte[] split = EncodedValues.byteStreamSplit(plain, 0, values.length, Double.BYTES);
        return (double[]) split(split, values.length, PhysicalType.DOUBLE, null);
    }

    /// Decodes `count` values of a `BYTE_STREAM_SPLIT` section through [ReferencePageDecoder].
    private static Object split(byte[] split, int count, PhysicalType type, Integer typeLength) {
        return ReferencePageDecoder.decodeValues(Encoding.BYTE_STREAM_SPLIT, type, typeLength, split, 0,
                split.length, count, null);
    }

    // ==================== Splitting straight from a typed store ====================

    /// The writer splits from its typed value store rather than from a `PLAIN` buffer, which
    /// saves materializing one per page. The two must produce the same bytes — including for the
    /// values whose bit patterns are special, where taking the bits raw is what keeps a `NaN`'s
    /// payload and a negative zero's sign bit intact.
    @Test
    void splittingFromTheTypedStoreMatchesSplittingPlainBytes() {
        int[] ints = { 0, -1, Integer.MIN_VALUE, Integer.MAX_VALUE, 1, -2, 0x0A0B0C0D };
        long[] longs = { 0L, -1L, Long.MIN_VALUE, Long.MAX_VALUE, 1L, -2L, 0x0102030405060708L };
        float[] floats = { 0.0f, -0.0f, Float.NaN, Float.POSITIVE_INFINITY, Float.NEGATIVE_INFINITY,
                Float.MIN_VALUE, Float.MAX_VALUE, -1.5f };
        double[] doubles = { 0.0, -0.0, Double.NaN, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY,
                Double.MIN_VALUE, Double.MAX_VALUE, -1.5 };

        assertThat(EncodedValues.byteStreamSplitInts(ints, 0, ints.length))
                .isEqualTo(EncodedValues.byteStreamSplit(
                        EncodedValues.plainInts(ints, 0, ints.length), 0, ints.length, Integer.BYTES));
        assertThat(EncodedValues.byteStreamSplitLongs(longs, 0, longs.length))
                .isEqualTo(EncodedValues.byteStreamSplit(
                        EncodedValues.plainLongs(longs, 0, longs.length), 0, longs.length, Long.BYTES));
        assertThat(EncodedValues.byteStreamSplitFloats(floats, 0, floats.length))
                .isEqualTo(EncodedValues.byteStreamSplit(
                        EncodedValues.plainFloats(floats, 0, floats.length), 0, floats.length, Float.BYTES));
        assertThat(EncodedValues.byteStreamSplitDoubles(doubles, 0, doubles.length))
                .isEqualTo(EncodedValues.byteStreamSplit(
                        EncodedValues.plainDoubles(doubles, 0, doubles.length), 0, doubles.length, Double.BYTES));
    }

    /// A sub-range splits the same way wherever in the body it lands, which is what the page path
    /// relies on: it appends to a body that already holds this page's level streams.
    @Test
    void splittingHonoursTheDestinationOffsetAndValueRange() {
        long[] values = { 11L, 22L, 33L, 44L, 55L };
        int from = 1;
        int count = 3;
        int padding = 7;

        ByteArrayBuilder out = new ByteArrayBuilder();
        out.fill(0xEE, padding);
        ByteStreamSplitEncoder.INSTANCE.encodeLongs(values, from, count, out);
        byte[] dest = EncodedValues.bytes(out);

        byte[] expected = EncodedValues.byteStreamSplit(
                EncodedValues.plainLongs(values, from, count), 0, count, Long.BYTES);
        assertThat(Arrays.copyOfRange(dest, padding, dest.length)).isEqualTo(expected);
        for (int i = 0; i < padding; i++) {
            assertThat(dest[i]).as("byte %d before the destination offset", i).isEqualTo((byte) 0xEE);
        }
    }

    // ==================== Groups of eight and the values after them ====================

    /// Every type's streams against ones gathered a byte at a time, for every count through two
    /// groups of eight, from a value that is not the store's first.
    @ParameterizedTest(name = "{0} bytes wide")
    @ValueSource(ints = { 1, 2, 3, 7, 8, 9, 12, 16, 17 })
    void writesEveryByteOfEveryValueToItsStream(int width) {
        int from = 3;
        byte[] plain = new byte[(from + 19) * width];
        new Random(20261223L).nextBytes(plain);
        for (int count = 0; count <= 19; count++) {
            assertThat(EncodedValues.byteStreamSplit(plain, from * width, count, width))
                    .as("%d values", count).isEqualTo(streams(plain, from, count, width));
        }
    }

    @Test
    void writesEveryByteOfEveryNumberToItsStream() {
        int from = 3;
        Random random = new Random(20261223L);
        int[] ints = random.ints(from + 19).toArray();
        long[] longs = random.longs(from + 19).toArray();
        // NaNs with a payload, one within a group of eight and one after the last
        ints[from + 2] = 0x7FC01234;
        ints[from + 17] = 0x7FC01234;
        longs[from + 2] = 0x7FF8000000001234L;
        longs[from + 17] = 0x7FF8000000001234L;
        float[] floats = new float[ints.length];
        double[] doubles = new double[longs.length];
        for (int i = 0; i < ints.length; i++) {
            floats[i] = Float.intBitsToFloat(ints[i]);
            doubles[i] = Double.longBitsToDouble(longs[i]);
        }
        byte[] plainInts = EncodedValues.plainInts(ints, 0, ints.length);
        byte[] plainLongs = EncodedValues.plainLongs(longs, 0, longs.length);
        byte[] plainFloats = EncodedValues.plainFloats(floats, 0, floats.length);
        byte[] plainDoubles = EncodedValues.plainDoubles(doubles, 0, doubles.length);
        for (int count = 0; count <= 19; count++) {
            assertThat(EncodedValues.byteStreamSplitInts(ints, from, count))
                    .as("%d ints", count).isEqualTo(streams(plainInts, from, count, Integer.BYTES));
            assertThat(EncodedValues.byteStreamSplitLongs(longs, from, count))
                    .as("%d longs", count).isEqualTo(streams(plainLongs, from, count, Long.BYTES));
            assertThat(EncodedValues.byteStreamSplitFloats(floats, from, count))
                    .as("%d floats", count).isEqualTo(streams(plainFloats, from, count, Float.BYTES));
            assertThat(EncodedValues.byteStreamSplitDoubles(doubles, from, count))
                    .as("%d doubles", count).isEqualTo(streams(plainDoubles, from, count, Double.BYTES));
        }
    }

    /// The streams of values `[from, from + count)` of `plain`, a byte at a time.
    private static byte[] streams(byte[] plain, int from, int count, int width) {
        byte[] streams = new byte[count * width];
        for (int i = 0; i < count; i++) {
            for (int k = 0; k < width; k++) {
                streams[k * count + i] = plain[(from + i) * width + k];
            }
        }
        return streams;
    }
}
