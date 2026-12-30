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
import java.util.stream.IntStream;
import java.util.stream.Stream;

import org.apache.parquet.bytes.HeapByteBufferAllocator;
import org.apache.parquet.column.values.delta.DeltaBinaryPackingValuesWriterForInteger;
import org.apache.parquet.column.values.delta.DeltaBinaryPackingValuesWriterForLong;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import static org.assertj.core.api.Assertions.assertThat;

/// Boundary values for the prefix sums that turn a block's residuals into values: each value is
/// the one before it plus the block's minimum delta plus its residual.
///
/// A residual is unsigned and up to 32 bits wide, so one at or past `Integer.MAX_VALUE` is
/// negative as an `int`; the minimum delta is a `long` of either sign, which the INT32 sum
/// narrows to its low 32 bits; and the running value overflows and wraps, many times over a
/// block. The INT32 sum is also taken four values at a time, so the cases cover every count of
/// values left over after the last full four, from none to three.
///
/// The first half calls the two sums directly and checks them against the same sum done one
/// value at a time in `long` arithmetic, which wraps the way the format's deltas do. A test there
/// is one residual pattern and length, and goes through every minimum delta and start value. The
/// second half decodes pages parquet-java wrote, so that the decoder's own calls see the same
/// boundaries.
class DeltaBinaryPackedDecoderPrefixSumTest {

    /// Where the sums start in their arrays, so that a write before the range shows.
    private static final int OFFSET = 3;

    /// What every element outside the range holds, and must still hold after the sum.
    private static final int SENTINEL = 0x5A5A5A5A;

    /// Residual patterns. Each is the unsigned 32-bit residual stored in an `int`.
    enum Residuals {
        ZERO,
        MAX_INT_LESS_ONE,
        MAX_INT,
        /// 2^31: the smallest residual that is negative as an `int`
        MAX_INT_PLUS_ONE,
        /// 2^32 - 1, the widest residual a 32-bit miniblock holds
        ALL_ONES,
        /// 0 and `Integer.MAX_VALUE` in turn, so that the sums of four mix the two
        ALTERNATING,
        RANDOM;

        int[] of(int count) {
            Random random = new Random(count);
            int[] residuals = new int[count];
            for (int i = 0; i < count; i++) {
                residuals[i] = switch (this) {
                    case ZERO -> 0;
                    case MAX_INT_LESS_ONE -> Integer.MAX_VALUE - 1;
                    case MAX_INT -> Integer.MAX_VALUE;
                    case MAX_INT_PLUS_ONE -> Integer.MIN_VALUE;
                    case ALL_ONES -> -1;
                    case ALTERNATING -> i % 2 == 0 ? 0 : Integer.MAX_VALUE;
                    case RANDOM -> random.nextInt();
                };
            }
            return residuals;
        }
    }

    /// Minimum deltas of both signs, at the edges of the `int` range and past them: those past
    /// it reach the INT32 sum only through their low 32 bits.
    private static final long[] MIN_DELTAS = { 0, 1, -1, Integer.MAX_VALUE, Integer.MIN_VALUE,
            (long) Integer.MAX_VALUE + 1, (long) Integer.MIN_VALUE - 1, 1L << 32, Long.MAX_VALUE,
            Long.MIN_VALUE };

    /// Values the sum starts from: the value before the block.
    private static final long[] STARTS = { 0, Integer.MAX_VALUE, Integer.MIN_VALUE, Long.MAX_VALUE,
            Long.MIN_VALUE };

    /// None to nine values, so every remainder after the sums of four is reached with zero, one
    /// and two sums of four before it, and the counts around a block of 128.
    private static final int[] COUNTS = { 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 125, 126, 127, 128, 129, 130, 131 };

    @ParameterizedTest(name = "{0} residuals, {1} of them")
    @MethodSource("sums")
    void sumsInThirtyTwoBits(Residuals kind, int count) {
        int[] residuals = kind.of(count);
        for (long minDelta : MIN_DELTAS) {
            for (long start : STARTS) {
                assertSumInThirtyTwoBits(residuals, minDelta, start);
            }
        }
    }

    private static void assertSumInThirtyTwoBits(int[] residuals, long minDelta, long start) {
        int count = residuals.length;
        long[] expected = sumValueByValue(residuals, minDelta, start);

        int[] dest = new int[OFFSET + count + OFFSET];
        Arrays.fill(dest, SENTINEL);
        System.arraycopy(residuals, 0, dest, OFFSET, count);
        long last = DeltaBinaryPackedDecoder.prefixSum(dest, OFFSET, OFFSET + count, minDelta, start);

        int[] want = new int[dest.length];
        Arrays.fill(want, SENTINEL);
        for (int i = 0; i < count; i++) {
            want[OFFSET + i] = (int) expected[i];
        }
        assertThat(dest).as("min delta %d, from %d: values, and the elements around them untouched", minDelta, start)
                .containsExactly(want);
        // Only the low 32 bits are carried on into the next block
        assertThat((int) last).as("min delta %d, from %d: last value", minDelta, start)
                .isEqualTo((int) lastOf(expected, start));
    }

    @ParameterizedTest(name = "{0} residuals, {1} of them")
    @MethodSource("sums")
    void widensResidualsAsItSumsIntoLongs(Residuals kind, int count) {
        // The residuals sit at the start of a batch-sized scratch array, which holds more after them
        int[] residuals = Arrays.copyOf(kind.of(count), count + OFFSET);
        Arrays.fill(residuals, count, residuals.length, SENTINEL);
        for (long minDelta : MIN_DELTAS) {
            for (long start : STARTS) {
                assertSumIntoLongs(residuals, count, minDelta, start);
            }
        }
    }

    private static void assertSumIntoLongs(int[] residuals, int count, long minDelta, long start) {
        long[] expected = sumValueByValue(Arrays.copyOf(residuals, count), minDelta, start);

        long[] dest = new long[OFFSET + count + OFFSET];
        Arrays.fill(dest, SENTINEL);
        long last = DeltaBinaryPackedDecoder.prefixSum(residuals, count, dest, OFFSET, minDelta, start);

        long[] want = new long[dest.length];
        Arrays.fill(want, SENTINEL);
        System.arraycopy(expected, 0, want, OFFSET, count);
        assertThat(dest).as("min delta %d, from %d: values, and the elements around them untouched", minDelta, start)
                .containsExactly(want);
        assertThat(last).as("min delta %d, from %d: last value", minDelta, start)
                .isEqualTo(lastOf(expected, start));
    }

    static Stream<Arguments> sums() {
        return Arrays.stream(Residuals.values())
                .flatMap(kind -> IntStream.of(COUNTS).mapToObj(count -> Arguments.of(kind, count)));
    }

    /// The sum one value at a time, in `long` arithmetic that wraps on overflow.
    private static long[] sumValueByValue(int[] residuals, long minDelta, long start) {
        long[] values = new long[residuals.length];
        long value = start;
        for (int i = 0; i < residuals.length; i++) {
            value += minDelta + Integer.toUnsignedLong(residuals[i]);
            values[i] = value;
        }
        return values;
    }

    private static long lastOf(long[] values, long start) {
        return values.length == 0 ? start : values[values.length - 1];
    }

    // ==================== Through the decoder ====================

    /// Value counts on both sides of the first block's end and the second's. The first value is
    /// in the header, so a block of 128 deltas ends at 129 values: 130 to 132 leave the second
    /// block one to three values, fewer than one sum of four.
    private static final int[] PAGE_COUNTS = { 1, 2, 3, 4, 5, 6, 7, 8, 9, 128, 129, 130, 131, 132, 133,
            257, 258, 259, 260 };

    /// INT32 sequences whose deltas, taken in 32 bits as the format does, sit at the edges of the
    /// `int` range and wrap.
    enum IntSequence {
        /// Deltas of `Integer.MAX_VALUE`: a positive minimum delta and the running value wrapping
        /// at nearly every value
        STEPS_OF_MAX_INT,
        /// Deltas of `Integer.MIN_VALUE`, the most negative minimum delta
        STEPS_OF_MIN_INT,
        /// `Integer.MIN_VALUE` and `Integer.MAX_VALUE` in turn: deltas of -1 and +1, each one
        /// wrapping
        ALTERNATING_EXTREMES,
        /// Down by one from `Integer.MIN_VALUE + 2`, wrapping to `Integer.MAX_VALUE`: a minimum
        /// delta of -1
        DESCENDING_THROUGH_MIN_INT,
        /// Deltas of 0 and of 2^31 - 1 in turn: residuals as wide as `Integer.MAX_VALUE`
        ZERO_AND_MAX_INT_DELTAS,
        /// Any 32-bit value: residuals of up to 32 bits and minimum deltas near `Integer.MIN_VALUE`
        RANDOM;

        int[] of(int count) {
            Random random = new Random(count);
            int[] values = new int[count];
            for (int i = 0; i < count; i++) {
                values[i] = switch (this) {
                    case STEPS_OF_MAX_INT -> i * Integer.MAX_VALUE;
                    case STEPS_OF_MIN_INT -> i * Integer.MIN_VALUE;
                    case ALTERNATING_EXTREMES -> i % 2 == 0 ? Integer.MIN_VALUE : Integer.MAX_VALUE;
                    case DESCENDING_THROUGH_MIN_INT -> Integer.MIN_VALUE + 2 - i;
                    case ZERO_AND_MAX_INT_DELTAS -> (i / 2) * Integer.MAX_VALUE;
                    case RANDOM -> random.nextInt();
                };
            }
            return values;
        }
    }

    /// INT64 sequences: deltas within the `int` range take the sum over 32-bit residuals, and
    /// deltas past it the single pass over wider ones.
    enum LongSequence {
        /// Deltas of `Integer.MAX_VALUE`, residuals of zero above a positive minimum delta
        STEPS_OF_MAX_INT,
        /// Deltas of `-Integer.MAX_VALUE`: a negative minimum delta
        STEPS_OF_MINUS_MAX_INT,
        /// Deltas anywhere in the `int` range: residuals of up to 32 bits above a minimum delta
        /// near `Integer.MIN_VALUE`
        RANDOM_INT_DELTAS,
        /// Up from `Long.MAX_VALUE - 2`, wrapping to `Long.MIN_VALUE`
        ASCENDING_THROUGH_MAX_LONG,
        /// `Long.MIN_VALUE` and `Long.MAX_VALUE` in turn: deltas of -1 and +1, each one wrapping
        ALTERNATING_EXTREMES,
        /// Any 64-bit value
        RANDOM;

        long[] of(int count) {
            Random random = new Random(count);
            long[] values = new long[count];
            for (int i = 0; i < count; i++) {
                values[i] = switch (this) {
                    case STEPS_OF_MAX_INT -> i * (long) Integer.MAX_VALUE;
                    case STEPS_OF_MINUS_MAX_INT -> -i * (long) Integer.MAX_VALUE;
                    case RANDOM_INT_DELTAS -> i == 0 ? 0 : values[i - 1] + random.nextInt();
                    case ASCENDING_THROUGH_MAX_LONG -> Long.MAX_VALUE - 2 + i;
                    case ALTERNATING_EXTREMES -> i % 2 == 0 ? Long.MIN_VALUE : Long.MAX_VALUE;
                    case RANDOM -> random.nextLong();
                };
            }
            return values;
        }
    }

    @ParameterizedTest(name = "{0}, {1} values")
    @MethodSource("intPages")
    void decodesIntsWhoseSumsWrap(IntSequence sequence, int count) throws IOException {
        int[] values = sequence.of(count);
        byte[] page = encode(values);

        int[] ints = new int[count];
        new DeltaBinaryPackedDecoder(page, 0, page.length).readInts(ints, 0, count);
        assertThat(ints).as("read as ints").containsExactly(values);
    }

    @ParameterizedTest(name = "{0}, {1} values")
    @MethodSource("longPages")
    void decodesLongsWhoseSumsWrap(LongSequence sequence, int count) throws IOException {
        long[] values = sequence.of(count);
        byte[] page = encode(values);

        long[] longs = new long[count];
        new DeltaBinaryPackedDecoder(page, 0, page.length).readLongs(longs, 0, count);
        assertThat(longs).containsExactly(values);
    }

    static Stream<Arguments> intPages() {
        return Arrays.stream(IntSequence.values())
                .flatMap(sequence -> IntStream.of(PAGE_COUNTS).mapToObj(count -> Arguments.of(sequence, count)));
    }

    static Stream<Arguments> longPages() {
        return Arrays.stream(LongSequence.values())
                .flatMap(sequence -> IntStream.of(PAGE_COUNTS).mapToObj(count -> Arguments.of(sequence, count)));
    }

    private static byte[] encode(int[] values) throws IOException {
        try (DeltaBinaryPackingValuesWriterForInteger writer = new DeltaBinaryPackingValuesWriterForInteger(
                128, 4, 1024, 4096, HeapByteBufferAllocator.getInstance())) {
            for (int value : values) {
                writer.writeInteger(value);
            }
            return writer.getBytes().toByteArray();
        }
    }

    private static byte[] encode(long[] values) throws IOException {
        try (DeltaBinaryPackingValuesWriterForLong writer = new DeltaBinaryPackingValuesWriterForLong(
                128, 4, 1024, 4096, HeapByteBufferAllocator.getInstance())) {
            for (long value : values) {
                writer.writeLong(value);
            }
            return writer.getBytes().toByteArray();
        }
    }
}
