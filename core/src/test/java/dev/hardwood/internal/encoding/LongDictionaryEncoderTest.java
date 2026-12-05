/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.encoding;

import java.util.Arrays;
import java.util.Random;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/// Unit tests for [LongDictionaryEncoder]: first-seen index assignment, repeat lookup, that the
/// open-addressed table stays correct across a resize, and that interning a run gives what interning
/// its values one at a time does.
class LongDictionaryEncoderTest {

    /// Long enough for the table to resize several times part way through a run.
    private static final int RUN_LENGTH = 20_000;

    /// The runs a test interns [#RUN_LENGTH] values in, as `{ from, count }`: several, so that a
    /// run also starts on entries an earlier one left, and ends on a value not yet seen.
    private static final int[][] RUNS = { { 0, 1 }, { 1, 6_999 }, { 7_000, 13_000 } };

    /// Values a table could mistake for its own markers, led by the empty slot's `-1`.
    private static final long[] SPECIAL = { -1, 0, 1, Long.MIN_VALUE, Long.MAX_VALUE };

    /// Both zeros and two `NaN` payloads, which are distinct entries, and the infinities.
    private static final double[] DOUBLE_SPECIAL = {
            0.0, -0.0, Double.NaN, Double.longBitsToDouble(0x7ff8000000000001L),
            Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY };

    @Test
    void assignsIndicesInFirstSeenOrder() {
        LongDictionaryEncoder dict = new LongDictionaryEncoder();

        assertThat(dict.indexOf(42L << 40)).isEqualTo(-1);
        assertThat(dict.add(42L << 40)).isEqualTo(0);
        assertThat(dict.add(7)).isEqualTo(1);
        assertThat(dict.add(-3L << 33)).isEqualTo(2);

        // Repeats resolve to their assigned index without growing the dictionary.
        assertThat(dict.indexOf(42L << 40)).isEqualTo(0);
        assertThat(dict.indexOf(7)).isEqualTo(1);
        assertThat(dict.indexOf(-3L << 33)).isEqualTo(2);
        // Equal in their low 32 bits to an entry, and absent.
        assertThat(dict.indexOf(7 | 1L << 32)).isEqualTo(-1);
        assertThat(dict.size()).isEqualTo(3);
        assertThat(dict.byteSize()).isEqualTo(3L * Long.BYTES);
        assertThat(Arrays.copyOf(dict.values(), dict.size()))
                .containsExactly(42L << 40, 7, -3L << 33);
    }

    @Test
    void handlesZeroValueDistinctFromEmptySlot() {
        // The empty-slot sentinel is the index (-1), not the value, so value 0 at index 0 is
        // found rather than mistaken for a free slot.
        LongDictionaryEncoder dict = new LongDictionaryEncoder();
        assertThat(dict.add(0)).isEqualTo(0);
        assertThat(dict.indexOf(0)).isEqualTo(0);
    }

    @Test
    void staysCorrectAcrossTableResize() {
        // Enough distinct values to force several rehashes; every value still resolves to its
        // original first-seen index and the value order is preserved.
        LongDictionaryEncoder dict = new LongDictionaryEncoder();
        int n = 5_000;
        for (int i = 0; i < n; i++) {
            assertThat(dict.add(i * 6_700_417L << 12)).isEqualTo(i);
        }
        assertThat(dict.size()).isEqualTo(n);
        for (int i = 0; i < n; i++) {
            assertThat(dict.indexOf(i * 6_700_417L << 12)).isEqualTo(i);
        }
        assertThat(dict.indexOf(999_999)).isEqualTo(-1);
        long[] values = Arrays.copyOf(dict.values(), dict.size());
        for (int i = 0; i < n; i++) {
            assertThat(values[i]).isEqualTo(i * 6_700_417L << 12);
        }
    }

    @Test
    void internsARunAsValueByValue() {
        long[] input = new long[RUN_LENGTH];
        Random random = new Random(42);
        for (int i = 0; i < input.length; i++) {
            input[i] = i < SPECIAL.length ? SPECIAL[i] : (random.nextInt(3_000) - 1_500) * 6_700_417L << 20;
        }
        LongDictionaryEncoder expected = new LongDictionaryEncoder();
        int[] expectedIndices = new int[input.length];
        for (int i = 0; i < input.length; i++) {
            int index = expected.indexOf(input[i]);
            expectedIndices[i] = index >= 0 ? index : expected.add(input[i]);
        }

        LongDictionaryEncoder dict = new LongDictionaryEncoder();
        int[] indices = new int[input.length];
        for (int[] run : RUNS) {
            dict.internRun(input, run[0], run[1], indices, run[0]);
        }

        assertThat(indices).isEqualTo(expectedIndices);
        assertThat(dict.size()).isEqualTo(expected.size());
        assertThat(Arrays.copyOf(dict.values(), dict.size()))
                .isEqualTo(Arrays.copyOf(expected.values(), expected.size()));
    }

    @Test
    void internsARunOfDoublesAsValueByValue() {
        double[] input = new double[RUN_LENGTH];
        Random random = new Random(43);
        for (int i = 0; i < input.length; i++) {
            input[i] = i < DOUBLE_SPECIAL.length
                    ? DOUBLE_SPECIAL[i]
                    : Double.longBitsToDouble((random.nextInt(3_000) - 1_500) * 6_700_417L << 20);
        }
        LongDictionaryEncoder expected = new LongDictionaryEncoder();
        int[] expectedIndices = new int[input.length];
        for (int i = 0; i < input.length; i++) {
            long bits = Double.doubleToRawLongBits(input[i]);
            int index = expected.indexOf(bits);
            expectedIndices[i] = index >= 0 ? index : expected.add(bits);
        }

        LongDictionaryEncoder dict = new LongDictionaryEncoder();
        int[] indices = new int[input.length];
        for (int[] run : RUNS) {
            dict.internRun(input, run[0], run[1], indices, run[0]);
        }

        assertThat(indices).isEqualTo(expectedIndices);
        assertThat(dict.size()).isEqualTo(expected.size());
        assertThat(Arrays.copyOf(dict.values(), dict.size()))
                .isEqualTo(Arrays.copyOf(expected.values(), expected.size()));
    }

    @Test
    void internsOnlyTheRunItIsGiven() {
        LongDictionaryEncoder dict = new LongDictionaryEncoder();
        int[] indices = { -7, -7, -7, -7, -7, -7 };

        dict.internRun(new long[] { 9, 5, 5, 8, 5, 9 }, 1, 4, indices, 2);

        assertThat(indices).containsExactly(-7, -7, 0, 0, 1, 0);
        assertThat(Arrays.copyOf(dict.values(), dict.size())).containsExactly(5, 8);
    }

    @Test
    void internsOnlyTheRunOfDoublesItIsGiven() {
        LongDictionaryEncoder dict = new LongDictionaryEncoder();
        int[] indices = { -7, -7, -7, -7, -7, -7 };

        dict.internRun(new double[] { 9, 5, 5, 8, 5, 9 }, 1, 4, indices, 2);

        assertThat(indices).containsExactly(-7, -7, 0, 0, 1, 0);
        assertThat(Arrays.copyOf(dict.values(), dict.size()))
                .containsExactly(Double.doubleToRawLongBits(5), Double.doubleToRawLongBits(8));
    }

    @Test
    void internsNothingForAnEmptyRun() {
        LongDictionaryEncoder dict = new LongDictionaryEncoder();
        int[] indices = { -7, -7 };

        dict.internRun(new long[] { 4 }, 1, 0, indices, 1);
        dict.internRun(new double[] { 4 }, 1, 0, indices, 1);

        assertThat(indices).containsExactly(-7, -7);
        assertThat(dict.size()).isEqualTo(0);
    }

    @Test
    void internsARunOfDoublesByBitPattern() {
        // Equal by `==` but distinct in bits, and the reverse: both zeros, and two NaN payloads.
        double[] input = {
                0.0, -0.0, DOUBLE_SPECIAL[2], DOUBLE_SPECIAL[3], DOUBLE_SPECIAL[2], 1.5, 0.0, 1.5 };
        LongDictionaryEncoder dict = new LongDictionaryEncoder();
        int[] indices = new int[input.length];

        dict.internRun(input, 0, input.length, indices, 0);

        assertThat(indices).containsExactly(0, 1, 2, 3, 2, 4, 0, 4);
    }
}
