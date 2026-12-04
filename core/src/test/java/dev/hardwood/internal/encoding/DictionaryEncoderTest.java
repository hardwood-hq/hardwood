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

/// Unit tests for [DictionaryEncoder]: first-seen index assignment, repeat lookup, byte-size
/// accounting, that the open-addressed table stays correct across a resize, and that interning a
/// run gives what interning its values one at a time does.
class DictionaryEncoderTest {

    /// Long enough for the table to resize several times part way through a run.
    private static final int RUN_LENGTH = 20_000;

    /// The runs a test interns [#RUN_LENGTH] values in, as `{ from, count }`: several, so that a
    /// run also starts on entries an earlier one left, and ends on a value not yet seen.
    private static final int[][] RUNS = { { 0, 1 }, { 1, 6_999 }, { 7_000, 13_000 } };

    /// Values a table could mistake for its own markers, led by the empty slot's `-1`.
    private static final int[] SPECIAL = { -1, 0, 1, Integer.MIN_VALUE, Integer.MAX_VALUE };

    /// Both zeros and two `NaN` payloads, which are distinct entries, and the infinities.
    private static final float[] FLOAT_SPECIAL = {
            0.0f, -0.0f, Float.NaN, Float.intBitsToFloat(0x7fc00001), Float.POSITIVE_INFINITY,
            Float.NEGATIVE_INFINITY };

    @Test
    void assignsIndicesInFirstSeenOrder() {
        DictionaryEncoder dict = new DictionaryEncoder();

        assertThat(dict.indexOf(42)).isEqualTo(-1);
        assertThat(dict.add(42)).isEqualTo(0);
        assertThat(dict.add(7)).isEqualTo(1);
        assertThat(dict.add(-3)).isEqualTo(2);

        // Repeats resolve to their assigned index without growing the dictionary.
        assertThat(dict.indexOf(42)).isEqualTo(0);
        assertThat(dict.indexOf(7)).isEqualTo(1);
        assertThat(dict.indexOf(-3)).isEqualTo(2);
        assertThat(dict.size()).isEqualTo(3);
        assertThat(dict.byteSize()).isEqualTo(3L * Integer.BYTES);
        assertThat(Arrays.copyOf(dict.values(), dict.size())).containsExactly(42, 7, -3);
    }

    @Test
    void handlesZeroValueDistinctFromEmptySlot() {
        // The empty-slot sentinel is the index (-1), not the value, so value 0 at index 0 is
        // found rather than mistaken for a free slot.
        DictionaryEncoder dict = new DictionaryEncoder();
        assertThat(dict.add(0)).isEqualTo(0);
        assertThat(dict.indexOf(0)).isEqualTo(0);
    }

    @Test
    void staysCorrectAcrossTableResize() {
        // Insert enough distinct values to force at least one rehash, then verify every value
        // still resolves to its original first-seen index and the value order is preserved.
        DictionaryEncoder dict = new DictionaryEncoder();
        int n = 5_000;
        for (int i = 0; i < n; i++) {
            assertThat(dict.add(i * 13 - 1)).isEqualTo(i);
        }
        assertThat(dict.size()).isEqualTo(n);
        for (int i = 0; i < n; i++) {
            assertThat(dict.indexOf(i * 13 - 1)).isEqualTo(i);
        }
        assertThat(dict.indexOf(999_999)).isEqualTo(-1);
        int[] values = Arrays.copyOf(dict.values(), dict.size());
        for (int i = 0; i < n; i++) {
            assertThat(values[i]).isEqualTo(i * 13 - 1);
        }
    }

    @Test
    void internsARunAsValueByValue() {
        int[] input = new int[RUN_LENGTH];
        Random random = new Random(42);
        for (int i = 0; i < input.length; i++) {
            input[i] = i < SPECIAL.length ? SPECIAL[i] : (random.nextInt(3_000) - 1_500) * 715_827;
        }
        DictionaryEncoder expected = new DictionaryEncoder();
        int[] expectedIndices = new int[input.length];
        for (int i = 0; i < input.length; i++) {
            int index = expected.indexOf(input[i]);
            expectedIndices[i] = index >= 0 ? index : expected.add(input[i]);
        }

        DictionaryEncoder dict = new DictionaryEncoder();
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
    void internsARunOfFloatsAsValueByValue() {
        float[] input = new float[RUN_LENGTH];
        Random random = new Random(43);
        for (int i = 0; i < input.length; i++) {
            input[i] = i < FLOAT_SPECIAL.length
                    ? FLOAT_SPECIAL[i]
                    : Float.intBitsToFloat((random.nextInt(3_000) - 1_500) * 715_827);
        }
        DictionaryEncoder expected = new DictionaryEncoder();
        int[] expectedIndices = new int[input.length];
        for (int i = 0; i < input.length; i++) {
            int bits = Float.floatToRawIntBits(input[i]);
            int index = expected.indexOf(bits);
            expectedIndices[i] = index >= 0 ? index : expected.add(bits);
        }

        DictionaryEncoder dict = new DictionaryEncoder();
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
        DictionaryEncoder dict = new DictionaryEncoder();
        int[] indices = { -7, -7, -7, -7, -7, -7 };

        dict.internRun(new int[] { 9, 5, 5, 8, 5, 9 }, 1, 4, indices, 2);

        assertThat(indices).containsExactly(-7, -7, 0, 0, 1, 0);
        assertThat(Arrays.copyOf(dict.values(), dict.size())).containsExactly(5, 8);
    }

    @Test
    void internsOnlyTheRunOfFloatsItIsGiven() {
        DictionaryEncoder dict = new DictionaryEncoder();
        int[] indices = { -7, -7, -7, -7, -7, -7 };

        dict.internRun(new float[] { 9, 5, 5, 8, 5, 9 }, 1, 4, indices, 2);

        assertThat(indices).containsExactly(-7, -7, 0, 0, 1, 0);
        assertThat(Arrays.copyOf(dict.values(), dict.size()))
                .containsExactly(Float.floatToRawIntBits(5), Float.floatToRawIntBits(8));
    }

    @Test
    void internsNothingForAnEmptyRun() {
        DictionaryEncoder dict = new DictionaryEncoder();
        int[] indices = { -7, -7 };

        dict.internRun(new int[] { 4 }, 1, 0, indices, 1);
        dict.internRun(new float[] { 4 }, 1, 0, indices, 1);

        assertThat(indices).containsExactly(-7, -7);
        assertThat(dict.size()).isEqualTo(0);
    }

    @Test
    void internsARunOfFloatsByBitPattern() {
        // Equal by `==` but distinct in bits, and the reverse: both zeros, and two NaN payloads.
        float[] input = {
                0.0f, -0.0f, FLOAT_SPECIAL[2], FLOAT_SPECIAL[3], FLOAT_SPECIAL[2], 1.5f, 0.0f, 1.5f };
        DictionaryEncoder dict = new DictionaryEncoder();
        int[] indices = new int[input.length];

        dict.internRun(input, 0, input.length, indices, 0);

        assertThat(indices).containsExactly(0, 1, 2, 3, 2, 4, 0, 4);
    }
}
