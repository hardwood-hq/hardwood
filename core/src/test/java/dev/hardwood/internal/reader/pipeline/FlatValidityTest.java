/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.pipeline;

import java.util.Arrays;
import java.util.BitSet;
import java.util.Random;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;

/// A flat cell's validity bitmap ([FlatFill.ValidityWriter]) holds a set bit exactly where a
/// segment's definition level reaches the maximum, for segments and runs that start and end
/// anywhere within a word, share words with their neighbours, or meet their first null in a later
/// word than their first value.
class FlatValidityTest {

    private static final int MAX_DEFINITION_LEVEL = 2;

    /// Segment lengths: a short one inside a word, ones crossing one and several word boundaries, and
    /// ones starting and ending on a boundary.
    private static final int[] SEGMENTS = { 5, 59, 64, 1, 130, 3, 200, 64, 37 };

    /// Keep the run intact so the writer sees complete words. Starting at bit 5 puts a
    /// complete word between two partial ones, with its source at an unaligned offset.
    @ParameterizedTest
    @CsvSource({
            "0, 63, 62",
            "0, 64, 63",
            "0, 65, 64",
            "5, 127, 59",
            "5, 128, 122",
            "0, 129, 128",
            "5, 129, 64"
    })
    void marksRunsAcrossWordBoundaries(int dest, int length, int firstNull) {
        int src = 3;
        int[] levels = new int[src + length];
        Arrays.fill(levels, src, levels.length, MAX_DEFINITION_LEVEL);
        BitSet expected = new BitSet();
        expected.set(0, dest + length);
        for (int i = firstNull; i < length; i += 3) {
            levels[src + i] = MAX_DEFINITION_LEVEL - 1;
            expected.clear(dest + i);
        }

        FlatCell cell = new FlatCell("f.parquet", false, dest + length, 0);
        if (dest > 0) {
            cell.add(0, dest);
        }
        FlatSegment segment = cell.add(0, length);
        new FlatFill.ValidityWriter(segment, MAX_DEFINITION_LEVEL).mark(levels, src, dest, length);
        FlatFill.backfillValidity(cell);

        assertThat(BitSet.valueOf(cell.validity())).isEqualTo(expected);
    }

    /// A level above the maximum, which a level bit width wider than the maximum needs can encode,
    /// is not the maximum: its value is null whether it falls in a complete word or a partial one.
    @Test
    void levelAboveMaximumIsNullInCompleteAndPartialWords() {
        int length = 70;
        int[] levels = new int[length];
        Arrays.fill(levels, MAX_DEFINITION_LEVEL);
        levels[1] = MAX_DEFINITION_LEVEL + 1;
        levels[65] = MAX_DEFINITION_LEVEL + 1;
        BitSet expected = new BitSet();
        expected.set(0, length);
        expected.clear(1);
        expected.clear(65);

        FlatCell cell = new FlatCell("f.parquet", false, length, 0);
        FlatSegment segment = cell.add(0, length);
        new FlatFill.ValidityWriter(segment, MAX_DEFINITION_LEVEL).mark(levels, 0, 0, length);
        FlatFill.backfillValidity(cell);

        assertThat(BitSet.valueOf(cell.validity())).isEqualTo(expected);
    }

    /// One case per null pattern:
    /// - 0: every value present, the cell publishes no bitmap
    /// - 1: one null, at the last value of the last segment
    /// - 2: one null per segment, at its 71st value, or its last in a shorter one
    /// - 3: nulls at random rows, half of them
    /// - 4: every value null
    /// - 5: one null, in the second word of the 200-value segment's last run, before which no
    ///   segment met one
    @ParameterizedTest
    @ValueSource(ints = { 0, 1, 2, 3, 4, 5 })
    void bitmapMarksPresentValues(int pattern) {
        int total = 0;
        for (int length : SEGMENTS) {
            total += length;
        }
        FlatCell cell = new FlatCell("f.parquet", false, total, 0);
        Random random = new Random(pattern);
        boolean[] expected = new boolean[total];
        int dest = 0;
        for (int s = 0; s < SEGMENTS.length; s++) {
            int length = SEGMENTS[s];
            FlatSegment segment = cell.add(0, length);
            // The page holds the segment's values with skipped rows between runs, as a masked page does
            int gap = 3;
            int[] levels = new int[length + 2 * gap];
            int[] pageRowOf = new int[length];
            int cut1 = length / 3;
            int cut2 = 2 * length / 3;
            for (int i = 0; i < length; i++) {
                pageRowOf[i] = i + (i >= cut1 ? gap : 0) + (i >= cut2 ? gap : 0);
            }
            for (int i = 0; i < length; i++) {
                boolean present = switch (pattern) {
                    case 0 -> true;
                    case 1 -> s != SEGMENTS.length - 1 || i != length - 1;
                    case 2 -> i != Math.min(length - 1, 70);
                    case 3 -> random.nextBoolean();
                    case 5 -> s != 6 || i != 190;
                    default -> false;
                };
                expected[dest + i] = present;
                levels[pageRowOf[i]] = present ? MAX_DEFINITION_LEVEL : random.nextInt(MAX_DEFINITION_LEVEL);
            }
            FlatFill.ValidityWriter writer = new FlatFill.ValidityWriter(segment, MAX_DEFINITION_LEVEL);
            writer.mark(levels, pageRowOf[0], dest, cut1);
            if (cut2 > cut1) {
                writer.mark(levels, pageRowOf[cut1], dest + cut1, cut2 - cut1);
            }
            writer.mark(levels, pageRowOf[cut2], dest + cut2, length - cut2);
            dest += length;
        }
        FlatFill.backfillValidity(cell);

        long[] validity = cell.validity();
        if (pattern == 0) {
            assertThat(validity).isNull();
            return;
        }
        assertThat(validity).hasSize((total + 63) >>> 6);
        for (int i = 0; i < total; i++) {
            assertThat((validity[i >>> 6] >>> i & 1) == 1).as("bit %d", i).isEqualTo(expected[i]);
        }
        for (int i = total; i < validity.length * 64; i++) {
            assertThat(validity[i >>> 6] >>> i & 1).as("bit %d past the cell", i).isZero();
        }
    }
}
