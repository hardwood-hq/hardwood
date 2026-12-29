/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.decode;

import java.io.ByteArrayOutputStream;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import dev.hardwood.internal.encoding.EncodedValues;

import static org.assertj.core.api.Assertions.assertThat;

/// The values [VariableWidthDecoder#reconstructDeltaByteArray] returns, over the lengths at which it
/// changes how it builds one: prefixes and values that end on, just before and just after a word of
/// eight bytes, pages with a value past the two words it builds one from, and the last values of a
/// page, whose words would run past the arrays.
class DeltaByteArrayReconstructionTest {

    /// Lengths on both sides of every word boundary up to three words.
    private static final int[] LENGTHS = { 0, 1, 2, 7, 8, 9, 14, 15, 16, 17, 23, 24, 25 };

    /// What a page's array holds past the page, and a reused value buffer before it is filled.
    private static final byte STALE = (byte) 0xA5;

    /// Every prefix length a value of every length can take from a value of every length.
    @ParameterizedTest(name = "{0} bytes after the page")
    @ValueSource(ints = { 0, 1, 15, 16, 32 })
    void reconstructsEveryPrefixAndValueLength(int slack) {
        for (int previousLength : LENGTHS) {
            for (int length : LENGTHS) {
                for (int shared = 0; shared <= Math.min(previousLength, length); shared++) {
                    PageBuilder page = new PageBuilder(length * 31 + shared);
                    page.add(0, previousLength);
                    page.add(shared, length - shared);
                    // Enough after it that it is not among the copied last values, and short enough
                    // that the page is not copied whole
                    page.add(0, 16);
                    page.add(16, 0);
                    assertReconstructs(page, slack, new PageDecoder.LevelScratch());
                }
            }
        }
    }

    /// Values of all lengths mixed, long enough for each kind to follow each other one, with the
    /// scratch buffers one page leaves behind reused by the next.
    @ParameterizedTest(name = "values of up to {0} bytes")
    @ValueSource(ints = { 1, 7, 8, 9, 12, 15, 16, 17, 40, 200 })
    void reconstructsValuesOfMixedLengths(int maxLength) {
        Random random = new Random(maxLength);
        PageDecoder.LevelScratch scratch = new PageDecoder.LevelScratch();
        for (int run = 0; run < 200; run++) {
            PageBuilder page = new PageBuilder(run);
            int count = random.nextInt(300);
            int previousLength = 0;
            for (int i = 0; i < count; i++) {
                int length = random.nextInt(maxLength + 1);
                int shared = random.nextInt(Math.min(previousLength, length) + 1);
                page.add(shared, length - shared);
                previousLength = length;
            }
            assertReconstructs(page, random.nextInt(48), scratch);
        }
    }

    /// Values at every distance from the end of the page's array and of the value buffer, which a new
    /// scratch allocates at the page's size.
    @Test
    void reconstructsValuesAtTheEndOfTheArrays() {
        for (int first = 0; first <= 33; first++) {
            for (int last = 0; last <= 33; last++) {
                for (int slack = 0; slack <= 33; slack++) {
                    PageBuilder page = new PageBuilder(first * 34 + last);
                    page.add(0, first);
                    int shared = Math.min(first, last) / 2;
                    page.add(shared, last - shared);
                    assertReconstructs(page, slack, new PageDecoder.LevelScratch());
                }
            }
        }
    }

    @ParameterizedTest(name = "width {0}")
    @ValueSource(ints = { 1, 2, 7, 8, 9, 12, 15, 16, 17, 33 })
    void reconstructsFixedWidthValues(int width) {
        Random random = new Random(width);
        PageBuilder page = new PageBuilder(width);
        page.add(0, width);
        for (int i = 0; i < 500; i++) {
            int shared = random.nextInt(width + 1);
            page.add(shared, width - shared);
        }
        assertReconstructs(page, 0, new PageDecoder.LevelScratch(), width);
    }

    private static void assertReconstructs(PageBuilder page, int slack, PageDecoder.LevelScratch scratch) {
        assertReconstructs(page, slack, scratch, 0);
    }

    private static void assertReconstructs(PageBuilder page, int slack, PageDecoder.LevelScratch scratch, int width) {
        int count = page.values.size();
        byte[] encoded = page.encode();
        byte[] data = Arrays.copyOf(encoded, encoded.length + slack);
        Arrays.fill(data, encoded.length, data.length, STALE);
        int total = page.values.stream().mapToInt(value -> value.length).sum();
        Arrays.fill(scratch.valueBytes(0), STALE);
        long[] charged = { -1 };

        byte[] reconstructed = VariableWidthDecoder.reconstructDeltaByteArray(width, count, data, 0, encoded.length,
                scratch, bytes -> charged[0] = bytes);

        assertThat(charged[0]).as("bytes charged").isEqualTo(total);
        assertThat(Arrays.copyOf(scratch.lengths(count), count)).as("lengths")
                .containsExactly(page.values.stream().mapToInt(value -> value.length).toArray());
        int pos = 0;
        for (int i = 0; i < count; i++) {
            byte[] expected = page.values.get(i);
            // Compared without an assertion object per value, of which a test makes millions
            if (!Arrays.equals(reconstructed, pos, pos + expected.length, expected, 0, expected.length)) {
                assertThat(Arrays.copyOfRange(reconstructed, pos, pos + expected.length))
                        .as("value %d of %d, %d bytes after the page", i, count, slack)
                        .containsExactly(expected);
            }
            pos += expected.length;
        }
    }

    /// A page built from the prefix and suffix lengths of its values rather than from the values,
    /// since an encoder would find a longer prefix wherever two values happen to share one.
    private static final class PageBuilder {

        private final Random random;
        private final List<byte[]> values = new ArrayList<>();
        private final List<Integer> prefixLengths = new ArrayList<>();
        private final List<Integer> suffixLengths = new ArrayList<>();
        private final ByteArrayOutputStream suffixes = new ByteArrayOutputStream();

        PageBuilder(long seed) {
            this.random = new Random(seed);
        }

        /// Adds a value of the previous one's first `prefixLength` bytes and `suffixLength` more.
        void add(int prefixLength, int suffixLength) {
            byte[] suffix = new byte[suffixLength];
            random.nextBytes(suffix);
            byte[] previous = values.isEmpty() ? new byte[0] : values.getLast();
            byte[] value = Arrays.copyOf(Arrays.copyOf(previous, prefixLength), prefixLength + suffixLength);
            System.arraycopy(suffix, 0, value, prefixLength, suffixLength);
            values.add(value);
            prefixLengths.add(prefixLength);
            suffixLengths.add(suffixLength);
            suffixes.writeBytes(suffix);
        }

        byte[] encode() {
            ByteArrayOutputStream page = new ByteArrayOutputStream();
            page.writeBytes(lengths(prefixLengths));
            page.writeBytes(lengths(suffixLengths));
            page.writeBytes(suffixes.toByteArray());
            return page.toByteArray();
        }

        private static byte[] lengths(List<Integer> lengths) {
            int[] values = lengths.stream().mapToInt(Integer::intValue).toArray();
            return EncodedValues.deltaInts(values, 0, values.length);
        }
    }
}
