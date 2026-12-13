/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.encoding;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Random;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/// [FixedWidthDictionaryEncoder] must build the dictionary [BinaryDictionaryEncoder] builds for
/// the same values: the same index for every value and the same entries in the same order, so the
/// dictionary page and the index stream of a file are unchanged by which of the two interned it,
/// and the same retained bytes, so the row groups are cut where they were.
class FixedWidthDictionaryEncoderTest {

    @ParameterizedTest
    @ValueSource(ints = { 1, 2, 3, 4, 5, 8 })
    void buildsTheDictionaryTheContentKeyedEncoderBuilds(int width) {
        FixedWidthDictionaryEncoder fixed = new FixedWidthDictionaryEncoder(width);
        BinaryDictionaryEncoder binary = new BinaryDictionaryEncoder();
        Random random = new Random(width);

        // Two chunks, the second after a clear, as a column's second row group: the table kept
        // from the first, the direct one where the width has switched to it, must serve the next.
        for (int chunk = 0; chunk < 2; chunk++) {
            byte[] packed = values(random, width, 200_000, 40_000);
            for (int at = 0; at < packed.length; at += width) {
                // Both intern forms: the append path's whole array, and a re-intern's range.
                byte[] value = Arrays.copyOfRange(packed, at, at + width);
                int expected = binary.intern(value);
                int actual = (at / width) % 2 == 0 ? fixed.intern(value) : fixed.intern(packed, at, at + width);
                assertThat(actual).isEqualTo(expected);
            }
            assertThat(fixed.size()).isEqualTo(binary.size());
            assertThat(fixed.contentBytes()).isEqualTo(binary.contentBytes());
            // What a chunk retains decides where the writer cuts a row group, so it must not change
            // with the dictionary either.
            assertThat(fixed.retainedBytes()).isEqualTo(binary.retainedBytes());
            assertThat(EncodedValues.plainFixedLenByteArrays(fixed.values(), fixed.size(), width))
                    .isEqualTo(EncodedValues.plainFixedLenByteArrays(binary.values(), binary.size(), width));

            fixed.clear();
            binary.clear();
            assertThat(fixed.size()).isZero();
            assertThat(fixed.retainedBytes()).isZero();
        }
    }

    @Test
    void switchesToTheDirectTableForEveryHalf() {
        FixedWidthDictionaryEncoder dict = new FixedWidthDictionaryEncoder(2);
        int keys = 1 << 16;
        for (int i = 0; i < keys; i++) {
            // A stride coprime to the key space visits every key, in an order unlike the keys'.
            int key = (i * 40_503) & 0xFFFF;
            assertThat(dict.intern(new byte[] { (byte) key, (byte) (key >>> 8) })).isEqualTo(i);
            assertThat(dict.direct()).isEqualTo(i >= 12_288);
        }
        for (int i = 0; i < keys; i++) {
            int key = (i * 40_503) & 0xFFFF;
            assertThat(dict.intern(new byte[] { (byte) key, (byte) (key >>> 8) })).isEqualTo(i);
        }
        assertThat(dict.size()).isEqualTo(keys);
    }

    @Test
    void neverSwitchesToADirectTableAboveTwoBytes() {
        FixedWidthDictionaryEncoder dict = new FixedWidthDictionaryEncoder(3);
        for (int i = 0; i < 100_000; i++) {
            dict.intern(new byte[] { (byte) i, (byte) (i >>> 8), (byte) (i >>> 16) });
        }
        assertThat(dict.size()).isEqualTo(100_000);
        assertThat(dict.direct()).isFalse();
    }

    @Test
    void rejectsAWidthItCannotKey() {
        assertThatThrownBy(() -> new FixedWidthDictionaryEncoder(9))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Width must be between 1 and 8, but is 9");
    }

    @Test
    void rejectsAValueOfAnotherWidth() {
        FixedWidthDictionaryEncoder dict = new FixedWidthDictionaryEncoder(2);
        assertThatThrownBy(() -> dict.intern(new byte[3]))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Value of 3 bytes in a dictionary of 2-byte values");
        assertThatThrownBy(() -> dict.intern(new byte[8], 0, 1))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Value of 1 bytes in a dictionary of 2-byte values");
    }

    @Test
    void choosesTheEncoderByWidth() {
        assertThat(BinaryDictionary.forTypeLength(2)).isInstanceOf(FixedWidthDictionaryEncoder.class);
        assertThat(BinaryDictionary.forTypeLength(8)).isInstanceOf(FixedWidthDictionaryEncoder.class);
        assertThat(BinaryDictionary.forTypeLength(9)).isInstanceOf(BinaryDictionaryEncoder.class);
        assertThat(BinaryDictionary.forTypeLength(null)).isInstanceOf(BinaryDictionaryEncoder.class);
    }

    @Test
    void packedBinaryDictionaryHandlesEmptyVariableLengthsAndClear() {
        BinaryDictionaryEncoder dict = new BinaryDictionaryEncoder();
        byte[] empty = new byte[0];
        byte[] a = "alpha".getBytes(StandardCharsets.UTF_8);
        byte[] b = "beta-longer-value".getBytes(StandardCharsets.UTF_8);
        byte[] packed = "xxalpha--beta-longer-value".getBytes(StandardCharsets.UTF_8);

        for (int chunk = 0; chunk < 2; chunk++) {
            assertThat(dict.intern(empty)).isEqualTo(0);
            assertThat(dict.intern(a)).isEqualTo(1);
            assertThat(dict.intern(b)).isEqualTo(2);
            assertThat(dict.intern(packed, 0, 0)).isEqualTo(0);
            assertThat(dict.intern(packed, 2, 7)).isEqualTo(1);
            assertThat(dict.intern(packed, 9, packed.length)).isEqualTo(2);
            assertThat(dict.size()).isEqualTo(3);
            assertThat(dict.contentBytes()).isEqualTo(a.length + b.length);
            assertThat(dict.values()).isDeepEqualTo(new byte[][] { empty, a, b });

            dict.clear();
            assertThat(dict.size()).isZero();
            assertThat(dict.contentBytes()).isZero();
        }
    }

    /// `count` values of `width` bytes, packed end to end, drawn from at most `distinct` values
    /// that differ in every byte position.
    private static byte[] values(Random random, int width, int count, int distinct) {
        long[] pool = new long[distinct];
        for (int i = 0; i < distinct; i++) {
            pool[i] = random.nextLong();
        }
        byte[] packed = new byte[count * width];
        for (int i = 0; i < count; i++) {
            long value = pool[random.nextInt(distinct)];
            for (int b = 0; b < width; b++) {
                packed[i * width + b] = (byte) (value >>> (b * Byte.SIZE));
            }
        }
        return packed;
    }
}
