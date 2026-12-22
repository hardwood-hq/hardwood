/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.row;

import java.util.Random;
import java.util.function.IntPredicate;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import dev.hardwood.internal.reader.batch.FlatColumnBatch;

import static org.assertj.core.api.Assertions.assertThat;

/// The validity a flat batch keeps through compaction, over selections of every density and of
/// the shapes at the edges of the selection's words, against the validity read a bit at a time.
class BatchCompactionTest {

    private static final int RECORDS = 192;

    static Stream<Arguments> selections() {
        Random random = new Random(42);
        return Stream.of(
                Arguments.of("every record", bitmap(i -> true), 0, RECORDS),
                Arguments.of("the first word of three", bitmap(i -> i < 64), 0, RECORDS),
                Arguments.of("the last word of three", bitmap(i -> i >= 128), 0, RECORDS),
                Arguments.of("the first two words of three", bitmap(i -> i < 128), 0, RECORDS),
                Arguments.of("the middle word", bitmap(i -> i >= 64 && i < 128), 0, RECORDS),
                Arguments.of("one record", bitmap(i -> i == 100), 0, RECORDS),
                Arguments.of("alternating", bitmap(i -> (i & 1) == 0), 0, RECORDS),
                Arguments.of("one per word", bitmap(i -> (i & 63) == 7), 0, RECORDS),
                Arguments.of("random 1 %", bitmap(i -> random.nextInt(100) == 0 || i == 3), 0, RECORDS),
                Arguments.of("random 30 %", bitmap(i -> random.nextInt(10) < 3), 0, RECORDS),
                Arguments.of("random 34 %", bitmap(i -> random.nextInt(100) < 34), 0, RECORDS),
                Arguments.of("random 50 %", bitmap(i -> random.nextBoolean()), 0, RECORDS),
                Arguments.of("random 99 %", bitmap(i -> random.nextInt(100) != 0), 0, RECORDS),
                Arguments.of("random 50 % in a range", bitmap(i -> random.nextBoolean()), 10, 150),
                Arguments.of("every record of a range", null, 5, 133),
                Arguments.of("every record of a range ending at a word", null, 64, 128));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("selections")
    void keepsTheValidityOfTheKeptRecords(String name, long[] words, int from, int to) {
        Random random = new Random(7);
        long[] validity = new long[RECORDS / 64];
        long[] layer = new long[RECORDS / 64];
        for (int w = 0; w < validity.length; w++) {
            validity[w] = random.nextLong() | random.nextLong();
            layer[w] = ~(random.nextLong() & random.nextLong() & random.nextLong());
        }
        int[] kept = new int[RECORDS];
        int count = 0;
        for (int i = from; i < to; i++) {
            if (words == null || (words[i >>> 6] >>> i & 1L) != 0) {
                kept[count++] = i;
            }
        }
        int[] values = new int[RECORDS];
        for (int i = 0; i < RECORDS; i++) {
            values[i] = i;
        }
        FlatColumnBatch batch = new FlatColumnBatch();
        batch.values = values;
        batch.validity = validity.clone();
        batch.layerValidity = new long[][]{ layer.clone() };
        batch.recordCount = RECORDS;

        FlatColumnBatch compacted = new BatchCompaction().compact(batch, kept, count, words);

        assertThat(batch.values).as("the published values are left as they were").isEqualTo(IntStream.range(0, RECORDS).toArray());
        assertThat((int[]) compacted.values).hasSize(count);
        assertThat(compacted.recordCount).isEqualTo(count);
        for (int j = 0; j < count; j++) {
            assertThat(((int[]) compacted.values)[j]).isEqualTo(kept[j]);
            assertThat(bit(compacted.validity, j)).as("validity of record %d", kept[j]).isEqualTo(bit(validity, kept[j]));
            assertThat(bit(compacted.layerValidity[0], j)).as("layer validity of record %d", kept[j])
                    .isEqualTo(bit(layer, kept[j]));
        }
    }

    private static long[] bitmap(IntPredicate selected) {
        long[] words = new long[RECORDS / 64];
        for (int i = 0; i < RECORDS; i++) {
            if (selected.test(i)) {
                words[i >>> 6] |= 1L << i;
            }
        }
        return words;
    }

    /// Bit `i` of `bits`, where `null` stands for every bit set.
    private static boolean bit(long[] bits, int i) {
        return bits == null || (bits[i >>> 6] >>> i & 1L) != 0;
    }
}
