/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.writer;

import java.util.Arrays;
import java.util.Random;

import org.junit.jupiter.api.Test;

import dev.hardwood.internal.encoding.ByteArrayBuilder;
import dev.hardwood.internal.encoding.EncodedValues;
import dev.hardwood.internal.encoding.PlainEncoder;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class BooleanChunkValuesTest {

    /// Below a word, so that a run spans several windows and a word is filled from several.
    private static final int CAPACITY = 20;

    /// Runs of every length up to three words, with single values between them, so that runs start
    /// and end anywhere in a word. The store held a chunk of `true` values before, so a `false`
    /// that is not written reads back as `true`.
    @Test
    void storesRunsAndSingleValuesInOrder() {
        int count = 0;
        for (int length = 0; length <= 192; length++) {
            count += length + 1;
        }
        boolean[] trues = new boolean[count];
        Arrays.fill(trues, true);
        BooleanChunkValues values = new BooleanChunkValues(CAPACITY);
        values.startChunk();
        values.reset(new BooleanArrayColumnSource(trues), count);
        values.storeRun(0, count);
        assertThat(plain(values, count)).isEqualTo(EncodedValues.plainBooleans(trues, 0, count));

        boolean[] expected = new boolean[count];
        Random random = new Random(20261223L);
        for (int i = 0; i < count; i++) {
            expected[i] = random.nextBoolean();
        }
        values.startChunk();
        values.reset(new BooleanArrayColumnSource(expected), count);
        int at = 0;
        for (int length = 0; length <= 192; length++) {
            values.storeRun(at, length);
            values.store(at + length);
            at += length + 1;
        }

        assertThat(plain(values, count)).isEqualTo(EncodedValues.plainBooleans(expected, 0, count));
    }

    @Test
    void rejectsARunPastTheBoundEnd() {
        BooleanChunkValues values = new BooleanChunkValues(CAPACITY);
        values.startChunk();
        values.reset(new BooleanArrayColumnSource(new boolean[100]), 50);

        assertThatThrownBy(() -> values.storeRun(40, 11))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Run [40, 51) passes the bound end 50");
    }

    private static byte[] plain(BooleanChunkValues values, int count) {
        ByteArrayBuilder out = new ByteArrayBuilder();
        values.encodeInto(out, PlainEncoder.INSTANCE, 0, count);
        return EncodedValues.bytes(out);
    }
}
