/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.batch;

import java.util.Arrays;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class BitmapWordsTest {

    /// Bits 0, 5, 63, 64, 100 and 130, plus every bit from 140 on, which stand for the stale
    /// bits an earlier, longer batch left past the records of this one.
    private static long[] bitmap() {
        long[] words = new long[4];
        for (int bit : new int[]{ 0, 5, 63, 64, 100, 130 }) {
            words[bit >>> 6] |= 1L << bit;
        }
        BitmapWords.setRange(words, 140, 256);
        return words;
    }

    @Test
    void countsTheSetBitsBelowTheLimitOnly() {
        assertThat(BitmapWords.countSetBits(bitmap(), 140)).isEqualTo(6);
        assertThat(BitmapWords.countSetBits(bitmap(), 128)).isEqualTo(5);
        assertThat(BitmapWords.countSetBits(bitmap(), 64)).isEqualTo(3);
        assertThat(BitmapWords.countSetBits(bitmap(), 0)).isZero();
    }

    @Test
    void findsTheSetBitOfEachRankAcrossWords() {
        int[] positions = new int[6];
        for (int rank = 0; rank < positions.length; rank++) {
            positions[rank] = BitmapWords.setBitOfRank(bitmap(), rank, 140);
        }
        assertThat(positions).containsExactly(0, 5, 63, 64, 100, 130);
    }

    @Test
    void failsForARankAmongTheStaleBitsPastTheLimit() {
        assertThatThrownBy(() -> BitmapWords.setBitOfRank(bitmap(), 6, 140))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("No set bit of rank 6 among the 6 set bits below 140");
    }

    @Test
    void failsForARankPastTheSetBits() {
        long[] words = new long[2];
        words[1] = 1L << 3;
        assertThatThrownBy(() -> BitmapWords.setBitOfRank(words, 1, 128))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("No set bit of rank 1 among the 1 set bits below 128");
    }

    @Test
    void collectsTheSetBitsOfARangeInAscendingOrder() {
        int[] positions = new int[16];
        int count = BitmapWords.collectSetBits(bitmap(), 5, 131, positions);
        assertThat(Arrays.copyOf(positions, count)).containsExactly(5, 63, 64, 100, 130);

        count = BitmapWords.collectSetBits(bitmap(), 6, 64, positions);
        assertThat(Arrays.copyOf(positions, count)).containsExactly(63);

        count = BitmapWords.collectSetBits(bitmap(), 0, 140, positions);
        assertThat(Arrays.copyOf(positions, count)).containsExactly(0, 5, 63, 64, 100, 130);

        assertThat(BitmapWords.collectSetBits(bitmap(), 101, 101, positions)).isZero();
    }

    @Test
    void findsTheNextSetBitBelowTheLimit() {
        assertThat(BitmapWords.nextSetBit(bitmap(), 0, 140)).isZero();
        assertThat(BitmapWords.nextSetBit(bitmap(), 1, 140)).isEqualTo(5);
        assertThat(BitmapWords.nextSetBit(bitmap(), 6, 140)).isEqualTo(63);
        assertThat(BitmapWords.nextSetBit(bitmap(), 65, 140)).isEqualTo(100);
        assertThat(BitmapWords.nextSetBit(bitmap(), 131, 140)).isEqualTo(-1);
        assertThat(BitmapWords.nextSetBit(bitmap(), 101, 130)).isEqualTo(-1);
        assertThat(BitmapWords.nextSetBit(bitmap(), 140, 140)).isEqualTo(-1);
    }

    @Test
    void endsARunAtTheFirstClearBitOrTheLimit() {
        assertThat(BitmapWords.runEnd(bitmap(), 0, 140)).isEqualTo(1);
        // a run across a word boundary
        assertThat(BitmapWords.runEnd(bitmap(), 63, 140)).isEqualTo(65);
        assertThat(BitmapWords.runEnd(bitmap(), 140, 256)).isEqualTo(256);
        assertThat(BitmapWords.runEnd(bitmap(), 140, 200)).isEqualTo(200);
    }
}
