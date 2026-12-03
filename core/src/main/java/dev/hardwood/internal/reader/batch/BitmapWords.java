/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.batch;

import java.util.Arrays;

/// Word-shape bitmap helpers: shared by the validity producers
/// ([dev.hardwood.internal.reader.pipeline.FlatFill], [NestedLevelComputer]), whose set bit is a
/// present value, matching [FlatColumnBatch#validity]; and by the readers of a batch's selection,
/// whose set bit is a matching record. A bitmap may hold stale bits past the records of its
/// batch, so every reading helper takes the bound it reads up to.
public final class BitmapWords {

    private BitmapWords() {
    }

    /// Sets bits `[fromInclusive, toExclusive)` in `words`. Equivalent to
    /// `BitSet.set(int, int)`.
    public static void setRange(long[] words, int fromInclusive, int toExclusive) {
        if (fromInclusive >= toExclusive) {
            return;
        }
        int firstWord = fromInclusive >>> 6;
        int lastWord = (toExclusive - 1) >>> 6;
        long firstMask = ~0L << fromInclusive;
        long lastMask = ~0L >>> -toExclusive;
        if (firstWord == lastWord) {
            words[firstWord] |= firstMask & lastMask;
            return;
        }
        words[firstWord] |= firstMask;
        Arrays.fill(words, firstWord + 1, lastWord, ~0L);
        words[lastWord] |= lastMask;
    }

    /// Writes the mask a matcher would produce when every record matches: all-ones for
    /// `[0, recordCount)` bits, tail bits of the last active word zeroed, words beyond the active
    /// range untouched.
    public static void fillAllOnes(long[] words, int recordCount) {
        int fullWords = recordCount >>> 6;
        int tail = recordCount & 63;
        Arrays.fill(words, 0, fullWords, -1L);
        if (tail != 0) {
            words[fullWords] = -1L >>> (64 - tail);
        }
    }

    /// The set bits of `words` below `limit`.
    public static int countSetBits(long[] words, int limit) {
        int fullWords = limit >>> 6;
        int count = 0;
        for (int i = 0; i < fullWords; i++) {
            count += Long.bitCount(words[i]);
        }
        int tail = limit & 63;
        if (tail != 0) {
            count += Long.bitCount(words[fullWords] & (-1L >>> (64 - tail)));
        }
        return count;
    }

    /// The position of the set bit below `limit` with `rank` set bits before it.
    ///
    /// @throws IllegalArgumentException if `words` holds no more than `rank` set bits below `limit`
    public static int setBitOfRank(long[] words, int rank, int limit) {
        int left = rank;
        int wordCount = (limit + 63) >>> 6;
        for (int w = 0; w < wordCount; w++) {
            long word = w == wordCount - 1 ? words[w] & (-1L >>> -limit) : words[w];
            int bits = Long.bitCount(word);
            if (left < bits) {
                for (int i = 0; i < left; i++) {
                    word &= word - 1;
                }
                return (w << 6) + Long.numberOfTrailingZeros(word);
            }
            left -= bits;
        }
        throw new IllegalArgumentException("No set bit of rank " + rank + " among the " + (rank - left)
                + " set bits below " + limit);
    }

    /// Writes the positions of the set bits in `[from, to)` to the start of `positions`, in
    /// ascending order, and returns how many there are.
    public static int collectSetBits(long[] words, int from, int to, int[] positions) {
        int count = 0;
        if (from >= to) {
            return 0;
        }
        int firstWord = from >>> 6;
        int lastWord = (to - 1) >>> 6;
        for (int w = firstWord; w <= lastWord; w++) {
            long word = words[w];
            if (w == firstWord) {
                word &= -1L << from;
            }
            if (w == lastWord) {
                word &= -1L >>> -to;
            }
            int base = w << 6;
            while (word != 0L) {
                positions[count++] = base + Long.numberOfTrailingZeros(word);
                word &= word - 1;
            }
        }
        return count;
    }

    /// The position of the first set bit of `words` in `[from, limit)`, or `-1` where there is
    /// none.
    public static int nextSetBit(long[] words, int from, int limit) {
        if (from >= limit) {
            return -1;
        }
        int wordIndex = from >>> 6;
        int lastWord = (limit - 1) >>> 6;
        long word = words[wordIndex] & (-1L << from);
        while (word == 0L) {
            if (++wordIndex > lastWord) {
                return -1;
            }
            word = words[wordIndex];
        }
        int bit = (wordIndex << 6) + Long.numberOfTrailingZeros(word);
        return bit < limit ? bit : -1;
    }

    /// The end of the run of set bits of `words` that starts at the set bit `from`: the position
    /// of the first clear bit after it, or `limit` where every bit of `[from, limit)` is set.
    public static int runEnd(long[] words, int from, int limit) {
        int wordIndex = from >>> 6;
        int lastWord = (limit - 1) >>> 6;
        // the bits below `from` count as set, so that only a clear bit at or past it ends the run
        long clear = ~(words[wordIndex] | ~(-1L << from));
        while (clear == 0L) {
            if (++wordIndex > lastWord) {
                return limit;
            }
            clear = ~words[wordIndex];
        }
        return Math.min((wordIndex << 6) + Long.numberOfTrailingZeros(clear), limit);
    }
}
