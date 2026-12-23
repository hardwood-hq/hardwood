/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.writer;

import java.util.Arrays;

import dev.hardwood.internal.bloomfilter.SplitBlockBloomFilterBuilder;
import dev.hardwood.internal.encoding.ByteArrayBuilder;
import dev.hardwood.internal.encoding.ValueEncoder;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.Statistics;

/// [ChunkValues] for `BOOLEAN` columns. Booleans are never dictionary-encoded — a two-value
/// dictionary cannot beat the bit-packed `PLAIN` layout — so every page is `PLAIN`.
///
/// The chunk's values are retained one bit each rather than one `boolean` each. The row group's
/// flush trigger charges a `BOOLEAN` value the bit it occupies `PLAIN`-encoded, so a `boolean[]`
/// store — a byte per value — would hold eight times what `rowGroupBufferTargetBytes` was told it may,
/// which at the default target is a gigabyte for a single column.
final class BooleanChunkValues extends ChunkValues {

    /// This chunk's stored values, one bit each: value `i` is bit `i & 63` of `plain[i >>> 6]`.
    /// `plainCapacity` counts values rather than words, so the store grows on the same schedule
    /// and against the same ceiling as the fixed-width stores'.
    private long[] plain;
    private int plainCapacity;
    private int plainCount;
    private final boolean[] window;
    private BooleanStatisticsCollector statistics = new BooleanStatisticsCollector();

    private BooleanColumnSource source;
    private int end;
    private int windowBase;
    private int windowLength;

    BooleanChunkValues(int startingCapacity) {
        this.plainCapacity = startingCapacity;
        this.plain = new long[wordsFor(plainCapacity)];
        this.window = new boolean[windowCapacity(startingCapacity)];
    }

    /// The number of 64-bit words holding `values` bits, computed in `long` because the value
    /// ceiling rounds up past `Integer.MAX_VALUE`.
    private static int wordsFor(int values) {
        return Math.toIntExact(((long) values + Long.SIZE - 1) >>> 6);
    }

    @Override
    void reset(ColumnSource source, int end) {
        this.source = (BooleanColumnSource) source;
        this.end = end;
        this.windowBase = 0;
        this.windowLength = 0;
    }

    private boolean valueAt(int index) {
        fillWindow(index);
        return window[index - windowBase];
    }

    /// Refills the window from `index` where it ends before it.
    private void fillWindow(int index) {
        if (index >= windowBase + windowLength) {
            checkIndex(index, end);
            windowBase = index;
            windowLength = Math.min(window.length, end - index);
            source.copyInto(windowBase, window, 0, windowLength);
        }
    }

    @Override
    boolean dictionaryCapable() {
        return EncodingSupport.dictionaryCapable(PhysicalType.BOOLEAN);
    }

    @Override
    int intern(int valueIndex) {
        throw new UnsupportedOperationException("BOOLEAN columns are never dictionary-encoded");
    }

    @Override
    void internRun(int from, int count, int[] indices, int at) {
        throw new UnsupportedOperationException("BOOLEAN columns are never dictionary-encoded");
    }

    @Override
    void storeRun(int from, int count) {
        checkRun(from, count, end);
        ensureCapacity(plainCount + count);
        int to = from + count;
        int index = from;
        while (index < to) {
            fillWindow(index);
            int at = index - windowBase;
            int bit = plainCount & 63;
            int taken = Math.min(Math.min(Long.SIZE - bit, to - index), windowLength - at);
            // Cleared before it is set, as the word may hold bits of the previous chunk
            long mask = (-1L >>> -taken) << bit;
            int word = plainCount >>> 6;
            plain[word] = plain[word] & ~mask | pack(window, at, taken) << bit;
            plainCount += taken;
            index += taken;
        }
    }

    /// The `count` values of `values` from `from`, at most 64, one bit each from the lowest up.
    private static long pack(boolean[] values, int from, int count) {
        long word = 0;
        for (int i = 0; i < count; i++) {
            word |= (values[from + i] ? 1L : 0L) << i;
        }
        return word;
    }

    /// Grows the store to hold at least `needed` values.
    private void ensureCapacity(int needed) {
        if (needed > plainCapacity) {
            plainCapacity = grownCapacity(plainCapacity, needed);
            plain = Arrays.copyOf(plain, wordsFor(plainCapacity));
        }
    }

    @Override
    void storeDictionaryValue(int dictionaryIndex) {
        throw new UnsupportedOperationException("BOOLEAN columns are never dictionary-encoded");
    }

    @Override
    void sketchStored(int from, int to, HyperLogLog sketch) {
        throw new UnsupportedOperationException("BOOLEAN columns are never dictionary-encoded");
    }

    @Override
    void reinternStored(int[] indices) {
        throw new UnsupportedOperationException("BOOLEAN columns are never dictionary-encoded");
    }

    @Override
    long dictionaryPlainBytes() {
        return 0;
    }

    @Override
    void dropDictionary() {
        // Nothing to drop: a BOOLEAN chunk never builds a dictionary.
    }

    @Override
    int dictionarySize() {
        return 0;
    }

    @Override
    long exactDistinctCount() {
        // Counted from the store rather than the statistics, which are only taken at flush: at
        // most `false` and `true` can occur.
        long trues = trueCount(0, plainCount);
        return (trues > 0 ? 1 : 0) + (trues < plainCount ? 1 : 0);
    }

    /// The `true` values among the stored values `[from, from + count)`, counted a word at a time.
    private long trueCount(int from, int count) {
        long trues = 0;
        int end = from + count;
        int i = from;
        while (i < end) {
            int bit = i & 63;
            int take = Math.min(64 - bit, end - i);
            long word = plain[i >>> 6] >>> bit;
            if (take < 64) {
                word &= (1L << take) - 1;
            }
            trues += Long.bitCount(word);
            i += take;
        }
        return trues;
    }

    @Override
    void encodeDictionaryBody(ByteArrayBuilder out) {
        throw new UnsupportedOperationException("BOOLEAN columns are never dictionary-encoded");
    }

    @Override
    void insertInto(SplitBlockBloomFilterBuilder filter, boolean fromDictionary) {
        // ParquetFileWriter.create rejects a Bloom filter on a BOOLEAN column.
        throw new IllegalStateException("A BOOLEAN column has no Bloom filter");
    }

    @Override
    void startChunk() {
        statistics = new BooleanStatisticsCollector();
        plainCount = 0;
    }

    @Override
    void store(int valueIndex) {
        ensureCapacity(plainCount + 1);
        // Both arms are written: the store keeps the words it grew across chunks, so a `false`
        // that only skipped setting its bit would read back as whatever the previous chunk left.
        long bit = 1L << plainCount;
        if (valueAt(valueIndex)) {
            plain[plainCount >>> 6] |= bit;
        }
        else {
            plain[plainCount >>> 6] &= ~bit;
        }
        plainCount++;
    }

    @Override
    void encodeInto(ByteArrayBuilder out, ValueEncoder encoder, int from, int count) {
        encoder.encodeBooleans(plain, from, count, out);
    }

    @Override
    PageBounds pageStatistics(int[] indices, int valueFrom, int valueCount, long nullCount) {
        BooleanStatisticsCollector page = new BooleanStatisticsCollector();
        long trues = trueCount(valueFrom, valueCount);
        page.acceptCounts(trues, valueCount - trues);
        return PageBounds.finish(statistics, page, valueCount, nullCount);
    }

    @Override
    int compareBounds(byte[] left, byte[] right) {
        return statistics.compareBounds(left, right);
    }

    @Override
    Statistics statistics() {
        return statistics.toStatistics();
    }

    @Override
    long uniformValueBits() {
        return 1;
    }

    @Override
    long plainValueBits(long presentValues) {
        return presentValues; // bit-packed
    }

    @Override
    long retainedBytes() {
        // One bit per value, which is how the store holds them.
        return (long) wordsFor(plainCount) * Long.BYTES;
    }

    @Override
    long maxRetainedBytesPerValue() {
        // A bit in the store, and never a dictionary. Rounded up to the byte it is bounded by,
        // a bound that undercounts by a fraction of a byte being no bound at all.
        return 1;
    }
}
