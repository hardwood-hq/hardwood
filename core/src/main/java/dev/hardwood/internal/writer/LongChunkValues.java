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
import dev.hardwood.internal.bloomfilter.XxHash64;
import dev.hardwood.internal.encoding.ByteArrayBuilder;
import dev.hardwood.internal.encoding.LongDictionaryEncoder;
import dev.hardwood.internal.encoding.PlainEncoder;
import dev.hardwood.internal.encoding.ValueEncoder;
import dev.hardwood.metadata.Statistics;

/// [ChunkValues] for `INT64` columns.
final class LongChunkValues extends ChunkValues {

    private static final long[] EMPTY_PLAIN = new long[0];

    private final int startingCapacity;
    private final int maxWindowCapacity;
    private long[] plain = EMPTY_PLAIN;
    private int plainCount;
    private long[] window;
    private final LongDictionaryEncoder dictionary; // null when dictionary encoding is disabled
    private final boolean unsignedOrder;
    private LongStatisticsCollector statistics;

    private LongColumnSource source;
    private int size;
    private int windowBase;
    private int windowLength;

    LongChunkValues(boolean buildDictionary, boolean unsignedOrder, int startingCapacity) {
        this.startingCapacity = startingCapacity;
        this.maxWindowCapacity = windowCapacity(startingCapacity);
        this.unsignedOrder = unsignedOrder;
        this.statistics = new LongStatisticsCollector(unsignedOrder);
        this.dictionary = buildDictionary ? new LongDictionaryEncoder() : null;
    }

    @Override
    void reset(ColumnSource source) {
        this.source = (LongColumnSource) source;
        this.size = source.size();
        this.windowBase = 0;
        this.windowLength = 0;
    }

    private long valueAt(int index) {
        if (index >= windowBase + windowLength) {
            int remaining = size - index;
            if (window == null || (window.length < maxWindowCapacity && remaining > window.length)) {
                window = new long[Math.min(maxWindowCapacity, Math.max(SMALL_INITIAL_CAPACITY, remaining))];
            }
            windowBase = index;
            windowLength = Math.min(window.length, remaining);
            source.copyInto(windowBase, window, 0, windowLength);
        }
        return window[index - windowBase];
    }

    @Override
    boolean dictionaryCapable() {
        return dictionary != null;
    }

    @Override
    int intern(int valueIndex) {
        long value = valueAt(valueIndex);
        int index = dictionary.indexOf(value);
        return index >= 0 ? index : dictionary.add(value);
    }

    @Override
    void internRun(int from, int count, int[] indices, int at) {
        for (int i = 0; i < count; i++) {
            long value = valueAt(from + i);
            int index = dictionary.indexOf(value);
            indices[at + i] = index >= 0 ? index : dictionary.add(value);
        }
    }

    @Override
    void storeRun(int from, int count) {
        if (plainCount + count > plain.length) {
            plain = Arrays.copyOf(plain, grownCapacity(plain.length, plainCount + count, startingCapacity));
        }
        // Straight from the source into the store: a run is contiguous in both.
        source.copyInto(from, plain, plainCount, count);
        plainCount += count;
    }

    @Override
    int dictionarySize() {
        return dictionary.size();
    }

    @Override
    long exactDistinctCount() {
        return dictionary != null ? dictionary.size() : UNKNOWN_DISTINCT_COUNT;
    }

    @Override
    void encodeDictionaryBody(ByteArrayBuilder out) {
        PlainEncoder.INSTANCE.encodeLongs(dictionary.values(), 0, dictionary.size(), out);
    }

    @Override
    void insertInto(SplitBlockBloomFilterBuilder filter, boolean fromDictionary) {
        long[] values = fromDictionary ? dictionary.values() : plain;
        int count = fromDictionary ? dictionary.size() : plainCount;
        for (int i = 0; i < count; i++) {
            filter.insert(XxHash64.hash(values[i]));
        }
    }

    @Override
    void startChunk() {
        statistics = new LongStatisticsCollector(unsignedOrder);
        if (dictionary != null) {
            dictionary.clear();
        }
        plainCount = 0;
    }

    @Override
    void store(int valueIndex) {
        append(valueAt(valueIndex));
    }

    @Override
    void storeDictionaryValue(int dictionaryIndex) {
        append(dictionary.values()[dictionaryIndex]);
    }

    @Override
    void sketchStored(int from, int to, HyperLogLog sketch) {
        for (int i = from; i < to; i++) {
            sketch.offer(XxHash64.hash(plain[i]));
        }
    }

    @Override
    void reinternStored(int[] indices) {
        for (int i = 0; i < plainCount; i++) {
            long value = plain[i];
            int index = dictionary.indexOf(value);
            indices[i] = index >= 0 ? index : dictionary.add(value);
        }
        plainCount = 0;
    }

    @Override
    long dictionaryPlainBytes() {
        return (long) dictionary.size() * Long.BYTES;
    }

    @Override
    void dropDictionary() {
        dictionary.clear();
    }

    private void append(long value) {
        if (plainCount == plain.length) {
            plain = Arrays.copyOf(plain, grownCapacity(plain.length, plainCount + 1, startingCapacity));
        }
        plain[plainCount++] = value;
    }

    @Override
    void encodeInto(ByteArrayBuilder out, ValueEncoder encoder, int from, int count) {
        encoder.encodeLongs(plain, from, count, out);
    }

    @Override
    PageBounds pageStatistics(int[] indices, int valueFrom, int valueCount, long nullCount) {
        LongStatisticsCollector page = new LongStatisticsCollector(unsignedOrder);
        if (indices != null) {
            dictionaryBounds(page, indices, valueFrom, valueCount);
        }
        else {
            plainBounds(page, valueFrom, valueCount);
        }
        return PageBounds.finish(statistics, page, valueCount, nullCount);
    }

    /// Takes the bounds of a page whose values are the dictionary entries `indices` names. It has a
    /// method of its own, apart from [#plainBounds], for the reason [ChunkValues#pageStatistics]
    /// gives.
    private void dictionaryBounds(LongStatisticsCollector page, int[] indices, int valueFrom, int valueCount) {
        long[] entries = dictionary.values();
        int end = valueFrom + valueCount;
        long flip = unsignedOrder ? Long.MIN_VALUE : 0;
        long min = Long.MAX_VALUE;
        long max = Long.MIN_VALUE;
        for (int i = valueFrom; i < end; i++) {
            long value = entries[indices[i]] ^ flip;
            if (value < min) {
                min = value;
            }
            if (value > max) {
                max = value;
            }
        }
        page.acceptPage(min ^ flip, max ^ flip, valueCount);
    }

    /// Takes the bounds of a page of stored values, as [#dictionaryBounds] does for dictionary entries.
    private void plainBounds(LongStatisticsCollector page, int valueFrom, int valueCount) {
        long[] values = plain;
        int end = valueFrom + valueCount;
        long flip = unsignedOrder ? Long.MIN_VALUE : 0;
        long min = Long.MAX_VALUE;
        long max = Long.MIN_VALUE;
        for (int i = valueFrom; i < end; i++) {
            long value = values[i] ^ flip;
            if (value < min) {
                min = value;
            }
            if (value > max) {
                max = value;
            }
        }
        page.acceptPage(min ^ flip, max ^ flip, valueCount);
    }

    @Override
    PageBounds dictionaryPageStatistics(int[] entries, int[] occurrences, int distinct, int valueCount,
                                        long nullCount) {
        LongStatisticsCollector page = new LongStatisticsCollector(unsignedOrder);
        long[] values = dictionary.values();
        for (int k = 0; k < distinct; k++) {
            page.accept(values[entries[k]]);
        }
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
        return Long.SIZE;
    }

    @Override
    long plainValueBits(long presentValues) {
        return presentValues * Long.SIZE;
    }

    @Override
    long retainedBytes() {
        return (long) plainCount * Long.BYTES + (dictionary == null ? 0 : dictionary.retainedBytes());
    }

    @Override
    long maxRetainedBytesPerValue() {
        return Math.max(Long.BYTES, INDEX_BYTES + LONG_DICTIONARY_BYTES_PER_ENTRY);
    }
}
