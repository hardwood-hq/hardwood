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

/// [ChunkValues] for `DOUBLE` columns. Values intern by their raw IEEE-754 bit pattern through
/// an `INT64` [LongDictionaryEncoder] — the 8-byte little-endian `PLAIN` layout of a `DOUBLE`
/// and of its `INT64` bits is identical, so the dictionary body is encoded straight from the
/// bits.
final class DoubleChunkValues extends ChunkValues {

    private static final double[] EMPTY_PLAIN = new double[0];

    private final int startingCapacity;
    private final int maxWindowCapacity;
    private double[] plain = EMPTY_PLAIN;
    private int plainCount;
    private double[] window;
    private final LongDictionaryEncoder dictionary; // null when dictionary encoding is disabled
    private DoubleStatisticsCollector statistics = new DoubleStatisticsCollector();

    private DoubleColumnSource source;
    private int size;
    private int windowBase;
    private int windowLength;

    DoubleChunkValues(boolean buildDictionary, int startingCapacity) {
        this.startingCapacity = startingCapacity;
        this.maxWindowCapacity = windowCapacity(startingCapacity);
        this.dictionary = buildDictionary ? new LongDictionaryEncoder() : null;
    }

    @Override
    void reset(ColumnSource source) {
        this.source = (DoubleColumnSource) source;
        this.size = source.size();
        this.windowBase = 0;
        this.windowLength = 0;
    }

    private double valueAt(int index) {
        if (index >= windowBase + windowLength) {
            int remaining = size - index;
            if (window == null || (window.length < maxWindowCapacity && remaining > window.length)) {
                window = new double[Math.min(maxWindowCapacity, Math.max(SMALL_INITIAL_CAPACITY, remaining))];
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
        long bits = Double.doubleToRawLongBits(valueAt(valueIndex));
        int index = dictionary.indexOf(bits);
        return index >= 0 ? index : dictionary.add(bits);
    }

    @Override
    void internRun(int from, int count, int[] indices, int at) {
        for (int i = 0; i < count; i++) {
            long bits = Double.doubleToRawLongBits(valueAt(from + i));
            int index = dictionary.indexOf(bits);
            indices[at + i] = index >= 0 ? index : dictionary.add(bits);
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
        if (fromDictionary) {
            // The dictionary holds each value's raw bits, which is what the filter hashes.
            long[] bits = dictionary.values();
            for (int i = 0; i < dictionary.size(); i++) {
                filter.insert(XxHash64.hash(bits[i]));
            }
        }
        else {
            for (int i = 0; i < plainCount; i++) {
                filter.insert(XxHash64.hash(plain[i]));
            }
        }
    }

    @Override
    void startChunk() {
        statistics = new DoubleStatisticsCollector();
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
        append(Double.longBitsToDouble(dictionary.values()[dictionaryIndex]));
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
            long value = Double.doubleToRawLongBits(plain[i]);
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

    private void append(double value) {
        if (plainCount == plain.length) {
            plain = Arrays.copyOf(plain, grownCapacity(plain.length, plainCount + 1, startingCapacity));
        }
        plain[plainCount++] = value;
    }

    @Override
    void prepareEncoding(ValueEncoder encoder) {
        encoder.prepareDoubles(plain, plainCount);
    }

    @Override
    void encodeInto(ByteArrayBuilder out, ValueEncoder encoder, int from, int count) {
        encoder.encodeDoubles(plain, from, count, out);
    }

    @Override
    PageBounds pageStatistics(int[] indices, int valueFrom, int valueCount, long nullCount) {
        DoubleStatisticsCollector page = new DoubleStatisticsCollector();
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
    /// gives. `<` and `>` leave a `NaN` out by themselves, and a zero bound may carry either sign,
    /// since it is normalized when it is encoded.
    private void dictionaryBounds(DoubleStatisticsCollector page, int[] indices, int valueFrom, int valueCount) {
        long[] entries = dictionary.values();
        int end = valueFrom + valueCount;
        double min = Double.POSITIVE_INFINITY;
        double max = Double.NEGATIVE_INFINITY;
        int nans = 0;
        for (int i = valueFrom; i < end; i++) {
            double value = Double.longBitsToDouble(entries[indices[i]]);
            if (Double.isNaN(value)) {
                nans++;
            }
            if (value < min) {
                min = value;
            }
            if (value > max) {
                max = value;
            }
        }
        page.acceptPage(min, max, valueCount, nans);
    }

    /// Takes the bounds of a page of stored values, as [#dictionaryBounds] does for dictionary entries.
    private void plainBounds(DoubleStatisticsCollector page, int valueFrom, int valueCount) {
        double[] values = plain;
        int end = valueFrom + valueCount;
        double min = Double.POSITIVE_INFINITY;
        double max = Double.NEGATIVE_INFINITY;
        int nans = 0;
        for (int i = valueFrom; i < end; i++) {
            double value = values[i];
            if (Double.isNaN(value)) {
                nans++;
            }
            if (value < min) {
                min = value;
            }
            if (value > max) {
                max = value;
            }
        }
        page.acceptPage(min, max, valueCount, nans);
    }

    @Override
    PageBounds dictionaryPageStatistics(int[] entries, int[] occurrences, int distinct, int valueCount,
                                        long nullCount) {
        DoubleStatisticsCollector page = new DoubleStatisticsCollector();
        long[] values = dictionary.values();
        for (int k = 0; k < distinct; k++) {
            page.accept(Double.longBitsToDouble(values[entries[k]]), occurrences[k]);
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
        return Double.SIZE;
    }

    @Override
    long plainValueBits(long presentValues) {
        return presentValues * Double.SIZE;
    }

    @Override
    long retainedBytes() {
        return (long) plainCount * Double.BYTES + (dictionary == null ? 0 : dictionary.retainedBytes());
    }

    @Override
    long maxRetainedBytesPerValue() {
        return Math.max(Double.BYTES, INDEX_BYTES + LONG_DICTIONARY_BYTES_PER_ENTRY);
    }
}
