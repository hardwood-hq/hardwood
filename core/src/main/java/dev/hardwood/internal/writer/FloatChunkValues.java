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
import dev.hardwood.internal.encoding.DictionaryEncoder;
import dev.hardwood.internal.encoding.PlainEncoder;
import dev.hardwood.internal.encoding.ValueEncoder;
import dev.hardwood.metadata.Statistics;

/// [ChunkValues] for `FLOAT` columns. Values intern by their raw IEEE-754 bit pattern through
/// an `INT32` [DictionaryEncoder] — the 4-byte little-endian `PLAIN` layout of a `FLOAT` and of
/// its `INT32` bits is identical, so the dictionary body is encoded straight from the bits.
final class FloatChunkValues extends ChunkValues {

    private static final float[] EMPTY_PLAIN = new float[0];

    private final int startingCapacity;
    private final int maxWindowCapacity;
    private float[] plain = EMPTY_PLAIN;
    private int plainCount;
    private float[] window;
    private final DictionaryEncoder dictionary; // null when dictionary encoding is disabled
    private FloatStatisticsCollector statistics = new FloatStatisticsCollector();

    private FloatColumnSource source;
    private int size;
    private int windowBase;
    private int windowLength;

    FloatChunkValues(boolean buildDictionary, int startingCapacity) {
        this.startingCapacity = startingCapacity;
        this.maxWindowCapacity = windowCapacity(startingCapacity);
        this.dictionary = buildDictionary ? new DictionaryEncoder() : null;
    }

    @Override
    void reset(ColumnSource source) {
        this.source = (FloatColumnSource) source;
        this.size = source.size();
        this.windowBase = 0;
        this.windowLength = 0;
    }

    private float valueAt(int index) {
        if (index >= windowBase + windowLength) {
            int remaining = size - index;
            if (window == null || (window.length < maxWindowCapacity && remaining > window.length)) {
                window = new float[Math.min(maxWindowCapacity, Math.max(SMALL_INITIAL_CAPACITY, remaining))];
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
        int bits = Float.floatToRawIntBits(valueAt(valueIndex));
        int index = dictionary.indexOf(bits);
        return index >= 0 ? index : dictionary.add(bits);
    }

    @Override
    void internRun(int from, int count, int[] indices, int at) {
        for (int i = 0; i < count; i++) {
            int bits = Float.floatToRawIntBits(valueAt(from + i));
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
        PlainEncoder.INSTANCE.encodeInts(dictionary.values(), 0, dictionary.size(), out);
    }

    @Override
    void insertInto(SplitBlockBloomFilterBuilder filter, boolean fromDictionary) {
        if (fromDictionary) {
            // The dictionary holds each value's raw bits, which is what the filter hashes.
            int[] bits = dictionary.values();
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
        statistics = new FloatStatisticsCollector();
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
        append(Float.intBitsToFloat(dictionary.values()[dictionaryIndex]));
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
            int value = Float.floatToRawIntBits(plain[i]);
            int index = dictionary.indexOf(value);
            indices[i] = index >= 0 ? index : dictionary.add(value);
        }
        plainCount = 0;
    }

    @Override
    long dictionaryPlainBytes() {
        return (long) dictionary.size() * Integer.BYTES;
    }

    @Override
    void dropDictionary() {
        dictionary.clear();
    }

    private void append(float value) {
        if (plainCount == plain.length) {
            plain = Arrays.copyOf(plain, grownCapacity(plain.length, plainCount + 1, startingCapacity));
        }
        plain[plainCount++] = value;
    }

    @Override
    void prepareEncoding(ValueEncoder encoder) {
        encoder.prepareFloats(plain, plainCount);
    }

    @Override
    void encodeInto(ByteArrayBuilder out, ValueEncoder encoder, int from, int count) {
        encoder.encodeFloats(plain, from, count, out);
    }

    @Override
    PageBounds pageStatistics(int[] indices, int valueFrom, int valueCount, long nullCount) {
        FloatStatisticsCollector page = new FloatStatisticsCollector();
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
    private void dictionaryBounds(FloatStatisticsCollector page, int[] indices, int valueFrom, int valueCount) {
        int[] entries = dictionary.values();
        int end = valueFrom + valueCount;
        float min = Float.POSITIVE_INFINITY;
        float max = Float.NEGATIVE_INFINITY;
        int nans = 0;
        for (int i = valueFrom; i < end; i++) {
            float value = Float.intBitsToFloat(entries[indices[i]]);
            if (Float.isNaN(value)) {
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
    private void plainBounds(FloatStatisticsCollector page, int valueFrom, int valueCount) {
        float[] values = plain;
        int end = valueFrom + valueCount;
        float min = Float.POSITIVE_INFINITY;
        float max = Float.NEGATIVE_INFINITY;
        int nans = 0;
        for (int i = valueFrom; i < end; i++) {
            float value = values[i];
            if (Float.isNaN(value)) {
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
        FloatStatisticsCollector page = new FloatStatisticsCollector();
        int[] values = dictionary.values();
        for (int k = 0; k < distinct; k++) {
            page.accept(Float.intBitsToFloat(values[entries[k]]), occurrences[k]);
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
        return Float.SIZE;
    }

    @Override
    long plainValueBits(long presentValues) {
        return presentValues * Float.SIZE;
    }

    @Override
    long retainedBytes() {
        return (long) plainCount * Float.BYTES + (dictionary == null ? 0 : dictionary.retainedBytes());
    }

    @Override
    long maxRetainedBytesPerValue() {
        return Math.max(Float.BYTES, INDEX_BYTES + INT_DICTIONARY_BYTES_PER_ENTRY);
    }
}
