/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.writer;

import java.util.Arrays;
import java.util.function.Supplier;

import dev.hardwood.internal.bloomfilter.SplitBlockBloomFilterBuilder;
import dev.hardwood.internal.bloomfilter.XxHash64;
import dev.hardwood.internal.encoding.BinaryDictionary;
import dev.hardwood.internal.encoding.ByteArrayBuilder;
import dev.hardwood.internal.encoding.PlainEncoder;
import dev.hardwood.internal.encoding.ValueEncoder;
import dev.hardwood.metadata.Statistics;

/// [ChunkValues] for binary columns. Serves both `BYTE_ARRAY` (variable length, a 4-byte
/// length prefix per value) and `FIXED_LEN_BYTE_ARRAY` (a schema-declared fixed width, no
/// prefix), selected by `typeLength` (`null` for `BYTE_ARRAY`). Values intern through the
/// [BinaryDictionary] for the column's width, and statistics use unsigned lexicographic order with
/// `BYTE_ARRAY` bound truncation.
final class BinaryChunkValues extends ChunkValues {

    /// This chunk's stored values, packed end to end: value `i` occupies
    /// `plainData[plainOffsets[i], plainOffsets[i + 1])`. The bytes are copied rather than
    /// referenced, both because the caller owns its arrays once `writeBatch` returns and because
    /// one buffer per row group costs far less than one object per value.
    private static final int[] EMPTY_OFFSETS = new int[1];

    private final int startingCapacity;
    private final ByteArrayBuilder plainData = new ByteArrayBuilder();
    private int[] plainOffsets = EMPTY_OFFSETS;
    private int plainCount;
    /// What this chunk's present values would occupy `PLAIN`-encoded, accumulated as each is read
    /// rather than recomputed: a variable-width value's size is the one the schema cannot state.
    private long plainValueBits;

    private final byte[][] window;
    private final BinaryDictionary dictionary; // null when dictionary encoding is disabled
    private final Supplier<BinaryStatistics> statisticsFactory;
    private BinaryStatistics statistics;
    private final Integer typeLength; // null for BYTE_ARRAY, the fixed width for FIXED_LEN_BYTE_ARRAY

    private BinaryColumnSource source;
    private int size;
    private int windowBase;
    private int windowLength;

    BinaryChunkValues(boolean buildDictionary, Integer typeLength, int startingCapacity,
                      Supplier<BinaryStatistics> statisticsFactory) {
        this.startingCapacity = startingCapacity;
        this.window = new byte[windowCapacity(startingCapacity)][];
        this.dictionary = buildDictionary ? BinaryDictionary.forTypeLength(typeLength) : null;
        // FIXED_LEN_BYTE_ARRAY bounds are written whole and always exact — a fixed width already
        // bounds them — so only BYTE_ARRAY truncates. Integer.MAX_VALUE disables truncation, since
        // no value can be longer than that.
        this.statisticsFactory = statisticsFactory;
        this.statistics = statisticsFactory.get();
        this.typeLength = typeLength;
    }

    private boolean fixedLength() {
        return typeLength != null;
    }

    @Override
    void reset(ColumnSource source) {
        this.source = (BinaryColumnSource) source;
        this.size = source.size();
        this.windowBase = 0;
        this.windowLength = 0;
    }

    private byte[] valueAt(int index) {
        if (index >= windowBase + windowLength) {
            windowBase = index;
            windowLength = Math.min(window.length, size - index);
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
        byte[] value = valueAt(valueIndex);
        plainValueBits += (long) (Integer.BYTES + value.length) * Byte.SIZE;
        return dictionary.intern(value);
    }

    @Override
    void internRun(int from, int count, int[] indices, int at) {
        long bytes = 0;
        for (int i = 0; i < count; i++) {
            byte[] value = valueAt(from + i);
            bytes += value.length;
            indices[at + i] = dictionary.intern(value);
        }
        plainValueBits += (bytes + (long) count * Integer.BYTES) * Byte.SIZE;
    }

    @Override
    void storeRun(int from, int count) {
        if (plainCount + count + 1 > plainOffsets.length) {
            plainOffsets = Arrays.copyOf(plainOffsets,
                    grownCapacity(plainOffsets.length - 1, plainCount + count, startingCapacity) + 1);
        }
        long bytes = 0;
        for (int i = 0; i < count; i++) {
            byte[] value = valueAt(from + i);
            bytes += value.length;
            append(value);
        }
        plainValueBits += (bytes + (long) count * Integer.BYTES) * Byte.SIZE;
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
        byte[] data = dictionary.data();
        int[] offsets = dictionary.offsets();
        int count = dictionary.size();
        if (fixedLength()) {
            if (offsets == null) {
                out.write(data, 0, Math.multiplyExact(count, typeLength));
            }
            else {
                PlainEncoder.INSTANCE.encodeFixedLenByteArrays(data, offsets, typeLength, 0, count, out);
            }
        }
        else {
            PlainEncoder.INSTANCE.encodeByteArrays(data, offsets, 0, count, out);
        }
    }

    @Override
    void insertInto(SplitBlockBloomFilterBuilder filter, boolean fromDictionary) {
        if (fromDictionary) {
            byte[] data = dictionary.data();
            int[] offsets = dictionary.offsets();
            int count = dictionary.size();
            if (offsets == null) {
                int width = typeLength;
                for (int i = 0; i < count; i++) {
                    filter.insert(XxHash64.hash(data, i * width, width));
                }
            }
            else {
                for (int i = 0; i < count; i++) {
                    int start = offsets[i];
                    filter.insert(XxHash64.hash(data, start, offsets[i + 1] - start));
                }
            }
        }
        else {
            byte[] data = plainData.array();
            for (int i = 0; i < plainCount; i++) {
                filter.insert(XxHash64.hash(data, plainOffsets[i], plainOffsets[i + 1] - plainOffsets[i]));
            }
        }
    }

    @Override
    void startChunk() {
        statistics = statisticsFactory.get();
        if (dictionary != null) {
            dictionary.clear();
        }
        plainCount = 0;
        plainValueBits = 0;
        plainData.reset();
    }

    @Override
    void store(int valueIndex) {
        byte[] value = valueAt(valueIndex);
        plainValueBits += (long) (Integer.BYTES + value.length) * Byte.SIZE;
        append(value);
    }

    @Override
    void storeDictionaryValue(int dictionaryIndex) {
        byte[] data = dictionary.data();
        int[] offsets = dictionary.offsets();
        if (offsets == null) {
            int width = typeLength;
            append(data, dictionaryIndex * width, width);
        }
        else {
            int start = offsets[dictionaryIndex];
            append(data, start, offsets[dictionaryIndex + 1] - start);
        }
    }

    @Override
    void sketchStored(int from, int to, HyperLogLog sketch) {
        byte[] data = plainData.array();
        for (int i = from; i < to; i++) {
            int start = plainOffsets[i];
            sketch.offer(XxHash64.hash(data, start, plainOffsets[i + 1] - start));
        }
    }

    @Override
    void reinternStored(int[] indices) {
        byte[] data = plainData.array();
        for (int i = 0; i < plainCount; i++) {
            indices[i] = dictionary.intern(data, plainOffsets[i], plainOffsets[i + 1]);
        }
        plainCount = 0;
        plainData.reset();
    }

    @Override
    long dictionaryPlainBytes() {
        // The dictionary body is PLAIN: raw bytes for FIXED_LEN_BYTE_ARRAY, each value behind a
        // 4-byte length prefix for BYTE_ARRAY.
        return dictionary.contentBytes() + (fixedLength() ? 0L : (long) Integer.BYTES * dictionary.size());
    }

    @Override
    void dropDictionary() {
        dictionary.clear();
    }

    private void append(byte[] value) {
        append(value, 0, value.length);
    }

    private void append(byte[] value, int offset, int length) {
        if (plainCount + 1 == plainOffsets.length) {
            plainOffsets = Arrays.copyOf(plainOffsets,
                    grownCapacity(plainOffsets.length - 1, plainCount + 1, startingCapacity) + 1);
        }
        plainData.write(value, offset, length);
        plainOffsets[++plainCount] = plainData.length();
    }

    @Override
    void encodeInto(ByteArrayBuilder out, ValueEncoder encoder, int from, int count) {
        if (fixedLength()) {
            encoder.encodeFixedLenByteArrays(plainData.array(), plainOffsets, typeLength, from, count, out);
        }
        else {
            encoder.encodeByteArrays(plainData.array(), plainOffsets, from, count, out);
        }
    }

    @Override
    PageBounds pageStatistics(int[] indices, int valueFrom, int valueCount, long nullCount) {
        BinaryStatistics page = statisticsFactory.get();
        int end = valueFrom + valueCount;
        if (indices != null) {
            byte[] data = dictionary.data();
            int[] offsets = dictionary.offsets();
            if (offsets == null) {
                int width = typeLength;
                for (int i = valueFrom; i < end; i++) {
                    page.accept(data, indices[i] * width, width);
                }
            }
            else {
                for (int i = valueFrom; i < end; i++) {
                    int idx = indices[i];
                    int start = offsets[idx];
                    page.accept(data, start, offsets[idx + 1] - start);
                }
            }
        }
        else {
            byte[] data = plainData.array();
            page.acceptAll(data, plainOffsets, valueFrom, end);
        }
        return PageBounds.finish(statistics, page, valueCount, nullCount);
    }

    @Override
    PageBounds dictionaryPageStatistics(int[] entries, int[] occurrences, int distinct, int valueCount,
                                        long nullCount) {
        BinaryStatistics page = statisticsFactory.get();
        byte[] data = dictionary.data();
        int[] offsets = dictionary.offsets();
        if (offsets == null) {
            int width = typeLength;
            for (int k = 0; k < distinct; k++) {
                page.accept(data, entries[k] * width, width, occurrences[k]);
            }
        }
        else {
            for (int k = 0; k < distinct; k++) {
                int idx = entries[k];
                int start = offsets[idx];
                page.accept(data, start, offsets[idx + 1] - start, occurrences[k]);
            }
        }
        return PageBounds.finish(statistics, page, valueCount, nullCount);
    }

    @Override
    long unencodedBytes(int[] indices, int valueFrom, int valueCount) {
        if (fixedLength()) {
            return super.unencodedBytes(indices, valueFrom, valueCount);
        }
        if (indices == null) {
            return plainOffsets[valueFrom + valueCount] - plainOffsets[valueFrom];
        }
        int[] offsets = dictionary.offsets();
        long bytes = 0;
        for (int i = valueFrom; i < valueFrom + valueCount; i++) {
            int idx = indices[i];
            bytes += offsets[idx + 1] - offsets[idx];
        }
        return bytes;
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
        return fixedLength() ? (long) typeLength * Byte.SIZE : VARIABLE_VALUE_BITS;
    }

    /// The packed store's own offsets, which is where a variable-width value's size comes from
    /// once the batch it arrived in is gone.
    @Override
    int[] storedValueOffsets() {
        return fixedLength() ? null : plainOffsets;
    }

    @Override
    long plainValueBits(long presentValues) {
        // A fixed width is arithmetic; a variable one is the total accumulated as the values
        // were read, each behind the 4-byte length prefix `PLAIN` puts in front of it.
        return fixedLength() ? presentValues * typeLength * Byte.SIZE : plainValueBits;
    }

    @Override
    long retainedBytes() {
        // The packed value bytes and one offset per stored value, plus the dictionary where the
        // chunk is still interning into one.
        return plainData.length() + (long) plainCount * Integer.BYTES
                + (dictionary == null ? 0 : dictionary.retainedBytes());
    }

    @Override
    long maxRetainedBytesPerValue() {
        // A fixed width is the schema's to state; a variable one is read from the batch.
        return fixedLength()
                ? Math.max(typeLength, INDEX_BYTES + BINARY_DICTIONARY_BYTES_PER_ENTRY + typeLength)
                : VARIABLE_RETAINED_BYTES;
    }

    @Override
    long contentBytes(long presentValues) {
        // The values without the length prefix each carries in plainValueBits.
        return fixedLength()
                ? presentValues * typeLength
                : plainValueBits / Byte.SIZE - presentValues * Integer.BYTES;
    }

    @Override
    long contentBytesFor(ColumnSource source, int leafFrom, int leafCount) {
        if (fixedLength()) {
            return (long) leafCount * typeLength;
        }
        BinaryColumnSource binary = (BinaryColumnSource) source;
        long bytes = 0;
        for (int i = leafFrom; i < leafFrom + leafCount; i++) {
            bytes += binary.valueBytesAt(i);
        }
        return bytes;
    }

    /// What a variable-width value retains beyond its own bytes: an offset in the store, an index
    /// in the chunk's index stream, and the fixed part of a dictionary entry.
    static long variableValueOverheadBytes() {
        return Integer.BYTES + INDEX_BYTES + BINARY_DICTIONARY_BYTES_PER_ENTRY;
    }
}
