/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.encoding;

import java.util.Arrays;

/// The [BinaryDictionary] for values of any length: the binary counterpart of [DictionaryEncoder],
/// whose table keys on byte-array **content** (content hash, content equality).
public final class BinaryDictionaryEncoder implements BinaryDictionary {

    private static final int EMPTY = -1;

    // Open-addressed hash table with linear probing. slotIndex[s] is the dictionary index in
    // slot s, or EMPTY when free; entry i lives at data[offsets[i], offsets[i + 1]). slotHash[s]
    // is that value's hash, kept beside it so that probing past an occupied slot compares two ints
    // rather than byte slices — a full comparison against an entry whose hash never matched is
    // the probe's cost and none of its answer.
    private int[] slotIndex;
    private int[] slotHash;
    private int mask;
    private int threshold;

    private final ByteArrayBuilder data = new ByteArrayBuilder();
    private int[] offsets;
    private int size;
    private long contentBytes;

    public BinaryDictionaryEncoder() {
        allocateTable(64);
        this.offsets = new int[17];
    }

    /// Lookup and assignment are one operation because they are one hash. Asking first and
    /// adding after hashes every value that turns out to be new a second time, which for a column
    /// of largely distinct values is every value.
    @Override
    public int intern(byte[] value) {
        int hash = hash(value);
        int slot = hash & mask;
        byte[] bytes = data.array();
        int idx;
        while ((idx = slotIndex[slot]) != EMPTY) {
            if (slotHash[slot] == hash
                    && Arrays.equals(bytes, offsets[idx], offsets[idx + 1], value, 0, value.length)) {
                return idx;
            }
            slot = (slot + 1) & mask;
        }
        if (size + 1 == offsets.length) {
            int grown = Math.min(size * 2, Integer.MAX_VALUE - 9);
            offsets = Arrays.copyOf(offsets, grown + 1);
        }
        int index = size;
        // Copy into the packed buffer: the caller's array is a window over the batch it came from,
        // which the writer must not still be referencing when the dictionary page is encoded.
        data.write(value, 0, value.length);
        offsets[++size] = data.length();
        contentBytes += value.length;
        slotIndex[slot] = index;
        slotHash[slot] = hash;
        if (size > threshold) {
            resizeTable();
        }
        return index;
    }

    /// The two forms of intern keep separate bodies: routing [#intern(byte[])], the append path's,
    /// through the range form measured 13% slower on a wide schema's string columns.
    @Override
    public int intern(byte[] source, int from, int to) {
        int hash = hash(source, from, to);
        int length = to - from;
        int slot = hash & mask;
        byte[] bytes = data.array();
        int idx;
        while ((idx = slotIndex[slot]) != EMPTY) {
            if (slotHash[slot] == hash
                    && Arrays.equals(bytes, offsets[idx], offsets[idx + 1], source, from, to)) {
                return idx;
            }
            slot = (slot + 1) & mask;
        }
        if (size + 1 == offsets.length) {
            int grown = Math.min(size * 2, Integer.MAX_VALUE - 9);
            offsets = Arrays.copyOf(offsets, grown + 1);
        }
        int index = size;
        data.write(source, from, length);
        offsets[++size] = data.length();
        contentBytes += length;
        slotIndex[slot] = index;
        slotHash[slot] = hash;
        if (size > threshold) {
            resizeTable();
        }
        return index;
    }

    @Override
    public void clear() {
        Arrays.fill(slotIndex, EMPTY);
        data.reset();
        offsets[0] = 0;
        size = 0;
        contentBytes = 0;
    }

    @Override
    public int size() {
        return size;
    }

    @Override
    public long contentBytes() {
        return contentBytes;
    }

    @Override
    public byte[] data() {
        return data.array();
    }

    @Override
    public int[] offsets() {
        return offsets;
    }

    @Override
    public byte[][] values() {
        byte[][] result = new byte[size][];
        byte[] bytes = data.array();
        for (int i = 0; i < size; i++) {
            result[i] = Arrays.copyOfRange(bytes, offsets[i], offsets[i + 1]);
        }
        return result;
    }

    private void insert(int hash, int index) {
        int slot = hash & mask;
        while (slotIndex[slot] != EMPTY) {
            slot = (slot + 1) & mask;
        }
        slotIndex[slot] = index;
        slotHash[slot] = hash;
    }

    /// Doubles the table and re-places what it holds. The hashes move with the entries rather
    /// than being recomputed, which would mean hashing every distinct value of the chunk again
    /// on every resize.
    private void resizeTable() {
        int[] oldIndex = slotIndex;
        int[] oldHash = slotHash;
        allocateTable(oldIndex.length * 2);
        for (int s = 0; s < oldIndex.length; s++) {
            if (oldIndex[s] != EMPTY) {
                insert(oldHash[s], oldIndex[s]);
            }
        }
    }

    private void allocateTable(int capacity) {
        this.slotIndex = new int[capacity];
        this.slotHash = new int[capacity];
        Arrays.fill(slotIndex, EMPTY);
        this.mask = capacity - 1;
        this.threshold = capacity - (capacity >> 2); // 75%
    }

    private static int hash(byte[] value) {
        return Arrays.hashCode(value) * 0x9E3779B1;
    }

    /// [#hash(byte[])] of the value `data[from, to)`: the same `Arrays.hashCode` polynomial, over
    /// a range.
    private static int hash(byte[] data, int from, int to) {
        int h = 1;
        for (int i = from; i < to; i++) {
            h = 31 * h + data[i];
        }
        return h * 0x9E3779B1;
    }

    /// Each entry retains its packed bytes, one `int` offset, and two table slots (`int` index
    /// beside `int` hash, since the table resizes at a 75% load).
    @Override
    public long retainedBytes() {
        return contentBytes + (long) size * (Integer.BYTES + 2 * (Integer.BYTES + Integer.BYTES));
    }
}
