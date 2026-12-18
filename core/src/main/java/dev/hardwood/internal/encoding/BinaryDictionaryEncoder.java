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
    // slot s, or EMPTY when free; the value lives at values[slotIndex[s]]. slotHash[s] is that
    // value's hash, kept beside it so that probing past an occupied slot compares two ints
    // rather than two byte arrays — a full array comparison against an entry whose hash never
    // matched is the probe's cost and none of its answer.
    private int[] slotIndex;
    private int[] slotHash;
    private int mask;
    private int threshold;

    private byte[][] values;
    private int size;
    private long contentBytes;

    public BinaryDictionaryEncoder() {
        allocateTable(DictionarySlots.INITIAL_CAPACITY);
        this.values = new byte[16][];
    }

    /// Lookup and assignment are one operation because they are one hash. Asking first and
    /// adding after hashes every value that turns out to be new a second time, which for a column
    /// of largely distinct values is every value.
    @Override
    public int intern(byte[] value) {
        int hash = hash(value);
        int slot = hash & mask;
        while (slotIndex[slot] != EMPTY) {
            if (slotHash[slot] == hash && Arrays.equals(values[slotIndex[slot]], value)) {
                return slotIndex[slot];
            }
            slot = (slot + 1) & mask;
        }
        if (size == values.length) {
            values = Arrays.copyOf(values, values.length * 2);
        }
        int index = size;
        // Copy: the caller's array is a window over the batch it came from, which the writer must
        // not still be referencing when the dictionary page is encoded at row-group flush.
        values[size++] = Arrays.copyOf(value, value.length);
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
    public int intern(byte[] data, int from, int to) {
        int hash = hash(data, from, to);
        int length = to - from;
        int slot = hash & mask;
        while (slotIndex[slot] != EMPTY) {
            byte[] entry = values[slotIndex[slot]];
            if (slotHash[slot] == hash && Arrays.equals(entry, 0, entry.length, data, from, to)) {
                return slotIndex[slot];
            }
            slot = (slot + 1) & mask;
        }
        if (size == values.length) {
            values = Arrays.copyOf(values, values.length * 2);
        }
        int index = size;
        values[size++] = Arrays.copyOfRange(data, from, to);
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
        // An empty dictionary's table is already clear. Keeping it at its size carries a dropped
        // dictionary's table, cleared when it was dropped, into the next chunk that will need it.
        if (size == 0) {
            return;
        }
        int capacity = DictionarySlots.clearedCapacity(slotIndex.length, size);
        if (capacity < slotIndex.length) {
            allocateTable(capacity);
        }
        else {
            Arrays.fill(slotIndex, EMPTY);
        }
        Arrays.fill(values, 0, size, null);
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
    public byte[][] values() {
        return values;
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

    /// The number of slots the table has.
    int tableCapacity() {
        return slotIndex.length;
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

    /// A slot is an `int` index beside an `int` hash, and the table resizes at a 75% load, so two
    /// slots per entry bounds it.
    @Override
    public long retainedBytes() {
        return contentBytes + (long) size * (ARRAY_HEADER_BYTES + REFERENCE_BYTES
                + 2 * (Integer.BYTES + Integer.BYTES));
    }
}
