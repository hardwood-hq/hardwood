/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.encoding;

import java.util.Arrays;

/// The [BinaryDictionary] for `FIXED_LEN_BYTE_ARRAY` values of at most [#MAX_WIDTH] bytes, such
/// as `FLOAT16` halves or small decimals. A value's bytes, read as a `long`, are its key, so a
/// lookup hashes and compares one number rather than an array, as [LongDictionaryEncoder] does
/// for a `DOUBLE`'s bits.
///
/// It retains what [BinaryDictionaryEncoder] retains for the same values: where that table keeps
/// a hash beside each slot's index, this one keeps each entry's key in index order, and a slot
/// holds the index alone.
///
/// A width of at most two bytes has at most 65,536 values, few enough for the key itself to be
/// the slot: where the hash table would grow to half as many slots as there are keys, a table of
/// one index per key takes its place. It needs no hash, no probe and no key
/// comparison, and a column of few distinct values does not pay for the key space it does not
/// use.
public final class FixedWidthDictionaryEncoder implements BinaryDictionary {

    /// The widest value this dictionary keys: the bytes of a `long`.
    public static final int MAX_WIDTH = Long.BYTES;

    private static final int EMPTY = -1;

    /// The widest value a direct table serves, whose key space is 65,536.
    private static final int MAX_DIRECT_WIDTH = 2;

    private final int width;
    /// The number of possible keys where a direct table can serve them, `0` otherwise.
    private final int keySpace;

    // slotIndex[s] is the dictionary index stored in slot s, or EMPTY when the slot is free. Until
    // direct, it is an open-addressed hash table with linear probing over the entries' keys; once
    // direct, slot s is the key s.
    private int[] slotIndex;
    private boolean direct;
    private int mask;
    private int shift;
    private int threshold;

    // The distinct values in index order, and the key of each.
    private byte[][] values;
    private long[] keys;
    private int size;

    public FixedWidthDictionaryEncoder(int width) {
        if (width < 1 || width > MAX_WIDTH) {
            throw new IllegalArgumentException("Width must be between 1 and " + MAX_WIDTH + ", but is " + width);
        }
        this.width = width;
        this.keySpace = width <= MAX_DIRECT_WIDTH ? 1 << (width * Byte.SIZE) : 0;
        allocateTable(DictionarySlots.INITIAL_CAPACITY);
        this.values = new byte[16][];
        this.keys = new long[16];
    }

    @Override
    public int intern(byte[] value) {
        requireWidth(value.length);
        return intern(value, 0);
    }

    @Override
    public int intern(byte[] data, int from, int to) {
        requireWidth(to - from);
        return intern(data, from);
    }

    /// Rejects a value of another width, whose key would name a value it is not.
    private void requireWidth(int length) {
        if (length != width) {
            throw new IllegalArgumentException("Value of " + length + " bytes in a dictionary of "
                    + width + "-byte values");
        }
    }

    private int intern(byte[] data, int from) {
        long key = key(data, from);
        int slot;
        if (direct) {
            slot = (int) key;
            int index = slotIndex[slot];
            if (index != EMPTY) {
                return index;
            }
        }
        else {
            slot = DictionarySlots.home(key, shift);
            int index;
            while ((index = slotIndex[slot]) != EMPTY) {
                if (keys[index] == key) {
                    return index;
                }
                slot = (slot + 1) & mask;
            }
        }
        int index = append(key, data, from);
        slotIndex[slot] = index;
        if (size > threshold) {
            growTable();
        }
        return index;
    }

    /// The value's bytes, little-endian, as a number: distinct values of one width have distinct
    /// keys.
    private long key(byte[] data, int from) {
        long key = 0;
        for (int i = 0; i < width; i++) {
            key |= (data[from + i] & 0xFFL) << (i * Byte.SIZE);
        }
        return key;
    }

    /// Appends a copy of `data[from, from + width)` as the next entry and returns its index.
    private int append(long key, byte[] data, int from) {
        if (size == values.length) {
            values = Arrays.copyOf(values, size * 2);
            keys = Arrays.copyOf(keys, size * 2);
        }
        values[size] = Arrays.copyOfRange(data, from, from + width);
        keys[size] = key;
        return size++;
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
            direct = false;
            allocateTable(capacity);
        }
        else {
            Arrays.fill(slotIndex, EMPTY);
        }
        Arrays.fill(values, 0, size, null);
        size = 0;
    }

    @Override
    public int size() {
        return size;
    }

    @Override
    public long contentBytes() {
        return (long) size * width;
    }

    @Override
    public byte[][] values() {
        return values;
    }

    /// Doubles the hash table, or replaces it with the direct table where doubling reaches half the
    /// key space: a direct slot is an `int` where [BinaryDictionaryEncoder]'s is two, so from there
    /// on the direct table is what that table allocates for the same entries.
    private void growTable() {
        int capacity = slotIndex.length * 2;
        if (keySpace != 0 && capacity >= keySpace / 2) {
            direct = true;
            slotIndex = new int[keySpace];
            Arrays.fill(slotIndex, EMPTY);
            for (int i = 0; i < size; i++) {
                slotIndex[(int) keys[i]] = i;
            }
            threshold = Integer.MAX_VALUE;
            return;
        }
        allocateTable(capacity);
        for (int i = 0; i < size; i++) {
            int slot = DictionarySlots.home(keys[i], shift);
            while (slotIndex[slot] != EMPTY) {
                slot = (slot + 1) & mask;
            }
            slotIndex[slot] = i;
        }
    }

    private void allocateTable(int capacity) {
        this.slotIndex = new int[capacity];
        Arrays.fill(slotIndex, EMPTY);
        this.mask = capacity - 1;
        this.shift = DictionarySlots.shift(capacity);
        this.threshold = capacity - (capacity >> 2); // 75%
    }

    /// The number of slots the table has, the key space once direct.
    int tableCapacity() {
        return slotIndex.length;
    }

    /// Whether the dictionary has switched to its direct table.
    boolean direct() {
        return direct;
    }

    /// An entry's key and two `int` slots, the table resizing at a 75% load, cost what
    /// [BinaryDictionaryEncoder] charges for a hash and an index in each of two slots, and the
    /// direct table is the size of that encoder's table for the same entries.
    @Override
    public long retainedBytes() {
        return contentBytes() + (long) size * (ARRAY_HEADER_BYTES + REFERENCE_BYTES
                + Long.BYTES + 2 * Integer.BYTES);
    }
}
