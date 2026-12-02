/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.encoding;

import java.util.Arrays;

/// Builds a column-chunk dictionary for `INT32` values, assigning indices in first-seen
/// order: the first distinct value is index `0`, the next new value index `1`, and so on.
///
/// Backed by an open-addressed value → index hash table (primitive, no boxing); the distinct
/// values are also kept in index order so the dictionary page can be `PLAIN`-encoded directly
/// from [#values]. The writer interns each present value through [#indexOf] / [#add] and
/// consults [#byteSize] to decide when to fall back to `PLAIN`.
public final class DictionaryEncoder {

    private static final int EMPTY = -1;

    /// The most entries a dictionary can hold, here and in [LongDictionaryEncoder],
    /// [BinaryDictionaryEncoder] and [FixedWidthDictionaryEncoder], which share this table's
    /// layout: a power-of-two table resized
    /// at 75% load reaches its last `int`-indexable capacity of `2^30` slots, and one entry
    /// more would double it past what an array can hold.
    public static final int MAX_SIZE = (1 << 30) - (1 << 28);

    // Open-addressed hash table with linear probing. slotIndex[s] is the dictionary index
    // stored in slot s, or EMPTY when the slot is free; slotValue[s] is that entry's value.
    private int[] slotValue;
    private int[] slotIndex;
    private int mask;
    private int shift;
    private int threshold; // resize when size exceeds this (~75% load)

    // Distinct values in index order — the dictionary body.
    private int[] values;
    private int size;

    public DictionaryEncoder() {
        allocateTable(64);
        this.values = new int[16];
    }

    /// The index assigned to `value`, or `-1` if it has not been seen. Does not assign.
    public int indexOf(int value) {
        int slot = DictionarySlots.home(value, shift);
        while (slotIndex[slot] != EMPTY) {
            if (slotValue[slot] == value) {
                return slotIndex[slot];
            }
            slot = (slot + 1) & mask;
        }
        return EMPTY;
    }

    /// Assigns and returns the next index for `value`, which the caller has confirmed absent
    /// via [#indexOf]. Appends it to the dictionary body.
    public int add(int value) {
        if (size == values.length) {
            values = Arrays.copyOf(values, values.length * 2);
        }
        int index = size;
        values[size++] = value;
        insert(value, index);
        if (size > threshold) {
            resizeTable();
        }
        return index;
    }

    /// Empties the dictionary for a new column chunk, keeping the hash table and value array
    /// it has grown to. Only the slots are cleared: entries past the new size are unreachable
    /// until they are overwritten, since every lookup goes through the table.
    public void clear() {
        Arrays.fill(slotIndex, EMPTY);
        size = 0;
    }

    /// The number of distinct values assigned so far.
    public int size() {
        return size;
    }

    /// The byte size of the dictionary body if `PLAIN`-encoded now (four bytes per `INT32`).
    public long byteSize() {
        return (long) size * Integer.BYTES;
    }

    /// The distinct values in index order; only indices `[0, size)` are meaningful.
    public int[] values() {
        return values;
    }

    private void insert(int value, int index) {
        int slot = DictionarySlots.home(value, shift);
        while (slotIndex[slot] != EMPTY) {
            slot = (slot + 1) & mask;
        }
        slotValue[slot] = value;
        slotIndex[slot] = index;
    }

    private void resizeTable() {
        int[] oldValue = slotValue;
        int[] oldIndex = slotIndex;
        allocateTable(oldValue.length * 2);
        for (int s = 0; s < oldIndex.length; s++) {
            if (oldIndex[s] != EMPTY) {
                insert(oldValue[s], oldIndex[s]);
            }
        }
    }

    private void allocateTable(int capacity) {
        this.slotValue = new int[capacity];
        this.slotIndex = new int[capacity];
        Arrays.fill(slotIndex, EMPTY);
        this.mask = capacity - 1;
        this.shift = DictionarySlots.shift(capacity);
        this.threshold = capacity - (capacity >> 2); // 75%
    }

    /// The mean number of slots a lookup of a held value visits, from each entry's distance to
    /// the slot it starts probing at; how well the placement spreads the values held.
    double meanProbes() {
        long probes = 0;
        for (int s = 0; s < slotIndex.length; s++) {
            if (slotIndex[s] != EMPTY) {
                probes += ((s - DictionarySlots.home(slotValue[s], shift)) & mask) + 1;
            }
        }
        return (double) probes / size;
    }

    /// The bytes this dictionary retains: the distinct values, and the open-addressing table that
    /// finds them. The table is charged from [#size] rather than from its allocated length so that
    /// a cleared dictionary charges nothing, the writer's memory measure being what a chunk holds
    /// rather than what its buffers have grown to. A slot is an `int` value beside an `int` index,
    /// and the table resizes at a 75% load, so two slots per entry bounds it.
    public long retainedBytes() {
        return (long) size * (Integer.BYTES + 2 * (Integer.BYTES + Integer.BYTES));
    }
}
