/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.encoding;

import java.util.Arrays;

/// Builds a column-chunk dictionary for 64-bit values, assigning indices in first-seen
/// order: the first distinct value is index `0`, the next new value index `1`, and so on.
/// The `INT64` counterpart of [DictionaryEncoder]; `DOUBLE` columns intern through the same
/// table on the value's raw bit pattern.
///
/// Backed by an open-addressed value → index hash table (primitive, no boxing); the distinct
/// values are also kept in index order so the dictionary page can be `PLAIN`-encoded directly
/// from [#values]. The writer interns a run of present values through
/// [#internRun(long\[\], int, int, int\[\], int)] or its `double[]` counterpart, and a single
/// one through [#indexOf] / [#add].
public final class LongDictionaryEncoder {

    private static final int EMPTY = -1;

    private long[] slotValue;
    private int[] slotIndex;
    private int mask;
    private int shift;
    private int threshold;

    private long[] values;
    private int size;

    public LongDictionaryEncoder() {
        allocateTable(DictionarySlots.INITIAL_CAPACITY);
        this.values = new long[16];
    }

    /// The index assigned to `value`, or `-1` if it has not been seen. Does not assign.
    public int indexOf(long value) {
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
    public int add(long value) {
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

    /// Interns `input[from, from + count)`, writing each value's index to `indices` from `at`:
    /// what [#indexOf] and, for a value not yet seen, [#add] give for each of them in turn. The
    /// caller bounds `count` so that the dictionary cannot pass [DictionaryEncoder#MAX_SIZE] part
    /// way through.
    public void internRun(long[] input, int from, int count, int[] indices, int at) {
        int done = 0;
        while (done < count) {
            done += indexSeenPrefix(input, from + done, count - done, indices, at + done);
            if (done < count) {
                indices[at + done] = add(input[from + done]);
                done++;
            }
        }
    }

    /// Writes the indices of the leading values of `input[from, from + count)` that have been seen
    /// to `indices` from `at`, and returns how many there are: `count`, or the offset of the first
    /// value not yet seen. Stopping there keeps [#add], and the reload of the table a call to it
    /// forces, out of this loop, which holds the table in locals for the whole run.
    private int indexSeenPrefix(long[] input, int from, int count, int[] indices, int at) {
        long[] slotValue = this.slotValue;
        int[] slotIndex = this.slotIndex;
        int mask = this.mask;
        int shift = this.shift;
        for (int i = 0; i < count; i++) {
            long value = input[from + i];
            int slot = DictionarySlots.home(value, shift);
            int index;
            while ((index = slotIndex[slot]) != EMPTY && slotValue[slot] != value) {
                slot = (slot + 1) & mask;
            }
            if (index == EMPTY) {
                return i;
            }
            indices[at + i] = index;
        }
        return count;
    }

    /// [#internRun(long\[\], int, int, int\[\], int)] for `DOUBLE` values, which intern by their raw bit pattern.
    public void internRun(double[] input, int from, int count, int[] indices, int at) {
        int done = 0;
        while (done < count) {
            done += indexSeenPrefix(input, from + done, count - done, indices, at + done);
            if (done < count) {
                indices[at + done] = add(Double.doubleToRawLongBits(input[from + done]));
                done++;
            }
        }
    }

    /// [#indexSeenPrefix(long\[\], int, int, int\[\], int)] for `DOUBLE` values, by their raw bit
    /// pattern. A loop of its own rather than a conversion of the run into `long` values first, which
    /// would cost every `DOUBLE` column an array to convert into.
    private int indexSeenPrefix(double[] input, int from, int count, int[] indices, int at) {
        long[] slotValue = this.slotValue;
        int[] slotIndex = this.slotIndex;
        int mask = this.mask;
        int shift = this.shift;
        for (int i = 0; i < count; i++) {
            long value = Double.doubleToRawLongBits(input[from + i]);
            int slot = DictionarySlots.home(value, shift);
            int index;
            while ((index = slotIndex[slot]) != EMPTY && slotValue[slot] != value) {
                slot = (slot + 1) & mask;
            }
            if (index == EMPTY) {
                return i;
            }
            indices[at + i] = index;
        }
        return count;
    }

    /// Empties the dictionary for a new column chunk, keeping the value array it has grown to and
    /// the hash table at the size [DictionarySlots#clearedCapacity] gives; an empty dictionary is
    /// left as it is. Only the slots are
    /// cleared: entries past the new size are unreachable until they are overwritten, since every
    /// lookup goes through the table.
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
        size = 0;
    }

    /// The number of distinct values assigned so far.
    public int size() {
        return size;
    }

    /// The distinct values in index order; only indices `[0, size)` are meaningful.
    public long[] values() {
        return values;
    }

    private void insert(long value, int index) {
        int slot = DictionarySlots.home(value, shift);
        while (slotIndex[slot] != EMPTY) {
            slot = (slot + 1) & mask;
        }
        slotValue[slot] = value;
        slotIndex[slot] = index;
    }

    private void resizeTable() {
        long[] oldValue = slotValue;
        int[] oldIndex = slotIndex;
        allocateTable(oldValue.length * 2);
        for (int s = 0; s < oldIndex.length; s++) {
            if (oldIndex[s] != EMPTY) {
                insert(oldValue[s], oldIndex[s]);
            }
        }
    }

    private void allocateTable(int capacity) {
        this.slotValue = new long[capacity];
        this.slotIndex = new int[capacity];
        Arrays.fill(slotIndex, EMPTY);
        this.mask = capacity - 1;
        this.shift = DictionarySlots.shift(capacity);
        this.threshold = capacity - (capacity >> 2); // 75%
    }

    /// The number of slots the table has.
    int tableCapacity() {
        return slotIndex.length;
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
    /// finds them. Charged from [#size] rather than from the table's allocated length, so that a
    /// cleared dictionary charges nothing. A slot is a `long` value beside an `int` index, and the
    /// table resizes at a 75% load, so two slots per entry bounds it.
    public long retainedBytes() {
        return (long) size * (Long.BYTES + 2 * (Long.BYTES + Integer.BYTES));
    }
}
