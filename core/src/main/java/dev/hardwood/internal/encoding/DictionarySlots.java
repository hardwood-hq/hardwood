/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.encoding;

/// Where a fixed-width key starts probing in the open-addressed tables of [DictionaryEncoder],
/// [LongDictionaryEncoder] and [FixedWidthDictionaryEncoder], and the capacity those tables and
/// [BinaryDictionaryEncoder]'s start at and keep when cleared.
///
/// Fibonacci hashing: the key times `2^64 / φ`, of which the top `log2(capacity)` bits are the
/// slot. Every bit of the key reaches the top of the product, while its low bits depend only on
/// the key's low bits. Keys that agree in their low bits, such as decimal doubles, whose
/// mantissas repeat, or multiples of a power of two, would share a slot if the table were
/// indexed by the low bits.
final class DictionarySlots {

    private static final long GOLDEN_RATIO = 0x9E3779B97F4A7C15L;

    /// The slots a table starts with.
    static final int INITIAL_CAPACITY = 64;

    /// How many times the slots its entries needed a cleared table keeps before it is reallocated.
    private static final int CLEARED_SLACK = 4;

    private DictionarySlots() {
    }

    /// The capacity a table of `capacity` slots takes when it is cleared after holding `size`
    /// entries: its own, unless that is more than [#CLEARED_SLACK] times the capacity those entries
    /// needed at a 75% load, in which case that capacity. A table grown by an earlier chunk is then
    /// not cleared at its full size for every later chunk: a clear costs at most a constant times
    /// the entries of the chunk it ends. A table never needs more slots than it has, which bounds
    /// the search.
    static int clearedCapacity(int capacity, int size) {
        int needed = INITIAL_CAPACITY;
        while (needed < capacity && needed - (needed >> 2) < size) {
            needed <<= 1;
        }
        return (long) needed * CLEARED_SLACK < capacity ? needed : capacity;
    }

    /// The shift that leaves the slot bits of a table of `capacity` slots, a power of two.
    static int shift(int capacity) {
        return Long.SIZE - Integer.numberOfTrailingZeros(capacity);
    }

    /// The slot `key` starts probing at, in a table whose [#shift] is `shift`.
    static int home(long key, int shift) {
        return (int) ((key * GOLDEN_RATIO) >>> shift);
    }
}
