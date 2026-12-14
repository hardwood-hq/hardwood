/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.encoding;

/// Builds a column-chunk dictionary for binary values (`BYTE_ARRAY` / `FIXED_LEN_BYTE_ARRAY`),
/// assigning indices in first-seen order: the first distinct value is index `0`, the next new
/// value index `1`, and so on.
///
/// The distinct values are packed end to end in index order in [#data] so the dictionary page,
/// statistics, and Bloom filters read them directly without allocating one `byte[]` per entry.
/// Implementations differ only in how they find a value already seen, so the same values interned
/// in the same order give the same indices and the same entries in either:
/// [BinaryDictionaryEncoder] keys on content, and [FixedWidthDictionaryEncoder] on a narrow
/// fixed-width value's bytes read as a number.
public sealed interface BinaryDictionary permits BinaryDictionaryEncoder, FixedWidthDictionaryEncoder {

    /// The dictionary for a column whose values are `typeLength` bytes each, or of varying length
    /// where `typeLength` is `null`.
    static BinaryDictionary forTypeLength(Integer typeLength) {
        return typeLength != null && typeLength <= FixedWidthDictionaryEncoder.MAX_WIDTH
                ? new FixedWidthDictionaryEncoder(typeLength)
                : new BinaryDictionaryEncoder();
    }

    /// The index `value` is assigned, assigning the next one if it has not been seen. A new value
    /// is copied into the dictionary's packed buffer, since the caller's array may be a window over
    /// a batch the writer must not still reference when the dictionary page is encoded.
    int intern(byte[] value);

    /// The index the value `data[from, to)` is assigned, assigning the next one if it has not been
    /// seen; [#intern(byte[])] over a range of a packed buffer, which copies only a value that is
    /// new.
    int intern(byte[] data, int from, int to);

    /// Empties the dictionary for a new column chunk, keeping the table and packed byte buffer it
    /// has grown to so the next chunk reuses them without reallocating.
    void clear();

    /// The number of distinct values assigned so far.
    int size();

    /// The running sum of the distinct values' content lengths (no framing overhead).
    long contentBytes();

    /// The packed backing array holding every distinct entry end to end in index order. For a
    /// dictionary whose [#offsets()] is non-null, entry `i` occupies
    /// `data()[offsets()[i], offsets()[i + 1])`; where [#offsets()] is `null`, every entry has the
    /// column's fixed `typeLength` width and entry `i` starts at `i * typeLength`.
    byte[] data();

    /// Entry boundaries in [#data()], length at least `size() + 1`, or `null` when every entry has
    /// a uniform fixed width.
    int[] offsets();

    /// Materializes the distinct values in index order as standalone `byte[]` copies; only indices
    /// `[0, size)` are meaningful. Intended for tests — hot write paths read [#data()] directly.
    byte[][] values();

    /// The bytes this dictionary retains: the distinct values' packed bytes, their offset or key
    /// entry, and the table that finds them. Charged from [#size] rather than from the table's
    /// allocated length, so that a cleared dictionary charges nothing.
    long retainedBytes();
}
