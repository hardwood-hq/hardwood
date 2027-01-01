/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.decode;

import dev.hardwood.internal.reader.batch.Dictionary;
import dev.hardwood.internal.reader.batch.PlainBytes;

/// The values of a decoded binary page (`BYTE_ARRAY`, `FIXED_LEN_BYTE_ARRAY`, `INT96`), as its
/// fills read them, and its measure: the bytes of any range of its rows.
///
/// A page holds either plain values, whose bytes a fill copies into chunks of its cell's batch, or
/// dictionary ids, which a fill writes as the batch's entry ids and which have no bytes of their
/// own, both read in place:
///
/// | Kind | From | Values |
/// |---|---|---|
/// | plain | a `PLAIN`, `BYTE_STREAM_SPLIT` or delta-encoded page | the value bytes in the decompressed page, or for `DELTA_BYTE_ARRAY` reconstructed into the page's scratch |
/// | ids | a dictionary-encoded page | one id per non-null value, decoded by the fill straight into the batch's entry ids ([DictionaryIndices]) |
///
/// The page's present values are read, and its rows' bytes measured, through the [BinaryDecoder] of
/// its encoding; this class walks the levels, keeps the cursor, and places each run of present
/// values in its rows' slots. The fill writes the page's rows in page order, so the values are read
/// with one forward cursor, as [NumericPageValues] is; a fill that starts elsewhere reads through a
/// [#cursor()] of its own. The definition levels and the decoder's measure live in the scratch the
/// page is decoded with, and the bytes in that scratch or the decompressor's buffer, for as long as
/// the page's fills run.
public final class BinaryPageValues {

    /// The page's values, nulls included.
    private final int numValues;
    /// The page's definition levels from row [#firstLevelRow] on, `null` when every value is present:
    /// all of them, or those of the rows [#window] decoded last.
    private int[] definitionLevels;
    private int firstLevelRow;
    /// The page's encoded levels, which [#window] decodes the next rows of; `null` for a page whose
    /// levels are decoded whole. The decoder of a page that has them has measured its present values
    /// rather than its rows.
    private final EncodedLevels encodedLevels;
    /// The page row after the last [#window], and the non-null values in it.
    private int windowEnd;
    private int windowPresent;
    /// The page row [#bytes] has measured the window up to, and the non-null values before it.
    private int measuredRow;
    private int measuredNonNull;
    private final int maxDefinitionLevel;
    /// How many of the page's values are non-null.
    private final int pageNonNull;
    /// The page's present values, read by this cursor.
    private final BinaryDecoder decoder;

    /// The page row the cursor is at, and the non-null values before it.
    private int row;
    private int nonNull;

    private BinaryPageValues(int numValues, int[] definitionLevels, int maxDefinitionLevel, int pageNonNull,
                             BinaryDecoder decoder, EncodedLevels encodedLevels) {
        this.encodedLevels = encodedLevels;
        this.numValues = numValues;
        this.definitionLevels = definitionLevels;
        this.maxDefinitionLevel = maxDefinitionLevel;
        this.pageNonNull = pageNonNull;
        this.decoder = decoder;
    }

    /// The page's values, `numValues` of them with nulls, `nonNull` without, read through
    /// `decoder`, the decoder of the page's encoding over its value section.
    ///
    /// @param definitionLevels the page's definition levels, `null` when every value is present
    public static BinaryPageValues of(int[] definitionLevels, int maxDefinitionLevel, int numValues, int nonNull,
                                      BinaryDecoder decoder) {
        return new BinaryPageValues(numValues, definitionLevels, maxDefinitionLevel, nonNull, decoder, null);
    }

    /// The page's values as [#of] gives them, with the levels decoded by [#window], before the rows
    /// they belong to are read.
    ///
    /// @param encodedLevels the page's definition levels, at their start
    /// @param decoder made for the page's `nonNull` values as for a page of no others
    static BinaryPageValues windowed(EncodedLevels encodedLevels, int maxDefinitionLevel, int numValues, int nonNull,
                                     BinaryDecoder decoder) {
        return new BinaryPageValues(numValues, null, maxDefinitionLevel, nonNull, decoder, encodedLevels);
    }

    /// Makes the levels of page rows `[from, to)` the ones the reads, [#bytes] and [#definitionLevels]
    /// see, as [NumericPageValues#window] does.
    ///
    /// @param scratch holds the window's levels until the next one
    public void window(int from, int to, PageDecoder.LevelScratch scratch) {
        if (encodedLevels == null) {
            return;
        }
        int[] levels = scratch.definitionLevels(Math.max(to - from, EncodedLevels.CHUNK));
        passOver(encodedLevels.pass(from - row, levels), from);
        firstLevelRow = from;
        windowEnd = to;
        measuredRow = from;
        measuredNonNull = nonNull;
        // a window without a null is one of a page without levels
        windowPresent = encodedLevels.read(levels, to - from);
        definitionLevels = windowPresent == to - from ? null : levels;
    }

    /// A reader of the same values with a cursor of its own at the page's first row, so that two
    /// fills can read one page at once.
    public BinaryPageValues cursor() {
        if (encodedLevels != null) {
            throw new IllegalStateException("A page whose levels are decoded in windows has one cursor");
        }
        return new BinaryPageValues(numValues, definitionLevels, maxDefinitionLevel, pageNonNull, decoder.copy(), null);
    }

    /// The page row the cursor is at: the next read starts here or further on.
    public int row() {
        return row;
    }

    /// The page's values, nulls included.
    public int size() {
        return numValues;
    }

    /// The page's definition levels from row [#firstLevelRow] on, `null` when every value is present.
    public int[] definitionLevels() {
        return definitionLevels;
    }

    /// The page row of the first of [#definitionLevels].
    public int firstLevelRow() {
        return firstLevelRow;
    }

    /// Whether the page holds no null.
    public boolean allPresent() {
        return pageNonNull == numValues;
    }

    /// The dictionary the page's ids refer to, `null` for plain values.
    public Dictionary.ByteArrayDictionary dictionary() {
        return decoder.dictionary();
    }

    /// The bytes of page rows `[from, to)`: `0` for ids. In a page whose levels are decoded in windows,
    /// the rows lie in the last one, and are asked for in increasing order.
    public int bytes(int from, int to) {
        if (encodedLevels == null) {
            return decoder.bytes(from, to);
        }
        if (from < measuredRow || to > windowEnd) {
            throw new IllegalStateException("Page rows [" + from + ", " + to + ") measured outside [" + measuredRow
                    + ", " + windowEnd + ")");
        }
        int first = measuredNonNull + present(measuredRow, from);
        measuredNonNull = first + present(from, to);
        measuredRow = to;
        return decoder.bytes(first, measuredNonNull);
    }

    /// The non-null values of page rows `[from, to)`, whose levels are decoded.
    private int present(int from, int to) {
        return encodedLevels != null && from == firstLevelRow && to == windowEnd
                ? windowPresent
                : NumericPageValues.countNonNull(definitionLevels, maxDefinitionLevel, from - firstLevelRow,
                        to - firstLevelRow);
    }

    /// Writes the plain values of page rows `[pageRow, pageRow + length)` as values `[destPos,
    /// destPos + length)`: each value's bytes to the chunks of `dest`, in row order, and its view
    /// `[starts, ends)` into the chunk `bufferIds` names. A null gets an empty view into buffer `0`.
    /// Rows must be asked for in increasing order.
    public void copyPlain(int pageRow, int length, int[] starts, int[] ends, int[] bufferIds, int destPos,
                   PlainBytes dest) {
        copyPlain(pageRow, length, starts, ends, bufferIds, destPos, dest, 0);
    }

    /// Writes the plain values of page rows `[pageRow, pageRow + length)` as values from
    /// `destPos`, as the overload without `slotLevel` does, except that a row whose definition level
    /// is below `slotLevel` takes no value slot: the present rows' values in one go, their views to
    /// the start of the rows' slots, then each view moved to its own slot, last first.
    ///
    /// @return the value slots written
    public int copyPlain(int pageRow, int length, int[] starts, int[] ends, int[] bufferIds, int destPos,
                  PlainBytes dest, int slotLevel) {
        skipTo(pageRow);
        int first = pageRow - firstLevelRow;
        int present = length;
        int slots = length;
        if (definitionLevels != null) {
            present = pageRow + length == numValues
                    ? pageNonNull - nonNull
                    : present(pageRow, pageRow + length);
            slots = slotLevel == 0 ? length : NumericPageValues.countSlots(definitionLevels, first, first + length, slotLevel);
        }
        decoder.readBytes(present, starts, ends, bufferIds, destPos, dest);
        nonNull += present;
        if (present < slots) {
            spreadViews(starts, ends, bufferIds, first, length, destPos, present, slots, slotLevel);
        }
        row = pageRow + length;
        return slots;
    }

    /// Moves the `present` views at the start of the rows' slots, `[destPos, destPos + slots)`, to
    /// their rows' slots, last first, and writes an empty view into buffer `0` to each null's slot,
    /// as `NumericPageValues` spreads its values: a slot is never before its view, and a row without a
    /// slot stores a slot of the range back onto itself, so the loop has no branch and no store
    /// leaves the range.
    private void spreadViews(int[] starts, int[] ends, int[] bufferIds, int first, int length, int destPos,
                             int present, int slots, int slotLevel) {
        if (slotLevel == 0) {
            spreadFlatViews(starts, ends, bufferIds, first, length, destPos, present);
            return;
        }
        int[] levels = definitionLevels;
        int maxLevel = maxDefinitionLevel;
        int last = destPos + slots - 1;
        int src = destPos + present;
        int dest = destPos + slots;
        for (int r = first + length - 1; r >= first; r--) {
            int level = levels[r];
            int isPresent = NumericPageValues.equal(level, maxLevel);
            int hasSlot = NumericPageValues.atLeast(level, slotLevel);
            src -= isPresent;
            dest -= hasSlot;
            int to = Math.min(dest, last);
            int from = NumericPageValues.select(isPresent, src, to);
            int keep = (hasSlot & ~isPresent) - 1;
            bufferIds[to] = bufferIds[from] & keep;
            starts[to] = starts[from] & keep;
            ends[to] = ends[from] & keep;
        }
    }

    /// [#spreadViews] where every row takes a slot, as `NumericPageValues` spreads such rows: row `r`'s
    /// slot is `destPos + r - first`, and each row stores the view at the cursor, masked to an
    /// empty one for a null.
    private void spreadFlatViews(int[] starts, int[] ends, int[] bufferIds, int first, int length, int destPos,
                                 int present) {
        int[] levels = definitionLevels;
        int maxLevel = maxDefinitionLevel;
        int src = destPos + present;
        int shift = destPos - first;
        for (int r = first + length - 1; r >= first; r--) {
            int mask = NumericPageValues.equalMask(levels[r], maxLevel);
            src += mask;
            int to = r + shift;
            bufferIds[to] = bufferIds[src] & mask;
            starts[to] = starts[src] & mask;
            ends[to] = ends[src] & mask;
        }
    }

    /// Writes the entry ids of page rows `[pageRow, pageRow + length)` as values `[destPos, destPos
    /// + length)` of `dictIndices`; a null gets `-1`, and an empty view in `starts`, `ends` and
    /// `bufferIds` unless they are `null`: for a page with no null, or a batch whose view arrays,
    /// installed later or never, are zeroed. Rows must be asked for in increasing order.
    public void copyIds(int pageRow, int length, int[] dictIndices, int[] starts, int[] ends, int[] bufferIds,
                 int destPos) {
        copyIds(pageRow, length, dictIndices, starts, ends, bufferIds, destPos, 0);
    }

    /// Writes the entry ids of page rows `[pageRow, pageRow + length)` as values from `destPos`, as
    /// the overload without `slotLevel` does, except that a row whose definition level is below
    /// `slotLevel` takes no value slot.
    ///
    /// @return the value slots written
    public int copyIds(int pageRow, int length, int[] dictIndices, int[] starts, int[] ends, int[] bufferIds,
                int destPos, int slotLevel) {
        skipTo(pageRow);
        if (definitionLevels == null) {
            decoder.readIds(dictIndices, destPos, length);
            nonNull += length;
            row = pageRow + length;
            return length;
        }
        int first = pageRow - firstLevelRow;
        int present = 0;
        int slots = 0;
        for (int r = first; r < first + length; r++) {
            int level = definitionLevels[r];
            present += level == maxDefinitionLevel ? 1 : 0;
            slots += level >= slotLevel ? 1 : 0;
        }
        // The present rows' ids are decoded in one go to the start of the range, then moved back to
        // their slots, last first: a slot is never before its id, so no id is overwritten unread
        decoder.readIds(dictIndices, destPos, present);
        int id = destPos + present;
        int dest = destPos + slots;
        for (int r = first + length - 1; r >= first; r--) {
            int level = definitionLevels[r];
            if (level == maxDefinitionLevel) {
                dictIndices[--dest] = dictIndices[--id];
            }
            else if (level >= slotLevel) {
                dictIndices[--dest] = -1;
                if (starts != null) {
                    BinaryDecoder.view(starts, ends, bufferIds, dest, 0, 0, 0);
                }
            }
        }
        nonNull += present;
        row = pageRow + length;
        return slots;
    }

    /// Moves the cursor to `pageRow`, past the values of the rows a mask drops.
    private void skipTo(int pageRow) {
        if (pageRow < row) {
            throw new IllegalStateException("Page rows read out of order: row " + pageRow + " after " + row);
        }
        passOver(present(row, pageRow), pageRow);
    }

    /// Moves the cursor to `pageRow`, past `values` non-null values.
    private void passOver(int values, int pageRow) {
        if (values > 0) {
            if (encodedLevels == null) {
                decoder.skip(values, row, pageRow);
            }
            else {
                decoder.skip(values, nonNull, nonNull + values);
            }
        }
        nonNull += values;
        row = pageRow;
    }
}
