/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.decode;

import dev.hardwood.internal.encoding.ValueDecoder;
import dev.hardwood.internal.encoding.simd.SimdOperations;
import dev.hardwood.internal.encoding.simd.VectorSupport;
import dev.hardwood.internal.reader.batch.BatchValueForm;

/// The values of a data page of a fixed-width numeric or boolean column, read in place by its
/// fills, and the page's definition levels. The page's present values are read through the
/// [ValueDecoder] of its encoding, from the page's own bytes; this class walks the levels, keeps the
/// cursor, and places each run of present values in its rows' slots.
///
/// A fill writes its rows in page order, so the values are read with one forward cursor: [#copy]
/// moves it to the run's first row, counting the non-null values it passes, then writes the run.
/// A page whose mask drops rows passes them on the way. A fill that starts elsewhere reads through
/// a [#cursor()] of its own.
///
/// The definition levels live in the scratch the page is decoded with, for as long as the page's
/// fills run.
public final class NumericPageValues {

    private static final SimdOperations SIMD = VectorSupport.operations();

    /// The array the values are written into.
    private final BatchValueForm form;
    /// The page's values, nulls included.
    private final int numValues;
    /// The page's definition levels from row [#firstLevelRow] on, `null` when every value is present:
    /// all of them, or those of the rows [#window] decoded last.
    private int[] definitionLevels;
    private int firstLevelRow;
    /// The page's encoded levels, which [#window] decodes the next rows of; `null` for a page whose
    /// levels are decoded whole.
    private final EncodedLevels encodedLevels;
    /// The page row after the last [#window], and the non-null values in it.
    private int windowEnd;
    private int windowPresent;
    private final int maxDefinitionLevel;
    /// How many of the page's values are non-null.
    private final int pageNonNull;
    /// The page's present values, read by this cursor.
    private final ValueDecoder decoder;

    /// The page row the cursor is at, and the non-null values before it.
    private int row;
    private int nonNull;

    private NumericPageValues(BatchValueForm form, int numValues, int[] definitionLevels, int maxDefinitionLevel,
                           int pageNonNull, ValueDecoder decoder, EncodedLevels encodedLevels) {
        this.encodedLevels = encodedLevels;
        this.form = form;
        this.numValues = numValues;
        this.definitionLevels = definitionLevels;
        this.maxDefinitionLevel = maxDefinitionLevel;
        this.pageNonNull = pageNonNull;
        this.decoder = decoder;
    }

    /// The page's values, held in a batch in `form`, `numValues` of them with nulls, `nonNull`
    /// without, read through `decoder`, the decoder of the page's encoding over its value section.
    ///
    /// @param definitionLevels the page's definition levels, `null` when every value is present
    /// @throws IllegalArgumentException for [BatchValueForm#BINARY], which [BinaryPageValues] reads
    public static NumericPageValues of(BatchValueForm form, int[] definitionLevels, int maxDefinitionLevel,
                                       int numValues, int nonNull, ValueDecoder decoder) {
        if (form.isBinary()) {
            throw new IllegalArgumentException("Binary values are not read as numbers");
        }
        return new NumericPageValues(form, numValues, definitionLevels, maxDefinitionLevel, nonNull, decoder, null);
    }

    /// The page's values as [#of] gives them, with the levels decoded by [#window], before the rows
    /// they belong to are read.
    ///
    /// @param encodedLevels the page's definition levels, at their start
    static NumericPageValues windowed(BatchValueForm form, EncodedLevels encodedLevels,
                                      int maxDefinitionLevel, int numValues, int nonNull, ValueDecoder decoder) {
        return new NumericPageValues(form, numValues, null, maxDefinitionLevel, nonNull, decoder, encodedLevels);
    }

    /// Makes the levels of page rows `[from, to)` the ones [#copy] and [#definitionLevels] see, for a
    /// page whose levels are not decoded whole; does nothing for any other. Windows are asked for in
    /// increasing order, and rows between two are passed over.
    ///
    /// @param scratch holds the window's levels until the next one
    public void window(int from, int to, PageDecoder.LevelScratch scratch) {
        if (encodedLevels == null) {
            return;
        }
        int[] levels = scratch.definitionLevels(Math.max(to - from, EncodedLevels.CHUNK));
        int present = encodedLevels.pass(from - row, levels);
        if (present > 0) {
            decoder.skip(present);
            nonNull += present;
        }
        row = from;
        firstLevelRow = from;
        // a window without a null is one of a page without levels
        windowEnd = to;
        windowPresent = encodedLevels.read(levels, to - from);
        definitionLevels = windowPresent == to - from ? null : levels;
    }

    /// The non-null values among a page's first `numValues`.
    public static int countNonNull(int[] definitionLevels, int maxDefinitionLevel, int numValues) {
        return countNonNull(definitionLevels, maxDefinitionLevel, 0, numValues);
    }

    /// The non-null values among a page's rows `[from, to)`, counted by the [SimdOperations] kernel.
    static int countNonNull(int[] definitionLevels, int maxDefinitionLevel, int from, int to) {
        return definitionLevels == null ? to - from : SIMD.countNonNulls(definitionLevels, from, to, maxDefinitionLevel);
    }

    /// A reader of the same values with a cursor of its own at the page's first row, so that two
    /// fills can read one page at once.
    public NumericPageValues cursor() {
        if (encodedLevels != null) {
            throw new IllegalStateException("A page whose levels are decoded in windows has one cursor");
        }
        return new NumericPageValues(form, numValues, definitionLevels, maxDefinitionLevel, pageNonNull,
                decoder.copy(), null);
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

    /// Writes page rows `[pageRow, pageRow + length)` to `out` from `destPos`, a null as zero
    /// (`false`). Rows must be asked for in increasing order.
    public void copy(int pageRow, Object out, int destPos, int length) {
        copy(pageRow, out, destPos, length, 0);
    }

    /// Writes page rows `[pageRow, pageRow + length)` to `out` from `destPos`, each row whose
    /// definition level is at least `slotLevel` to the next slot and any other row to none. A null
    /// that takes a slot is written as zero (`false`). No element outside the slots written is
    /// touched. Rows must be asked for in increasing order.
    ///
    /// @return the slots written
    public int copy(int pageRow, Object out, int destPos, int length, int slotLevel) {
        skipTo(pageRow);
        int slots = length;
        if (definitionLevels == null) {
            copyDense(out, destPos, length);
            nonNull += length;
        }
        else {
            slots = copyPresent(pageRow, out, destPos, length, slotLevel);
        }
        row = pageRow + length;
        return slots;
    }

    /// Writes page rows `[pageRow, pageRow + length)` of a page with nulls, as
    /// [#copy(int, Object, int, int, int)] does: the present rows' values in one go to the start of
    /// the rows' slots, then each moved to its own slot, last first. Rows that reach the page's end
    /// hold the page's non-null values the cursor has not passed, so only a fill that stops short
    /// of the end counts its own.
    ///
    /// @return the slots written
    private int copyPresent(int pageRow, Object out, int destPos, int length, int slotLevel) {
        int first = pageRow - firstLevelRow;
        int present = pageRow + length == numValues
                ? pageNonNull - nonNull
                : first == 0 && pageRow + length == windowEnd
                ? windowPresent
                : countNonNull(definitionLevels, maxDefinitionLevel, first, first + length);
        int slots = slotLevel == 0 ? length : countSlots(definitionLevels, first, first + length, slotLevel);
        if (present > 0) {
            copyDense(out, destPos, present);
        }
        nonNull += present;
        if (present < slots) {
            spread(out, first, length, destPos, present, slots, slotLevel);
        }
        return slots;
    }

    /// The rows of `[from, to)` whose definition level is at least `slotLevel`, counted without a
    /// branch, as [#spread] tests a level.
    static int countSlots(int[] definitionLevels, int from, int to, int slotLevel) {
        int slots = 0;
        for (int i = from; i < to; i++) {
            slots += atLeast(definitionLevels[i], slotLevel);
        }
        return slots;
    }

    /// Moves the `present` values at the start of the rows' slots, `[destPos, destPos + slots)`,
    /// to their rows' slots, last first, and writes zero to each null's slot. A slot is never
    /// before its value, so no value is overwritten before it has moved. Every row stores, so that
    /// the loop needs no branch.
    ///
    /// Where every row takes a slot (`slotLevel` `0`), row `r`'s slot is `destPos + r - pageRow`,
    /// and each row stores the value at the cursor, masked to zero for a null ([#spreadFlat]).
    /// Otherwise a row without a slot stores a slot of the range back onto itself (the slot of the
    /// next row that has one, or the range's last), so no store leaves the range; a row's slot is
    /// never past the range's last, so the minimum of the two is every row's.
    private void spread(Object out, int pageRow, int length, int destPos, int present, int slots, int slotLevel) {
        if (slotLevel == 0) {
            spreadFlat(out, pageRow, length, destPos, present);
            return;
        }
        switch (form) {
            case BOOLEAN -> spreadBooleans((boolean[]) out, pageRow, length, destPos, present, slots, slotLevel);
            case INT -> spreadInts((int[]) out, pageRow, length, destPos, present, slots, slotLevel);
            case LONG -> spreadLongs((long[]) out, pageRow, length, destPos, present, slots, slotLevel);
            case FLOAT -> spreadFloats((float[]) out, pageRow, length, destPos, present, slots, slotLevel);
            case DOUBLE -> spreadDoubles((double[]) out, pageRow, length, destPos, present, slots, slotLevel);
            default -> throw new IllegalStateException("Not held in a primitive array: " + form);
        }
    }

    /// [#spread] where every row takes a slot. The cursor starts past the last value and steps
    /// back at each present row. It never passes the range's last slot, since a spread has a null
    /// among its rows, and a null's row reads the value it points at to mask it, so each row loads
    /// and stores without a choice of index.
    private void spreadFlat(Object out, int pageRow, int length, int destPos, int present) {
        switch (form) {
            case BOOLEAN -> spreadFlatBooleans((boolean[]) out, pageRow, length, destPos, present);
            case INT -> spreadFlatInts((int[]) out, pageRow, length, destPos, present);
            case LONG -> spreadFlatLongs((long[]) out, pageRow, length, destPos, present);
            case FLOAT -> spreadFlatFloats((float[]) out, pageRow, length, destPos, present);
            case DOUBLE -> spreadFlatDoubles((double[]) out, pageRow, length, destPos, present);
            default -> throw new IllegalStateException("Not held in a primitive array: " + form);
        }
    }

    /// [#spreadFlat] over a `boolean[]`.
    private void spreadFlatBooleans(boolean[] out, int pageRow, int length, int destPos, int present) {
        int[] levels = definitionLevels;
        int maxLevel = maxDefinitionLevel;
        int src = destPos + present;
        int shift = destPos - pageRow;
        for (int r = pageRow + length - 1; r >= pageRow; r--) {
            int mask = equalMask(levels[r], maxLevel);
            src += mask;
            out[r + shift] = out[src] & mask != 0;
        }
    }

    /// [#spreadFlat] over an `int[]`.
    private void spreadFlatInts(int[] out, int pageRow, int length, int destPos, int present) {
        int[] levels = definitionLevels;
        int maxLevel = maxDefinitionLevel;
        int src = destPos + present;
        int shift = destPos - pageRow;
        for (int r = pageRow + length - 1; r >= pageRow; r--) {
            int mask = equalMask(levels[r], maxLevel);
            src += mask;
            out[r + shift] = out[src] & mask;
        }
    }

    /// [#spreadFlat] over a `long[]`.
    private void spreadFlatLongs(long[] out, int pageRow, int length, int destPos, int present) {
        int[] levels = definitionLevels;
        int maxLevel = maxDefinitionLevel;
        int src = destPos + present;
        int shift = destPos - pageRow;
        for (int r = pageRow + length - 1; r >= pageRow; r--) {
            int mask = equalMask(levels[r], maxLevel);
            src += mask;
            out[r + shift] = out[src] & mask;
        }
    }

    /// [#spreadFlat] over a `float[]`.
    private void spreadFlatFloats(float[] out, int pageRow, int length, int destPos, int present) {
        int[] levels = definitionLevels;
        int maxLevel = maxDefinitionLevel;
        int src = destPos + present;
        int shift = destPos - pageRow;
        for (int r = pageRow + length - 1; r >= pageRow; r--) {
            int mask = equalMask(levels[r], maxLevel);
            src += mask;
            out[r + shift] = Float.intBitsToFloat(Float.floatToRawIntBits(out[src]) & mask);
        }
    }

    /// [#spreadFlat] over a `double[]`.
    private void spreadFlatDoubles(double[] out, int pageRow, int length, int destPos, int present) {
        int[] levels = definitionLevels;
        int maxLevel = maxDefinitionLevel;
        int src = destPos + present;
        int shift = destPos - pageRow;
        for (int r = pageRow + length - 1; r >= pageRow; r--) {
            int mask = equalMask(levels[r], maxLevel);
            src += mask;
            out[r + shift] = Double.longBitsToDouble(Double.doubleToRawLongBits(out[src]) & mask);
        }
    }

    // The spread's per-row arithmetic, free of branches so that the compiler has none to emit:
    // each test is a `0` or `1` derived from a sign bit, and each choice a mask.

    /// `-1` if `a == b`, `0` otherwise, for `a` and `b` at least `0`.
    static int equalMask(int a, int b) {
        return ((a ^ b) - 1) >> 31;
    }

    /// `1` if `a == b`, `0` otherwise, for `a` and `b` at least `0`.
    static int equal(int a, int b) {
        return ((a ^ b) - 1) >>> 31;
    }

    /// `1` if `a >= b`, `0` otherwise, for `a` and `b` at least `0`.
    static int atLeast(int a, int b) {
        return ~(a - b) >>> 31;
    }

    /// `ifSet` if `bit` is `1`, `otherwise` if it is `0`.
    static int select(int bit, int ifSet, int otherwise) {
        return otherwise + ((ifSet - otherwise) & -bit);
    }

    /// [#spread] over a `boolean[]`.
    private void spreadBooleans(boolean[] out, int pageRow, int length, int destPos, int present, int slots,
                               int slotLevel) {
        int[] levels = definitionLevels;
        int maxLevel = maxDefinitionLevel;
        int last = destPos + slots - 1;
        int src = destPos + present;
        int dest = destPos + slots;
        for (int r = pageRow + length - 1; r >= pageRow; r--) {
            int level = levels[r];
            int isPresent = equal(level, maxLevel);
            int hasSlot = atLeast(level, slotLevel);
            src -= isPresent;
            dest -= hasSlot;
            int to = Math.min(dest, last);
            int from = select(isPresent, src, to);
            int keep = (hasSlot & ~isPresent) - 1;
            out[to] = out[from] & keep != 0;
        }
    }

    /// [#spread] over a `int[]`.
    private void spreadInts(int[] out, int pageRow, int length, int destPos, int present, int slots,
                               int slotLevel) {
        int[] levels = definitionLevels;
        int maxLevel = maxDefinitionLevel;
        int last = destPos + slots - 1;
        int src = destPos + present;
        int dest = destPos + slots;
        for (int r = pageRow + length - 1; r >= pageRow; r--) {
            int level = levels[r];
            int isPresent = equal(level, maxLevel);
            int hasSlot = atLeast(level, slotLevel);
            src -= isPresent;
            dest -= hasSlot;
            int to = Math.min(dest, last);
            int from = select(isPresent, src, to);
            int keep = (hasSlot & ~isPresent) - 1;
            out[to] = out[from] & keep;
        }
    }

    /// [#spread] over a `long[]`.
    private void spreadLongs(long[] out, int pageRow, int length, int destPos, int present, int slots,
                               int slotLevel) {
        int[] levels = definitionLevels;
        int maxLevel = maxDefinitionLevel;
        int last = destPos + slots - 1;
        int src = destPos + present;
        int dest = destPos + slots;
        for (int r = pageRow + length - 1; r >= pageRow; r--) {
            int level = levels[r];
            int isPresent = equal(level, maxLevel);
            int hasSlot = atLeast(level, slotLevel);
            src -= isPresent;
            dest -= hasSlot;
            int to = Math.min(dest, last);
            int from = select(isPresent, src, to);
            int keep = (hasSlot & ~isPresent) - 1;
            out[to] = out[from] & keep;
        }
    }

    /// [#spread] over a `float[]`.
    private void spreadFloats(float[] out, int pageRow, int length, int destPos, int present, int slots,
                               int slotLevel) {
        int[] levels = definitionLevels;
        int maxLevel = maxDefinitionLevel;
        int last = destPos + slots - 1;
        int src = destPos + present;
        int dest = destPos + slots;
        for (int r = pageRow + length - 1; r >= pageRow; r--) {
            int level = levels[r];
            int isPresent = equal(level, maxLevel);
            int hasSlot = atLeast(level, slotLevel);
            src -= isPresent;
            dest -= hasSlot;
            int to = Math.min(dest, last);
            int from = select(isPresent, src, to);
            int keep = (hasSlot & ~isPresent) - 1;
            out[to] = Float.intBitsToFloat(Float.floatToRawIntBits(out[from]) & keep);
        }
    }

    /// [#spread] over a `double[]`.
    private void spreadDoubles(double[] out, int pageRow, int length, int destPos, int present, int slots,
                               int slotLevel) {
        int[] levels = definitionLevels;
        int maxLevel = maxDefinitionLevel;
        int last = destPos + slots - 1;
        int src = destPos + present;
        int dest = destPos + slots;
        for (int r = pageRow + length - 1; r >= pageRow; r--) {
            int level = levels[r];
            int isPresent = equal(level, maxLevel);
            int hasSlot = atLeast(level, slotLevel);
            src -= isPresent;
            dest -= hasSlot;
            int to = Math.min(dest, last);
            int from = select(isPresent, src, to);
            int keep = (hasSlot & ~isPresent) - 1;
            out[to] = Double.longBitsToDouble(Double.doubleToRawLongBits(out[from]) & keep);
        }
    }

    private void skipTo(int pageRow) {
        if (pageRow < row) {
            throw new IllegalStateException("Page rows read out of order: row " + pageRow + " after " + row);
        }
        int skipped = countNonNull(definitionLevels, maxDefinitionLevel, row - firstLevelRow,
                pageRow - firstLevelRow);
        if (skipped > 0) {
            decoder.skip(skipped);
        }
        nonNull += skipped;
        row = pageRow;
    }

    /// Writes the next `length` present values, every one present, through the page's decoder.
    private void copyDense(Object out, int destPos, int length) {
        switch (form) {
            case BOOLEAN -> decoder.readBooleans((boolean[]) out, destPos, length);
            case INT -> decoder.readInts((int[]) out, destPos, length);
            case LONG -> decoder.readLongs((long[]) out, destPos, length);
            case FLOAT -> decoder.readFloats((float[]) out, destPos, length);
            case DOUBLE -> decoder.readDoubles((double[]) out, destPos, length);
            default -> throw new IllegalStateException("Not held in a primitive array: " + form);
        }
    }
}
