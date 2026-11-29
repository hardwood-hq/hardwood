/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.decode;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Arrays;

import dev.hardwood.internal.encoding.AlpDecoder;
import dev.hardwood.internal.encoding.ByteStreamSplitDecoder;
import dev.hardwood.internal.encoding.DeltaBinaryPackedDecoder;
import dev.hardwood.internal.encoding.simd.SimdOperations;
import dev.hardwood.internal.encoding.simd.VectorSupport;
import dev.hardwood.internal.reader.batch.Dictionary;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.reader.ParquetReadException;

/// The values of a data page of a fixed-width numeric or boolean column, read in place by its
/// fills, and the page's definition levels. The values are the page's own bytes in every encoding.
/// Ids (a dictionary's, or `RLE` booleans) are decoded as the fill reads them, a chunk at a time,
/// and gathered straight into the batch ([DictionaryIndices]). `PLAIN` values stored uncompressed in a
/// direct buffer (a slice of a file's mapping, a buffer from an S3 `GET`) are read from that buffer
/// and never copied; any other values are read from an array.
///
/// A fill writes its rows in page order, so the values are read with one forward cursor: [#copy]
/// moves it to the run's first row, counting the non-null values it passes, then writes the run.
/// A page whose mask drops rows passes them on the way. A fill that starts elsewhere reads through
/// a [#cursor()] of its own.
///
/// The definition levels live in the scratch the page is decoded with, for as long as the page's
/// fills run.
public final class FlatPageValues {

    private static final SimdOperations SIMD = VectorSupport.operations();

    private final PhysicalType type;
    /// The page's values, nulls included.
    private final int numValues;
    /// The page's definition levels, `null` when every value is present.
    private final int[] definitionLevels;
    private final int maxDefinitionLevel;
    /// The value section's bytes and where it starts, for every encoding but the ids ones and
    /// `PLAIN` values in a direct buffer; `null` for those.
    private final byte[] plain;
    private final int plainOffset;
    /// `PLAIN` values in a direct buffer: the value section, little-endian, from index `0`; `null`
    /// for values in an array. A heap buffer is read through its array, so that the reads here
    /// see direct buffer classes only and stay inlined.
    private final ByteBuffer plainValues;
    /// The ids of the non-null values, this cursor's reader of them, and the values they index;
    /// `null` for any encoding but the ids ones.
    private final DictionaryIndices indices;
    private final DictionaryIndices.SpanCursor ids;
    private final Object dictionaryValues;
    /// `BYTE_STREAM_SPLIT` values: the non-null values, which is the distance between two of a
    /// value's bytes; `0` for any other encoding.
    private final int stride;
    /// How many of the page's values are non-null.
    private final int pageNonNull;
    /// `ALP` values: the value section's end, from which each cursor makes a decoder of its own;
    /// `0` for any other encoding.
    private final int alpLimit;
    /// `ALP` only: this cursor's decoder, `log2` of its vector size (a power of two, so that a
    /// value's vector is a shift), the vector in the vector buffer and the buffer itself.
    private AlpDecoder alp;
    private int alpLogVectorSize;
    private int alpVector = -1;
    private float[] alpFloats;
    private double[] alpDoubles;
    /// `DELTA_BINARY_PACKED` values: the value section's end, `0` for any other encoding.
    private final int deltaLimit;
    /// `DELTA_BINARY_PACKED` only: this cursor's decoder and the non-null values it has passed.
    private DeltaBinaryPackedDecoder delta;
    private int deltaPos;

    /// The page row the cursor is at, and the non-null values before it.
    private int row;
    private int nonNull;

    private FlatPageValues(PhysicalType type, int numValues, int[] definitionLevels, int maxDefinitionLevel,
                           byte[] plain, int plainOffset, ByteBuffer plainValues, DictionaryIndices indices,
                           Object dictionaryValues, int stride, int alpLimit, int pageNonNull, int deltaLimit) {
        this.type = type;
        this.numValues = numValues;
        this.definitionLevels = definitionLevels;
        this.maxDefinitionLevel = maxDefinitionLevel;
        this.plain = plain;
        this.plainOffset = plainOffset;
        this.plainValues = plainValues;
        this.indices = indices;
        this.ids = indices == null ? null : indices.spanCursor();
        this.dictionaryValues = dictionaryValues;
        this.stride = stride;
        this.alpLimit = alpLimit;
        this.pageNonNull = pageNonNull;
        this.deltaLimit = deltaLimit;
    }

    /// `PLAIN` values of `type` in `[offset, limit)` of `data`, which must hold every non-null value.
    ///
    /// @throws ParquetReadException if the value section does not end with the page's values
    public static FlatPageValues plain(PhysicalType type, int[] definitionLevels, int maxDefinitionLevel, int numValues,
                                byte[] data, int offset, int limit) {
        int nonNull = checkPlainSize(type, definitionLevels, maxDefinitionLevel, numValues, limit - offset);
        return new FlatPageValues(type, numValues, definitionLevels, maxDefinitionLevel, data, offset, null, null,
                null, 0, 0, nonNull, 0);
    }

    /// `PLAIN` values of `type` in `values` from its position to its limit, which must hold every
    /// non-null value. The values are read from `values`'s bytes, which must not change while the
    /// page's fills run.
    ///
    /// @throws ParquetReadException if the value section does not end with the page's values
    /// @throws IllegalArgumentException if `values` is neither direct nor backed by an array
    static FlatPageValues plain(PhysicalType type, int[] definitionLevels, int maxDefinitionLevel, int numValues,
                                ByteBuffer values) {
        if (values.hasArray()) {
            int offset = values.arrayOffset() + values.position();
            return plain(type, definitionLevels, maxDefinitionLevel, numValues, values.array(), offset,
                    offset + values.remaining());
        }
        if (!values.isDirect()) {
            throw new IllegalArgumentException("PLAIN values must be in a direct buffer or an array, not in "
                    + values.getClass().getSimpleName());
        }
        int nonNull = checkPlainSize(type, definitionLevels, maxDefinitionLevel, numValues, values.remaining());
        return new FlatPageValues(type, numValues, definitionLevels, maxDefinitionLevel, null, 0,
                values.slice().order(ByteOrder.LITTLE_ENDIAN), null, null, 0, 0, nonNull, 0);
    }

    /// Checks that a `PLAIN` value section of `length` bytes holds exactly the page's values.
    ///
    /// @return the page's non-null values
    private static int checkPlainSize(PhysicalType type, int[] definitionLevels, int maxDefinitionLevel,
                                       int numValues, int length) {
        int nonNull = countNonNull(definitionLevels, maxDefinitionLevel, numValues);
        long bytes = type == PhysicalType.BOOLEAN ? (nonNull + 7L) / 8 : (long) nonNull * width(type);
        if (bytes > length) {
            throw new ParquetReadException("Unexpected EOF while reading " + type + " values");
        }
        if (bytes != length) {
            throw new ParquetReadException("PLAIN value section does not end with its " + nonNull + " " + type
                    + " values; leftover bytes: " + (length - bytes));
        }
        return nonNull;
    }

    /// `DELTA_BINARY_PACKED` values of `type` (`INT32` or `INT64`) from `offset` in `data`, ending
    /// at `limit`. The fill decodes them in order; a cursor that starts past the page's first value
    /// decodes the values before it and passes over them.
    static FlatPageValues delta(PhysicalType type, int[] definitionLevels, int maxDefinitionLevel, int numValues,
                                byte[] data, int offset, int limit) {
        // The stream header is read and checked here, so a malformed one fails with the page
        new DeltaBinaryPackedDecoder(data, offset, limit);
        return new FlatPageValues(type, numValues, definitionLevels, maxDefinitionLevel, data, offset, null, null,
                null, 0, 0, countNonNull(definitionLevels, maxDefinitionLevel, numValues), limit);
    }

    /// `ALP` values of `type` (`FLOAT` or `DOUBLE`) from `offset` in `data`, ending at `limit`. Every
    /// vector header is checked here; the fill decodes one vector at a time.
    ///
    /// @throws ParquetReadException if the value section is malformed
    static FlatPageValues alp(PhysicalType type, int[] definitionLevels, int maxDefinitionLevel, int numValues,
                              byte[] data, int offset, int limit) {
        int nonNull = countNonNull(definitionLevels, maxDefinitionLevel, numValues);
        new AlpDecoder(data, offset, limit, nonNull, type).validate();
        return new FlatPageValues(type, numValues, definitionLevels, maxDefinitionLevel, data, offset, null, null,
                null, 0, limit, nonNull, 0);
    }

    /// `BYTE_STREAM_SPLIT` values of `type` from `offset` in `data`: byte `b` of the `i`th non-null
    /// value at `offset + b * nonNull + i`.
    ///
    /// @throws ParquetReadException if the value section does not hold exactly the page's values
    static FlatPageValues byteStreamSplit(PhysicalType type, int[] definitionLevels, int maxDefinitionLevel,
                                          int numValues, byte[] data, int offset, int limit) {
        int nonNull = countNonNull(definitionLevels, maxDefinitionLevel, numValues);
        long bytes = (long) nonNull * width(type);
        if (bytes != limit - offset) {
            throw new ParquetReadException("BYTE_STREAM_SPLIT value section holds " + (limit - offset)
                    + " bytes, not the " + bytes + " of its " + nonNull + " " + type + " values");
        }
        return new FlatPageValues(type, numValues, definitionLevels, maxDefinitionLevel, data, offset, null, null,
                null, Math.max(1, nonNull), 0, nonNull, 0);
    }

    /// Dictionary ids in the value section `[offset, limit)` of `data`, one per non-null value, and
    /// the values of the dictionary they refer to. The ids are checked against the dictionary as
    /// a fill decodes them.
    ///
    /// @throws ParquetReadException if the section's bit width is missing or above `32`
    static FlatPageValues dictionary(PhysicalType type, int numValues, int[] definitionLevels,
                                     int maxDefinitionLevel, byte[] data, int offset, int limit,
                                     Dictionary dictionary) {
        Object values = switch (dictionary) {
            case Dictionary.IntDictionary d when type == PhysicalType.INT32 -> d.values();
            case Dictionary.LongDictionary d when type == PhysicalType.INT64 -> d.values();
            case Dictionary.FloatDictionary d when type == PhysicalType.FLOAT -> d.values();
            case Dictionary.DoubleDictionary d when type == PhysicalType.DOUBLE -> d.values();
            default -> throw new ParquetReadException("A " + type + " page refers to a dictionary of another type");
        };
        int nonNull = countNonNull(definitionLevels, maxDefinitionLevel, numValues);
        DictionaryIndices indices = DictionaryIndices.ofDictionaryPage(data, offset, limit, nonNull, dictionary.size());
        return new FlatPageValues(type, numValues, definitionLevels, maxDefinitionLevel, null, 0, null, indices, values,
                0, 0, nonNull, 0);
    }

    private static final boolean[] BOOLEAN_IDS = { false, true };

    /// `RLE` booleans in `[offset, limit)` of `data`, one bit-wide `0` or `1` per non-null value.
    static FlatPageValues rleBooleans(int numValues, int[] definitionLevels, int maxDefinitionLevel, byte[] data,
                                      int offset, int limit) {
        int nonNull = countNonNull(definitionLevels, maxDefinitionLevel, numValues);
        DictionaryIndices indices = DictionaryIndices.of(data, offset, limit, 1, nonNull, BOOLEAN_IDS.length);
        return new FlatPageValues(PhysicalType.BOOLEAN, numValues, definitionLevels, maxDefinitionLevel, null, 0, null,
                indices, BOOLEAN_IDS, 0, 0, nonNull, 0);
    }

    /// The non-null values among a page's first `numValues`.
    static int countNonNull(int[] definitionLevels, int maxDefinitionLevel, int numValues) {
        return countNonNull(definitionLevels, maxDefinitionLevel, 0, numValues);
    }

    /// The non-null values among a page's rows `[from, to)`, counted by the [SimdOperations] kernel.
    static int countNonNull(int[] definitionLevels, int maxDefinitionLevel, int from, int to) {
        return definitionLevels == null ? to - from : SIMD.countNonNulls(definitionLevels, from, to, maxDefinitionLevel);
    }

    private static int width(PhysicalType type) {
        return switch (type) {
            case INT32, FLOAT -> 4;
            case INT64, DOUBLE -> 8;
            default -> throw new IllegalArgumentException("Not a fixed-width numeric type: " + type);
        };
    }

    /// A reader of the same values with a cursor of its own at the page's first row, so that two
    /// fills can read one page at once.
    public FlatPageValues cursor() {
        return new FlatPageValues(type, numValues, definitionLevels, maxDefinitionLevel, plain, plainOffset,
                plainValues, indices, dictionaryValues, stride, alpLimit, pageNonNull,
                deltaLimit);
    }

    /// The page row the cursor is at: the next read starts here or further on.
    public int row() {
        return row;
    }

    /// The page's values, nulls included.
    public int size() {
        return numValues;
    }

    public int[] definitionLevels() {
        return definitionLevels;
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
        int present = pageRow + length == numValues
                ? pageNonNull - nonNull
                : countNonNull(definitionLevels, maxDefinitionLevel, pageRow, pageRow + length);
        int slots = slotLevel == 0 ? length : countSlots(definitionLevels, pageRow, pageRow + length, slotLevel);
        if (present > 0) {
            copyDense(out, destPos, present);
        }
        nonNull += present;
        if (present < slots) {
            spread(out, pageRow, length, destPos, present, slots, slotLevel);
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
        switch (type) {
            case BOOLEAN -> spreadBooleans((boolean[]) out, pageRow, length, destPos, present, slots, slotLevel);
            case INT32 -> spreadInts((int[]) out, pageRow, length, destPos, present, slots, slotLevel);
            case INT64 -> spreadLongs((long[]) out, pageRow, length, destPos, present, slots, slotLevel);
            case FLOAT -> spreadFloats((float[]) out, pageRow, length, destPos, present, slots, slotLevel);
            case DOUBLE -> spreadDoubles((double[]) out, pageRow, length, destPos, present, slots, slotLevel);
            default -> throw new IllegalStateException("Not a fixed-width numeric type: " + type);
        }
    }

    /// [#spread] where every row takes a slot. The cursor starts past the last value and steps
    /// back at each present row. It never passes the range's last slot, since a spread has a null
    /// among its rows, and a null's row reads the value it points at to mask it, so each row loads
    /// and stores without a choice of index.
    private void spreadFlat(Object out, int pageRow, int length, int destPos, int present) {
        switch (type) {
            case BOOLEAN -> spreadFlatBooleans((boolean[]) out, pageRow, length, destPos, present);
            case INT32 -> spreadFlatInts((int[]) out, pageRow, length, destPos, present);
            case INT64 -> spreadFlatLongs((long[]) out, pageRow, length, destPos, present);
            case FLOAT -> spreadFlatFloats((float[]) out, pageRow, length, destPos, present);
            case DOUBLE -> spreadFlatDoubles((double[]) out, pageRow, length, destPos, present);
            default -> throw new IllegalStateException("Not a fixed-width numeric type: " + type);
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
        int skipped = countNonNull(definitionLevels, maxDefinitionLevel, row, pageRow);
        if (ids != null) {
            ids.skip(skipped);
        }
        nonNull += skipped;
        row = pageRow;
    }

    /// Writes the `length` values from the cursor's non-null position, every one present.
    private void copyDense(Object out, int destPos, int length) {
        int src = nonNull;
        if (ids != null) {
            copyIds(out, destPos, length);
            return;
        }
        if (alpLimit > 0) {
            copyAlp(out, destPos, src, length);
            return;
        }
        if (deltaLimit > 0) {
            DeltaBinaryPackedDecoder decoder = deltaAt(src);
            if (type == PhysicalType.INT64) {
                decoder.readLongs((long[]) out, destPos, length);
            }
            else {
                decoder.readInts((int[]) out, destPos, length);
            }
            deltaPos += length;
            return;
        }
        if (stride > 0) {
            copySplit(out, destPos, src, length);
            return;
        }
        if (type == PhysicalType.BOOLEAN) {
            copyBooleans((boolean[]) out, destPos, src, length);
            return;
        }
        switch (type) {
            case INT32 -> plainBytes(src * 4, length * 4).asIntBuffer().get((int[]) out, destPos, length);
            case INT64 -> plainBytes(src * 8, length * 8).asLongBuffer().get((long[]) out, destPos, length);
            case FLOAT -> plainBytes(src * 4, length * 4).asFloatBuffer().get((float[]) out, destPos, length);
            case DOUBLE -> plainBytes(src * 8, length * 8).asDoubleBuffer().get((double[]) out, destPos, length);
            default -> throw new IllegalStateException("Not a fixed-width numeric type: " + type);
        }
    }

    /// Writes the next `length` ids' values, every one present: a run of one id as its value
    /// repeated, any other ids decoded a chunk at a time and gathered from the dictionary's values.
    private void copyIds(Object out, int destPos, int length) {
        while (length > 0) {
            int n = ids.take(length);
            if (ids.run()) {
                fill(out, destPos, n, ids.id());
            }
            else {
                gather(ids.chunk(), ids.from(), n, out, destPos);
            }
            destPos += n;
            length -= n;
        }
    }

    /// Writes the value of `id` to `out` `n` times from `destPos`.
    private void fill(Object out, int destPos, int n, int id) {
        int to = destPos + n;
        switch (type) {
            case BOOLEAN -> Arrays.fill((boolean[]) out, destPos, to, ((boolean[]) dictionaryValues)[id]);
            case INT32 -> Arrays.fill((int[]) out, destPos, to, ((int[]) dictionaryValues)[id]);
            case INT64 -> Arrays.fill((long[]) out, destPos, to, ((long[]) dictionaryValues)[id]);
            case FLOAT -> Arrays.fill((float[]) out, destPos, to, ((float[]) dictionaryValues)[id]);
            case DOUBLE -> Arrays.fill((double[]) out, destPos, to, ((double[]) dictionaryValues)[id]);
            default -> throw new IllegalStateException("Not a fixed-width numeric type: " + type);
        }
    }

    /// Writes the values of ids `[from, from + n)` of `chunk` to `out` from `destPos`.
    private void gather(int[] chunk, int from, int n, Object out, int destPos) {
        switch (type) {
            case BOOLEAN -> {
                boolean[] dest = (boolean[]) out;
                boolean[] dict = (boolean[]) dictionaryValues;
                for (int i = 0; i < n; i++) {
                    dest[destPos + i] = dict[chunk[from + i]];
                }
            }
            case INT32 -> {
                int[] dest = (int[]) out;
                int[] dict = (int[]) dictionaryValues;
                for (int i = 0; i < n; i++) {
                    dest[destPos + i] = dict[chunk[from + i]];
                }
            }
            case INT64 -> {
                long[] dest = (long[]) out;
                long[] dict = (long[]) dictionaryValues;
                for (int i = 0; i < n; i++) {
                    dest[destPos + i] = dict[chunk[from + i]];
                }
            }
            case FLOAT -> {
                float[] dest = (float[]) out;
                float[] dict = (float[]) dictionaryValues;
                for (int i = 0; i < n; i++) {
                    dest[destPos + i] = dict[chunk[from + i]];
                }
            }
            case DOUBLE -> {
                double[] dest = (double[]) out;
                double[] dict = (double[]) dictionaryValues;
                for (int i = 0; i < n; i++) {
                    dest[destPos + i] = dict[chunk[from + i]];
                }
            }
            default -> throw new IllegalStateException("Not a fixed-width numeric type: " + type);
        }
    }

    /// The `length` bytes of the `PLAIN` values from byte `offset`, little-endian, for a bulk copy.
    private ByteBuffer plainBytes(int offset, int length) {
        ByteBuffer bytes = plainValues != null
                ? plainValues.slice(offset, length)
                : ByteBuffer.wrap(plain, plainOffset + offset, length);
        return bytes.order(ByteOrder.LITTLE_ENDIAN);
    }

    /// This cursor's delta decoder, positioned at non-null value `src`.
    private DeltaBinaryPackedDecoder deltaAt(int src) {
        if (delta == null) {
            delta = new DeltaBinaryPackedDecoder(plain, plainOffset, deltaLimit);
        }
        if (src < deltaPos) {
            throw new IllegalStateException("Delta values read out of order: value " + src + " after " + deltaPos);
        }
        delta.skip(src - deltaPos);
        deltaPos = src;
        return delta;
    }

    /// Writes the non-null values `[src, src + length)` of an `ALP` page from the vectors that hold
    /// them, each decoded once into this cursor's vector buffer.
    private void copyAlp(Object out, int destPos, int src, int length) {
        int vectorSize = alpDecoder().vectorSize();
        while (length > 0) {
            int vector = src >>> alpLogVectorSize;
            bufferAlpVector(vector);
            int at = src - (vector << alpLogVectorSize);
            int n = Math.min(length, vectorSize - at);
            System.arraycopy(alpDoubles != null ? alpDoubles : alpFloats, at, out, destPos, n);
            src += n;
            destPos += n;
            length -= n;
        }
    }

    /// This cursor's `ALP` decoder, made with its vector buffer on first use.
    private AlpDecoder alpDecoder() {
        if (alp == null) {
            alp = new AlpDecoder(plain, plainOffset, alpLimit, pageNonNull, type);
            alpLogVectorSize = Integer.numberOfTrailingZeros(alp.vectorSize());
            if (type == PhysicalType.DOUBLE) {
                alpDoubles = new double[alp.vectorSize()];
            }
            else {
                alpFloats = new float[alp.vectorSize()];
            }
        }
        return alp;
    }

    /// Decodes `vector` into this cursor's vector buffer unless it is the vector already there.
    private void bufferAlpVector(int vector) {
        if (vector != alpVector) {
            alp.decodeVector(vector, alpFloats, alpDoubles);
            alpVector = vector;
        }
    }

    /// Writes the non-null `BYTE_STREAM_SPLIT` values `[src, src + length)` to `out` from
    /// `destPos`, every one present.
    private void copySplit(Object out, int destPos, int src, int length) {
        int at = plainOffset + src;
        switch (type) {
            case INT32 -> ByteStreamSplitDecoder.decodeInts(plain, at, stride, (int[]) out, destPos, length);
            case INT64 -> ByteStreamSplitDecoder.decodeLongs(plain, at, stride, (long[]) out, destPos, length);
            case FLOAT -> ByteStreamSplitDecoder.decodeFloats(plain, at, stride, (float[]) out, destPos, length);
            case DOUBLE -> ByteStreamSplitDecoder.decodeDoubles(plain, at, stride, (double[]) out, destPos, length);
            default -> throw new IllegalStateException("Not a fixed-width numeric type: " + type);
        }
    }

    /// Writes the non-null bit-packed `PLAIN` booleans `[src, src + length)` to `out` from `destPos`.
    private void copyBooleans(boolean[] out, int destPos, int src, int length) {
        for (int i = 0; i < length; i++) {
            int bit = src + i;
            int bits = plainValues != null ? plainValues.get(bit >>> 3) : plain[plainOffset + (bit >>> 3)];
            out[destPos + i] = ((bits >>> (bit & 7)) & 1) != 0;
        }
    }
}
