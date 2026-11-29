/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.decode;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteOrder;
import java.util.function.LongConsumer;

import dev.hardwood.internal.encoding.ByteStreamSplitDecoder;
import dev.hardwood.internal.encoding.DeltaBinaryPackedDecoder;
import dev.hardwood.internal.reader.batch.Dictionary;
import dev.hardwood.internal.reader.batch.PlainBytes;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.reader.ParquetReadException;

/// The values of a decoded flat binary page (`BYTE_ARRAY`, `FIXED_LEN_BYTE_ARRAY`, `INT96`), as
/// its fills read them, and its measure: the bytes of any range of its rows.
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
/// The fill writes the page's rows in page order, so the values are read with one forward cursor,
/// as [FlatPageValues] is; a fill that starts elsewhere reads through a [#cursor()] of its own. The
/// definition levels and byte prefix live in the scratch the page is decoded with, and the bytes
/// in that scratch or the decompressor's buffer, for as long as the page's fills run.
public final class BinaryPageValues {

    private static final VarHandle INT = MethodHandles.byteArrayViewVarHandle(int[].class, ByteOrder.LITTLE_ENDIAN);

    private enum Kind {
        PLAIN,
        IDS
    }

    private final Kind kind;
    /// The page's values, nulls included.
    private final int numValues;
    /// The page's definition levels, `null` when the page has none.
    private final int[] definitionLevels;
    private final int maxDefinitionLevel;
    /// How many of the page's values are non-null.
    private final int pageNonNull;
    /// `bytePrefix[r]` is the bytes of the rows before row `r`; `null` for ids, and for fixed-width
    /// values without nulls, whose bytes are arithmetic.
    private final int[] bytePrefix;
    /// Plain values in place: the decompressed page, where its values start, and their width, `0`
    /// for length-prefixed values.
    private final byte[] data;
    private final int plainOffset;
    private final int width;
    /// Whether each length-prefixed plain value carries its 4-byte length before its bytes;
    /// `false` for the delta encodings, whose lengths are decoded up front.
    private final boolean prefixed;
    /// `BYTE_STREAM_SPLIT` values: the non-null values, which is the distance between two of a
    /// value's bytes; `0` for any other encoding.
    private final int stride;
    /// Ids: one per non-null value, and this cursor's reader of them.
    private final DictionaryIndices indices;
    private final DictionaryIndices.Cursor ids;
    private final Dictionary.ByteArrayDictionary dictionary;

    /// The page row the cursor is at, the non-null values before it, and where the value of the
    /// next non-null row starts in [#data].
    private int row;
    private int nonNull;
    private int dataPos;

    private BinaryPageValues(Kind kind, int numValues, int[] definitionLevels, int maxDefinitionLevel,
                             int pageNonNull, int[] bytePrefix, byte[] data, int plainOffset, int width,
                             boolean prefixed, int stride, DictionaryIndices indices,
                             Dictionary.ByteArrayDictionary dictionary) {
        this.kind = kind;
        this.numValues = numValues;
        this.definitionLevels = definitionLevels;
        this.maxDefinitionLevel = maxDefinitionLevel;
        this.pageNonNull = pageNonNull;
        this.bytePrefix = bytePrefix;
        this.data = data;
        this.plainOffset = plainOffset;
        this.width = width;
        this.prefixed = prefixed;
        this.stride = stride;
        this.indices = indices;
        this.ids = indices == null ? null : indices.cursor();
        this.dictionary = dictionary;
        this.dataPos = plainOffset;
    }

    /// `PLAIN` values of `type` from `offset` in `data`: length-prefixed when `width` is `0`,
    /// `width` bytes each otherwise. Measures them: walks the length prefixes into `scratch`'s
    /// byte prefix.
    ///
    /// @throws ParquetReadException if the value section does not hold exactly the page's values
    public static BinaryPageValues plain(PhysicalType type, int width, int[] definitionLevels, int maxDefinitionLevel,
                                  int numValues, byte[] data, int offset, int limit,
                                  PageDecoder.LevelScratch scratch) {
        int nonNull = FlatPageValues.countNonNull(definitionLevels, maxDefinitionLevel, numValues);
        boolean allPresent = nonNull == numValues;
        int[] prefix = null;
        int end;
        if (width == 0) {
            prefix = scratch.bytePrefix(numValues + 1);
            end = measureLengthPrefixed(definitionLevels, maxDefinitionLevel, numValues, data, offset, limit, prefix);
        }
        else {
            long bytes = (long) nonNull * width;
            if (bytes > limit - offset) {
                throw new ParquetReadException(type == PhysicalType.INT96
                        ? "Unexpected EOF while reading INT96"
                        : "Unexpected EOF while reading fixed-length byte array");
            }
            end = offset + (int) bytes;
            if (!allPresent) {
                prefix = scratch.bytePrefix(numValues + 1);
                prefix[0] = 0;
                for (int r = 0; r < numValues; r++) {
                    prefix[r + 1] = prefix[r] + (definitionLevels[r] == maxDefinitionLevel ? width : 0);
                }
            }
        }
        if (end != limit) {
            throw new ParquetReadException("PLAIN value section does not end with its " + nonNull + " " + type
                    + " values; leftover bytes: " + (limit - end));
        }
        return new BinaryPageValues(Kind.PLAIN, numValues, definitionLevels, maxDefinitionLevel, nonNull, prefix,
                data, offset, width, true, 0, null, null);
    }

    /// `BYTE_STREAM_SPLIT` values `width` bytes wide from `offset` in `data`: byte `b` of the `i`th
    /// non-null value at `offset + b * nonNull + i`.
    ///
    /// @throws ParquetReadException if the value section does not hold exactly the page's values
    public static BinaryPageValues byteStreamSplit(int width, int[] definitionLevels, int maxDefinitionLevel, int numValues,
                                            byte[] data, int offset, int limit, PageDecoder.LevelScratch scratch) {
        int nonNull = FlatPageValues.countNonNull(definitionLevels, maxDefinitionLevel, numValues);
        long bytes = (long) nonNull * width;
        if (bytes != limit - offset) {
            throw new ParquetReadException("BYTE_STREAM_SPLIT value section holds " + (limit - offset)
                    + " bytes, not the " + bytes + " of its " + nonNull + " FIXED_LEN_BYTE_ARRAY values");
        }
        boolean allPresent = nonNull == numValues;
        int[] prefix = null;
        if (!allPresent) {
            prefix = scratch.bytePrefix(numValues + 1);
            prefix[0] = 0;
            for (int r = 0; r < numValues; r++) {
                prefix[r + 1] = prefix[r] + (definitionLevels[r] == maxDefinitionLevel ? width : 0);
            }
        }
        return new BinaryPageValues(Kind.PLAIN, numValues, definitionLevels, maxDefinitionLevel, nonNull, prefix,
                data, offset, width, false, Math.max(1, nonNull), null, null);
    }

    /// `DELTA_LENGTH_BYTE_ARRAY` values from `offset` in `data`: their lengths, delta-encoded, then
    /// their bytes one after another. Decodes the lengths into `scratch`'s byte prefix; the fill
    /// copies the bytes from where they lie.
    ///
    /// @throws ParquetReadException if the value section does not hold exactly the page's values
    static BinaryPageValues deltaLength(int[] definitionLevels, int maxDefinitionLevel, int numValues, byte[] data,
                                        int offset, int limit, PageDecoder.LevelScratch scratch) {
        int nonNull = FlatPageValues.countNonNull(definitionLevels, maxDefinitionLevel, numValues);
        int[] lengths = scratch.lengths(nonNull);
        // The lengths' header is there even when no value is
        DeltaBinaryPackedDecoder lengthDecoder = new DeltaBinaryPackedDecoder(data, offset, limit);
        lengthDecoder.readInts(lengths, 0, nonNull);
        int bytesStart = lengthDecoder.getPos();
        int[] prefix = prefixOf(definitionLevels, maxDefinitionLevel, numValues, lengths, scratch);
        long expected = prefix[numValues];
        if (expected != limit - bytesStart) {
            throw new ParquetReadException("DELTA_LENGTH_BYTE_ARRAY value section holds " + (limit - bytesStart)
                    + " value bytes, not the " + expected + " its lengths give");
        }
        return new BinaryPageValues(Kind.PLAIN, numValues, definitionLevels, maxDefinitionLevel, nonNull,
                prefix, data, bytesStart, 0, false, 0, null, null);
    }

    /// `DELTA_BYTE_ARRAY` values from `offset` in `data`: prefix lengths, then suffixes encoded as
    /// `DELTA_LENGTH_BYTE_ARRAY`. A value is the first prefix-length bytes of the value before it
    /// and its suffix, so the values exist nowhere whole: they are reconstructed one after another
    /// into `scratch`'s value buffer, each prefix copied from the previous value there, and the
    /// fill copies them from it.
    ///
    /// @param width the width of a `FIXED_LEN_BYTE_ARRAY` column's values, which every value must
    ///        have; `0` for a `BYTE_ARRAY` column
    /// @param chargeValues told the bytes the values take once reconstructed, before they are
    ///        allocated
    ///
    /// @throws ParquetReadException if the value section is malformed
    static BinaryPageValues deltaByteArray(int width, int[] definitionLevels, int maxDefinitionLevel, int numValues,
                                           byte[] data, int offset, int limit, PageDecoder.LevelScratch scratch,
                                           LongConsumer chargeValues) {
        int nonNull = FlatPageValues.countNonNull(definitionLevels, maxDefinitionLevel, numValues);
        int[] prefixLengths = scratch.prefixLengths(nonNull);
        int[] suffixLengths = scratch.lengths(nonNull);
        // Both lengths' headers are there even when no value is
        DeltaBinaryPackedDecoder prefixDecoder = new DeltaBinaryPackedDecoder(data, offset, limit);
        prefixDecoder.readInts(prefixLengths, 0, nonNull);
        DeltaBinaryPackedDecoder suffixDecoder = new DeltaBinaryPackedDecoder(data, prefixDecoder.getPos(), limit);
        suffixDecoder.readInts(suffixLengths, 0, nonNull);
        int suffixStart = suffixDecoder.getPos();
        long total = checkDeltaByteArrayLengths(width, prefixLengths, suffixLengths, nonNull, limit - suffixStart);
        chargeValues.accept(total);
        byte[] values = scratch.valueBytes((int) total);
        int suffixPos = suffixStart;
        int pos = 0;
        int previousStart = 0;
        for (int i = 0; i < nonNull; i++) {
            int prefixLength = prefixLengths[i];
            int suffixLength = suffixLengths[i];
            System.arraycopy(values, previousStart, values, pos, prefixLength);
            System.arraycopy(data, suffixPos, values, pos + prefixLength, suffixLength);
            suffixPos += suffixLength;
            previousStart = pos;
            pos += prefixLength + suffixLength;
            suffixLengths[i] = prefixLength + suffixLength;
        }
        int[] prefix = prefixOf(definitionLevels, maxDefinitionLevel, numValues, suffixLengths, scratch);
        return new BinaryPageValues(Kind.PLAIN, numValues, definitionLevels, maxDefinitionLevel, nonNull,
                prefix, values, 0, 0, false, 0, null, null);
    }

    /// Checks a `DELTA_BYTE_ARRAY` page's lengths before its values are charged and allocated:
    /// each prefix within the value before it, the suffixes exactly the bytes left, each value of
    /// a fixed-length column of its width.
    ///
    /// @return the bytes the values take once reconstructed, at most what one array holds
    private static long checkDeltaByteArrayLengths(int width, int[] prefixLengths, int[] suffixLengths, int nonNull,
                                                   int suffixBytes) {
        long total = 0;
        int remaining = suffixBytes;
        int previousLength = 0;
        for (int i = 0; i < nonNull; i++) {
            int prefixLength = prefixLengths[i];
            int suffixLength = suffixLengths[i];
            if (prefixLength < 0 || suffixLength < 0) {
                throw new ParquetReadException("Invalid DELTA_BYTE_ARRAY length: prefix " + prefixLength
                        + ", suffix " + suffixLength);
            }
            if (prefixLength > previousLength) {
                throw new ParquetReadException("DELTA_BYTE_ARRAY value " + i + " takes a prefix of " + prefixLength
                        + " bytes from a previous value of " + previousLength);
            }
            if (suffixLength > remaining) {
                throw new ParquetReadException("Unexpected EOF reading byte array: expected " + suffixLength
                        + ", got " + remaining);
            }
            remaining -= suffixLength;
            // At most the bytes of the suffixes so far, so within an int
            previousLength = prefixLength + suffixLength;
            if (width > 0 && previousLength != width) {
                throw new ParquetReadException("DELTA_BYTE_ARRAY value " + i + " is " + previousLength
                        + " bytes long, not the " + width + " of its FIXED_LEN_BYTE_ARRAY column");
            }
            total += previousLength;
        }
        if (remaining != 0) {
            throw new ParquetReadException("DELTA_BYTE_ARRAY value section does not end with its " + nonNull
                    + " values; leftover bytes: " + remaining);
        }
        if (total > Integer.MAX_VALUE) {
            throw new ParquetReadException("DELTA_BYTE_ARRAY values of a page take " + total
                    + " bytes, more than one array holds");
        }
        return total;
    }

    /// The byte prefix of a page's rows from the lengths of its non-null values, into `scratch`.
    ///
    /// @throws ParquetReadException if a length is negative or the lengths sum past what one
    ///         array holds
    private static int[] prefixOf(int[] definitionLevels, int maxDefinitionLevel, int numValues, int[] lengths,
                                  PageDecoder.LevelScratch scratch) {
        int[] prefix = scratch.bytePrefix(numValues + 1);
        long sum = 0;
        int value = 0;
        prefix[0] = 0;
        for (int r = 0; r < numValues; r++) {
            if (definitionLevels == null || definitionLevels[r] == maxDefinitionLevel) {
                int length = lengths[value++];
                if (length < 0) {
                    throw new ParquetReadException("Invalid BYTE_ARRAY length: " + length);
                }
                sum += length;
                if (sum > Integer.MAX_VALUE) {
                    throw new ParquetReadException("BYTE_ARRAY values of a page take more than one array holds: "
                            + "the first " + value + " take " + sum + " bytes");
                }
            }
            prefix[r + 1] = (int) sum;
        }
        return prefix;
    }

    /// Walks the length prefixes of the page's non-null values into `prefix`.
    ///
    /// @return where the last value ends
    private static int measureLengthPrefixed(int[] definitionLevels, int maxDefinitionLevel, int numValues,
                                             byte[] data, int offset, int limit, int[] prefix) {
        int pos = offset;
        long sum = 0;
        prefix[0] = 0;
        for (int r = 0; r < numValues; r++) {
            if (definitionLevels == null || definitionLevels[r] == maxDefinitionLevel) {
                if (pos > limit - 4) {
                    throw new ParquetReadException("Unexpected EOF while reading BYTE_ARRAY length");
                }
                int length = (int) INT.get(data, pos);
                pos += 4;
                if (length < 0) {
                    throw new ParquetReadException("Invalid BYTE_ARRAY length: " + length);
                }
                if (length > limit - pos) {
                    throw new ParquetReadException("Unexpected EOF while reading BYTE_ARRAY data");
                }
                pos += length;
                sum += length;
            }
            prefix[r + 1] = Math.toIntExact(sum);
        }
        return pos;
    }

    /// Dictionary ids in the value section `[offset, limit)` of `data`, one per non-null value. The
    /// ids are checked against the dictionary as a fill decodes them.
    ///
    /// @throws ParquetReadException if the section's bit width is missing or above `32`
    static BinaryPageValues ids(int[] definitionLevels, int maxDefinitionLevel, int numValues, byte[] data,
                                int offset, int limit, Dictionary.ByteArrayDictionary dictionary) {
        int idCount = FlatPageValues.countNonNull(definitionLevels, maxDefinitionLevel, numValues);
        DictionaryIndices indices = DictionaryIndices.ofDictionaryPage(data, offset, limit, idCount,
                dictionary.size());
        return new BinaryPageValues(Kind.IDS, numValues, definitionLevels, maxDefinitionLevel, idCount,
                null, null, 0, 0, false, 0, indices, dictionary);
    }

    /// A reader of the same values with a cursor of its own at the page's first row, so that two
    /// fills can read one page at once.
    public BinaryPageValues cursor() {
        return new BinaryPageValues(kind, numValues, definitionLevels, maxDefinitionLevel, pageNonNull, bytePrefix,
                data, plainOffset, width, prefixed, stride, indices, dictionary);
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

    /// Whether the page holds no null.
    public boolean allPresent() {
        return pageNonNull == numValues;
    }

    /// The dictionary the page's ids refer to, `null` for plain values.
    public Dictionary.ByteArrayDictionary dictionary() {
        return dictionary;
    }

    /// The bytes of page rows `[from, to)`: `0` for ids.
    public int bytes(int from, int to) {
        if (dictionary != null) {
            return 0;
        }
        if (bytePrefix == null) {
            return (to - from) * width;
        }
        return bytePrefix[to] - bytePrefix[from];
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
    /// is below `slotLevel` takes no value slot.
    ///
    /// @return the value slots written
    public int copyPlain(int pageRow, int length, int[] starts, int[] ends, int[] bufferIds, int destPos,
                  PlainBytes dest, int slotLevel) {
        skipTo(pageRow);
        if (width > 0) {
            return copyFixed(pageRow, length, starts, ends, bufferIds, destPos, dest, slotLevel);
        }
        int value = destPos;
        int prefixLength = prefixed ? 4 : 0;
        for (int i = 0; i < length; i++) {
            int r = pageRow + i;
            if (definitionLevels == null || definitionLevels[r] == maxDefinitionLevel) {
                int valueLength = bytePrefix[r + 1] - bytePrefix[r];
                byte[] chunk = dest.room(valueLength);
                int pos = dest.position();
                System.arraycopy(data, dataPos + prefixLength, chunk, pos, valueLength);
                view(starts, ends, bufferIds, value++, dest.id(), pos, valueLength);
                dest.advance(valueLength);
                dataPos += prefixLength + valueLength;
                nonNull++;
            }
            else if (definitionLevels[r] >= slotLevel) {
                view(starts, ends, bufferIds, value++, 0, 0, 0);
            }
        }
        row = pageRow + length;
        return value - destPos;
    }

    /// Writes page rows `[pageRow, pageRow + length)` of a page of fixed-width values as
    /// [#copyPlain(int, int, int[], int[], int[], int, PlainBytes, int)] does: the present rows'
    /// values in one go, their views to the start of the rows' slots, then each view moved to its
    /// own slot, last first.
    ///
    /// @return the value slots written
    private int copyFixed(int pageRow, int length, int[] starts, int[] ends, int[] bufferIds, int destPos,
                          PlainBytes dest, int slotLevel) {
        int present = length;
        int slots = length;
        if (definitionLevels != null) {
            present = pageRow + length == numValues
                    ? pageNonNull - nonNull
                    : FlatPageValues.countNonNull(definitionLevels, maxDefinitionLevel, pageRow, pageRow + length);
            slots = slotLevel == 0 ? length : FlatPageValues.countSlots(definitionLevels, pageRow, pageRow + length, slotLevel);
        }
        if (stride > 0) {
            copySplit(present, starts, ends, bufferIds, destPos, dest);
        }
        else {
            copyFixedPlain(present, starts, ends, bufferIds, destPos, dest);
        }
        if (present < slots) {
            spreadViews(starts, ends, bufferIds, pageRow, length, destPos, present, slots, slotLevel);
        }
        row = pageRow + length;
        return slots;
    }

    /// Moves the `present` views at the start of the rows' slots, `[destPos, destPos + slots)`, to
    /// their rows' slots, last first, and writes an empty view into buffer `0` to each null's slot,
    /// as `FlatPageValues` spreads its values: a slot is never before its view, and a row without a
    /// slot stores a slot of the range back onto itself, so the loop has no branch and no store
    /// leaves the range.
    private void spreadViews(int[] starts, int[] ends, int[] bufferIds, int pageRow, int length, int destPos,
                             int present, int slots, int slotLevel) {
        if (slotLevel == 0) {
            spreadFlatViews(starts, ends, bufferIds, pageRow, length, destPos, present);
            return;
        }
        int[] levels = definitionLevels;
        int maxLevel = maxDefinitionLevel;
        int last = destPos + slots - 1;
        int src = destPos + present;
        int dest = destPos + slots;
        for (int r = pageRow + length - 1; r >= pageRow; r--) {
            int level = levels[r];
            int isPresent = FlatPageValues.equal(level, maxLevel);
            int hasSlot = FlatPageValues.atLeast(level, slotLevel);
            src -= isPresent;
            dest -= hasSlot;
            int to = Math.min(dest, last);
            int from = FlatPageValues.select(isPresent, src, to);
            int keep = (hasSlot & ~isPresent) - 1;
            bufferIds[to] = bufferIds[from] & keep;
            starts[to] = starts[from] & keep;
            ends[to] = ends[from] & keep;
        }
    }

    /// [#spreadViews] where every row takes a slot, as `FlatPageValues` spreads such rows: row `r`'s
    /// slot is `destPos + r - pageRow`, and each row stores the view at the cursor, masked to an
    /// empty one for a null.
    private void spreadFlatViews(int[] starts, int[] ends, int[] bufferIds, int pageRow, int length, int destPos,
                                 int present) {
        int[] levels = definitionLevels;
        int maxLevel = maxDefinitionLevel;
        int src = destPos + present;
        int shift = destPos - pageRow;
        for (int r = pageRow + length - 1; r >= pageRow; r--) {
            int mask = FlatPageValues.equalMask(levels[r], maxLevel);
            src += mask;
            int to = r + shift;
            bufferIds[to] = bufferIds[src] & mask;
            starts[to] = starts[src] & mask;
            ends[to] = ends[src] & mask;
        }
    }

    /// Writes the next `length` `PLAIN` fixed-width values, every one present, as values from
    /// `destPos`: as many as the chunk has room for at a time, then their views.
    private void copyFixedPlain(int length, int[] starts, int[] ends, int[] bufferIds, int destPos, PlainBytes dest) {
        int i = 0;
        while (i < length) {
            byte[] chunk = dest.room(width);
            int pos = dest.position();
            int n = Math.min(length - i, dest.free() / width);
            System.arraycopy(data, dataPos, chunk, pos, n * width);
            int id = dest.id();
            for (int v = 0; v < n; v++) {
                view(starts, ends, bufferIds, destPos + i + v, id, pos + v * width, width);
            }
            dest.advance(n * width);
            dataPos += n * width;
            i += n;
        }
        nonNull += length;
    }

    /// Writes the next `length` `BYTE_STREAM_SPLIT` values, every one present, as values from
    /// `destPos`: as many as the chunk has room for at a time, put together stream by stream, each
    /// stream's bytes read in order and written a value's width apart, then their views.
    private void copySplit(int length, int[] starts, int[] ends, int[] bufferIds, int destPos, PlainBytes dest) {
        int i = 0;
        while (i < length) {
            byte[] chunk = dest.room(width);
            int pos = dest.position();
            int n = Math.min(length - i, dest.free() / width);
            ByteStreamSplitDecoder.decodeFixed(data, plainOffset + nonNull, stride, width, n, chunk, pos);
            int id = dest.id();
            for (int v = 0; v < n; v++) {
                view(starts, ends, bufferIds, destPos + i + v, id, pos + v * width, width);
            }
            dest.advance(n * width);
            nonNull += n;
            i += n;
        }
    }

    private static void view(int[] starts, int[] ends, int[] bufferIds, int value, int id, int start, int length) {
        bufferIds[value] = id;
        starts[value] = start;
        ends[value] = start + length;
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
            ids.read(dictIndices, destPos, length);
            nonNull += length;
            row = pageRow + length;
            return length;
        }
        int present = 0;
        int slots = 0;
        for (int r = pageRow; r < pageRow + length; r++) {
            int level = definitionLevels[r];
            present += level == maxDefinitionLevel ? 1 : 0;
            slots += level >= slotLevel ? 1 : 0;
        }
        // The present rows' ids are decoded in one go to the start of the range, then moved back to
        // their slots, last first: a slot is never before its id, so no id is overwritten unread
        ids.read(dictIndices, destPos, present);
        int id = destPos + present;
        int dest = destPos + slots;
        for (int r = pageRow + length - 1; r >= pageRow; r--) {
            int level = definitionLevels[r];
            if (level == maxDefinitionLevel) {
                dictIndices[--dest] = dictIndices[--id];
            }
            else if (level >= slotLevel) {
                dictIndices[--dest] = -1;
                if (starts != null) {
                    view(starts, ends, bufferIds, dest, 0, 0, 0);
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
        int skipped = FlatPageValues.countNonNull(definitionLevels, maxDefinitionLevel, row, pageRow);
        if (kind == Kind.PLAIN) {
            dataPos += width == 0
                    ? (prefixed ? 4 * skipped : 0) + bytePrefix[pageRow] - bytePrefix[row]
                    : width * skipped;
        }
        else {
            ids.skip(skipped);
        }
        nonNull += skipped;
        row = pageRow;
    }
}
