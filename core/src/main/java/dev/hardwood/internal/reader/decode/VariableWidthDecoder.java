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

import dev.hardwood.internal.encoding.DeltaBinaryPackedDecoder;
import dev.hardwood.internal.reader.batch.PlainBytes;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.reader.ParquetReadException;

/// Values of varying length, one after another in an array: `PLAIN` `BYTE_ARRAY` values, each
/// behind its 4-byte length, or the values of the delta encodings (`DELTA_LENGTH_BYTE_ARRAY` values
/// where they lie in the page, `DELTA_BYTE_ARRAY` values reconstructed into the page's scratch).
///
/// A factory measures the page in the pass that checks its lengths: the byte prefix of the page's
/// rows, which lives in the page's scratch, from which [#bytes] answers and a run of rows is
/// passed over in one step. A value is read with its length: the 4 bytes before it for `PLAIN`,
/// the decoded lengths for the delta encodings.
public final class VariableWidthDecoder implements BinaryDecoder {

    private static final VarHandle INT = MethodHandles.byteArrayViewVarHandle(int[].class, ByteOrder.LITTLE_ENDIAN);
    private static final VarHandle LONG = MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.LITTLE_ENDIAN);

    /// The longest `DELTA_BYTE_ARRAY` value [#reconstructInWords] builds, two words.
    private static final int WORDS_BYTES = 2 * Long.BYTES;

    private final byte[] data;
    /// Where the first value starts in `data`.
    private final int offset;
    /// The length of each value, `null` for `PLAIN` values, each of which carries its own before
    /// its bytes.
    private final int[] lengths;
    /// `bytePrefix[r]` is the bytes of the page's rows before row `r`.
    private final int[] bytePrefix;
    /// Where the next value, or its length, starts in `data`, and the values passed so far.
    private int pos;
    private int value;

    private VariableWidthDecoder(byte[] data, int offset, int[] lengths, int[] bytePrefix) {
        this.data = data;
        this.offset = offset;
        this.lengths = lengths;
        this.bytePrefix = bytePrefix;
        this.pos = offset;
    }

    /// `PLAIN` values of `type` (`BYTE_ARRAY`) in `[offset, limit)` of `data`, each behind its
    /// 4-byte length, one per row of the page's `numValues` whose definition level is
    /// `maxDefinitionLevel`. Walks the lengths once, checking each against the section.
    ///
    /// @param definitionLevels the page's definition levels, `null` when every value is present
    /// @throws ParquetReadException if the value section does not hold exactly the page's values
    public static VariableWidthDecoder plain(PhysicalType type, int[] definitionLevels, int maxDefinitionLevel,
                                             int numValues, int nonNull, byte[] data, int offset, int limit,
                                             PageDecoder.LevelScratch scratch) {
        int[] bytePrefix = scratch.bytePrefix(numValues + 1);
        int end = measureLengthPrefixed(definitionLevels, maxDefinitionLevel, numValues, data, offset, limit,
                bytePrefix);
        if (end != limit) {
            throw new ParquetReadException("PLAIN value section does not end with its " + nonNull + " " + type
                    + " values; leftover bytes: " + (limit - end));
        }
        return new VariableWidthDecoder(data, offset, null, bytePrefix);
    }

    /// `DELTA_LENGTH_BYTE_ARRAY` values from `offset` in `data`: their lengths, delta-encoded, then
    /// their bytes one after another, read where they lie.
    ///
    /// @throws ParquetReadException if the value section does not hold exactly the page's values
    public static VariableWidthDecoder deltaLength(int[] definitionLevels, int maxDefinitionLevel, int numValues,
                                                   int nonNull, byte[] data, int offset, int limit,
                                                   PageDecoder.LevelScratch scratch) {
        int[] lengths = scratch.lengths(nonNull);
        // The lengths' header is there even when no value is
        DeltaBinaryPackedDecoder lengthDecoder = new DeltaBinaryPackedDecoder(data, offset, limit);
        lengthDecoder.readInts(lengths, 0, nonNull);
        int bytesStart = lengthDecoder.getPos();
        int[] bytePrefix = prefixOf(definitionLevels, maxDefinitionLevel, numValues, lengths, scratch);
        long expected = bytePrefix[numValues];
        if (expected != limit - bytesStart) {
            throw new ParquetReadException("DELTA_LENGTH_BYTE_ARRAY value section holds " + (limit - bytesStart)
                    + " value bytes, not the " + expected + " its lengths give");
        }
        return new VariableWidthDecoder(data, bytesStart, lengths, bytePrefix);
    }

    /// `DELTA_BYTE_ARRAY` values from `offset` in `data`: prefix lengths, then suffixes encoded as
    /// `DELTA_LENGTH_BYTE_ARRAY`. A value is the first prefix-length bytes of the value before it
    /// and its suffix, so the values exist nowhere whole: they are reconstructed one after another
    /// into `scratch`'s value buffer and read from it.
    ///
    /// @param width the width of a `FIXED_LEN_BYTE_ARRAY` column's values, which every value must
    ///        have; `0` for a `BYTE_ARRAY` column
    /// @param chargeValues told the bytes the values take once reconstructed, before they are
    ///        allocated
    ///
    /// @throws ParquetReadException if the value section is malformed
    public static VariableWidthDecoder deltaByteArray(int width, int[] definitionLevels, int maxDefinitionLevel,
                                                      int numValues, int nonNull, byte[] data, int offset, int limit,
                                                      PageDecoder.LevelScratch scratch, LongConsumer chargeValues) {
        byte[] values = reconstructDeltaByteArray(width, nonNull, data, offset, limit, scratch, chargeValues);
        // the reconstruction left the values' lengths there
        int[] lengths = scratch.lengths(nonNull);
        int[] bytePrefix = prefixOf(definitionLevels, maxDefinitionLevel, numValues, lengths, scratch);
        return new VariableWidthDecoder(values, 0, lengths, bytePrefix);
    }

    /// Reconstructs the `nonNull` `DELTA_BYTE_ARRAY` values from `offset` in `data` one after
    /// another into `scratch`'s value buffer, which it returns, and leaves each value's length in
    /// `scratch`'s lengths.
    ///
    /// @param width the width of a `FIXED_LEN_BYTE_ARRAY` column's values, which every value must
    ///        have; `0` for a `BYTE_ARRAY` column
    /// @param chargeValues told the bytes the values take once reconstructed, before they are
    ///        allocated
    ///
    /// @throws ParquetReadException if the value section is malformed
    static byte[] reconstructDeltaByteArray(int width, int nonNull, byte[] data, int offset, int limit,
                                            PageDecoder.LevelScratch scratch, LongConsumer chargeValues) {
        int[] prefixLengths = scratch.prefixLengths(nonNull);
        int[] suffixLengths = scratch.lengths(nonNull);
        // Both lengths' headers are there even when no value is
        DeltaBinaryPackedDecoder prefixDecoder = new DeltaBinaryPackedDecoder(data, offset, limit);
        prefixDecoder.readInts(prefixLengths, 0, nonNull);
        DeltaBinaryPackedDecoder suffixDecoder = new DeltaBinaryPackedDecoder(data, prefixDecoder.getPos(), limit);
        suffixDecoder.readInts(suffixLengths, 0, nonNull);
        int suffixStart = suffixDecoder.getPos();
        ValueSizes sizes = checkDeltaByteArrayLengths(width, prefixLengths, suffixLengths, nonNull,
                limit - suffixStart);
        chargeValues.accept(sizes.total());
        byte[] values = scratch.valueBytes((int) sizes.total());
        Position start = sizes.longest() <= WORDS_BYTES
                ? reconstructInWords(prefixLengths, suffixLengths, nonNull, data, suffixStart, values)
                : new Position(0, suffixStart, 0);
        // Copies the values left. In a method of its own, C2 compiles this loop to a slower one
        int suffixPos = start.suffixPos();
        int pos = start.pos();
        int previousStart = start.value() == 0 ? 0 : pos - suffixLengths[start.value() - 1];
        for (int i = start.value(); i < nonNull; i++) {
            int prefixLength = prefixLengths[i];
            int suffixLength = suffixLengths[i];
            System.arraycopy(values, previousStart, values, pos, prefixLength);
            System.arraycopy(data, suffixPos, values, pos + prefixLength, suffixLength);
            suffixPos += suffixLength;
            previousStart = pos;
            pos += prefixLength + suffixLength;
            suffixLengths[i] = prefixLength + suffixLength;
        }
        return values;
    }

    /// Reconstructs a page's values, none longer than [#WORDS_BYTES], as two words each and replaces
    /// each suffix length by its value's length.
    ///
    /// The previous value's words stay in locals, and a value's prefix is taken from them: reading it
    /// back from `values` would wait for the store that has just written it. The suffix is read from
    /// `prefixLength` bytes before its start in the page, which puts each byte at its place in the
    /// value, so one mask joins the two and no branch depends on the prefix length. That position is
    /// never before the value section, because a prefix is no longer than the suffixes already
    /// passed.
    ///
    /// Both words are read and written whatever a value's length. The bytes past its end are never
    /// used: the next prefix stops short of them, and later values overwrite them.
    ///
    /// The loop has no path for a longer value: it would add work to every short one, and x86 copies
    /// longer values faster than it builds them.
    ///
    /// @return where it stopped: at the first value whose words would run past the end of either
    ///         array, or after the last value
    private static Position reconstructInWords(int[] prefixLengths, int[] suffixLengths, int nonNull, byte[] data,
                                           int suffixStart, byte[] values) {
        int lastRead = data.length - WORDS_BYTES;
        int lastWrite = values.length - WORDS_BYTES;
        int suffixPos = suffixStart;
        int pos = 0;
        long word0 = 0;
        long word1 = 0;
        for (int i = 0; i < nonNull; i++) {
            int prefixLength = prefixLengths[i];
            int length = prefixLength + suffixLengths[i];
            int aligned = suffixPos - prefixLength;
            if (pos > lastWrite || aligned > lastRead) {
                return new Position(i, suffixPos, pos);
            }
            word0 = join(word0, (long) LONG.get(data, aligned), Math.min(prefixLength, Long.BYTES));
            word1 = join(word1, (long) LONG.get(data, aligned + 8), Math.max(prefixLength - Long.BYTES, 0));
            LONG.set(values, pos, word0);
            LONG.set(values, pos + 8, word1);
            suffixPos = aligned + length;
            pos += length;
            suffixLengths[i] = length;
        }
        return new Position(nonNull, suffixPos, pos);
    }

    /// The next value to reconstruct, where its suffix starts in the page and where it goes.
    private record Position(int value, int suffixPos, int pos) {
    }

    /// The first `prefixBytes` bytes of `previous`, zero to eight, and the rest of `page`, both
    /// little-endian words.
    private static long join(long previous, long page, int prefixBytes) {
        // Half the shift at a time: a shift by all 64 bits at once would leave the word as it was
        int halfShift = prefixBytes * (Byte.SIZE / 2);
        return previous ^ ((previous ^ page) & (-1L << halfShift << halfShift));
    }

    /// Checks a `DELTA_BYTE_ARRAY` page's lengths before its values are charged and allocated:
    /// each prefix within the value before it, the suffixes exactly the bytes left, each value of
    /// a fixed-length column of its width.
    ///
    /// @return the sizes of the values once reconstructed, in all at most what one array holds
    private static ValueSizes checkDeltaByteArrayLengths(int width, int[] prefixLengths, int[] suffixLengths,
                                                         int nonNull, int suffixBytes) {
        long total = 0;
        int longest = 0;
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
            longest = Math.max(longest, previousLength);
        }
        if (remaining != 0) {
            throw new ParquetReadException("DELTA_BYTE_ARRAY value section does not end with its " + nonNull
                    + " values; leftover bytes: " + remaining);
        }
        if (total > Integer.MAX_VALUE) {
            throw new ParquetReadException("DELTA_BYTE_ARRAY values of a page take " + total
                    + " bytes, more than one array holds");
        }
        return new ValueSizes(total, longest);
    }

    /// The bytes a page's values take in all, and those of its longest value.
    private record ValueSizes(long total, int longest) {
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

    @Override
    public void readBytes(int n, int[] starts, int[] ends, int[] bufferIds, int destPos, PlainBytes dest) {
        for (int i = 0; i < n; i++) {
            int length;
            if (lengths == null) {
                length = (int) INT.get(data, pos);
                pos += Integer.BYTES;
            }
            else {
                length = lengths[value];
            }
            value++;
            byte[] chunk = dest.room(length);
            int at = dest.position();
            System.arraycopy(data, pos, chunk, at, length);
            BinaryDecoder.view(starts, ends, bufferIds, destPos + i, dest.id(), at, length);
            dest.advance(length);
            pos += length;
        }
    }

    /// Passes over the `values` values of page rows `[fromRow, toRow)` in one step, by their
    /// rows' bytes and, for `PLAIN`, a length prefix each.
    @Override
    public void skip(int values, int fromRow, int toRow) {
        pos += bytePrefix[toRow] - bytePrefix[fromRow] + (lengths == null ? Integer.BYTES * values : 0);
        value += values;
    }

    @Override
    public int bytes(int from, int to) {
        return bytePrefix[to] - bytePrefix[from];
    }

    @Override
    public VariableWidthDecoder copy() {
        return new VariableWidthDecoder(data, offset, lengths, bytePrefix);
    }
}
