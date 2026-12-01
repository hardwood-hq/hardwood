/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.decode;

import dev.hardwood.internal.encoding.ByteStreamSplitDecoder;
import dev.hardwood.internal.reader.batch.PlainBytes;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.reader.ParquetReadException;

/// Values of a `FIXED_LEN_BYTE_ARRAY` or `INT96` column, `width` bytes each, read where they lie in
/// the page: `PLAIN`, one after another, or `BYTE_STREAM_SPLIT`, byte `b` of value `i` at
/// `offset + b * stride + i`, `stride` being the values the streams hold.
public final class FixedWidthBinaryDecoder implements BinaryDecoder {

    private final byte[] data;
    private final int offset;
    private final int width;
    /// The distance between two of a value's bytes for `BYTE_STREAM_SPLIT`; `0` for `PLAIN`.
    private final int stride;
    /// `bytePrefix[r]` is the bytes of the page's rows before row `r`; `null` for a page without
    /// nulls, whose bytes are arithmetic.
    private final int[] bytePrefix;
    /// The values read or passed over so far.
    private int pos;

    private FixedWidthBinaryDecoder(byte[] data, int offset, int width, int stride, int[] bytePrefix) {
        this.data = data;
        this.offset = offset;
        this.width = width;
        this.stride = stride;
        this.bytePrefix = bytePrefix;
    }

    /// `PLAIN` values of `type`, `width` bytes each, in `[offset, limit)` of `data`, one per row of
    /// the page's `numValues` whose definition level is `maxDefinitionLevel`.
    ///
    /// @param definitionLevels the page's definition levels, `null` when every value is present
    /// @throws ParquetReadException if the value section does not hold exactly the page's values
    public static FixedWidthBinaryDecoder plain(PhysicalType type, int width, int[] definitionLevels,
                                                int maxDefinitionLevel, int numValues, int nonNull, byte[] data,
                                                int offset, int limit, PageDecoder.LevelScratch scratch) {
        long bytes = (long) nonNull * width;
        if (bytes > limit - offset) {
            throw new ParquetReadException(type == PhysicalType.INT96
                    ? "Unexpected EOF while reading INT96"
                    : "Unexpected EOF while reading fixed-length byte array");
        }
        if (bytes != limit - offset) {
            throw new ParquetReadException("PLAIN value section does not end with its " + nonNull + " " + type
                    + " values; leftover bytes: " + (limit - offset - bytes));
        }
        return new FixedWidthBinaryDecoder(data, offset, width, 0,
                bytePrefix(definitionLevels, maxDefinitionLevel, numValues, nonNull, width, scratch));
    }

    /// `BYTE_STREAM_SPLIT` values `width` bytes wide in `[offset, limit)` of `data`, one per row of
    /// the page's `numValues` whose definition level is `maxDefinitionLevel`: byte `b` of the `i`th
    /// at `offset + b * nonNull + i`.
    ///
    /// @param definitionLevels the page's definition levels, `null` when every value is present
    /// @throws ParquetReadException if the value section does not hold exactly the page's values
    public static FixedWidthBinaryDecoder byteStreamSplit(int width, int[] definitionLevels, int maxDefinitionLevel,
                                                          int numValues, int nonNull, byte[] data, int offset,
                                                          int limit, PageDecoder.LevelScratch scratch) {
        long bytes = (long) nonNull * width;
        if (bytes != limit - offset) {
            throw new ParquetReadException("BYTE_STREAM_SPLIT value section holds " + (limit - offset)
                    + " bytes, not the " + bytes + " of its " + nonNull + " FIXED_LEN_BYTE_ARRAY values");
        }
        return new FixedWidthBinaryDecoder(data, offset, width, Math.max(1, nonNull),
                bytePrefix(definitionLevels, maxDefinitionLevel, numValues, nonNull, width, scratch));
    }

    /// The byte prefix of a page's rows whose values are `width` bytes each, into `scratch`;
    /// `null` for a page without nulls.
    private static int[] bytePrefix(int[] definitionLevels, int maxDefinitionLevel, int numValues, int nonNull,
                                    int width, PageDecoder.LevelScratch scratch) {
        if (nonNull == numValues) {
            return null;
        }
        int[] prefix = scratch.bytePrefix(numValues + 1);
        prefix[0] = 0;
        for (int r = 0; r < numValues; r++) {
            prefix[r + 1] = prefix[r] + (definitionLevels[r] == maxDefinitionLevel ? width : 0);
        }
        return prefix;
    }

    /// Writes as many of the values as the chunk has room for at a time, then their views: `PLAIN`
    /// values copied in one go, `BYTE_STREAM_SPLIT` values put together stream by stream, each
    /// stream's bytes read in order and written a value's width apart.
    @Override
    public void readBytes(int n, int[] starts, int[] ends, int[] bufferIds, int destPos, PlainBytes dest) {
        int i = 0;
        while (i < n) {
            byte[] chunk = dest.room(width);
            int at = dest.position();
            int k = Math.min(n - i, dest.free() / width);
            if (stride == 0) {
                System.arraycopy(data, offset + pos * width, chunk, at, k * width);
            }
            else {
                ByteStreamSplitDecoder.decodeFixed(data, offset + pos, stride, width, k, chunk, at);
            }
            int id = dest.id();
            for (int v = 0; v < k; v++) {
                BinaryDecoder.view(starts, ends, bufferIds, destPos + i + v, id, at + v * width, width);
            }
            dest.advance(k * width);
            pos += k;
            i += k;
        }
    }

    @Override
    public void skip(int n, int fromRow, int toRow) {
        pos += n;
    }

    @Override
    public int bytes(int from, int to) {
        return bytePrefix == null ? (to - from) * width : bytePrefix[to] - bytePrefix[from];
    }

    @Override
    public FixedWidthBinaryDecoder copy() {
        return new FixedWidthBinaryDecoder(data, offset, width, stride, bytePrefix);
    }
}
