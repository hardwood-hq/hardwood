/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.encoding;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;

import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.reader.ParquetReadException;

/// `PLAIN` booleans, one bit each, least significant bit first, read where they lie in the buffer
/// the caller hands over, eight bytes at a time.
public final class PlainBooleanDecoder implements ValueDecoder {

    /// The booleans' bytes, little-endian, from index `0`.
    private final ByteBuffer values;
    /// The booleans the section holds.
    private final int count;
    /// The booleans read or passed over so far.
    private int pos;

    private PlainBooleanDecoder(ByteBuffer values, int count) {
        this.values = values;
        this.count = count;
    }

    /// A decoder of the `nonNull` booleans in `values` from its position to its limit.
    ///
    /// @throws ParquetReadException if the section does not hold exactly those booleans
    public static PlainBooleanDecoder of(int nonNull, ByteBuffer values) {
        PlainDecoder.checkSize(PhysicalType.BOOLEAN, bytes(nonNull), nonNull, values.remaining());
        return new PlainBooleanDecoder(values.slice().order(ByteOrder.LITTLE_ENDIAN), nonNull);
    }

    private static long bytes(int nonNull) {
        return (nonNull + 7L) / 8;
    }

    /// Unpacks the next `n` booleans from words of up to 64 of them, each read in one go.
    ///
    /// @throws IllegalStateException if the section holds fewer than `n` more booleans
    @Override
    public void readBooleans(boolean[] out, int destPos, int n) {
        if (n > count - pos) {
            throw new IllegalStateException("Asked for " + n + " booleans after the first " + pos
                    + " of a section of " + count);
        }
        int i = 0;
        while (i < n) {
            int bit = pos + i;
            int at = bit >>> 3;
            int shift = bit & 7;
            long word = word(at) >>> shift;
            int k = Math.min(n - i, Math.min(Long.SIZE, (values.limit() - at) * Byte.SIZE) - shift);
            for (int j = 0; j < k; j++) {
                out[destPos + i + j] = ((word >>> j) & 1) != 0;
            }
            i += k;
        }
        pos += n;
    }

    /// The eight bytes from `at`, little-endian, or as many as are left, zero-extended.
    private long word(int at) {
        int left = values.limit() - at;
        if (left >= Long.BYTES) {
            return values.getLong(at);
        }
        long word = 0;
        for (int b = 0; b < left; b++) {
            word |= (values.get(at + b) & 0xFFL) << (b * Byte.SIZE);
        }
        return word;
    }

    @Override
    public void skip(int n) {
        pos += n;
    }

    @Override
    public PlainBooleanDecoder copy() {
        return new PlainBooleanDecoder(values, count);
    }
}
