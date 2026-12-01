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

/// `PLAIN` values of a fixed-width numeric column, little-endian one after another, read where
/// they lie in the buffer the caller hands over: over the array a page was decompressed or copied
/// into, or the fetched page itself (a slice of a file's mapping, a buffer from an S3 `GET`).
/// `PLAIN` booleans, packed one per bit, have a decoder of their own ([PlainBooleanDecoder]).
public final class PlainDecoder implements ValueDecoder {

    /// The value section, little-endian, from index `0`.
    private final ByteBuffer values;
    /// The values read or passed over so far.
    private int pos;

    private PlainDecoder(ByteBuffer values) {
        this.values = values;
    }

    /// A decoder of the `nonNull` `PLAIN` values of a fixed-width numeric `type` in `values` from
    /// its position to its limit, read where they lie. The bytes must not change while the values
    /// are read.
    ///
    /// @throws ParquetReadException if the section does not hold exactly those values
    /// @throws IllegalArgumentException if `type` is not a fixed-width numeric type
    public static PlainDecoder of(PhysicalType type, int nonNull, ByteBuffer values) {
        checkSize(type, (long) nonNull * width(type), nonNull, values.remaining());
        return new PlainDecoder(values.slice().order(ByteOrder.LITTLE_ENDIAN));
    }

    /// Checks that a `PLAIN` value section of `length` bytes is the `bytes` of its `nonNull`
    /// values of `type`.
    ///
    /// @throws ParquetReadException if it is shorter or longer
    static void checkSize(PhysicalType type, long bytes, int nonNull, int length) {
        if (bytes > length) {
            throw new ParquetReadException("Unexpected EOF while reading " + type + " values");
        }
        if (bytes != length) {
            throw new ParquetReadException("PLAIN value section does not end with its " + nonNull + " " + type
                    + " values; leftover bytes: " + (length - bytes));
        }
    }

    /// The bytes of a value of a fixed-width numeric `type`.
    static int width(PhysicalType type) {
        return switch (type) {
            case INT32, FLOAT -> 4;
            case INT64, DOUBLE -> 8;
            default -> throw new IllegalArgumentException("Not a fixed-width numeric type: " + type);
        };
    }

    @Override
    public void readInts(int[] out, int destPos, int n) {
        bytes(Integer.BYTES, n).asIntBuffer().get(out, destPos, n);
        pos += n;
    }

    @Override
    public void readLongs(long[] out, int destPos, int n) {
        bytes(Long.BYTES, n).asLongBuffer().get(out, destPos, n);
        pos += n;
    }

    @Override
    public void readFloats(float[] out, int destPos, int n) {
        bytes(Float.BYTES, n).asFloatBuffer().get(out, destPos, n);
        pos += n;
    }

    @Override
    public void readDoubles(double[] out, int destPos, int n) {
        bytes(Double.BYTES, n).asDoubleBuffer().get(out, destPos, n);
        pos += n;
    }

    @Override
    public void skip(int n) {
        pos += n;
    }

    @Override
    public PlainDecoder copy() {
        return new PlainDecoder(values);
    }

    /// The bytes of the next `n` values of `width` bytes, little-endian, for a bulk copy.
    private ByteBuffer bytes(int width, int n) {
        return values.slice(pos * width, n * width).order(ByteOrder.LITTLE_ENDIAN);
    }
}
