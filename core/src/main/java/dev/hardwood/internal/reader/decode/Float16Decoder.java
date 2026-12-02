/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.decode;

import java.nio.ByteBuffer;
import java.util.function.LongConsumer;

import dev.hardwood.internal.conversion.LogicalTypeConverter;
import dev.hardwood.internal.encoding.ValueDecoder;
import dev.hardwood.metadata.PhysicalType;

/// A decoder of a `FLOAT16` page's values, two bytes each, that widens each value to the float it
/// stands for as it is read, for a read that holds a `FLOAT16` column in a `float[]`.
///
/// The values lie in a buffer either one after another, low byte first (`PLAIN`, and
/// `DELTA_BYTE_ARRAY` once reconstructed), or split into a stream of every value's low byte followed
/// by a stream of every value's high byte (`BYTE_STREAM_SPLIT`). A dictionary page's values go
/// through a dictionary widened once instead ([dev.hardwood.internal.reader.batch.Dictionary]).
final class Float16Decoder implements ValueDecoder {

    private static final int WIDTH = Short.BYTES;

    /// The values, from index `0`.
    private final ByteBuffer values;
    /// The distance from a value's low byte to the next value's.
    private final int step;
    /// The distance from a value's low byte to its high byte.
    private final int highOffset;
    /// The values read or passed over so far.
    private int position;

    private Float16Decoder(ByteBuffer values, int step, int highOffset) {
        this.values = values;
        this.step = step;
        this.highOffset = highOffset;
    }

    /// A decoder of the `nonNull` `PLAIN` values in `values` from its position to its limit, read
    /// where they lie. The bytes must not change while the values are read.
    ///
    /// @throws dev.hardwood.reader.ParquetReadException if the section does not hold exactly those
    ///         values
    static Float16Decoder plain(int nonNull, ByteBuffer values) {
        FixedWidthBinaryDecoder.checkPlain(PhysicalType.FIXED_LEN_BYTE_ARRAY, WIDTH, nonNull, values.remaining());
        return new Float16Decoder(values.slice(), WIDTH, 1);
    }

    /// A decoder of the `nonNull` `BYTE_STREAM_SPLIT` values in `[offset, limit)` of `data`.
    ///
    /// @throws dev.hardwood.reader.ParquetReadException if the section does not hold exactly those
    ///         values
    static Float16Decoder byteStreamSplit(int nonNull, byte[] data, int offset, int limit) {
        FixedWidthBinaryDecoder.checkByteStreamSplit(WIDTH, nonNull, limit - offset);
        return new Float16Decoder(ByteBuffer.wrap(data, offset, limit - offset).slice(), 1, nonNull);
    }

    /// A decoder of the `nonNull` `DELTA_BYTE_ARRAY` values from `offset` in `data`, reconstructed
    /// into `scratch` ([VariableWidthDecoder#reconstructDeltaByteArray]).
    ///
    /// @param chargeValues told the bytes the values take once reconstructed, before they are
    ///        allocated
    /// @throws dev.hardwood.reader.ParquetReadException if the value section is malformed
    static Float16Decoder deltaByteArray(int nonNull, byte[] data, int offset, int limit,
                                         PageDecoder.LevelScratch scratch, LongConsumer chargeValues) {
        byte[] reconstructed = VariableWidthDecoder.reconstructDeltaByteArray(WIDTH, nonNull, data, offset, limit,
                scratch, chargeValues);
        return new Float16Decoder(ByteBuffer.wrap(reconstructed, 0, nonNull * WIDTH).slice(), WIDTH, 1);
    }

    @Override
    public void readFloats(float[] out, int destPos, int n) {
        int low = position * step;
        for (int i = 0; i < n; i++) {
            short bits = (short) ((values.get(low) & 0xFF) | (values.get(low + highOffset) << 8));
            out[destPos + i] = LogicalTypeConverter.float16ToFloat(bits);
            low += step;
        }
        position += n;
    }

    @Override
    public void skip(int n) {
        position += n;
    }

    @Override
    public ValueDecoder copy() {
        return new Float16Decoder(values, step, highOffset);
    }
}
