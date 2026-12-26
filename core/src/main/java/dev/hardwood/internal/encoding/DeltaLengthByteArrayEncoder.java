/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.encoding;

import dev.hardwood.metadata.Encoding;

/// Encoder for DELTA_LENGTH_BYTE_ARRAY, the layout `BinaryPageValues.deltaLength` reads in place.
///
/// The lengths are delta-encoded ahead of the values, then the values follow with nothing
/// between them:
///
/// ```text
/// <lengths, DELTA_BINARY_PACKED> <concatenated bytes>
/// ```
///
/// Against `PLAIN`, which prefixes every value with a four-byte length, this pays off wherever
/// the lengths are similar — a column of fixed-shape identifiers or codes spends a bit or two
/// per value on the length instead of 32 bits.
///
/// The values are read where [dev.hardwood.internal.writer.BinaryChunkValues] stores them, one
/// packed buffer, so their bytes are already contiguous and the value section is one copy.
public final class DeltaLengthByteArrayEncoder implements ValueEncoder {

    private final DeltaBinaryPackedEncoder lengthEncoder = new DeltaBinaryPackedEncoder();

    @Override
    public Encoding encoding() {
        return Encoding.DELTA_LENGTH_BYTE_ARRAY;
    }

    @Override
    public long pageOverheadBits() {
        return DeltaBinaryPackedEncoder.LENGTH_STREAM_OVERHEAD_BITS;
    }

    @Override
    public void encodeByteArrays(byte[] data, int[] offsets, int from, int count, ByteArrayBuilder out) {
        int[] lengths = new int[count];
        for (int i = 0; i < count; i++) {
            lengths[i] = offsets[from + i + 1] - offsets[from + i];
        }
        lengthEncoder.encodeInts(lengths, 0, count, out);
        out.write(data, offsets[from], offsets[from + count] - offsets[from]);
    }
}
