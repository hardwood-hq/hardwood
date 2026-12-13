/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.encoding;

import java.util.Arrays;

import dev.hardwood.metadata.Encoding;

/// Encoder for DELTA_BYTE_ARRAY, the layout `BinaryPageValues.deltaByteArray` reads.
///
/// Each value states how much of its start it shares with the value before it, and carries only
/// the rest:
///
/// ```text
/// <prefix lengths, DELTA_BINARY_PACKED> <suffixes, DELTA_LENGTH_BYTE_ARRAY>
/// ```
///
/// This is front compression, and it targets what a dictionary handles worst: sorted values that
/// are nearly all distinct and nearly all share a start — paths, URLs, keys.
///
/// A page begins afresh. Its first value has a prefix length of zero whatever preceded it in the
/// chunk, because a reader may seek to any page and must decode it without the one before.
public final class DeltaByteArrayEncoder implements ValueEncoder {

    private final DeltaBinaryPackedEncoder lengthEncoder = new DeltaBinaryPackedEncoder();
    private int[] prefixLengths;
    private int[] suffixLengths;

    @Override
    public Encoding encoding() {
        return Encoding.DELTA_BYTE_ARRAY;
    }

    @Override
    public void encodeByteArrays(byte[] data, int[] offsets, int from, int count, ByteArrayBuilder out) {
        encode(data, offsets, from, count, out);
    }

    /// The suffix lengths are still written, the values being fixed-length only by schema.
    @Override
    public void encodeFixedLenByteArrays(byte[] data, int[] offsets, int typeLength, int from, int count,
                                         ByteArrayBuilder out) {
        encode(data, offsets, from, count, out);
    }

    private void encode(byte[] data, int[] offsets, int from, int count, ByteArrayBuilder out) {
        if (prefixLengths == null || prefixLengths.length < count) {
            prefixLengths = new int[count];
            suffixLengths = new int[count];
        }
        int[] prefixes = this.prefixLengths;
        int[] suffixes = this.suffixLengths;
        int totalSuffixBytes = 0;
        for (int i = 0; i < count; i++) {
            int offset = offsets[from + i];
            int length = offsets[from + i + 1] - offset;
            // The first value of the range shares nothing, whatever precedes it in the chunk:
            // a page must decode without the page before it.
            int prefix = i == 0 ? 0
                    : sharedPrefix(data, offsets[from + i - 1], offset - offsets[from + i - 1], offset, length);
            int suffix = length - prefix;
            prefixes[i] = prefix;
            suffixes[i] = suffix;
            totalSuffixBytes += suffix;
        }
        lengthEncoder.encodeInts(prefixes, 0, count, out);
        lengthEncoder.encodeInts(suffixes, 0, count, out);
        int dstPos = out.length();
        out.ensureCapacity(Math.addExact(dstPos, totalSuffixBytes));
        byte[] dst = out.array();
        for (int i = 0; i < count; i++) {
            int suffix = suffixes[i];
            if (suffix > 0) {
                System.arraycopy(data, offsets[from + i] + prefixes[i], dst, dstPos, suffix);
                dstPos += suffix;
            }
        }
        out.setLength(dstPos);
    }

    /// How many leading bytes two values share, capped at the shorter of them.
    private static int sharedPrefix(byte[] data, int previousOffset, int previousLength,
            int offset, int length) {
        int limit = Math.min(previousLength, length);
        int mismatch = Arrays.mismatch(data, previousOffset, previousOffset + limit, data, offset, offset + limit);
        return mismatch < 0 ? limit : mismatch;
    }
}
