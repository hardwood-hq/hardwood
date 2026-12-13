/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.encoding.simd;

import jdk.incubator.vector.ByteVector;
import jdk.incubator.vector.IntVector;
import jdk.incubator.vector.VectorOperators;
import jdk.incubator.vector.VectorShuffle;
import jdk.incubator.vector.VectorSpecies;

/// Shuffle-based unpacking of groups of eight bit-packed values, after apache/arrow#47994.
///
/// A byte shuffle moves the four bytes holding each value into its own 32-bit lane, a per-lane
/// right shift drops the bits below it, and a mask the bits above. A value of up to 25 bits
/// starting at most 7 bits into a byte fits a lane, hence [#MAX_WIDTH]. A group is unpacked as two
/// 128-bit halves of four values each, so that the byte shuffle stays inside one 128-bit lane
/// (`pshufb`); a 256-bit form, whose shuffle crosses lanes, compiles to a slower sequence on AVX2.
final class BitUnpackKernels {

    /// The narrowest width unpacked here: at width 1 the scalar extractor is faster.
    static final int MIN_WIDTH = 2;

    /// The widest width unpacked here.
    static final int MAX_WIDTH = 25;

    private static final VectorSpecies<Byte> B128 = ByteVector.SPECIES_128;
    private static final VectorSpecies<Integer> I128 = IntVector.SPECIES_128;

    // Index by width. Half 0 holds values 0-3 of a group, half 1 values 4-7, loaded from
    // HALF1_BYTE[width] bytes into the group.
    private static final VectorShuffle<Byte>[] SHUF0 = new VectorShuffle[MAX_WIDTH + 1];
    private static final VectorShuffle<Byte>[] SHUF1 = new VectorShuffle[MAX_WIDTH + 1];
    private static final IntVector[] SHIFT0 = new IntVector[MAX_WIDTH + 1];
    private static final IntVector[] SHIFT1 = new IntVector[MAX_WIDTH + 1];
    private static final int[] HALF1_BYTE = new int[MAX_WIDTH + 1];

    static {
        for (int w = MIN_WIDTH; w <= MAX_WIDTH; w++) {
            HALF1_BYTE[w] = (4 * w) >>> 3;
            SHUF0[w] = shuffle(B128, w, 0, 4);
            SHIFT0[w] = shifts(I128, w, 0, 4);
            SHUF1[w] = shuffle(B128, w, 4, 4);
            SHIFT1[w] = shifts(I128, w, 4, 4);
        }
    }

    private BitUnpackKernels() {
    }

    /// Lane `j` takes the four bytes from the one holding the first bit of value `first + j`,
    /// relative to the byte holding the first bit of value `first`.
    private static VectorShuffle<Byte> shuffle(VectorSpecies<Byte> species, int w, int first, int lanes) {
        int baseByte = (first * w) >>> 3;
        int[] idx = new int[lanes * 4];
        for (int j = 0; j < lanes; j++) {
            int byteOff = (((first + j) * w) >>> 3) - baseByte;
            for (int k = 0; k < 4; k++) {
                idx[j * 4 + k] = byteOff + k;
            }
        }
        return VectorShuffle.fromArray(species, idx, 0);
    }

    private static IntVector shifts(VectorSpecies<Integer> species, int w, int first, int lanes) {
        int[] s = new int[lanes];
        for (int j = 0; j < lanes; j++) {
            s[j] = ((first + j) * w) & 7;
        }
        return IntVector.fromArray(species, s, 0);
    }

    /// Groups whose loads, the last reaching `span` bytes past the group start, end at
    /// `dataEnd` or before.
    private static int fitting(int pos, int dataEnd, int groups, int width, int span) {
        int room = dataEnd - pos - span;
        return room < 0 ? 0 : Math.min(groups, room / width + 1);
    }

    /// Unpacks up to `groups` groups of eight `width`-bit values, [#MIN_WIDTH] to [#MAX_WIDTH],
    /// from byte `pos` into `out` from `o`, stopping where a load would pass `dataEnd`.
    ///
    /// @return the number of groups unpacked
    static int unpack(byte[] data, int pos, int dataEnd, int width, int[] out, int o, int groups) {
        int half1 = HALF1_BYTE[width];
        int n = fitting(pos, dataEnd, groups, width, half1 + 16);
        VectorShuffle<Byte> s0 = SHUF0[width];
        VectorShuffle<Byte> s1 = SHUF1[width];
        IntVector sh0 = SHIFT0[width];
        IntVector sh1 = SHIFT1[width];
        int mask = (1 << width) - 1;
        for (int g = 0; g < n; g++, pos += width, o += 8) {
            ByteVector.fromArray(B128, data, pos).rearrange(s0).reinterpretAsInts()
                    .lanewise(VectorOperators.LSHR, sh0).and(mask).intoArray(out, o);
            ByteVector.fromArray(B128, data, pos + half1).rearrange(s1).reinterpretAsInts()
                    .lanewise(VectorOperators.LSHR, sh1).and(mask).intoArray(out, o + 4);
        }
        return n;
    }
}
