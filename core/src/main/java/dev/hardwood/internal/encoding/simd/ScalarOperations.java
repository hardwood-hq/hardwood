/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.encoding.simd;

/// Scalar (non-SIMD) implementation of vectorizable operations.
///
/// This is the fallback implementation used when the Vector API implementation is
/// not in effect (see [VectorSupport]). Its loops are kept plain, one accumulator and no
/// manual unrolling, so that C2 can vectorise them itself.
public final class ScalarOperations implements SimdOperations {

    /// Counts each level as `1` or `0` from a sign bit, without a branch: a branch per level
    /// mispredicts wherever nulls are scattered, and C2 vectorises this arithmetic form but
    /// not a comparison (`level == maxDef ? 1 : 0`). Levels are at least `0`.
    @Override
    public int countNonNulls(int[] defLevels, int from, int to, int maxDef) {
        int count = 0;
        for (int i = from; i < to; i++) {
            count += isMax(defLevels[i], maxDef);
        }
        return count;
    }

    @Override
    public long presentWord(int[] defLevels, int from, int maxDef) {
        long word = 0;
        for (int i = 0; i < Long.SIZE; i++) {
            word |= (long) isMax(defLevels[from + i], maxDef) << i;
        }
        return word;
    }

    /// Unpacks nothing: the decoder's per-width extractors are the scalar kernels.
    @Override
    public int unpackGroups(int width, byte[] data, int pos, int dataEnd, int[] out, int o, int groups) {
        return 0;
    }

    /// `1` if `level == maxDef`, `0` otherwise, for both at least `0`.
    private static int isMax(int level, int maxDef) {
        return ((level ^ maxDef) - 1) >>> 31;
    }
}
