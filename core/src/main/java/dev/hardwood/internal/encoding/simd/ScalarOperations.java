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
/// not in effect (see [VectorSupport]). The implementations here use
/// loop unrolling and other scalar optimizations for reasonable performance.
public final class ScalarOperations implements SimdOperations {

    /// Counts each level as `1` or `0` from a sign bit, without a branch: a branch per level
    /// mispredicts wherever nulls are scattered. Levels are at least `0`.
    @Override
    public int countNonNulls(int[] defLevels, int from, int to, int maxDef) {
        int count0 = 0, count1 = 0, count2 = 0, count3 = 0;
        int i = from;

        // Process 8 elements at a time with 4 accumulators to minimize dependencies
        for (; i + 8 <= to; i += 8) {
            count0 += isMax(defLevels[i], maxDef) + isMax(defLevels[i + 4], maxDef);
            count1 += isMax(defLevels[i + 1], maxDef) + isMax(defLevels[i + 5], maxDef);
            count2 += isMax(defLevels[i + 2], maxDef) + isMax(defLevels[i + 6], maxDef);
            count3 += isMax(defLevels[i + 3], maxDef) + isMax(defLevels[i + 7], maxDef);
        }

        int count = count0 + count1 + count2 + count3;

        // Handle remaining elements
        for (; i < to; i++) {
            count += isMax(defLevels[i], maxDef);
        }

        return count;
    }

    /// `1` if `level == maxDef`, `0` otherwise, for both at least `0`.
    private static int isMax(int level, int maxDef) {
        return ((level ^ maxDef) - 1) >>> 31;
    }
}
