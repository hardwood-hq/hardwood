/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.encoding.simd;

import jdk.incubator.vector.IntVector;
import jdk.incubator.vector.VectorMask;
import jdk.incubator.vector.VectorSpecies;

/// SIMD implementation of vectorizable operations using Java Vector API.
///
/// This implementation uses the incubator Vector API available in Java 22+
/// to accelerate the operations of the page read. It automatically uses
/// the preferred vector size for the current CPU (128-bit, 256-bit, or 512-bit).
///
/// Operations fall back to scalar processing for tail elements that don't
/// fill a complete vector.
public final class VectorOperations implements SimdOperations {

    // Use preferred species for best performance on current CPU
    private static final VectorSpecies<Integer> INT_SPECIES = IntVector.SPECIES_PREFERRED;

    private static final int INT_VECTOR_LENGTH = INT_SPECIES.length();

    /// Whether [#unpackGroups] unpacks: where the kernel's per-lane variable shift has a native
    /// instruction, x86 from AVX2 (whose `int` vectors are 256 bits or wider) and aarch64. Elsewhere
    /// the Vector API would run it through its Java fallback, far slower than the scalar extractors.
    private static final boolean UNPACK = isX86() && INT_SPECIES.vectorBitSize() >= 256
            || "aarch64".equals(System.getProperty("os.arch"));

    // Minimum batch size to use SIMD (amortize loop overhead)
    private static final int MIN_BATCH_SIZE = INT_VECTOR_LENGTH * 2;

    @Override
    public int countNonNulls(int[] defLevels, int from, int to, int maxDef) {
        // Use scalar for small ranges
        if (to - from < MIN_BATCH_SIZE) {
            return countNonNullsScalar(defLevels, from, to, maxDef);
        }

        IntVector maxDefVec = IntVector.broadcast(INT_SPECIES, maxDef);
        int count = 0;
        int i = from;

        // A counted loop (`i < upper`), which C2 unrolls and keeps the bounds checks out of;
        // `i + INT_VECTOR_LENGTH <= to` is not one, since the addition may overflow.
        int upper = i + INT_SPECIES.loopBound(to - i);
        for (; i < upper; i += INT_VECTOR_LENGTH) {
            IntVector vec = IntVector.fromArray(INT_SPECIES, defLevels, i);
            VectorMask<Integer> mask = vec.eq(maxDefVec);
            count += mask.trueCount();
        }

        // Scalar tail
        return count + countNonNullsScalar(defLevels, i, to, maxDef);
    }

    @Override
    public long presentWord(int[] defLevels, int from, int maxDef) {
        long word = 0;
        for (int i = 0; i < Long.SIZE; i += INT_VECTOR_LENGTH) {
            IntVector levels = IntVector.fromArray(INT_SPECIES, defLevels, from + i);
            word |= levels.eq(maxDef).toLong() << i;
        }
        return word;
    }

    private static boolean isX86() {
        String arch = System.getProperty("os.arch");
        return "amd64".equals(arch) || "x86_64".equals(arch);
    }

    /// Unpacks through [BitUnpackKernels] the widths it handles, where [#UNPACK] holds; the rest is
    /// left to the caller.
    @Override
    public int unpackGroups(int width, byte[] data, int pos, int dataEnd, int[] out, int o, int groups) {
        if (!UNPACK || width < BitUnpackKernels.MIN_WIDTH || width > BitUnpackKernels.MAX_WIDTH) {
            return 0;
        }
        return BitUnpackKernels.unpack(data, pos, dataEnd, width, out, o, groups);
    }

    /// Counts as `ScalarOperations` does, without a branch per level: `((level ^ maxDef) - 1) >>> 31`
    /// is `1` at the maximum level and `0` below it. The arithmetic is repeated rather than shared,
    /// since a test loads this class through a loader of its own, which cannot reach a
    /// package-private member of the base class path.
    private static int countNonNullsScalar(int[] defLevels, int from, int to, int maxDef) {
        int count = 0;
        for (int i = from; i < to; i++) {
            count += ((defLevels[i] ^ maxDef) - 1) >>> 31;
        }
        return count;
    }
}
