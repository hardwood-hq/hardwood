/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.bloomfilter;

import java.nio.ByteBuffer;
import java.util.Arrays;

/// A column chunk's bloom filter: the parsed [BloomFilterHeader] together with the split-block
/// bitset that follows it, whole or the blocks of it a read fetched.
///
/// `bitset` is a read-only, little-endian [ByteBuffer] view that shares storage with the bytes
/// fetched from the file — for a memory-mapped input it is not copied. Probe it only through
/// absolute reads (as [SplitBlockBloomFilter] does); do not rely on or mutate its position.
///
/// @param bitset the whole bitset of `header.numBytes()` bytes, or, where `blocks` is not `null`,
///        those blocks one after the other, 32 bytes each
/// @param blocks the indexes of the blocks `bitset` holds, ascending; `null` when it holds all
public record BloomFilter(
        BloomFilterHeader header,
        ByteBuffer bitset,
        int[] blocks
) {

    /// A filter holding its whole bitset.
    public BloomFilter(BloomFilterHeader header, ByteBuffer bitset) {
        this(header, bitset, null);
    }

    /// Returns whether a value with the given 64-bit hash might be present. A `false` result is
    /// definitive (the value was never added); a `true` result is probabilistic (it may be a false
    /// positive). The hash must be the XXH64 of the value's plain encoding — see [XxHash64].
    ///
    /// @throws IllegalStateException if the filter holds only some blocks and not the one `hash`
    ///         selects
    public boolean mightContain(long hash) {
        if (blocks == null) {
            return SplitBlockBloomFilter.mightContain(bitset, hash);
        }
        int target = SplitBlockBloomFilter.targetBlock(header.numBytes() / SplitBlockBloomFilter.BYTES_PER_BLOCK, hash);
        int i = Arrays.binarySearch(blocks, target);
        if (i >= 0) {
            return SplitBlockBloomFilter.blockMightContain(bitset, i * SplitBlockBloomFilter.BYTES_PER_BLOCK, hash);
        }
        throw new IllegalStateException("Bloom filter block " + target + " was not read; the read holds blocks "
                + Arrays.toString(blocks));
    }
}
