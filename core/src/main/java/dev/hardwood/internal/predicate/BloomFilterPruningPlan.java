/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.predicate;

import java.util.Arrays;
import java.util.BitSet;

import dev.hardwood.internal.bloomfilter.BloomFilter;
import dev.hardwood.metadata.RowGroup;

/// The plan of a row group's Bloom-filter pruning: the filters it probes, and how. A
/// [BloomFilterSource] that reads nothing: it answers "no filter" for every column and records
/// what the evaluator asked for, as [BloomFilterProbes].
///
/// Planning a row group with it through [RowGroupFilterEvaluator#planRowGroup] yields the
/// decision of its statistics alone and the probes a leaf would make. A leaf its statistics drop
/// asks for no filter, so the recorded probes are those the read may make once it reaches the
/// row group. An equality asks through [#forHash] with the hash it then probes, so the hashes
/// recorded are the ones a later evaluation probes, and the blocks they select are all it needs
/// of the filter.
public final class BloomFilterPruningPlan implements BloomFilterSource {

    private final int columnCount;
    private final BitSet columns = new BitSet();
    /// The columns a membership leaf probes, whose filter is needed whole.
    private final BitSet whole = new BitSet();
    /// Per column, the hashes recorded, in the first [#hashCounts] entries.
    private final long[][] hashes;
    private final int[] hashCounts;

    public BloomFilterPruningPlan(RowGroup rowGroup) {
        this.columnCount = rowGroup.columns().size();
        this.hashes = new long[columnCount][];
        this.hashCounts = new int[columnCount];
    }

    /// Records `columnIndex` as needing its whole filter and returns `null`. An index past the row
    /// group's columns is not recorded, as [RowGroupBloomFilterSource#forColumn] reads no filter
    /// for it.
    @Override
    public BloomFilter forColumn(int columnIndex) {
        if (columnIndex >= 0 && columnIndex < columnCount) {
            columns.set(columnIndex);
            whole.set(columnIndex);
        }
        return null;
    }

    /// Records `hash` as probing `columnIndex`'s filter and returns `null`. An index past the row
    /// group's columns is not recorded, as for [#forColumn].
    @Override
    public BloomFilter forHash(int columnIndex, long hash) {
        if (columnIndex >= 0 && columnIndex < columnCount) {
            columns.set(columnIndex);
            long[] current = hashes[columnIndex];
            int count = hashCounts[columnIndex];
            if (current == null) {
                current = new long[4];
                hashes[columnIndex] = current;
            }
            else if (count == current.length) {
                current = Arrays.copyOf(current, count * 2);
                hashes[columnIndex] = current;
            }
            current[count] = hash;
            hashCounts[columnIndex] = count + 1;
        }
        return null;
    }

    /// The probes recorded.
    public BloomFilterProbes probes() {
        if (columns.isEmpty()) {
            return BloomFilterProbes.NONE;
        }
        long[][] probed = new long[columnCount][];
        for (int c = columns.nextSetBit(0); c >= 0; c = columns.nextSetBit(c + 1)) {
            probed[c] = whole.get(c) ? null : Arrays.copyOf(hashes[c], hashCounts[c]);
        }
        return new BloomFilterProbes((BitSet) columns.clone(), probed);
    }
}
