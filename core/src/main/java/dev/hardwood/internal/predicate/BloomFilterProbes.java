/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.predicate;

import java.util.BitSet;

/// The Bloom filters a row group's pruning probes, as [BloomFilterPruningPlan] recorded them: the
/// columns whose filter it consults and, for a column only equalities probe, the hashes they probe
/// it with, which select the blocks of the filter the read needs. A column a membership leaf
/// probes needs its whole filter.
public final class BloomFilterProbes {

    /// Probes of no filter.
    public static final BloomFilterProbes NONE = new BloomFilterProbes(new BitSet(), new long[0][]);

    private final BitSet columns;
    /// Per column ordinal, the hashes probing its filter; `null` where the filter is needed whole
    /// or the column is not probed.
    private final long[][] hashes;

    BloomFilterProbes(BitSet columns, long[][] hashes) {
        this.columns = columns;
        this.hashes = hashes;
    }

    /// Probes of the whole filter of each of `columns`.
    public static BloomFilterProbes whole(BitSet columns) {
        return new BloomFilterProbes((BitSet) columns.clone(), new long[columns.length()][]);
    }

    /// Whether no filter is probed.
    public boolean isEmpty() {
        return columns.isEmpty();
    }

    /// Whether the filter of column `column` is probed.
    public boolean probes(int column) {
        return columns.get(column);
    }

    /// The first probed column at or after `from`, or `-1` where none is.
    public int nextColumn(int from) {
        return columns.nextSetBit(from);
    }

    /// The probed columns.
    public BitSet columns() {
        return (BitSet) columns.clone();
    }

    /// The hashes probing column `column`'s filter, where equalities alone probe it; `null` where
    /// the filter is needed whole, or is not probed. Not to be modified.
    public long[] hashes(int column) {
        return column >= 0 && column < hashes.length ? hashes[column] : null;
    }
}
