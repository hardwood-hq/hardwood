/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.batch;

/// Batch holder for nested schemas, filled by
/// [dev.hardwood.internal.reader.pipeline.NestedCell#fill].
///
/// A nested batch is filled as its cell completes
/// ([dev.hardwood.internal.reader.pipeline.NestedFill]) and published through a
/// `BatchExchange`.
///
/// **Polarity:** validity bitmaps carry set-bit-= -present semantics. A
/// `null` reference is the sparse representation of "every item at that
/// scope is present in this batch."
public final class NestedColumnBatch extends DecodedColumnBatch {
    // Raw arrays (written by the cell's fill, NestedFill). `values` holds one value per leaf
    // position; on the REAL_VIEW path it holds the real leaf values alone, as `realValues` does,
    // and `recordOffsets` is null.
    public int valueCount;
    public int[] definitionLevels;
    public int[] repetitionLevels;
    /// The value index each record starts at, followed by [#valueCount]: length
    /// `recordCount + 1`, so record `r` spans `[recordOffsets[r], recordOffsets[r + 1])`.
    public int[] recordOffsets;

    /// Elements per row when this batch was assembled via the fixed-size-list
    /// fast path (every record a present list of exactly this many elements),
    /// or `0` for a regular batch. When set, `definitionLevels` /
    /// `repetitionLevels` are `null` and the record/layer offsets are implicit
    /// multiples of this value.
    public int fixedListK;

    /// True when every leaf in this batch is present (no null or empty parents) —
    /// set by the fill when every contributing page was measured all-present, so
    /// the index computation can skip the `O(valueCount)` definition-level scan that would
    /// otherwise re-derive the same fact.
    public boolean allPresent;

    /// Real-items view, computed by the cell's fill so the serial consumer reads it without a
    /// level scan. `null` on a batch that keeps its raw levels (`REAL_VIEW_KEEP_LEVELS`) and on
    /// batches derived by consumer-side record selection, for which the consumer builds a view
    /// from the levels.
    public NestedLevelComputer.RealView realView;

    /// Real-items-only leaf values, set with [#realView]: [#values] itself, which the cell's fill
    /// writes at the real leaf positions, skipping phantom positions. `null` wherever [#realView]
    /// is.
    public Object realValues;
}
