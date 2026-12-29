/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.batch;

import java.util.Arrays;

/// A flat column's batch: the column's values for one batch of the read's batch plan. The
/// column's cell fills it and its exchange publishes it to the consumer, which reads from it; an
/// exchange it is returned to gives it to a later cell.
///
/// `validity` carries set-bit-= -present semantics: a set bit at position
/// `i` means the leaf value at that position is present. Packed into
/// `long[]` of length `(recordCount + 63) >>> 6` (each word covers 64
/// consecutive rows, low bit = lowest row). `null` is the sparse
/// representation of "every leaf in this batch is present."
///
/// `values` holds one value per record.
public final class FlatColumnBatch extends DecodedColumnBatch {
    public long[] validity;
    /// The definition level of each row, for a leaf whose levels tell a reader more than
    /// [#validity] does: whether a struct above it is null (see [#keepsDefinitionLevels]).
    /// `null` for any other column, which the fill then leaves at its validity alone. When
    /// non-null, sized to the batch capacity and overwritten on every fill.
    public int[] definitionLevels;
    /// Whether the column keeps its [#definitionLevels]. A holder handed back without them,
    /// whose reader took them as it does the [#values], gets new ones from the fill, as it
    /// gets new values.
    public boolean keepsDefinitionLevels;
    /// The thresholds of the `STRUCT` layers above the leaf whose validity a reader reads from this
    /// column, outermost first; `null` for any other column. Such a column keeps its
    /// [#definitionLevels], and the task that completes a batch derives [#layerValidity] from them.
    public int[] layerThresholds;
    /// The validity of each of the [#layerThresholds]' layers over the batch's rows (set bit =
    /// present), packed as [#validity] is, in the order of the thresholds; `null` for a column
    /// without layer thresholds. Words past the batch's rows are unspecified.
    public long[][] layerValidity;
    /// The rows [#values] was allocated for, at least [#recordCount]. A batch ended early,
    /// at a file or by a row cap, can hold far fewer rows than its arrays have room for.
    public int capacity;
    /// Whether a binary batch keeps the full chunks of its fill for the next fill of the holder
    /// ([BinaryBatchValues#keepChunks]). A row read's batches do, but a leaf's below a struct, whose
    /// values the reader takes off the holder for its held values to read, and a column read's,
    /// whose values the reader hands out.
    public boolean keepsChunks;
    /// Per-batch matches mask, populated by
    /// [dev.hardwood.internal.predicate.matcher.ColumnBatchMatcher] on the task that completes the
    /// batch when batch-matcher filtering is enabled. `null` means "no fragment for this
    /// column" — [dev.hardwood.internal.reader.row.BatchMatchMerger] never reads those columns,
    /// since it visits exactly the ones its plan references. When non-null, sized to
    /// `(batchCapacity + 63) >>> 6` and overwritten on every batch-matcher test call.
    public long[] matches;

    /// Derives [#layerValidity] for the batch's `records` rows from its [#definitionLevels].
    public void markLayers(int records) {
        int words = (records + 63) >>> 6;
        if (layerValidity == null) {
            layerValidity = new long[layerThresholds.length][];
        }
        for (int k = 0; k < layerThresholds.length; k++) {
            long[] validity = layerValidity[k];
            if (validity == null || validity.length < words) {
                validity = new long[words];
                layerValidity[k] = validity;
            }
            NestedLevelComputer.markReaching(definitionLevels, records, layerThresholds[k], validity);
        }
    }

    /// The bitmaps a compound filter fragment keeps a child's mask in while it combines it with
    /// another's, by slot; see [#matchScratch(int, int)].
    private long[][] matchScratch;

    /// Scratch bitmap `slot` of this batch, at least `words` long. A compound matcher of the
    /// column's filter fragment ([dev.hardwood.internal.predicate.matcher.AndBatchMatcher],
    /// [dev.hardwood.internal.predicate.matcher.OrBatchMatcher]) keeps its second child's mask here.
    /// The batch owns it, and one task completes a batch at a time, so the tasks completing a
    /// column's batches call the fragment at once without sharing a bitmap. Allocated on first
    /// use and kept while the batch object is recycled.
    public long[] matchScratch(int slot, int words) {
        long[][] scratch = matchScratch;
        if (scratch == null || scratch.length <= slot) {
            scratch = scratch == null ? new long[slot + 1][] : Arrays.copyOf(scratch, slot + 1);
            matchScratch = scratch;
        }
        long[] bitmap = scratch[slot];
        if (bitmap == null || bitmap.length < words) {
            bitmap = new long[words];
            scratch[slot] = bitmap;
        }
        return bitmap;
    }
}
