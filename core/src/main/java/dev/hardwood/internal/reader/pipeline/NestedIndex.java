/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.pipeline;

import dev.hardwood.internal.reader.batch.NestedColumnBatch;
import dev.hardwood.internal.reader.batch.NestedIndexMode;
import dev.hardwood.internal.reader.batch.NestedLevelComputer;

/// Derives the structures a nested batch carries for its reader before it is published, off the
/// serial consumer: what each [NestedIndexMode] says the reader reads.
///
/// Set bits of a validity indicate **present** values; a `null` validity means every item at that
/// scope is present in the batch. `multiLevelOffsets` holds the sentinel-suffixed offsets of each
/// `REPEATED` layer, indexed by repetition level.
final class NestedIndex {

    private NestedIndex() {
    }

    /// Computes the batch's all-items index for `mode` from its levels. A batch on `REAL_VIEW`
    /// carries its [NestedLevelComputer#realView] instead, and computes nothing here.
    ///
    /// @param definitionLevels the batch's definition levels for `[0, valueCount)`; `null` for a
    ///        fixed-width batch
    /// @param repetitionLevels the batch's repetition levels likewise
    static void compute(NestedColumnBatch batch, int[] definitionLevels, int[] repetitionLevels, int maxDefinitionLevel,
                        NestedLevelComputer.Layers layers, NestedIndexMode mode) {
        if (mode == NestedIndexMode.REAL_VIEW) {
            batch.elementValidity = null;
            batch.multiLevelOffsets = null;
            return;
        }
        batch.realView = null;
        batch.realValues = null;

        if (mode == NestedIndexMode.REAL_VIEW_KEEP_LEVELS) {
            // A ColumnReader whose scan compacts its batches: the scan compacts the batch from the
            // raw levels before the consumer reads it, and the consumer builds the view lazily; a
            // filter's SelectionEngine derives the element validity of the predicate columns itself.
            batch.elementValidity = null;
            batch.multiLevelOffsets = null;
            return;
        }

        if (batch.fixedListK > 0) {
            // All elements present, boundaries at multiples of k: no validity and arithmetic
            // layer offsets, skipping the level scans.
            batch.elementValidity = null;
            batch.multiLevelOffsets = NestedLevelComputer.fixedListRepeatedOffsets(
                    batch.fixedListK, batch.recordCount, layers);
            return;
        }

        int valueCount = batch.valueCount;
        batch.elementValidity = NestedLevelComputer.computeElementValidity(
                definitionLevels, valueCount, maxDefinitionLevel);
        batch.multiLevelOffsets = valueCount > 0
                ? NestedLevelComputer.repeatedOffsets(repetitionLevels, valueCount, batch.recordCount, layers,
                        batch.recordOffsets)
                : null;
    }
}
