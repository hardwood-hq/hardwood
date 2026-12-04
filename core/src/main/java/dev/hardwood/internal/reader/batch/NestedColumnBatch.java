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
    /// Real-items view, computed by the cell's fill so the serial consumer reads it without a
    /// level scan, and compacted with the batch where a column read drops records. The batch's
    /// `values` hold one value per real leaf of the view, written at the real leaf positions.
    public NestedLevelComputer.RealView realView;
}
