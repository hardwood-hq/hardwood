/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.batch;

/// A decoded column's batch: the column's values for one batch of the read's batch plan, as its
/// cell fills it and the read's [BatchExchange] hands it to the consumer. A column without levels
/// fills a [FlatColumnBatch], one decoded through levels a [NestedColumnBatch].
///
/// The two are subclasses of this class and not of each other, so that each stays a leaf type
/// for the JIT's class hierarchy analysis; the fields below are not dispatched, and reading
/// them through either type costs what a field of its own does.
public abstract sealed class DecodedColumnBatch permits FlatColumnBatch, NestedColumnBatch {

    /// The column's values: a typed primitive array (`int[]`, `long[]`, …) for a fixed-width
    /// physical type, a [BinaryBatchValues] for a byte-array type.
    public Object values;
    /// The records the batch holds.
    public int recordCount;
    /// The file the batch's records were read from, set by the cell's fill before publish.
    public String fileName;
    /// Whether statistics proved every record of this batch matches the filter predicate, so
    /// that a filtering reader can take the batch without evaluating it. Only set when a filter
    /// is installed; `false` is always safe.
    public boolean filterAlwaysMatches;
}
