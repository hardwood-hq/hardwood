/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.pipeline;

import dev.hardwood.internal.reader.batch.DecodedColumnBatch;
import dev.hardwood.internal.reader.batch.FlatColumnBatch;
import dev.hardwood.internal.reader.batch.NestedColumnBatch;

/// A column's batch under construction: the work of one decoded column for one batch of the batch
/// plan, as its publish order sees it. A [FlatCell] fills a flat column's [FlatColumnBatch], a
/// [NestedCell] a [NestedColumnBatch] of a column decoded through levels. The cell ends at publish; the
/// column's batch it filled goes on to the consumer.
///
/// This class holds what every cell states alike: what the batch plan gives it, its batch's index,
/// the records of the segments placed so far and the page of the last, and the column's batch once
/// it exists. Each cell keeps its own segments and decides how it is filled.
///
/// @param <B> the type of the column's batch
public abstract class BatchCell<B extends DecodedColumnBatch> {

    private final String fileName;
    private final boolean alwaysMatches;
    private final long firstRow;
    private long batchIndex = -1;
    private int records;
    private PageTask lastPage;
    private B columnBatch;

    /// @param fileName the file the batch is attributed to, from the batch plan
    /// @param alwaysMatches whether statistics proved every row of the batch matches the filter,
    ///        from the batch plan
    /// @param firstRow the read's row of the batch's first record
    protected BatchCell(String fileName, boolean alwaysMatches, long firstRow) {
        this.fileName = fileName;
        this.alwaysMatches = alwaysMatches;
        this.firstRow = firstRow;
    }

    /// The file the batch is attributed to.
    public final String fileName() {
        return fileName;
    }

    /// Whether statistics proved every row of the batch matches the filter.
    public final boolean alwaysMatches() {
        return alwaysMatches;
    }

    /// The read's row of the batch's first record.
    public final long firstRow() {
        return firstRow;
    }

    /// The index of its batch among the read's batches, `-1` until the cell is opened.
    public final long batchIndex() {
        return batchIndex;
    }

    /// Sets the index of its batch among the read's batches, as the cell is opened.
    public final void batchIndex(long index) {
        batchIndex = index;
    }

    /// The records of the segments placed so far.
    public final int records() {
        return records;
    }

    /// The page of the last segment placed, which a failure while the cell is filled or completed
    /// is placed with; `null` before the first and once the cell has dropped its segments.
    public final PageTask lastPage() {
        return lastPage;
    }

    /// The column's batch, once the cell has one.
    public final B columnBatch() {
        return columnBatch;
    }

    /// Counts a segment of `count` records from `page`, placed after every one before it.
    protected final void placed(PageTask page, int count) {
        records += count;
        lastPage = page;
    }

    /// Sets the column's batch the cell fills.
    protected final void columnBatch(B batch) {
        columnBatch = batch;
    }

    /// Forgets the page of the last segment, once the cell holds its segments no longer.
    protected final void dropLastPage() {
        lastPage = null;
    }

    /// Drops what the cell references once it is published. A page usually spans several cells
    /// and reaches each through its segments until its last cell is published; a published cell
    /// that kept the column's batch would keep its arrays alive as long as the page.
    public void release() {
        lastPage = null;
        columnBatch = null;
    }
}
