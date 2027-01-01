/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.engine;

import java.util.ArrayList;
import java.util.List;

import dev.hardwood.internal.reader.batch.DecodedBatch;
import dev.hardwood.internal.reader.batch.DecodedColumnBatch;
import dev.hardwood.internal.reader.batch.RowIndexes;
import dev.hardwood.internal.reader.pipeline.BatchCell;

/// One batch of a read's batch plan, which may span row groups: per column, the cell its
/// placement opened for it and whether the cell is complete. A batch spans every decoded column
/// and holds no values: each column's cell builds the column's batch for it (a `FlatColumnBatch` or a
/// `NestedColumnBatch`), which the batch hands to the consumer once every column has completed it. Written under the read's lock.
final class Batch {

    /// the index in the read of the file its rows are in
    private final int fileIndex;
    /// the sequence number of its first row, and the sequence number past its last row of the row
    /// groups batched so far
    private final long sequence;
    private long endSequence;
    /// the read's row it starts at, which a filter makes fewer than its sequence number
    private final long readRow;
    private final BatchCell<?>[] cells;
    private final boolean[] complete;
    /// the columns not `complete`
    private int incomplete;
    /// the ranges its pages were decoded from, held until it is published
    private final List<RangeFetch> held = new ArrayList<>(0);
    /// the indexes of its rows in their file; `null` in a read that reports none
    private RowIndexes rowIndexes;

    Batch(int fileIndex, long sequence, long readRow, int columns) {
        this.fileIndex = fileIndex;
        this.sequence = sequence;
        this.readRow = readRow;
        this.endSequence = sequence;
        this.cells = new BatchCell<?>[columns];
        this.complete = new boolean[columns];
        this.incomplete = columns;
    }

    /// The sequence number of its first row.
    long sequence() {
        return sequence;
    }

    /// The sequence number past its last row of the row groups batched so far.
    long endSequence() {
        return endSequence;
    }

    /// A row group the plan continues it in extends it to `endSequence`.
    void extendTo(long endSequence) {
        this.endSequence = endSequence;
    }

    /// It takes `count` rows of `unit`, from the one `from` rows are taken before.
    void takeRows(RowIndexes.UnitRows unit, long from, int count) {
        if (rowIndexes == null) {
            rowIndexes = new RowIndexes();
        }
        rowIndexes.add(unit, from, count);
    }

    /// The read's row it starts at.
    long readRow() {
        return readRow;
    }

    /// The cell `column` opened for it, `null` where none is open.
    BatchCell<?> cell(int column) {
        return cells[column];
    }

    /// `column`'s placement opened `cell` for it.
    void open(int column, BatchCell<?> cell) {
        cells[column] = cell;
    }

    /// Whether `column`'s cell for it is complete, or the column is not read in it.
    boolean complete(int column) {
        return complete[column];
    }

    /// Whether every column has completed it.
    boolean complete() {
        return incomplete == 0;
    }

    /// `column`'s cell for it is complete, or the column is not read in it.
    void completed(int column) {
        if (!complete[column]) {
            complete[column] = true;
            incomplete--;
        }
    }

    /// It holds `ranges` until it is published.
    void hold(List<RangeFetch> ranges) {
        held.addAll(ranges);
    }

    /// The batch as the consumer takes it, letting go of the cells that filled its column batches; once
    /// every column has completed it.
    DecodedBatch take() {
        DecodedColumnBatch[] batches = new DecodedColumnBatch[cells.length];
        for (int c = 0; c < cells.length; c++) {
            BatchCell<?> cell = cells[c];
            if (cell != null) {
                batches[c] = cell.columnBatch();
                cell.release();
            }
        }
        return new DecodedBatch(batches, fileIndex, rowIndexes);
    }

    /// The ranges it holds.
    List<RangeFetch> held() {
        return held;
    }
}
