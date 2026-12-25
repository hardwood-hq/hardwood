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

import dev.hardwood.internal.reader.pipeline.BatchCell;

/// One batch of a read's batch plan, which may span row groups: per column, the cell its
/// placement opened for it and whether the cell is complete. A batch spans every decoded column
/// and holds no values: each column's cell builds the column's batch for it (a `FlatColumnBatch` or a
/// `NestedColumnBatch`), which the column publishes to its consumer. Written under the read's lock.
final class Batch {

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
    private int columnsLeft;
    /// the ranges its pages were decoded from, held until every column has published it
    private final List<RangeFetch> held = new ArrayList<>(0);

    Batch(long sequence, long readRow, int columns) {
        this.sequence = sequence;
        this.readRow = readRow;
        this.endSequence = sequence;
        this.cells = new BatchCell<?>[columns];
        this.complete = new boolean[columns];
        this.incomplete = columns;
        this.columnsLeft = columns;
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

    /// Whether `column` is not read in it: complete without a cell.
    boolean skips(int column) {
        return complete[column] && cells[column] == null;
    }

    /// It holds `ranges` until every column has published it.
    void hold(List<RangeFetch> ranges) {
        held.addAll(ranges);
    }

    /// `column` is done with it; returns whether it was the last column, after which the ranges it
    /// holds are returned.
    boolean passed(int column) {
        cells[column] = null;
        return --columnsLeft == 0;
    }

    /// The ranges it holds.
    List<RangeFetch> held() {
        return held;
    }
}
