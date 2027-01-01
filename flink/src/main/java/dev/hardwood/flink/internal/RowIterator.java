/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.flink.internal;

import org.apache.flink.connector.file.src.util.CheckpointedPosition;
import org.apache.flink.connector.file.src.util.MutableRecordAndPosition;
import org.apache.flink.connector.file.src.util.RecordAndPosition;
import org.apache.flink.connector.file.src.util.RecyclableIterator;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.columnar.ColumnarRowData;

/// The rows of one Flink batch. Each row carries the number of the split's rows up to and
/// including it, which Flink checkpoints: Flink's `ColumnarRowIterator` counts the rows returned,
/// which are fewer where a filter skips some.
final class RowIterator extends RecyclableIterator<RowData> {

    private final ColumnarRowData row;
    private final MutableRecordAndPosition<RowData> recordAndPosition = new MutableRecordAndPosition<>();
    private int count;
    private int next;
    private long firstPosition;
    private long[] positions;

    RowIterator(ColumnarRowData row, Runnable recycler) {
        super(recycler);
        this.row = row;
    }

    /// Starts over a batch of `count` rows, from the row `first` on.
    ///
    /// @param positions the rows' positions in the split, or `null` if they follow `firstPosition`,
    ///        that of row 0, without a gap
    void set(int count, int first, long firstPosition, long[] positions) {
        this.count = count;
        this.next = first;
        this.firstPosition = firstPosition;
        this.positions = positions;
    }

    @Override
    public RecordAndPosition<RowData> next() {
        if (next == count) {
            return null;
        }
        long position = positions == null ? firstPosition + next : positions[next];
        row.setRowId(next++);
        recordAndPosition.set(row, CheckpointedPosition.NO_OFFSET, position + 1);
        return recordAndPosition;
    }
}
