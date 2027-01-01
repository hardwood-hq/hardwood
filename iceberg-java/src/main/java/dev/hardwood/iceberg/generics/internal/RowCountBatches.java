/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.iceberg.generics.internal;

import java.util.Iterator;
import java.util.List;

import dev.hardwood.internal.reader.plan.RowGroupSplits;
import dev.hardwood.internal.reader.select.RowRanges;
import dev.hardwood.metadata.RowGroup;
import dev.hardwood.reader.RowGroupPredicate;
import dev.hardwood.reader.RowIndexSet;

/// The batches of a read that takes no column of the file: as many rows as the footer counts in the
/// row groups of the split, less the deleted ones.
final class RowCountBatches implements Batches {

    private static final int MAX_BATCH_ROWS = 1 << 20;

    private final FileProjection fields;
    private final Iterator<RowGroup> rowGroups;
    private final RowGroupPredicate split;
    private final String fileName;
    /// The deleted rows of the file, `null` for none.
    private final RowIndexSet deleted;
    private int nextRowGroup;
    /// The index in the file of the first row of the next row group.
    private long nextFirstRow;
    /// The current row group's first row, its rows that are not deleted, as runs of consecutive ones,
    /// and the next run.
    private long firstRow;
    private RowRanges runs = RowRanges.NONE;
    private int nextRun;
    /// The index in the file of the next row, and how many rows of its run are left.
    private long row;
    private long left;

    RowCountBatches(FileProjection fields, List<RowGroup> rowGroups, RowGroupPredicate split, String fileName,
            RowIndexSet deleted) {
        this.fields = fields;
        this.rowGroups = rowGroups.iterator();
        this.split = split;
        this.fileName = fileName;
        this.deleted = deleted;
    }

    @Override
    public RecordBatch next() {
        while (left == 0) {
            if (nextRun < runs.intervalCount()) {
                row = firstRow + runs.intervalStart(nextRun);
                left = runs.intervalEnd(nextRun) - runs.intervalStart(nextRun);
                nextRun++;
            }
            else if (!nextRowGroup()) {
                return null;
            }
        }
        int count = Math.toIntExact(Math.min(left, MAX_BATCH_ROWS));
        RecordBatch batch = fields.batch(row, count);
        row += count;
        left -= count;
        return batch;
    }

    /// Moves on to the next row group of the split.
    ///
    /// @return `false` where none is left
    private boolean nextRowGroup() {
        while (rowGroups.hasNext()) {
            RowGroup rowGroup = rowGroups.next();
            firstRow = nextFirstRow;
            nextFirstRow += rowGroup.numRows();
            if (RowGroupSplits.contains(split, rowGroup, nextRowGroup++, fileName)) {
                RowRanges all = RowRanges.range(0, rowGroup.numRows());
                runs = deleted == null ? all
                        : all.intersect(RowRanges.without(deleted, firstRow, rowGroup.numRows()));
                nextRun = 0;
                return true;
            }
        }
        return false;
    }
}
