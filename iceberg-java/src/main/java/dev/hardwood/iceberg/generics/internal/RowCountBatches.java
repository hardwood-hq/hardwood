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
import dev.hardwood.metadata.RowGroup;
import dev.hardwood.reader.RowGroupPredicate;

/// The batches of a read that takes no column of the file: as many rows as the footer counts in the
/// row groups of the split.
final class RowCountBatches implements Batches {

    private static final int MAX_BATCH_ROWS = 1 << 20;

    private final FileProjection fields;
    private final Iterator<RowGroup> rowGroups;
    private final RowGroupPredicate split;
    private final String fileName;
    private int nextRowGroup;
    /// The index in the file of the next row, and how many rows of its row group are left.
    private long row;
    private long left;

    RowCountBatches(FileProjection fields, List<RowGroup> rowGroups, RowGroupPredicate split, String fileName) {
        this.fields = fields;
        this.rowGroups = rowGroups.iterator();
        this.split = split;
        this.fileName = fileName;
    }

    @Override
    public RecordBatch next() {
        while (left == 0) {
            if (!rowGroups.hasNext()) {
                return null;
            }
            RowGroup rowGroup = rowGroups.next();
            if (RowGroupSplits.contains(split, rowGroup, nextRowGroup++, fileName)) {
                left = rowGroup.numRows();
            }
            else {
                row += rowGroup.numRows();
            }
        }
        int count = Math.toIntExact(Math.min(left, MAX_BATCH_ROWS));
        RecordBatch batch = fields.batch(row, count);
        row += count;
        left -= count;
        return batch;
    }
}
