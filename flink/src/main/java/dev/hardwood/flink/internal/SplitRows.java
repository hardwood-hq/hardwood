/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.flink.internal;

import java.io.Closeable;
import java.io.IOException;
import java.util.List;

import dev.hardwood.metadata.RowGroup;
import dev.hardwood.reader.ColumnReaders;

/// The batches of rows a split's read returns, with their positions among the split's rows.
sealed interface SplitRows extends Closeable {

    /// Advances to the next batch and returns its number of rows, or `-1` if there is none.
    int nextBatch() throws IOException;

    /// The zero-based positions of the current batch's rows among all rows of the split's row
    /// groups, ascending and the batch's own, or `null` if the read returns every row.
    long[] positions();

    /// The rows of a split none of whose columns is read.
    final class Counted implements SplitRows {

        private final int batchSize;
        private long left;

        Counted(List<RowGroup> rowGroups, int batchSize) {
            this.batchSize = batchSize;
            for (RowGroup rowGroup : rowGroups) {
                left = Math.addExact(left, rowGroup.numRows());
            }
        }

        @Override
        public int nextBatch() {
            if (left == 0) {
                return -1;
            }
            int count = (int) Math.min(left, batchSize);
            left -= count;
            return count;
        }

        @Override
        public long[] positions() {
            return null;
        }

        @Override
        public void close() {
        }
    }

    /// All rows of a split.
    record All(ColumnReaders columns) implements SplitRows {

        @Override
        public int nextBatch() throws IOException {
            return columns.nextBatch() ? columns.getRecordCount() : -1;
        }

        @Override
        public long[] positions() {
            return null;
        }

        @Override
        public void close() throws IOException {
            columns.close();
        }
    }

    /// The rows of a split a filter keeps.
    final class Filtered implements SplitRows {

        private final ColumnReaders columns;
        /// Per row group of the split, the index in the file of the row after its last one, and
        /// the number of the file's rows before it that are not the split's.
        private final long[] ends;
        private final long[] rowsOfOthers;
        private int rowGroup;
        private long[] positions;

        /// @param columns readers that report row indexes
        /// @param fileRowGroups every row group of the file, in file order
        /// @param splitRowGroups those of the split, the same instances
        Filtered(ColumnReaders columns, List<RowGroup> fileRowGroups, List<RowGroup> splitRowGroups) {
            this.columns = columns;
            this.ends = new long[splitRowGroups.size()];
            this.rowsOfOthers = new long[splitRowGroups.size()];
            long end = 0;
            long others = 0;
            int next = 0;
            for (RowGroup candidate : fileRowGroups) {
                end = Math.addExact(end, candidate.numRows());
                if (next < ends.length && candidate == splitRowGroups.get(next)) {
                    ends[next] = end;
                    rowsOfOthers[next] = others;
                    next++;
                }
                else {
                    others += candidate.numRows();
                }
            }
        }

        @Override
        public int nextBatch() throws IOException {
            if (!columns.nextBatch()) {
                positions = null;
                return -1;
            }
            positions = columns.getRowIndexes();
            for (int i = 0; i < positions.length; i++) {
                while (positions[i] >= ends[rowGroup]) {
                    rowGroup++;
                }
                positions[i] -= rowsOfOthers[rowGroup];
            }
            return columns.getRecordCount();
        }

        @Override
        public long[] positions() {
            return positions;
        }

        @Override
        public void close() throws IOException {
            columns.close();
        }
    }
}
