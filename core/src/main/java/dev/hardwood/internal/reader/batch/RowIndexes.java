/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.batch;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import dev.hardwood.internal.reader.select.RowRanges;

/// The indexes in their file of the rows one batch decodes, in a read that reports them. The
/// batch takes a run of rows from each row group it spans, as it is made; its consumer reads the
/// indexes once the batch is published.
public final class RowIndexes {

    /// The rows a read takes of one row group, as indexes in the file.
    public static final class UnitRows {

        private final long firstRow;
        private final RowRanges rows;
        /// per interval of `rows`, the rows taken before it
        private final long[] before;

        /// @param firstRow the index in the file of the row group's first row
        /// @param rows the rows of the row group the read decodes
        public UnitRows(long firstRow, RowRanges rows) {
            this.firstRow = firstRow;
            this.rows = rows;
            this.before = new long[rows.intervalCount()];
            for (int i = 1; i < before.length; i++) {
                before[i] = before[i - 1] + rows.intervalEnd(i - 1) - rows.intervalStart(i - 1);
            }
        }

        /// Writes the indexes of `count` rows, from the one `from` rows are taken before, to
        /// `indexes` from `at` on.
        private void write(long from, int count, long[] indexes, int at) {
            if (rows.isAll()) {
                fill(firstRow + from, count, indexes, at);
                return;
            }
            int interval = Arrays.binarySearch(before, from);
            if (interval < 0) {
                interval = -interval - 2;
            }
            long row = rows.intervalStart(interval) + from - before[interval];
            int written = 0;
            while (true) {
                int run = (int) Math.min(rows.intervalEnd(interval) - row, count - written);
                fill(firstRow + row, run, indexes, at + written);
                written += run;
                if (written == count) {
                    return;
                }
                interval++;
                row = rows.intervalStart(interval);
            }
        }

        private static void fill(long first, int count, long[] indexes, int at) {
            for (int i = 0; i < count; i++) {
                indexes[at + i] = first + i;
            }
        }
    }

    /// The batch's rows of one row group.
    private record Run(UnitRows unit, long from, int count) {
    }

    private final List<Run> runs = new ArrayList<>(1);
    private int count;

    /// The batch takes `count` rows of `unit`, from the one `from` rows are taken before, behind
    /// those it has.
    public void add(UnitRows unit, long from, int count) {
        runs.add(new Run(unit, from, count));
        this.count += count;
    }

    /// The rows the batch takes.
    public int count() {
        return count;
    }

    /// Writes the indexes of the batch's rows to the start of `indexes`.
    public void write(long[] indexes) {
        int at = 0;
        for (Run run : runs) {
            run.unit().write(run.from(), run.count(), indexes, at);
            at += run.count();
        }
    }
}
