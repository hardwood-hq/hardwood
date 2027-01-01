/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.plan;

import dev.hardwood.internal.reader.batch.BatchValueForm;
import dev.hardwood.reader.ParquetReadException;

/// The batch boundaries of one read, decided once for every decoded column.
///
/// A read ([dev.hardwood.internal.reader.engine.ReadEngine]) plans its row groups in work-list
/// order, as it computes their fetch plans, and hands each row group's [RowGroupParts] to every
/// decoded column. A column
/// closes a batch where the plan closes it and takes the batch's file name and always-match flag
/// from the plan, so every column of the read closes its batches at the same rows.
///
/// A batch closes:
///
/// - when it holds `capacity` rows;
/// - before the first row of a row group from another file;
/// - before the first row of a row group whose always-match flag differs from the batch's
///   (filtered reads only);
/// - at the end of every row group, in reads that end their batches at row-group boundaries
///   ([#endsBatchesAtRowGroupBoundaries]);
/// - at the row cap, which ends the read. Under a filter the cap counts matching rows, so it is
///   held only while every row group planned so far was proven to match in full, and dropped for
///   the rest of the read at the first row group that keeps rows and was not;
/// - at the end of the read.
///
/// A row group that keeps no row takes no part: it closes no batch and drops no cap. Every input
/// is known once a row group's fetch plans are: the kept rows come from the row ranges its page
/// masks apply, which apply to every decoded column of the row group or to none.
///
/// Planning is synchronized, since the read's planning jobs, one at a time, may run on different
/// threads.
public final class BatchPlan {

    private final int capacity;
    private final boolean endsAtRowGroups;
    private final boolean filtered;

    /// Index of the next work item to plan.
    private int nextWorkItem;
    /// Rows of the batch the last planned row group left open, `0` when none is open.
    private int openRows;
    /// File index and always-match flag of the open batch.
    private int openFileIndex = -1;
    private boolean openAlwaysMatches;
    /// Whether the row cap still applies, and how many rows it leaves.
    private boolean capHeld;
    private long capLeft;
    /// Whether the row cap has ended the read.
    private boolean ended;
    /// The rows the plan takes from every row group planned so far.
    private long plannedRows;

    /// @param capacity the read's batch capacity, in rows
    /// @param endsAtRowGroups whether every batch ends at the end of its row group
    /// @param filtered whether a filter is installed, so that the always-match flag splits batches
    ///        and the row cap counts matching rows
    /// @param maxRows the row cap, `0` for none
    public BatchPlan(int capacity, boolean endsAtRowGroups, boolean filtered, long maxRows) {
        if (capacity <= 0) {
            throw new IllegalArgumentException("Batch capacity must be positive, got " + capacity);
        }
        if (maxRows < 0) {
            throw new IllegalArgumentException("Row cap must not be negative, got " + maxRows);
        }
        this.capacity = capacity;
        this.endsAtRowGroups = endsAtRowGroups;
        this.filtered = filtered;
        this.capHeld = maxRows > 0;
        this.capLeft = maxRows;
    }

    /// Whether a read whose columns' values take `forms` ends its batches at row-group boundaries:
    /// exactly when one of the columns holds its values in [BatchValueForm#BINARY] form, flat or
    /// nested. A batch of binary values then draws on one column chunk's dictionary. The cut costs
    /// every column of the read a batch hand-off per row group, which only a read with a binary
    /// column has a use for.
    ///
    /// @param forms the form of every column the read decodes, predicate columns included
    public static boolean endsBatchesAtRowGroupBoundaries(BatchValueForm[] forms) {
        for (BatchValueForm form : forms) {
            if (form.isBinary()) {
                return true;
            }
        }
        return false;
    }

    /// A row cap of `limit` rows and `more` beside them: `0`, no cap, stays so, and a sum past
    /// `Long.MAX_VALUE` caps nothing either.
    ///
    /// @param limit the cap, `0` for none
    /// @param more the rows to raise it by, not negative
    public static long raiseCap(long limit, long more) {
        if (limit == 0) {
            return 0;
        }
        return limit > Long.MAX_VALUE - more ? Long.MAX_VALUE : limit + more;
    }

    public int capacity() {
        return capacity;
    }

    /// Plans the next row group of the read into the read's batches, as its parts.
    ///
    /// @param workItemIndex the row group's position in the work list, which must be the one after
    ///        the last planned
    /// @param fileIndex the index of the row group's file in the read
    /// @param fileName the name of the row group's file
    /// @param alwaysMatches whether statistics proved every row of the row group matches the filter
    /// @param keptRows the rows the row group's unit reads: those of its listing its filter keeps
    /// @param base the sequence number of the row group's first row: the rows of the row groups
    ///        listed before it
    public synchronized RowGroupParts plan(int workItemIndex, int fileIndex, String fileName,
                                      boolean alwaysMatches, long keptRows, long base) {
        if (workItemIndex != nextWorkItem) {
            throw new IllegalStateException("Batch plan expects work item " + nextWorkItem
                    + " next, got " + workItemIndex);
        }
        if (keptRows < 0) {
            throw new IllegalArgumentException("Kept rows must not be negative, got " + keptRows);
        }
        nextWorkItem++;
        boolean flag = filtered && alwaysMatches;
        // a row group past the row cap that ended the read takes no row, as one whose filter keeps none
        if (ended || keptRows == 0) {
            return new RowGroupParts(fileIndex, fileName, flag, false, 0, 0, capacity, 0, 0, false,
                    plannedRows, base, 0);
        }
        if (filtered && !alwaysMatches) {
            capHeld = false;
        }
        boolean closesOpenBatch = openRows > 0
                && (fileIndex != openFileIndex || flag != openAlwaysMatches);
        if (closesOpenBatch) {
            openRows = 0;
        }
        long rows = keptRows;
        boolean endsRead = capHeld && capLeft <= keptRows;
        if (endsRead) {
            rows = capLeft;
            ended = true;
        }
        if (capHeld) {
            capLeft -= rows;
        }

        int continuedRows = openRows;
        int firstRows = (int) Math.min(capacity - openRows, rows);
        long rest = rows - firstRows;
        int lastRows = rest == 0 ? firstRows : (int) (rest % capacity == 0 ? capacity : rest % capacity);
        long parts = 1 + rest / capacity + (rest % capacity == 0 ? 0 : 1);
        if (parts > Integer.MAX_VALUE) {
            // the footer's count, which no page has confirmed yet
            throw new ParquetReadException("Malformed Parquet metadata: the read takes " + keptRows + " rows from the row group, more than "
                    + Integer.MAX_VALUE + " batches of " + capacity + " rows");
        }
        int partCount = (int) parts;
        int rowsInLastBatch = partCount == 1 ? openRows + firstRows : lastRows;
        boolean lastOpen = !endsRead && !endsAtRowGroups && rowsInLastBatch < capacity;

        openRows = lastOpen ? rowsInLastBatch : 0;
        openFileIndex = fileIndex;
        openAlwaysMatches = flag;
        long rowsBefore = plannedRows;
        plannedRows += rows;
        return new RowGroupParts(fileIndex, fileName, flag, closesOpenBatch, keptRows,
                firstRows, capacity, partCount, lastOpen ? -lastRows : lastRows, endsRead, rowsBefore, base,
                continuedRows);
    }

    /// A row group's kept rows cut into parts, in row order, one per batch they fall into. The
    /// first part continues the batch the previous row group left open, unless [#closesOpenBatch()]
    /// closes that batch first, and every later part starts a batch. Every part closes its batch at
    /// its end, except a last part [#lastOpen()] leaves open for the next row group. A part is the
    /// row group's share of one batch, the same in every column; a column's share of a batch from
    /// one page is a segment (`FlatSegment`, `NestedSegment`).
    ///
    /// @param fileIndex the index in the read of the file every batch holding rows of the row group is
    ///        attributed to
    /// @param fileName that file's name
    /// @param alwaysMatches the always-match flag of every batch holding rows of the row group
    /// @param closesOpenBatch whether the batch the previous row group left open closes before this
    ///        row group's first row
    /// @param keptRows the rows the row group's unit reads
    /// @param firstRows rows of the first part
    /// @param capacity rows of every part between the first and the last
    /// @param partCount number of parts, `0` when the row group contributes no row
    /// @param signedLastRows rows of the last part, negated when the part leaves its batch open
    /// @param endsRead whether the row cap ends the read at the end of the last part
    /// @param readRowsBefore the rows the plan takes from every row group before this one, which is
    ///        the read's row this row group's first planned row is at
    /// @param base the sequence number of the row group's first row: the rows of the row groups
    ///        listed before it
    /// @param continuedRows rows the batch the first part continues holds from earlier row groups,
    ///        `0` when the first part starts a batch
    public record RowGroupParts(int fileIndex, String fileName, boolean alwaysMatches,
                           boolean closesOpenBatch, long keptRows, int firstRows, int capacity,
                           int partCount, int signedLastRows, boolean endsRead, long readRowsBefore,
                           long base, int continuedRows) {

        /// The sequence number of the row group's kept row `kept`, counted in the rows it keeps
        /// from its first, whether or not the plan takes it.
        public long sequence(long kept) {
            return base + kept;
        }

        /// The read's row of the row group's kept row `kept`, counted in the rows it keeps from its
        /// first; for a row the plan takes, or `plannedRows()` for the read's row past them.
        public long readRow(long kept) {
            return readRowsBefore + kept;
        }

        /// The read's row the batch holding the row group's first planned row starts at.
        public long batchStartRow() {
            return readRowsBefore - continuedRows;
        }

        /// Rows of part `i`.
        public int partRows(int i) {
            if (i == partCount - 1) {
                return Math.abs(signedLastRows);
            }
            return i == 0 ? firstRows : capacity;
        }

        /// Whether part `i` closes its batch at its end.
        public boolean closes(int i) {
            return i < partCount - 1 || signedLastRows > 0;
        }

        /// Whether the last part leaves its batch open for the next row group.
        public boolean lastOpen() {
            return partCount > 0 && signedLastRows < 0;
        }

        /// Rows of the parts before part `i`.
        public long rowsBefore(int i) {
            if (i == 0) {
                return 0;
            }
            return firstRows + (long) (i - 1) * capacity;
        }

        /// The rows the plan takes from the row group: its kept rows, or fewer where the row cap
        /// ends the read inside it.
        public long plannedRows() {
            return partCount == 0 ? 0 : rowsBefore(partCount - 1) + partRows(partCount - 1);
        }
    }
}
