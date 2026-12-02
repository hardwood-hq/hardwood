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
/// order, as it computes their fetch plans, and hands each row group's [RowGroupBatches] to every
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
/// - where the read ends inside a row group, at its row limit or the end of its physical window
///   ([dev.hardwood.internal.reader.plan.UnitListing#limit()]): after the row group's kept rows
///   before that end;
/// - at a filtered read's matching-row cap, which ends the read. It is held only while every row
///   group planned so far that keeps rows was proven to match in full, where its kept rows are
///   matching rows, and dropped for the rest of the read at the first one that keeps rows and was
///   not. Only the batch plan knows this: a row group the listing could not prove may keep no rows
///   once its Bloom filters, dictionaries and page index are read, and then leaves the cap held;
/// - at the end of the read.
///
/// A row group that keeps no row takes no part: it closes no batch and drops no cap. Every input
/// is known once a row group's fetch plans are: the kept rows come from the row ranges its page
/// masks apply, which apply to every decoded column of the row group or to none.
///
/// Planning is synchronized, since the read's planning jobs, one at a time, may run on different
/// threads.
public final class BatchPlan {

    /// The plan of a row group after the read ended; no column reaches it.
    private static final RowGroupBatches AFTER_END =
            new RowGroupBatches(-1, null, false, false, 0, 0, 0, 0, 0, false, -1, 0);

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
    /// Whether the matching-row cap still applies, and how many rows it leaves.
    private boolean capHeld;
    private long capLeft;
    /// Whether a row group planned so far ended the read.
    private boolean ended;
    /// The rows the plan takes from every row group planned so far.
    private long plannedRows;

    /// @param capacity the read's batch capacity, in rows
    /// @param endsAtRowGroups whether every batch ends at the end of its row group
    /// @param filtered whether a filter is installed, so that the always-match flag splits batches
    public BatchPlan(int capacity, boolean endsAtRowGroups, boolean filtered) {
        this(capacity, endsAtRowGroups, filtered, 0);
    }

    /// @param capacity the read's batch capacity, in rows
    /// @param endsAtRowGroups whether every batch ends at the end of its row group
    /// @param filtered whether a filter is installed, so that the always-match flag splits batches
    /// @param matchCap a filtered read's cap on matching rows, `0` for none
    /// @throws IllegalArgumentException if `matchCap` is negative, or set on an unfiltered read,
    ///         whose row limit ends it at each row group's limit instead
    public BatchPlan(int capacity, boolean endsAtRowGroups, boolean filtered, long matchCap) {
        if (capacity <= 0) {
            throw new IllegalArgumentException("Batch capacity must be positive, got " + capacity);
        }
        if (matchCap < 0) {
            throw new IllegalArgumentException("Matching-row cap must not be negative, got " + matchCap);
        }
        if (matchCap > 0 && !filtered) {
            throw new IllegalArgumentException("A matching-row cap needs a filter, got " + matchCap
                    + " on an unfiltered read");
        }
        this.capacity = capacity;
        this.endsAtRowGroups = endsAtRowGroups;
        this.filtered = filtered;
        this.capHeld = matchCap > 0;
        this.capLeft = matchCap;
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

    public int capacity() {
        return capacity;
    }

    /// Plans the batches of the next row group of the read.
    ///
    /// @param workItemIndex the row group's position in the work list, which must be the one after
    ///        the last planned
    /// @param fileIndex the index of the row group's file in the read
    /// @param fileName the name of the row group's file
    /// @param alwaysMatches whether statistics proved every row of the row group matches the filter
    /// @param keptRows the rows of the row group its page masks keep, all of them when none apply
    public RowGroupBatches plan(int workItemIndex, int fileIndex, String fileName, boolean alwaysMatches,
                                long keptRows) {
        return plan(workItemIndex, fileIndex, fileName, alwaysMatches, keptRows, Long.MAX_VALUE);
    }

    /// Plans the batches of the next row group of the read, which ends the read after its first
    /// `endRows` kept rows unless that is more than it keeps.
    ///
    /// @param workItemIndex the row group's position in the work list, which must be the one after
    ///        the last planned
    /// @param fileIndex the index of the row group's file in the read
    /// @param fileName the name of the row group's file
    /// @param alwaysMatches whether statistics proved every row of the row group matches the filter
    /// @param keptRows the rows of the row group its page masks keep, all of them when none apply
    /// @param endRows the kept rows of the row group before the read ends in it, at its row limit
    ///        or the end of its physical window; `Long.MAX_VALUE` where the read does not end in
    ///        it, and positive where the row group keeps rows
    public synchronized RowGroupBatches plan(int workItemIndex, int fileIndex, String fileName,
                                             boolean alwaysMatches, long keptRows, long endRows) {
        if (workItemIndex != nextWorkItem) {
            throw new IllegalStateException("Batch plan expects work item " + nextWorkItem
                    + " next, got " + workItemIndex);
        }
        if (keptRows < 0) {
            throw new IllegalArgumentException("Kept rows must not be negative, got " + keptRows);
        }
        nextWorkItem++;
        boolean flag = filtered && alwaysMatches;
        if (ended) {
            return AFTER_END;
        }
        if (keptRows == 0) {
            return new RowGroupBatches(workItemIndex, fileName, flag, false, 0, 0, capacity, 0, 0, false,
                    plannedRows, 0);
        }
        if (endRows <= 0) {
            throw new IllegalArgumentException("A row group that keeps rows ends the read after at least one, got "
                    + endRows);
        }
        boolean closesOpenBatch = openRows > 0
                && (fileIndex != openFileIndex || flag != openAlwaysMatches);
        if (closesOpenBatch) {
            openRows = 0;
        }
        if (!alwaysMatches) {
            capHeld = false;
        }
        long rows = keptRows;
        boolean endsRead = false;
        if (capHeld && capLeft <= rows) {
            rows = capLeft;
            endsRead = true;
        }
        if (endRows <= rows) {
            rows = endRows;
            endsRead = true;
        }
        ended = endsRead;
        if (capHeld) {
            capLeft -= rows;
        }

        int continuedRows = openRows;
        int firstRows = (int) Math.min(capacity - openRows, rows);
        long rest = rows - firstRows;
        int lastRows = rest == 0 ? firstRows : (int) (rest % capacity == 0 ? capacity : rest % capacity);
        long segments = 1 + rest / capacity + (rest % capacity == 0 ? 0 : 1);
        if (segments > Integer.MAX_VALUE) {
            // the footer's count, which no page has confirmed yet
            throw new ParquetReadException("Malformed Parquet metadata: the read takes " + keptRows + " rows from the row group, more than "
                    + Integer.MAX_VALUE + " batches of " + capacity + " rows");
        }
        int segmentCount = (int) segments;
        int rowsInLastBatch = segmentCount == 1 ? openRows + firstRows : lastRows;
        boolean lastOpen = !endsRead && !endsAtRowGroups && rowsInLastBatch < capacity;

        openRows = lastOpen ? rowsInLastBatch : 0;
        openFileIndex = fileIndex;
        openAlwaysMatches = flag;
        long rowsBefore = plannedRows;
        plannedRows += rows;
        return new RowGroupBatches(workItemIndex, fileName, flag, closesOpenBatch, keptRows,
                firstRows, capacity, segmentCount, lastOpen ? -lastRows : lastRows, endsRead, rowsBefore,
                continuedRows);
    }

    /// The batches of one row group, as segments of its kept rows in row order. The first segment
    /// continues the batch the previous row group left open, unless [#closesOpenBatch()] closes
    /// that batch first, and every later segment starts a batch. Every segment closes its batch at
    /// its end, except a last segment [#lastOpen()] leaves open for the next row group.
    ///
    /// @param workItemIndex the row group's position in the work list
    /// @param fileName the file every batch holding rows of the row group is attributed to
    /// @param alwaysMatches the always-match flag of every batch holding rows of the row group
    /// @param closesOpenBatch whether the batch the previous row group left open closes before
    ///        this row group's first row
    /// @param keptRows the rows of the row group its page masks keep
    /// @param firstRows rows of the first segment
    /// @param capacity rows of every segment between the first and the last
    /// @param segmentCount number of segments, `0` when the row group contributes no row
    /// @param signedLastRows rows of the last segment, negated when the segment leaves its batch
    ///        open
    /// @param endsRead whether the read ends at the end of the last segment
    /// @param readRowsBefore the rows the plan takes from every row group before this one, which
    ///        is the read's row this row group's first planned row is at
    /// @param continuedRows rows the batch the first segment continues holds from earlier row
    ///        groups, `0` when the first segment starts a batch
    public record RowGroupBatches(int workItemIndex, String fileName, boolean alwaysMatches,
                           boolean closesOpenBatch, long keptRows, int firstRows, int capacity,
                           int segmentCount, int signedLastRows, boolean endsRead, long readRowsBefore,
                           int continuedRows) {

        /// The read's row the batch holding the row group's first planned row starts at.
        long batchStartRow() {
            return readRowsBefore - continuedRows;
        }

        /// Rows of segment `i`.
        public int segmentRows(int i) {
            if (i == segmentCount - 1) {
                return Math.abs(signedLastRows);
            }
            return i == 0 ? firstRows : capacity;
        }

        /// Whether segment `i` closes its batch at its end.
        public boolean closes(int i) {
            return i < segmentCount - 1 || signedLastRows > 0;
        }

        /// Whether the last segment leaves its batch open for the next row group.
        public boolean lastOpen() {
            return segmentCount > 0 && signedLastRows < 0;
        }

        /// Rows of the segments before segment `i`.
        public long rowsBefore(int i) {
            if (i == 0) {
                return 0;
            }
            return firstRows + (long) (i - 1) * capacity;
        }

        /// The rows the plan takes from the row group: its kept rows, or fewer where the read ends
        /// inside it.
        public long plannedRows() {
            return segmentCount == 0 ? 0 : rowsBefore(segmentCount - 1) + segmentRows(segmentCount - 1);
        }
    }
}
