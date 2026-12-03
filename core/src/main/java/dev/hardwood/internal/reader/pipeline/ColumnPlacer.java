/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.pipeline;

import dev.hardwood.internal.ExceptionContext;
import dev.hardwood.internal.reader.decode.PageDecoder;
import dev.hardwood.internal.reader.plan.BatchPlan;
import dev.hardwood.reader.ParquetReadException;

/// Places one column's pages, in page order, into the cells of the read's batch plan.
///
/// The placer follows the plan's [BatchPlan.RowGroupBatches]: it splits each page's kept records
/// into segments, one per batch they fall into, opens a cell at a batch's first record and seals
/// it when the batch holds every record it will hold. It checks the column against the plan, and
/// a column that holds more or fewer rows than the plan takes from a row group fails with a
/// `ParquetReadException`, the file's fault.
///
/// A record never spans two batches. A column without repetition seals a batch as soon as its
/// last planned record is placed, and is placed from its pages' metadata ([#place(PageTask)]). A
/// column with repetition is placed from its decoded pages ([#place(PageTask, PageDecoder.DecodedPage, boolean)]) and
/// seals a batch at the next record start, at the end of the row group or at the end of the read,
/// since a record's last values may lie on a later page: the values a page begins with before its
/// first record start go, as a segment of no records, into the cell holding the previous page's
/// last record. A column chunk whose first page begins inside a record fails, placed at that page,
/// and so does a page beginning inside a record the previous page's row mask drops or that begins
/// on a page the read skips.
///
/// A row group the column is not read in is passed in its place in page order ([#pass]): the batch
/// the column reads before it closes there where the plan closes it, as it would at the column's
/// first page of the row group, rather than at the next row group the column reads.
///
/// Records past the row cap are not placed: once the cell the cap ends is sealed, the placer
/// stops and reports the end of the read.
///
/// The placer decides; its [Sink] fills, completes and publishes, none of which the placer waits
/// for. Every method returns whether the column goes on: `false` once the read ended. The placer is
/// not thread-safe: the column calls it under the column lock, one page at a time in page order.
///
/// @param <C> the cell type
public final class ColumnPlacer<C> {

    /// What the placer's decisions act on.
    public interface Sink<C> {

        /// Opens the cell of a batch whose first record is the read's row `firstRow`.
        ///
        /// @param plannedRecords the records the plan puts in the batch when the plan closes it in
        ///        the row group it opens in, [FlatCell#UNKNOWN_RECORDS] otherwise
        /// @param capacity the records a cell of a column without repetition takes: the planned
        ///        records, or the batch capacity when the plan leaves the batch open
        C open(String fileName, boolean alwaysMatches, int plannedRecords, int capacity, long firstRow);

        /// Places the page's kept records `[recordStart, recordEnd)`, which hold its kept values
        /// `[valueStart, valueEnd)`, into `cell` after every segment placed so far.
        void add(C cell, PageTask page, int recordStart, int recordEnd, int valueStart, int valueEnd);

        /// Takes a cell that holds every record it will hold.
        void sealed(C cell);
    }

    private final Sink<C> sink;
    private final int batchCapacity;
    /// The column's path, for failures.
    private final String column;

    /// The batches of the row group being placed, `null` before the first page.
    private BatchPlan.RowGroupBatches rowGroupBatches;
    /// The row group of the column chunk the current row group's pages come from, for failures.
    private int rowGroup = ExceptionContext.UNKNOWN_ROW_GROUP;
    /// The ordinal of the page entered last, for failures.
    private int page = ExceptionContext.UNKNOWN_PAGE;
    /// The segment of [#rowGroupBatches] the next records go to.
    private int segment;
    /// Records the current plan segment still takes.
    private int segmentRowsLeft;
    /// Records of the current row group placed so far.
    private long rowsPlaced;
    /// Whether a page with values has been placed in the current column chunk.
    private boolean chunkStarted;
    /// Whether the last page placed in the current column chunk keeps its last record, which the
    /// next page's leading values continue.
    private boolean lastRecordKept;
    /// The chunk ordinal of the last page placed in the current column chunk.
    private int lastPageIndex;
    /// The cell of the batch holding the last record placed, `null` when that batch is sealed.
    private C openCell;
    private boolean stopped;

    /// @param batchCapacity the read's batch capacity, which every row group's batches must have
    /// @param column the column's path, which a failure the placer raises names
    public ColumnPlacer(Sink<C> sink, int batchCapacity, String column) {
        this.sink = sink;
        this.batchCapacity = batchCapacity;
        this.column = column;
    }

    /// Places the next page of a column without repetition, whose kept records its metadata
    /// gives, one value each: enters its row group if it starts one, then places its records.
    ///
    /// @return whether the column goes on
    public boolean place(PageTask page) {
        if (!enter(page)) {
            return false;
        }
        return placeRecords(page, page.records());
    }

    /// Places the next page of a column decoded through levels, from its decoded records: one record
    /// per value for a column without repetition, records at its repetition levels' zeros otherwise.
    ///
    /// @param repeated whether the column has repetition
    /// @return whether the column goes on
    /// @throws ParquetReadException if the page begins inside a record that its column chunk does
    ///         not start before it, that begins on a page the read skips, or that the previous
    ///         page's row mask drops
    public boolean place(PageTask page, PageDecoder.DecodedPage decoded, boolean repeated) {
        if (!enter(page)) {
            return false;
        }
        return repeated ? placeRecordsWithRepetition(page, decoded) : placeRecords(page, decoded.records());
    }

    /// Enters the page's row group if it starts one.
    private boolean enter(PageTask page) {
        if (stopped) {
            return false;
        }
        if (page.batches == rowGroupBatches) {
            this.page = page.pageIndex;
            return true;
        }
        if (!enterRowGroup(page.batches)) {
            return false;
        }
        rowGroup = page.rowGroup;
        this.page = page.pageIndex;
        return true;
    }

    /// Passes a row group the column is not read in, at its place in the column's page order: ends
    /// the row group before it and seals a batch the plan closes before it, as entering it would,
    /// and counts every record the plan takes from it as placed. Ends the read where the row cap
    /// ends it in the row group.
    ///
    /// @param rowGroup the row group of the column chunk the column is not read in, for failures
    /// @return whether the column goes on
    public boolean pass(BatchPlan.RowGroupBatches batches, int rowGroup) {
        if (stopped) {
            return false;
        }
        if (!enterRowGroup(batches)) {
            return false;
        }
        this.rowGroup = rowGroup;
        this.page = ExceptionContext.UNKNOWN_PAGE;
        segment = Math.max(0, batches.segmentCount() - 1);
        segmentRowsLeft = 0;
        rowsPlaced = batches.plannedRows();
        if (batches.endsRead()) {
            endRead();
            return false;
        }
        return true;
    }

    /// Ends the stream of pages: checks the last row group, and ends the read.
    public void end() {
        if (!stopped && finishRowGroup()) {
            endRead();
        }
    }

    /// Stops where the read failed between two work items. Every column that placed every record
    /// the plan takes from its last row group ends its batch at the same row there, so the open
    /// cell, if any, is sealed; a column short of the plan holds a batch no other column ends at
    /// that row, and its open cell is returned unsealed, as [#abandonOpenCell] does. The
    /// shortfall is attached to `failure` as a suppressed `ParquetReadException` naming the file,
    /// row group and column, since a failure between work items can be one every column shares.
    ///
    /// @param failure the failure that ended the read
    /// @return the open cell, unsealed, if the column is short of the plan; `null` otherwise
    public C sealOpenCell(Throwable failure) {
        if (stopped) {
            return null;
        }
        stopped = true;
        if (!placedRowGroup()) {
            failure.addSuppressed(ExceptionContext.addReadContext(rowGroupBatches.fileName(), rowGroup, column,
                    shortOfPlan()));
            C cell = openCell;
            openCell = null;
            return cell;
        }
        sealOpen();
        return null;
    }

    /// Whether the column placed every record the plan takes from its current row group.
    private boolean placedRowGroup() {
        BatchPlan.RowGroupBatches batches = rowGroupBatches;
        return batches == null || segment >= batches.segmentCount() - 1 && segmentRowsLeft == 0;
    }

    /// The column's rows fall short of its row group's `num_rows`: a file's fault.
    private ParquetReadException shortOfPlan() {
        return new ParquetReadException("Invalid column chunk: the column holds " + rowsPlaced + " of the "
                + rowGroupBatches.plannedRows() + " rows the read takes from its row group");
    }

    /// Stops without sealing the open cell, and returns it: the read failed inside a work item,
    /// at a row the other columns read past, so the cell's partial batch is not published.
    ///
    /// @return the open cell, `null` if there is none
    public C abandonOpenCell() {
        C cell = stopped ? null : openCell;
        openCell = null;
        stopped = true;
        return cell;
    }

    /// Whether the column places nothing more: the read ended in it, or its placement was stopped
    /// at a failure.
    public boolean stopped() {
        return stopped;
    }

    /// The read's row the column's next record is at: the plan's rows before the current row
    /// group and the records placed in it, every planned record of a row group the column is not
    /// read in counted. `0` before the first page.
    public long nextRow() {
        BatchPlan.RowGroupBatches batches = rowGroupBatches;
        if (batches == null) {
            return 0;
        }
        return batches.readRowsBefore() + rowsPlaced;
    }

    /// The key of the column's next record: its row group's base and the records placed in it,
    /// every planned record of a row group the column is not read in counted. `0` before the first
    /// page.
    public long nextKey() {
        BatchPlan.RowGroupBatches batches = rowGroupBatches;
        if (batches == null) {
            return 0;
        }
        return batches.base() + rowsPlaced;
    }

    /// Places `records` records of a column without repetition, where record `r` is value `r`: such
    /// a page has no repetition levels, and no fixed-size list, whose records only those give.
    private boolean placeRecords(PageTask page, int records) {
        int r = 0;
        while (r < records) {
            if (segmentRowsLeft == 0) {
                nextSegment();
            }
            C cell = openCell != null ? openCell : open();
            int count = Math.min(segmentRowsLeft, records - r);
            add(cell, page, r, r + count, r, r + count);
            r += count;
            if (segmentRowsLeft == 0 && rowGroupBatches.closes(segment) && !closeSegmentBatch()) {
                return false;
            }
        }
        return true;
    }

    /// Places the records of a decoded page of a column with repetition. The batch of a
    /// complete plan segment is sealed at the next record start.
    private boolean placeRecordsWithRepetition(PageTask page, PageDecoder.DecodedPage decoded) {
        if (decoded.size() == 0) {
            return true;
        }
        if (decoded.leadingValues() > 0) {
            if (!chunkStarted) {
                throw new ParquetReadException("Invalid column chunk: first repetition level must be 0 but was "
                        + decoded.firstRepetitionLevel());
            }
            if (page.pageIndex != lastPageIndex + 1) {
                throw new ParquetReadException("Invalid column chunk: first repetition level of page " + page.pageIndex
                        + " must be 0 after page " + lastPageIndex + ", the last page read before it, but was "
                        + decoded.firstRepetitionLevel());
            }
            if (!lastRecordKept) {
                throw new ParquetReadException("Invalid column chunk: first repetition level must be 0 after a page "
                        + "whose row mask drops its last record, but was " + decoded.firstRepetitionLevel());
            }
            // The values continue the last record placed, which the open cell holds: a cell of a
            // column with repetition is sealed only at a record start or at the end of its chunk.
            if (openCell == null) {
                throw new IllegalStateException("A page continues a record no open batch holds");
            }
            sink.add(openCell, page, 0, 0, 0, decoded.leadingValues());
        }
        chunkStarted = true;
        lastRecordKept = decoded.keepsLastRecord();
        lastPageIndex = page.pageIndex;
        int records = decoded.records();
        int r = 0;
        while (r < records) {
            if (segmentRowsLeft == 0 && !closeSegmentAtRecordStart()) {
                return false;
            }
            C cell = openCell != null ? openCell : open();
            int count = Math.min(segmentRowsLeft, records - r);
            add(cell, page, r, r + count, decoded.recordStart(r), decoded.recordStart(r + count));
            r += count;
        }
        return true;
    }

    private void add(C cell, PageTask page, int recordStart, int recordEnd, int valueStart, int valueEnd) {
        sink.add(cell, page, recordStart, recordEnd, valueStart, valueEnd);
        int count = recordEnd - recordStart;
        segmentRowsLeft -= count;
        rowsPlaced += count;
    }

    /// Opens the cell of the current plan segment's batch at the column's next record. A cell
    /// takes the plan's records, or a full batch when the plan leaves the batch open past this
    /// row group.
    private C open() {
        boolean closes = rowGroupBatches.closes(segment);
        C cell = sink.open(rowGroupBatches.fileName(), rowGroupBatches.alwaysMatches(),
                closes ? segmentRowsLeft : FlatCell.UNKNOWN_RECORDS, closes ? segmentRowsLeft : batchCapacity,
                nextRow());
        openCell = cell;
        return cell;
    }

    /// Moves to the next row group's batches: checks the column placed every record the plan takes
    /// from the row group it leaves, seals a batch the plan closes at that row group's end or before
    /// the new row group, and takes the new row group's batches.
    private boolean enterRowGroup(BatchPlan.RowGroupBatches batches) {
        // A batch of a column with repetition that the row cap ends waits for its last record to
        // complete, which the first page past the cap shows.
        if (!finishRowGroup()) {
            return false;
        }
        if (batches.workItemIndex() < 0) {
            throw new IllegalStateException("Batch plan mismatch: the column reached a row group past the row cap that ended the read");
        }
        if (batches.capacity() != batchCapacity) {
            throw new IllegalStateException("Batch plan mismatch: the plan's batch capacity is "
                    + batches.capacity() + ", the column's " + batchCapacity);
        }
        if (batches.closesOpenBatch()) {
            sealOpen();
        }
        rowGroupBatches = batches;
        rowsPlaced = 0;
        chunkStarted = false;
        int segmentCount = batches.segmentCount();
        segment = 0;
        segmentRowsLeft = segmentCount > 0 ? batches.segmentRows(0) : 0;
        return true;
    }

    /// Ends the current row group: fails unless the column placed every record the plan takes
    /// from it, then seals a batch the plan closes at its end that is still open, which is a
    /// batch of a column with repetition waiting for its last record to complete.
    private boolean finishRowGroup() {
        BatchPlan.RowGroupBatches batches = rowGroupBatches;
        if (batches == null) {
            return true;
        }
        int last = batches.segmentCount() - 1;
        if (!placedRowGroup()) {
            // placed at the last page of the row group it falls short in, not at the page that
            // finds it, which may lie in the next
            throw ExceptionContext.addReadContext(batches.fileName(), rowGroup, column, page, shortOfPlan());
        }
        if (last >= 0 && batches.closes(last) && openCell != null) {
            return closeSegmentBatch();
        }
        return true;
    }

    /// At a record start with the current plan segment complete: seals its batch where the plan
    /// closes it and moves to the next segment.
    private boolean closeSegmentAtRecordStart() {
        if (rowGroupBatches.closes(segment) && openCell != null && !closeSegmentBatch()) {
            return false;
        }
        nextSegment();
        return true;
    }

    /// Seals the batch the current plan segment closes, and ends the read when the row cap ends it
    /// there.
    private boolean closeSegmentBatch() {
        sealOpen();
        if (rowGroupBatches.endsRead() && segment == rowGroupBatches.segmentCount() - 1) {
            endRead();
            return false;
        }
        return true;
    }

    /// Moves to the row group's next plan segment once the current one is complete.
    ///
    /// @throws ParquetReadException if the plan takes no more records from the row group: the
    ///         column holds more rows than its row group's `num_rows`, a file's fault
    private void nextSegment() {
        if (segment + 1 >= rowGroupBatches.segmentCount()) {
            throw new ParquetReadException("Invalid column chunk: the column holds more than the "
                    + rowGroupBatches.plannedRows() + " rows the read takes from its row group");
        }
        segment++;
        segmentRowsLeft = rowGroupBatches.segmentRows(segment);
    }

    /// Seals the open cell, if any.
    private void sealOpen() {
        C cell = openCell;
        if (cell != null) {
            openCell = null;
            sink.sealed(cell);
        }
    }

    /// Seals the open cell, if any, and ends the read.
    private void endRead() {
        sealOpen();
        stopped = true;
    }
}
