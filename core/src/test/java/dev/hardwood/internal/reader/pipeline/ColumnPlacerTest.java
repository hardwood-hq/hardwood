/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.pipeline;

import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.Test;

import dev.hardwood.internal.reader.decode.PageDecoder;
import dev.hardwood.internal.reader.decode.PageTrimmer;
import dev.hardwood.internal.reader.plan.BatchPlan;
import dev.hardwood.internal.reader.plan.NeededPage;
import dev.hardwood.internal.reader.select.PageRowMask;
import dev.hardwood.metadata.PageLocation;
import dev.hardwood.reader.ParquetReadException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/// Placement of pages into the cells of a batch plan, against a sink that records what the
/// placer decides: pages of a column without repetition from their metadata, and decoded pages
/// of a column with repetition.
class ColumnPlacerTest {

    private static final String FILE_A = "a.parquet";
    private static final String FILE_B = "b.parquet";

    /// The ordinal [#nestedPage(BatchPlan.RowGroupParts)] gives its next page.
    private int nextPageIndex;

    @Test
    void aFlatPageSplitsIntoOneSegmentPerBatch() {
        BatchPlan plan = new BatchPlan(4, false, false, 0);
        BatchPlan.RowGroupParts rowGroup = plan.plan(0, 0, FILE_A, false, 10, 0);
        RecordingSink sink = new RecordingSink();
        ColumnPlacer<TestCell> placer = new ColumnPlacer<>(sink, 4);

        assertThat(placer.place(flatPage(rowGroup, 10))).isTrue();

        assertThat(sink.segments).containsExactly(
                "cell 0: records [0, 4) values [0, 4)",
                "cell 1: records [4, 8) values [4, 8)",
                "cell 2: records [8, 10) values [8, 10)");
        // The plan leaves the last batch open for a next row group.
        assertThat(sink.sealed).containsExactly("cell 0: 4 records, 4 values", "cell 1: 4 records, 4 values");

        placer.end();

        assertThat(sink.sealed).containsExactly("cell 0: 4 records, 4 values", "cell 1: 4 records, 4 values",
                "cell 2: 2 records, 2 values");
        assertThat(placer.stopped()).isTrue();
    }

    @Test
    void aBatchContinuesOnTheNextPage() {
        BatchPlan plan = new BatchPlan(4, false, false, 0);
        BatchPlan.RowGroupParts rowGroup = plan.plan(0, 0, FILE_A, false, 6, 0);
        RecordingSink sink = new RecordingSink();
        ColumnPlacer<TestCell> placer = new ColumnPlacer<>(sink, 4);

        placer.place(flatPage(rowGroup, 3));
        placer.place(flatPage(rowGroup, 3));

        assertThat(sink.segments).containsExactly(
                "cell 0: records [0, 3) values [0, 3)",
                "cell 0: records [0, 1) values [0, 1)",
                "cell 1: records [1, 3) values [1, 3)");
        assertThat(sink.opened).containsExactly("cell 0: capacity 4, from row 0", "cell 1: capacity 4, from row 4");
    }

    @Test
    void aCellTakesTheRowsOfABatchThePlanClosesAndAFullBatchOtherwise() {
        RecordingSink closed = new RecordingSink();
        ColumnPlacer<TestCell> closing = new ColumnPlacer<>(closed, 4);
        closing.place(flatPage(new BatchPlan(4, true, false, 0).plan(0, 0, FILE_A, false, 6, 0), 6));

        RecordingSink open = new RecordingSink();
        ColumnPlacer<TestCell> leaving = new ColumnPlacer<>(open, 4);
        leaving.place(flatPage(new BatchPlan(4, false, false, 0).plan(0, 0, FILE_A, false, 6, 0), 6));

        assertThat(closed.opened).containsExactly("cell 0: capacity 4, from row 0", "cell 1: capacity 2, from row 4");
        assertThat(open.opened).containsExactly("cell 0: capacity 4, from row 0", "cell 1: capacity 4, from row 4");
    }

    @Test
    void aCellOpensAtTheReadsRowOfItsFirstRecord() {
        BatchPlan plan = new BatchPlan(4, false, false, 0);
        BatchPlan.RowGroupParts first = plan.plan(0, 0, FILE_A, false, 4, 0);
        BatchPlan.RowGroupParts second = plan.plan(1, 0, FILE_A, false, 6, 0);
        RecordingSink sink = new RecordingSink();
        ColumnPlacer<TestCell> placer = new ColumnPlacer<>(sink, 4);

        placer.place(flatPage(first, 4));
        assertThat(placer.nextRow()).isEqualTo(4);
        placer.place(flatPage(second, 6));

        assertThat(sink.opened).containsExactly("cell 0: capacity 4, from row 0", "cell 1: capacity 4, from row 4",
                "cell 2: capacity 4, from row 8");
        assertThat(placer.nextRow()).isEqualTo(10);
    }

    @Test
    void theRowCapEndsTheReadInsideAPage() {
        BatchPlan plan = new BatchPlan(4, false, false, 6);
        BatchPlan.RowGroupParts rowGroup = plan.plan(0, 0, FILE_A, false, 10, 0);
        RecordingSink sink = new RecordingSink();
        ColumnPlacer<TestCell> placer = new ColumnPlacer<>(sink, 4);

        assertThat(placer.place(flatPage(rowGroup, 10))).isFalse();

        assertThat(sink.sealed).containsExactly("cell 0: 4 records, 4 values", "cell 1: 2 records, 2 values");
        assertThat(placer.stopped()).isTrue();
        assertThat(placer.place(flatPage(rowGroup, 10))).as("nothing is placed past the end").isFalse();
        assertThat(sink.segments).hasSize(2);
    }

    /// A page beginning inside a record continues the last record placed, in the cell that holds
    /// it, and that cell is sealed only at the next record start.
    @Test
    void leadingValuesContinueTheLastRecordsBatch() {
        BatchPlan plan = new BatchPlan(2, false, false, 0);
        BatchPlan.RowGroupParts rowGroup = plan.plan(0, 0, FILE_A, false, 4, 0);
        RecordingSink sink = new RecordingSink();
        ColumnPlacer<TestCell> placer = new ColumnPlacer<>(sink, 2);

        placer.place(nestedPage(rowGroup), decodedPage(0, 1, 0, 1, 0));

        assertThat(sink.sealed).containsExactly("cell 0: 2 records, 4 values");

        placer.place(nestedPage(rowGroup), decodedPage(1, 1, 0, 1));

        assertThat(sink.segments).containsExactly(
                "cell 0: records [0, 2) values [0, 4)",
                "cell 1: records [2, 3) values [4, 5)",
                "cell 1: records [0, 0) values [0, 2)",
                "cell 1: records [0, 1) values [2, 4)");
        assertThat(sink.sealed).as("the last record may continue on a later page").hasSize(1);

        placer.end();

        assertThat(sink.sealed).containsExactly("cell 0: 2 records, 4 values", "cell 1: 2 records, 5 values");
    }

    @Test
    void aChunkBeginningInsideARecordFails() {
        BatchPlan plan = new BatchPlan(2, false, false, 0);
        BatchPlan.RowGroupParts rowGroup = plan.plan(0, 0, FILE_A, false, 1, 0);
        ColumnPlacer<TestCell> placer = new ColumnPlacer<>(new RecordingSink(), 2);

        assertThatThrownBy(() -> placer.place(nestedPage(rowGroup), decodedPage(1, 0)))
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("Invalid column chunk: first repetition level must be 0 but was 1");
    }

    /// The check runs per column chunk: a later row group's chunk beginning inside a record fails
    /// too, rather than continuing the previous chunk's last record.
    @Test
    void everyChunkMustBeginWithARecord() {
        BatchPlan plan = new BatchPlan(4, false, false, 0);
        BatchPlan.RowGroupParts first = plan.plan(0, 0, FILE_A, false, 1, 0);
        BatchPlan.RowGroupParts second = plan.plan(1, 0, FILE_A, false, 1, 0);
        ColumnPlacer<TestCell> placer = new ColumnPlacer<>(new RecordingSink(), 4);
        placer.place(nestedPage(first), decodedPage(0, 1));

        assertThatThrownBy(() -> placer.place(nestedPage(second), decodedPage(2, 0)))
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("Invalid column chunk: first repetition level must be 0 but was 2");
    }

    /// A page beginning inside a record continues the last record of the page before it, which
    /// that page's row mask dropped: its leading values belong to no kept record.
    @Test
    void leadingValuesAfterAMaskedPageDroppingItsLastRecordFail() {
        BatchPlan plan = new BatchPlan(4, false, false, 0);
        BatchPlan.RowGroupParts rowGroup = plan.plan(0, 0, FILE_A, false, 3, 0);
        ColumnPlacer<TestCell> placer = new ColumnPlacer<>(new RecordingSink(), 4);
        placer.place(nestedPage(rowGroup), maskedPage(PageRowMask.of(new int[]{ 0, 2 }), 0, 1, 0, 0, 1, 0, 0, 1));

        assertThatThrownBy(() -> placer.place(nestedPage(rowGroup), decodedPage(1, 0)))
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("Invalid column chunk: first repetition level must be 0 after a page whose row mask "
                        + "drops its last record, but was 1");
    }

    /// A masked page that keeps its last record is continued by the next page's leading values.
    @Test
    void leadingValuesContinueTheKeptLastRecordOfAMaskedPage() {
        BatchPlan plan = new BatchPlan(4, false, false, 0);
        BatchPlan.RowGroupParts rowGroup = plan.plan(0, 0, FILE_A, false, 3, 0);
        RecordingSink sink = new RecordingSink();
        ColumnPlacer<TestCell> placer = new ColumnPlacer<>(sink, 4);

        placer.place(nestedPage(rowGroup), maskedPage(PageRowMask.of(new int[]{ 3, 5 }), 0, 1, 0, 0, 1, 0, 0, 1));
        placer.place(nestedPage(rowGroup), decodedPage(1, 0));
        placer.end();

        assertThat(sink.segments).containsExactly(
                "cell 0: records [0, 2) values [0, 3)",
                "cell 0: records [0, 0) values [0, 1)",
                "cell 0: records [0, 1) values [1, 2)");
        assertThat(sink.sealed).containsExactly("cell 0: 3 records, 5 values");
    }

    /// A page beginning inside a record continues the last record of a page the read skips: its
    /// leading values belong to no record placed.
    @Test
    void leadingValuesAfterASkippedPageFail() {
        BatchPlan plan = new BatchPlan(4, false, false, 0);
        BatchPlan.RowGroupParts rowGroup = plan.plan(0, 0, FILE_A, false, 3, 0);
        ColumnPlacer<TestCell> placer = new ColumnPlacer<>(new RecordingSink(), 4);
        placer.place(nestedPage(rowGroup, 0), decodedPage(0, 1, 0));

        assertThatThrownBy(() -> placer.place(nestedPage(rowGroup, 2), decodedPage(1, 0)))
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("Invalid column chunk: first repetition level of page 2 must be 0 after page 0, "
                        + "the last page read before it, but was 1");
    }

    /// An empty page between two pages of one record leaves that record open for the second.
    @Test
    void leadingValuesContinueTheLastRecordPastAnEmptyPage() {
        BatchPlan plan = new BatchPlan(4, false, false, 0);
        BatchPlan.RowGroupParts rowGroup = plan.plan(0, 0, FILE_A, false, 2, 0);
        RecordingSink sink = new RecordingSink();
        ColumnPlacer<TestCell> placer = new ColumnPlacer<>(sink, 4);

        placer.place(nestedPage(rowGroup), decodedPage(0, 1));
        placer.place(nestedPage(rowGroup), decodedPage());
        placer.place(nestedPage(rowGroup), decodedPage(1, 0));
        placer.end();

        assertThat(sink.segments).containsExactly(
                "cell 0: records [0, 1) values [0, 2)",
                "cell 0: records [0, 0) values [0, 1)",
                "cell 0: records [0, 1) values [1, 2)");
        assertThat(sink.sealed).containsExactly("cell 0: 2 records, 4 values");
    }

    /// An empty page after a skipped one does not hide the skip.
    @Test
    void leadingValuesAfterASkippedAndAnEmptyPageFail() {
        BatchPlan plan = new BatchPlan(4, false, false, 0);
        BatchPlan.RowGroupParts rowGroup = plan.plan(0, 0, FILE_A, false, 3, 0);
        ColumnPlacer<TestCell> placer = new ColumnPlacer<>(new RecordingSink(), 4);
        placer.place(nestedPage(rowGroup, 0), decodedPage(0, 1, 0));
        placer.place(nestedPage(rowGroup, 2), decodedPage());

        assertThatThrownBy(() -> placer.place(nestedPage(rowGroup, 3), decodedPage(1, 0)))
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("Invalid column chunk: first repetition level of page 3 must be 0 after page 0, "
                        + "the last page read before it, but was 1");
    }

    /// An empty first page holds no record for the next page to continue.
    @Test
    void aChunkBeginningInsideARecordAfterAnEmptyPageFails() {
        BatchPlan plan = new BatchPlan(2, false, false, 0);
        BatchPlan.RowGroupParts rowGroup = plan.plan(0, 0, FILE_A, false, 1, 0);
        ColumnPlacer<TestCell> placer = new ColumnPlacer<>(new RecordingSink(), 2);
        placer.place(nestedPage(rowGroup), decodedPage());

        assertThatThrownBy(() -> placer.place(nestedPage(rowGroup), decodedPage(1, 0)))
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("Invalid column chunk: first repetition level must be 0 but was 1");
    }

    /// The batch the row cap ends waits for its last record, which continues on the next page.
    @Test
    void theRowCapWaitsForTheLastRecordToComplete() {
        BatchPlan plan = new BatchPlan(4, false, false, 1);
        BatchPlan.RowGroupParts rowGroup = plan.plan(0, 0, FILE_A, false, 3, 0);
        RecordingSink sink = new RecordingSink();
        ColumnPlacer<TestCell> placer = new ColumnPlacer<>(sink, 4);

        assertThat(placer.place(nestedPage(rowGroup), decodedPage(0, 1))).isTrue();
        assertThat(placer.stopped()).isFalse();

        assertThat(placer.place(nestedPage(rowGroup), decodedPage(1, 0, 1))).isFalse();

        assertThat(sink.sealed).containsExactly("cell 0: 1 records, 3 values");
        assertThat(placer.stopped()).isTrue();
    }

    @Test
    void aFixedSizeListPageStartsARecordEveryKValues() {
        BatchPlan plan = new BatchPlan(2, false, false, 0);
        BatchPlan.RowGroupParts rowGroup = plan.plan(0, 0, FILE_A, false, 3, 0);
        RecordingSink sink = new RecordingSink();
        ColumnPlacer<TestCell> placer = new ColumnPlacer<>(sink, 2);
        PageDecoder.DecodedPage page = new PageDecoder.DecodedPage(9, null, null, 3, null, null, null);

        placer.place(nestedPage(rowGroup), page);
        placer.end();

        assertThat(sink.segments).containsExactly(
                "cell 0: records [0, 2) values [0, 6)",
                "cell 1: records [2, 3) values [6, 9)");
    }

    @Test
    void aBatchOpenAcrossFilesClosesBeforeTheNextFile() {
        BatchPlan plan = new BatchPlan(4, false, false, 0);
        BatchPlan.RowGroupParts first = plan.plan(0, 0, FILE_A, false, 3, 0);
        BatchPlan.RowGroupParts second = plan.plan(1, 1, FILE_B, false, 3, 0);
        RecordingSink sink = new RecordingSink();
        ColumnPlacer<TestCell> placer = new ColumnPlacer<>(sink, 4);

        placer.place(flatPage(first, 3));
        assertThat(sink.sealed).isEmpty();
        placer.place(flatPage(second, 3));

        assertThat(sink.sealed).containsExactly("cell 0: 3 records, 3 values");
        assertThat(sink.cells.get(0).fileName).isEqualTo(FILE_A);
        assertThat(sink.cells.get(1).fileName).isEqualTo(FILE_B);
    }

    /// A row group the column is not read in closes the batch the column left open before it,
    /// where the plan closes it there, and the column's next cell opens past its rows.
    @Test
    void aRowGroupTheColumnIsNotReadInClosesTheOpenBatch() {
        BatchPlan plan = new BatchPlan(4, false, true, 0);
        BatchPlan.RowGroupParts first = plan.plan(0, 0, FILE_A, false, 3, 0);
        BatchPlan.RowGroupParts proven = plan.plan(1, 0, FILE_A, true, 3, 0);
        BatchPlan.RowGroupParts last = plan.plan(2, 0, FILE_A, false, 2, 0);
        RecordingSink sink = new RecordingSink();
        ColumnPlacer<TestCell> placer = new ColumnPlacer<>(sink, 4);

        placer.place(flatPage(first, 3));
        assertThat(sink.sealed).isEmpty();

        assertThat(placer.pass(proven)).isTrue();
        assertThat(sink.sealed).containsExactly("cell 0: 3 records, 3 values");
        assertThat(placer.nextRow()).isEqualTo(6);

        placer.place(flatPage(last, 2));
        placer.end();
        assertThat(sink.opened).containsExactly("cell 0: capacity 4, from row 0", "cell 1: capacity 4, from row 6");
        assertThat(sink.sealed).containsExactly("cell 0: 3 records, 3 values", "cell 1: 2 records, 2 values");
    }

    @Test
    void theRowCapEndsTheReadInARowGroupTheColumnIsNotReadIn() {
        BatchPlan plan = new BatchPlan(4, false, true, 5);
        BatchPlan.RowGroupParts first = plan.plan(0, 0, FILE_A, true, 3, 0);
        BatchPlan.RowGroupParts second = plan.plan(1, 0, FILE_A, true, 3, 0);
        RecordingSink sink = new RecordingSink();
        ColumnPlacer<TestCell> placer = new ColumnPlacer<>(sink, 4);

        assertThat(placer.pass(first)).isTrue();
        assertThat(placer.pass(second)).isFalse();

        assertThat(placer.stopped()).isTrue();
        assertThat(sink.opened).isEmpty();
    }

    /// The batch a row group ends is sealed as its chunk ends, not at the next row group's first page.
    @Test
    void theEndOfAChunkSealsTheBatchThePlanClosesThere() {
        BatchPlan plan = new BatchPlan(4, true, false, 0);
        BatchPlan.RowGroupParts rowGroup = plan.plan(0, 0, FILE_A, false, 2, 0);
        RecordingSink sink = new RecordingSink();
        ColumnPlacer<TestCell> placer = new ColumnPlacer<>(sink, 4);
        placer.place(nestedPage(rowGroup), decodedPage(0, 1, 0));
        assertThat(sink.sealed).isEmpty();

        placer.endChunk(rowGroup);

        assertThat(sink.sealed).containsExactly("cell 0: 2 records, 3 values");
    }

    @Test
    void aColumnHoldingMoreRowsThanPlannedFails() {
        BatchPlan plan = new BatchPlan(4, false, false, 0);
        BatchPlan.RowGroupParts rowGroup = plan.plan(0, 0, FILE_A, false, 4, 0);
        ColumnPlacer<TestCell> placer = new ColumnPlacer<>(new RecordingSink(), 4);

        assertThatThrownBy(() -> placer.place(flatPage(rowGroup, 5)))
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("Invalid column chunk: the column holds more than the 4 rows the read takes from its row group");
    }

    @Test
    void aColumnHoldingFewerRowsThanPlannedFails() {
        BatchPlan plan = new BatchPlan(4, false, false, 0);
        BatchPlan.RowGroupParts rowGroup = plan.plan(0, 0, FILE_A, false, 6, 0);
        ColumnPlacer<TestCell> placer = new ColumnPlacer<>(new RecordingSink(), 4);
        placer.place(flatPage(rowGroup, 5));

        assertThatThrownBy(() -> placer.endChunk(rowGroup))
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("Invalid column chunk: the column holds 5 of the 6 rows the read takes from its row group");
    }

    @Test
    void aRowGroupOfAnotherCapacityFails() {
        BatchPlan plan = new BatchPlan(8, false, false, 0);
        BatchPlan.RowGroupParts rowGroup = plan.plan(0, 0, FILE_A, false, 6, 0);
        ColumnPlacer<TestCell> placer = new ColumnPlacer<>(new RecordingSink(), 4);

        assertThatThrownBy(() -> placer.place(flatPage(rowGroup, 6)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Batch plan mismatch: the plan's batch capacity is 8, the column's 4");
    }

    @Test
    void aFailureInsideAWorkItemAbandonsThePartialBatch() {
        BatchPlan plan = new BatchPlan(4, false, false, 0);
        BatchPlan.RowGroupParts rowGroup = plan.plan(0, 0, FILE_A, false, 6, 0);
        RecordingSink sink = new RecordingSink();
        ColumnPlacer<TestCell> placer = new ColumnPlacer<>(sink, 4);
        placer.place(flatPage(rowGroup, 6));

        TestCell abandoned = placer.abandonOpenCell();

        assertThat(abandoned.name).isEqualTo("cell 1");
        assertThat(sink.sealed).containsExactly("cell 0: 4 records, 4 values");
        assertThat(placer.place(flatPage(rowGroup, 1))).as("nothing is placed after it").isFalse();
        assertThat(placer.abandonOpenCell()).isNull();
    }

    /// At a failure of the read, the batch holding all its records may end there and is sealed; one
    /// short of records reaches past the failure and is not.
    @Test
    void aFailureSealsOnlyABatchHoldingAllItsRecords() {
        BatchPlan plan = new BatchPlan(2, false, false, 0);
        BatchPlan.RowGroupParts rowGroup = plan.plan(0, 0, FILE_A, false, 6, 0);
        RecordingSink fullSink = new RecordingSink();
        ColumnPlacer<TestCell> full = new ColumnPlacer<>(fullSink, 2);
        full.place(nestedPage(rowGroup, 0), decodedPage(0, 0));
        RecordingSink partialSink = new RecordingSink();
        ColumnPlacer<TestCell> partial = new ColumnPlacer<>(partialSink, 2);
        partial.place(nestedPage(rowGroup, 0), decodedPage(0, 0, 0));

        full.stop();
        partial.stop();

        assertThat(fullSink.sealed).containsExactly("cell 0: 2 records, 2 values");
        assertThat(partialSink.sealed).containsExactly("cell 0: 2 records, 2 values");
        assertThat(partial.stopped()).isTrue();
    }

    // ==================== Helpers ====================

    /// A page of a column without repetition, its `records` records given by its metadata.
    private static PageTask flatPage(BatchPlan.RowGroupParts parts, int records) {
        return task(parts, records);
    }

    /// A page of a column with repetition, placed through its decoded page, its ordinal one past the
    /// page before it.
    private PageTask nestedPage(BatchPlan.RowGroupParts parts) {
        return nestedPage(parts, nextPageIndex++);
    }

    /// A page of a column with repetition, placed through its decoded page, at `pageIndex` of its chunk.
    private PageTask nestedPage(BatchPlan.RowGroupParts parts, int pageIndex) {
        return new NestedPageTask(planned(pageIndex, 0), 0, 0, parts, null, new PageDecoder.LevelScratch(), 0);
    }

    /// A decoded page of a column with repetition whose levels are `repetitionLevels`.
    private static PageDecoder.DecodedPage decodedPage(int... repetitionLevels) {
        return new PageDecoder.DecodedPage(repetitionLevels.length, null, repetitionLevels, 0, null, null, null);
    }

    /// A decoded page of a column with repetition whose levels are `repetitionLevels`, trimmed to
    /// the records `mask` keeps.
    private static PageDecoder.DecodedPage maskedPage(PageRowMask mask, int... repetitionLevels) {
        return PageTrimmer.trim(decodedPage(repetitionLevels), mask, new PageDecoder.LevelScratch(), true);
    }

    private static PageTask task(BatchPlan.RowGroupParts parts, int records) {
        return new PageTask(planned(0, records), 0, 0, parts, null);
    }

    /// An unmasked page at `pageIndex` of its chunk spanning `rows` rows.
    private static NeededPage planned(int pageIndex, int rows) {
        return new NeededPage(new PageLocation(0, 0, 0), PageRowMask.ALL, pageIndex, rows);
    }

    /// A cell as the placer builds it, named by the order it was opened in.
    private static final class TestCell {

        final String name;
        final String fileName;
        int records;
        int values;

        TestCell(String name, String fileName) {
            this.name = name;
            this.fileName = fileName;
        }
    }

    /// Records what the placer decides.
    private static final class RecordingSink implements ColumnPlacer.Sink<TestCell> {

        final List<TestCell> cells = new ArrayList<>();
        final List<String> opened = new ArrayList<>();
        final List<String> segments = new ArrayList<>();
        final List<String> sealed = new ArrayList<>();

        @Override
        public TestCell open(String fileName, boolean alwaysMatches, int capacity, long firstRow) {
            TestCell cell = new TestCell("cell " + cells.size(), fileName);
            cells.add(cell);
            opened.add(cell.name + ": capacity " + capacity + ", from row " + firstRow);
            return cell;
        }

        @Override
        public void add(TestCell cell, PageTask page, int recordStart, int recordEnd, int valueStart, int valueEnd) {
            segments.add(cell.name + ": records [" + recordStart + ", " + recordEnd + ") values [" + valueStart + ", "
                    + valueEnd + ")");
            cell.records += recordEnd - recordStart;
            cell.values += valueEnd - valueStart;
        }

        @Override
        public void sealed(TestCell cell) {
            sealed.add(cell.name + ": " + cell.records + " records, " + cell.values + " values");
        }

    }
}
