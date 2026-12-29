/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.engine;

import java.io.IOException;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.List;
import java.util.function.LongUnaryOperator;

import org.junit.jupiter.api.Test;

import dev.hardwood.internal.reader.batch.BatchExchange;
import dev.hardwood.internal.reader.batch.FlatColumnBatch;
import dev.hardwood.internal.reader.memory.ReadAheadBuffer;
import dev.hardwood.internal.reader.pipeline.BatchCell;
import dev.hardwood.internal.reader.plan.BatchPlan;

import static org.assertj.core.api.Assertions.assertThat;

class BatchPublisherTest {

    private static final int BATCH_ROWS = 100;

    private final BatchPublisher publisher = new BatchPublisher(
            new RangeFetcher(new JobScheduler(new ReadAheadBuffer(1000), () -> {
            }, 1, 1000)), new ReadFailure(),
            List.of(BatchExchange.flat("c", BATCH_ROWS)), BATCH_ROWS, 50);

    /// The last batch the plan has added may go on into the units not yet batched, such as
    /// those Bloom filters drop as they are planned: the planning of the next is within need, and
    /// the look-ahead reaches past it by the cap's rows the batched unit leaves.
    @Test
    void needReachesTheNextUnitWhileTheLastBatchMayGoOn() {
        publisher.add(new BatchPlan(BATCH_ROWS, false, false, 0).plan(0, 0, "a", false, 20, 1000), new BitSet());

        JobScheduler.Position at = publisher.position(5000, pastBatched(5000));

        assertThat(at.need()).isEqualTo(5001);
        assertThat(at.reach()).isEqualTo(5030);
    }

    /// The look-ahead reaches the cap's rows past the first row some column has not published.
    @Test
    void lookAheadReachesTheCapPastTheFirstUnpublishedRow() {
        BatchPublisher wide = new BatchPublisher(new RangeFetcher(new JobScheduler(new ReadAheadBuffer(1000), () -> {
        }, 1, 1000)), new ReadFailure(), List.of(BatchExchange.flat("c", BATCH_ROWS)), BATCH_ROWS, 500);
        wide.add(new BatchPlan(BATCH_ROWS, false, false, 0).plan(0, 0, "a", false, 20, 1000), new BitSet());

        JobScheduler.Position at = wide.position(1020, pastBatched(1020));

        assertThat(at.need()).isEqualTo(1101);
        assertThat(at.reach()).isEqualTo(1500);
    }

    /// The rows a unit's filter drops take none of the look-ahead: from the first unpublished
    /// row, it counts the kept rows of each batched unit, then every row past them.
    @Test
    void lookAheadCountsTheRowsEachUnitKeeps() {
        BatchPublisher wide = new BatchPublisher(new RangeFetcher(new JobScheduler(new ReadAheadBuffer(1000), () -> {
        }, 1, 1000)), new ReadFailure(), List.of(BatchExchange.flat("c", BATCH_ROWS)), BATCH_ROWS, 500);
        BatchPlan plan = new BatchPlan(BATCH_ROWS, false, false, 0);
        // two units of 1,000 rows, numbered from their bases, each keeping 20 of them
        wide.add(plan.plan(0, 0, "a", false, 20, 1000), new BitSet());
        wide.add(plan.plan(1, 0, "a", false, 20, 2000), new BitSet());

        JobScheduler.Position at = wide.position(3000, pastBatched(3000));

        assertThat(at.reach()).isEqualTo(3000 + 500 - 40);
    }

    /// The look-ahead that ends among the batched units ends in the unit whose kept rows reach
    /// the cap, at its row: three units of 1,000 rows keeping 20 each, a cap of 50 from the first
    /// unpublished row, the first of the first unit, ends 10 rows into the third.
    @Test
    void lookAheadEndsInTheBatchedUnitWhoseKeptRowsReachTheCap() {
        BatchPublisher three = new BatchPublisher(new RangeFetcher(new JobScheduler(new ReadAheadBuffer(1000), () -> {
        }, 1, 1000)), new ReadFailure(), List.of(BatchExchange.flat("c", BATCH_ROWS)), BATCH_ROWS, 50);
        // each unit closes its batch, so that the consumer's next batch is the first unit's and
        // need lies short of the look-ahead's end
        BatchPlan plan = new BatchPlan(BATCH_ROWS, true, false, 0);
        three.add(plan.plan(0, 0, "a", false, 20, 1000), new BitSet());
        three.add(plan.plan(1, 0, "a", false, 20, 2000), new BitSet());
        three.add(plan.plan(2, 0, "a", false, 20, 3000), new BitSet());

        JobScheduler.Position at = three.position(4000, pastBatched(4000));

        assertThat(at.reach()).isEqualTo(3010);
    }

    /// A batch the plan has closed, by adding the next, ends the need one row past the next one's
    /// start, wherever the rows a filter drops between the two put it: a column seals the batch only
    /// as it places the record after it.
    @Test
    void needReachesTheFirstRowOfTheBatchAfterAClosedOne() {
        BatchPlan plan = new BatchPlan(BATCH_ROWS, true, false, 0);
        publisher.add(plan.plan(0, 0, "a", false, 20, 1000), new BitSet());
        publisher.add(plan.plan(1, 0, "a", false, 20, 2000), new BitSet());

        assertThat(publisher.position(5000, pastBatched(5000)).need()).isEqualTo(2001);
    }

    /// A row group whose first rows continue the batch the one before left open, added before any
    /// batch is made: its own batches start after the continued one, at the plan's rows.
    @Test
    void aContinuingRowGroupStartsItsBatchesAfterTheOneItContinues() throws Exception {
        BatchExchange exchange = BatchExchange.flat("c", BATCH_ROWS);
        BatchPublisher one = publisher(List.of(exchange));
        BatchPlan plan = new BatchPlan(BATCH_ROWS, false, false, 0);
        // 20 rows open the first batch; 80 of the next row group's 150 close it, 70 start the next
        one.add(plan.plan(0, 0, "a", false, 20, 0), new BitSet());
        one.add(plan.plan(1, 0, "a", false, 150, 20), new BitSet());

        TestCell first = cell(exchange, 0);
        TestCell second = cell(exchange, 100);
        one.open(0, first);
        one.open(0, second);
        one.completed(0, first);
        one.completed(0, second);
        one.publish(170, true);

        assertThat(first.batchIndex()).isZero();
        assertThat(second.batchIndex()).isEqualTo(1);
        assertThat(drain(exchange)).containsExactly(first.batch, second.batch);
    }

    /// A filter-only column that skips a row group opens its next cell past the row group's
    /// batches without making them, and waits in publishing until the column reading the row group
    /// has made and published them; then both finish.
    @Test
    void aColumnSkippingARowGroupWaitsForTheColumnsReadingIt() throws Exception {
        BatchExchange payload = BatchExchange.flat("p", BATCH_ROWS);
        BatchExchange filterOnly = BatchExchange.flat("f", BATCH_ROWS);
        BatchPublisher two = publisher(List.of(payload, filterOnly));
        // the consumer's takes publish what waited, as the engine's room listener does
        payload.setRoomListener(() -> {
            two.publishable(0);
            two.publish(5 * BATCH_ROWS, true);
        });
        filterOnly.setRoomListener(() -> {
            two.publishable(1);
            two.publish(5 * BATCH_ROWS, true);
        });
        BatchPlan plan = new BatchPlan(BATCH_ROWS, true, false, 0);
        BitSet skipped = new BitSet();
        skipped.set(1);
        // three batches the filter-only column skips, then two it reads
        two.add(plan.plan(0, 0, "a", true, 3 * BATCH_ROWS, 0), skipped);
        two.add(plan.plan(1, 0, "a", false, 2 * BATCH_ROWS, 3 * BATCH_ROWS), new BitSet());

        List<TestCell> filterCells = List.of(cell(filterOnly, 3 * BATCH_ROWS), cell(filterOnly, 4 * BATCH_ROWS));
        for (TestCell c : filterCells) {
            two.open(1, c);
            two.completed(1, c);
        }
        assertThat(filterCells.get(0).batchIndex()).isEqualTo(3);
        two.publish(5 * BATCH_ROWS, true);
        assertThat(filterOnly.isFinished()).isFalse();

        List<TestCell> payloadCells = new ArrayList<>();
        for (int b = 0; b < 5; b++) {
            TestCell c = cell(payload, (long) b * BATCH_ROWS);
            two.open(0, c);
            two.completed(0, c);
            payloadCells.add(c);
        }
        two.publish(5 * BATCH_ROWS, true);

        assertThat(drain(payload)).containsExactlyElementsOf(payloadCells.stream().map(c -> c.batch).toList());
        assertThat(drain(filterOnly)).containsExactly(filterCells.get(0).batch, filterCells.get(1).batch);
        assertThat(two.firstUnpublished(5 * BATCH_ROWS)).isEqualTo(5 * BATCH_ROWS);
    }

    /// A filter-only column that skips a unit passes its batches as the payload column's
    /// placement makes them, reaching the end of a plan still growing while the payload column has
    /// published two. The consumer waits for the payload column's third batch, so the need ends
    /// there, not at the end of the plan (#1814).
    @Test
    void needFollowsTheColumnFurthestBehind() throws Exception {
        BatchExchange payload = BatchExchange.flat("p", BATCH_ROWS);
        BatchExchange filterOnly = BatchExchange.flat("f", BATCH_ROWS);
        BatchPublisher two = publisher(List.of(payload, filterOnly));
        BitSet skipped = new BitSet();
        skipped.set(1);
        two.add(new BatchPlan(BATCH_ROWS, false, false, 0).plan(0, 0, "a", false, 5 * BATCH_ROWS, 0), skipped);

        List<TestCell> payloadCells = new ArrayList<>();
        for (int b = 0; b < 5; b++) {
            TestCell c = cell(payload, (long) b * BATCH_ROWS);
            two.open(0, c);
            payloadCells.add(c);
        }
        two.completed(0, payloadCells.get(0));
        two.completed(0, payloadCells.get(1));
        two.publish(5 * BATCH_ROWS, false);

        assertThat(filterOnly.isFinished()).isFalse();
        assertThat(two.position(5 * BATCH_ROWS, pastBatched(5 * BATCH_ROWS)).need()).isEqualTo(3 * BATCH_ROWS + 1);
    }

    /// The read owes the consumer's next batch work until every column has filled it. Once only its
    /// exchange's room holds it back, the read may rest; a failure in the batch's rows has to settle
    /// first, which takes work again.
    @Test
    void theNextBatchIsIncompleteUntilItWaitsForRoomAlone() throws Exception {
        BatchExchange exchange = BatchExchange.unpooled("c", FlatColumnBatch::new);
        ReadFailure failure = new ReadFailure();
        BatchPublisher one = new BatchPublisher(new RangeFetcher(new JobScheduler(new ReadAheadBuffer(1000), () -> {
        }, 1, 1000)), failure, List.of(exchange), BATCH_ROWS, 50);
        one.add(new BatchPlan(BATCH_ROWS, false, false, 0).plan(0, 0, "a", false, 5 * BATCH_ROWS, 0), new BitSet());
        // the exchange takes the first two batches and has no room for the third
        for (int b = 0; b < 3; b++) {
            TestCell c = cell(exchange, (long) b * BATCH_ROWS);
            assertThat(nextIncomplete(one)).as("not made").isTrue();
            one.open(0, c);
            assertThat(nextIncomplete(one)).as("not filled").isTrue();
            one.completed(0, c);
        }

        assertThat(nextIncomplete(one)).isFalse();

        failure.failAt(250, new IOException("broken"));
        assertThat(nextIncomplete(one)).isTrue();
    }

    private static boolean nextIncomplete(BatchPublisher publisher) {
        publisher.publish(5 * BATCH_ROWS, false);
        return publisher.position(5 * BATCH_ROWS, pastBatched(5 * BATCH_ROWS)).nextIncomplete();
    }

    /// Past the batched units, every row up from `batchedTo` counts.
    private static LongUnaryOperator pastBatched(long batchedTo) {
        return left -> batchedTo + left;
    }

    private static BatchPublisher publisher(List<BatchExchange> exchanges) {
        return new BatchPublisher(new RangeFetcher(new JobScheduler(new ReadAheadBuffer(1000), () -> {
        }, 1, 1000)), new ReadFailure(), exchanges, BATCH_ROWS, 50);
    }

    private static TestCell cell(BatchExchange exchange, long firstRow) {
        return new TestCell(firstRow, (FlatColumnBatch) exchange.newBatch());
    }

    /// The batches the exchange holds, in publish order, up to its end.
    private static List<FlatColumnBatch> drain(BatchExchange exchange) throws IOException, InterruptedException {
        List<FlatColumnBatch> batches = new ArrayList<>();
        for (FlatColumnBatch b = (FlatColumnBatch) exchange.poll(); b != null; b = (FlatColumnBatch) exchange.poll()) {
            batches.add(b);
        }
        return batches;
    }

    /// A cell holding a batch of its exchange, complete as soon as it is marked so.
    private static final class TestCell extends BatchCell<FlatColumnBatch> {
        /// The cell's batch, kept for the assertions past the cell's release.
        private final FlatColumnBatch batch;

        TestCell(long firstRow, FlatColumnBatch batch) {
            super(null, false, firstRow);
            this.batch = batch;
            columnBatch(batch);
        }
    }
}
