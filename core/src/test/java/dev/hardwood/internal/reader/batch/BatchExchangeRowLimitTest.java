/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.batch;

import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/// How far a detaching [BatchExchange] lets its column publish ahead of the consumer: two full
/// batches' worth of rows, however the batches are cut. A publish past that is refused until the
/// consumer takes a batch; an empty queue takes any batch.
///
/// Each batch here counts by its record count.
class BatchExchangeRowLimitTest {

    private static final int CAPACITY = 4;

    @Test
    void twoFullBatchesFillTheQueue() throws Exception {
        BatchExchange exchange = exchange();
        assertThat(exchange.tryPublish(batch(CAPACITY))).isTrue();
        assertThat(exchange.tryPublish(batch(CAPACITY))).isTrue();
        assertThat(exchange.tryPublish(batch(CAPACITY))).as("past two full batches").isFalse();

        assertThat(exchange.poll().recordCount).isEqualTo(CAPACITY);
        assertThat(exchange.tryPublish(batch(CAPACITY))).as("room for one full batch again").isTrue();
    }

    @Test
    void shortBatchesQueueUpToTwoFullBatchesOfRows() throws Exception {
        BatchExchange exchange = exchange();
        for (int i = 0; i < 2 * CAPACITY; i++) {
            assertThat(exchange.tryPublish(batch(1))).as("one-row batch %d", i).isTrue();
        }

        assertThat(exchange.tryPublish(batch(1))).as("past two full batches' rows").isFalse();
    }

    @Test
    void aBatchThatWouldTakeTheQueuePastTheLimitIsRefused() throws Exception {
        BatchExchange exchange = exchange();
        assertThat(exchange.tryPublish(batch(CAPACITY))).isTrue();
        assertThat(exchange.tryPublish(batch(CAPACITY - 1))).isTrue();

        assertThat(exchange.tryPublish(batch(2))).isFalse();
        assertThat(exchange.poll().recordCount).isEqualTo(CAPACITY);
        assertThat(exchange.tryPublish(batch(2))).isTrue();
    }

    @Test
    void anEmptyQueueTakesAnyBatch() {
        BatchExchange exchange = exchange();
        assertThat(exchange.tryPublish(batch(3 * CAPACITY))).isTrue();
    }

    @Test
    void aFlatBatchCountsTheRowsItsArrayHoldsNotItsRecords() {
        BatchExchange exchange = BatchExchange.detachingFlat("c", CAPACITY);
        assertThat(exchange.tryPublish(flatBatch(1, CAPACITY))).isTrue();
        assertThat(exchange.tryPublish(flatBatch(1, CAPACITY))).isTrue();

        assertThat(exchange.tryPublish(flatBatch(1, CAPACITY))).isFalse();
    }

    @Test
    void manyShortBatchesCanQueueButOnlyAFewHoldersAreKept() throws Exception {
        BatchExchange exchange = BatchExchange.detachingFlat("c", CAPACITY);
        for (int i = 0; i < 2 * CAPACITY; i++) {
            assertThat(exchange.tryPublish(flatBatch(1, 1))).isTrue();
        }
        assertThat(exchange.tryPublish(flatBatch(1, 1))).isFalse();
        List<DecodedColumnBatch> returned = new ArrayList<>();
        for (int i = 0; i < 2 * CAPACITY; i++) {
            DecodedColumnBatch batch = exchange.poll();
            returned.add(batch);
            exchange.recycle(batch);
        }

        for (int i = 0; i < BatchExchange.READY_QUEUE_CAPACITY + 1; i++) {
            DecodedColumnBatch reused = exchange.newBatch();
            assertThat(reused).isIn(returned);
            assertThat(exchange.tryPublish(reused)).isTrue();
        }
        assertThat(exchange.newBatch()).isNotIn(returned);
    }

    @Test
    void aNestedBatchCountsItsRecords() {
        BatchExchange exchange = BatchExchange.detachingNested("c", CAPACITY);
        assertThat(exchange.tryPublish(nestedBatch(CAPACITY))).isTrue();
        assertThat(exchange.tryPublish(nestedBatch(CAPACITY - 1))).isTrue();

        assertThat(exchange.tryPublish(nestedBatch(2))).isFalse();
    }

    private static FlatColumnBatch flatBatch(int records, int capacity) {
        FlatColumnBatch batch = new FlatColumnBatch();
        batch.recordCount = records;
        batch.capacity = capacity;
        return batch;
    }

    private static NestedColumnBatch nestedBatch(int records) {
        NestedColumnBatch batch = new NestedColumnBatch();
        batch.recordCount = records;
        return batch;
    }

    private static BatchExchange exchange() {
        return BatchExchange.detaching("c", FlatColumnBatch::new, batch -> batch.recordCount, CAPACITY);
    }

    /// A batch counted by its records alone.
    private static FlatColumnBatch batch(int records) {
        FlatColumnBatch batch = new FlatColumnBatch();
        batch.recordCount = records;
        return batch;
    }
}
