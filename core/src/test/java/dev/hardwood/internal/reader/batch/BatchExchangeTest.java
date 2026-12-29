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
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import dev.hardwood.internal.reader.pipeline.FlatCell;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/// What [BatchExchange#finish()] may and may not do to the batches already in flight.
///
/// `finish()` hands the consumer an end-of-stream sentinel through the ready queue, so that a
/// poll already waiting learns of the end at once rather than after its bounded wait. That puts a
/// non-batch into the same queue the batches travel through, and these are the ways that could go
/// wrong: the sentinel overtaking a batch, the sentinel being recycled as if it were one, the
/// queue reading as ended only once, and a drain taking the sentinel from a waiting consumer.
///
/// That the end reaches a waiting consumer in a full read is asserted separately, in
/// [dev.hardwood.ReaderEndOfStreamTest].
class BatchExchangeTest {

    /// Two batches fill the ready queue, and the sentinel still queues behind them.
    @Test
    void deliversEveryQueuedBatchBeforeTheEnd() throws Exception {
        BatchExchange exchange = BatchExchange.unpooled("c", FlatColumnBatch::new);
        DecodedColumnBatch first = exchange.newBatch();
        DecodedColumnBatch second = exchange.newBatch();

        assertThat(exchange.tryPublish(first)).isTrue();
        assertThat(exchange.tryPublish(second)).isTrue();
        exchange.finish();

        assertThat(exchange.poll()).as("first batch").isSameAs(first);
        assertThat(exchange.poll()).as("second batch").isSameAs(second);
        assertThat(exchange.poll()).as("end of stream").isNull();
    }

    /// A consumer that keeps asking past the end keeps being told the same thing. The sentinel
    /// is consumed by the poll that reports it, so every later poll has to reach the same
    /// conclusion from the stream's state instead.
    @Test
    void staysEndedOnceItHasEnded() throws Exception {
        BatchExchange exchange = BatchExchange.unpooled("c", FlatColumnBatch::new);
        exchange.finish();

        assertThat(exchange.poll()).as("first poll past the end").isNull();
        assertThat(exchange.poll()).as("second poll past the end").isNull();
        assertThat(exchange.poll()).as("third poll past the end").isNull();
    }

    /// A cell takes the holder returned last, then the one returned before it, and a new one from the
    /// factory once none is left; the exchange allocates no holder before a cell asks for one.
    @Test
    void handsOutTheHolderReturnedLastFirst() {
        BatchExchange exchange = BatchExchange.flat("c", 8);
        DecodedColumnBatch first = exchange.newBatch();
        DecodedColumnBatch second = exchange.newBatch();
        assertThat(second).isNotSameAs(first);

        exchange.recycle(first);
        exchange.recycle(second);

        assertThat(exchange.newBatch()).isSameAs(second);
        assertThat(exchange.newBatch()).isSameAs(first);
        assertThat(exchange.newBatch()).isNotSameAs(first).isNotSameAs(second);
    }

    /// A burst of short batches, as small row groups publish, leaves many small holders in the free
    /// queue. Full batches that follow, one in flight at a time, grow only the holder they keep
    /// taking; the others keep the rows they were allocated for.
    @Test
    void growsOnlyTheHoldersInUseAfterABurstOfShortBatches() throws Exception {
        int capacity = 8192;
        int shortRows = 128;
        // many short holders in flight at once, as read-ahead over small row groups has
        int burst = 128;
        BatchExchange exchange = BatchExchange.flat("c", capacity);
        List<FlatColumnBatch> inFlight = new ArrayList<>();
        for (int i = 0; i < burst; i++) {
            inFlight.add(fill(exchange, shortRows));
        }
        for (FlatColumnBatch batch : inFlight) {
            exchange.recycle(batch);
        }
        for (int i = 0; i < 100; i++) {
            assertThat(exchange.tryPublish(fill(exchange, capacity))).isTrue();
            exchange.recycle(exchange.poll());
        }

        List<Integer> kept = new ArrayList<>();
        FlatColumnBatch taken;
        while ((taken = (FlatColumnBatch) exchange.newBatch()).values != null) {
            kept.add(taken.capacity);
        }
        assertThat(kept).hasSize(burst);
        assertThat(kept.getFirst()).isEqualTo(capacity);
        assertThat(kept.subList(1, burst)).containsOnly(shortRows);
    }

    /// Fills a holder the exchange hands out with `rows` values, growing its arrays where they are
    /// too small, as a flat cell does.
    private static FlatColumnBatch fill(BatchExchange exchange, int rows) {
        FlatColumnBatch batch = (FlatColumnBatch) exchange.newBatch();
        if (batch.values == null || batch.capacity < rows) {
            batch.values = new long[rows];
            batch.capacity = rows;
        }
        batch.recordCount = rows;
        return batch;
    }

    /// On an exchange whose binary batches keep their chunks, as a row read's do, a cell's fill takes
    /// full chunks, and the next cell to fill the returned holder takes the same chunks rather than
    /// new ones.
    @Test
    void theNextFillOfAHolderThatKeepsItsChunksTakesTheSameChunks() {
        BatchExchange exchange = BatchExchange.flat("c", 8, false, null, true);
        FlatColumnBatch filled = new FlatCell("f.parquet", false, 8, 0).allocate(exchange, BatchValueForm.BINARY);
        BinaryBatchValues values = (BinaryBatchValues) filled.values;
        byte[] chunk = values.chunk(values.takeChunk());

        exchange.recycle(filled);
        FlatColumnBatch refilled = new FlatCell("f.parquet", false, 8, 8).allocate(exchange, BatchValueForm.BINARY);

        assertThat(refilled).isSameAs(filled);
        assertThat(refilled.values).isSameAs(values);
        assertThat(values.chunk(values.takeChunk())).isSameAs(chunk);
    }

    /// On an exchange whose binary batches keep no chunks, as a column read's, the next cell to fill
    /// a returned holder takes a new chunk.
    @Test
    void theNextFillOfAHolderThatKeepsNoChunksTakesANewChunk() {
        BatchExchange exchange = BatchExchange.flat("c", 8);
        FlatColumnBatch filled = new FlatCell("f.parquet", false, 8, 0).allocate(exchange, BatchValueForm.BINARY);
        BinaryBatchValues values = (BinaryBatchValues) filled.values;
        byte[] chunk = values.chunk(values.takeChunk());

        exchange.recycle(filled);
        FlatColumnBatch refilled = new FlatCell("f.parquet", false, 8, 8).allocate(exchange, BatchValueForm.BINARY);

        assertThat(refilled).isSameAs(filled);
        assertThat(values.chunk(values.takeChunk())).isNotSameAs(chunk);
    }

    /// A column read's flat batch returned to its exchange is the next one a cell takes, without the
    /// bytes of its last fill.
    @Test
    void aColumnReadsReturnedFlatBatchIsHandedOutWithoutItsBytes() {
        BatchExchange exchange = BatchExchange.flat("c", 8);
        FlatColumnBatch returned = (FlatColumnBatch) exchange.newBatch();
        BinaryBatchValues values = new BinaryBatchValues(8);
        values.addBuffer(new byte[16]);
        returned.values = values;

        exchange.recycle(returned);

        assertThat(values.bufferCount()).as("buffers left, the empty one of nulls").isEqualTo(1);
        assertThat(exchange.newBatch()).isSameAs(returned);
        assertThat(exchange.newBatch()).isNotSameAs(returned);
    }

    /// The ready queue refuses a batch without waiting once it holds two, and the consumer's next
    /// take runs the room listener.
    @Test
    void refusesAPublishToAFullQueueAndRunsTheRoomListenerOnTheNextTake() throws Exception {
        BatchExchange exchange = BatchExchange.unpooled("c", FlatColumnBatch::new);
        List<String> events = new ArrayList<>();
        exchange.setRoomListener(() -> events.add("room"));
        DecodedColumnBatch first = new FlatColumnBatch();

        assertThat(exchange.tryPublish(first)).isTrue();
        assertThat(exchange.tryPublish(new FlatColumnBatch())).isTrue();
        assertThat(exchange.tryPublish(new FlatColumnBatch())).isFalse();
        assertThat(exchange.poll()).isSameAs(first);
        assertThat(events).containsExactly("room");
    }

    /// An error ends the stream too, and has to reach the consumer rather than sit behind a
    /// poll that has already returned. [BatchExchange#signalError] goes through `finish()` for
    /// that reason, which puts the sentinel in the queue ahead of the throw.
    @Test
    void raisesAnErrorThroughTheEndOfStreamPath() {
        BatchExchange exchange = BatchExchange.unpooled("c", FlatColumnBatch::new);
        exchange.signalError(new IllegalStateException("decode failed"));

        assertThat(exchange.isFinished()).as("an error ends the stream").isTrue();
        assertThatThrownBy(exchange::poll)
                .as("the error reaches the consumer rather than a silent null")
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("decode failed");
    }

    /// Two failures can reach one exchange, for instance when decode tasks for two pages of a
    /// column both fail. The first one ended the stream, so it is the one the consumer sees.
    @Test
    void reportsTheFirstOfSeveralErrors() {
        BatchExchange exchange = BatchExchange.unpooled("c", FlatColumnBatch::new);
        IllegalStateException first = new IllegalStateException("page 3 is corrupt");
        OutOfMemoryError second = new OutOfMemoryError("Java heap space");
        exchange.signalError(first);
        exchange.signalError(second);

        assertThatThrownBy(exchange::poll)
                .isSameAs(first)
                .hasMessage("page 3 is corrupt");
        assertThatThrownBy(exchange::checkError)
                .isSameAs(first)
                .hasMessage("page 3 is corrupt");
        assertThat(first.getSuppressed()).containsExactly(second);
    }

    /// The same throwable signalled twice is raised once, and is not suppressed onto itself.
    @Test
    void reportsARepeatedErrorOnce() {
        BatchExchange exchange = BatchExchange.unpooled("c", FlatColumnBatch::new);
        IllegalStateException error = new IllegalStateException("page 3 is corrupt");
        exchange.signalError(error);
        exchange.signalError(error);

        assertThatThrownBy(exchange::checkError)
                .isSameAs(error)
                .hasMessage("page 3 is corrupt");
        assertThat(error.getSuppressed()).isEmpty();
    }

    /// A parent reader's close stops a read's exchanges on its own thread while the read's
    /// consumer can still be waiting in `poll()`: the consumer is released at the end of the
    /// stream, which it can tell from a finished one.
    @RepeatedTest(20)
    @Timeout(value = 10, unit = TimeUnit.SECONDS)
    void releasesAWaitingConsumerWhenTheReadStops() throws Exception {
        BatchExchange exchange = BatchExchange.unpooled("c", FlatColumnBatch::new);
        AtomicReference<Object> polled = new AtomicReference<>(new FlatColumnBatch());
        Thread consumer = Thread.ofPlatform().start(() -> {
            try {
                polled.set(exchange.poll());
            }
            catch (Exception e) {
                polled.set(e);
            }
        });
        while (consumer.getState() != Thread.State.WAITING && consumer.getState() != Thread.State.TIMED_WAITING) {
            Thread.onSpinWait();
        }

        exchange.stop();
        consumer.join();

        assertThat(polled.get()).as("end of stream").isNull();
        assertThat(exchange.isStopped()).isTrue();
    }

    /// A read abandoned with a failure raises that failure ahead of a batch already queued.
    @Test
    void anAbandonedReadRaisesItsFailureAheadOfAQueuedBatch() {
        BatchExchange exchange = BatchExchange.unpooled("c", FlatColumnBatch::new);
        assertThat(exchange.tryPublish(new FlatColumnBatch())).isTrue();
        OutOfMemoryError failure = new OutOfMemoryError("decode");

        exchange.abandon(failure);

        assertThatThrownBy(exchange::poll).isSameAs(failure);
    }

    /// A read abandoned after its column failed raises what it was abandoned with: an
    /// `OutOfMemoryError` is not hidden behind the failure before it.
    @Test
    void anAbandonAfterAFailureRaisesWhatTheReadWasAbandonedWith() {
        BatchExchange exchange = BatchExchange.unpooled("c", FlatColumnBatch::new);
        exchange.signalError(new IllegalStateException("decode failed"));
        OutOfMemoryError failure = new OutOfMemoryError("report");

        exchange.abandon(failure);

        assertThatThrownBy(exchange::poll).isSameAs(failure);
        assertThatThrownBy(exchange::checkError).isSameAs(failure);
    }

    /// A consumer already waiting for a batch when the read is abandoned raises the failure.
    @Test
    @Timeout(value = 30, unit = TimeUnit.SECONDS)
    void aConsumerWaitingWhenTheReadIsAbandonedRaisesItsFailure() throws Exception {
        BatchExchange exchange = BatchExchange.unpooled("c", FlatColumnBatch::new);
        AtomicReference<Throwable> raised = new AtomicReference<>();
        Thread consumer = Thread.ofPlatform().start(() -> {
            try {
                exchange.poll();
            }
            catch (Throwable t) {
                raised.set(t);
            }
        });
        while (consumer.getState() != Thread.State.TIMED_WAITING) {
            Thread.sleep(1);
        }
        OutOfMemoryError failure = new OutOfMemoryError("decode");

        exchange.abandon(failure);
        consumer.join();

        assertThat(raised.get()).isSameAs(failure);
    }

    /// A consumer that waits without a batch asks the read whether it can progress after each
    /// bounded wait, and raises the failure a check that finds it stalled abandons it with.
    @Test
    @Timeout(value = 30, unit = TimeUnit.SECONDS)
    void aWaitingConsumerRaisesTheFailureOfAReadItsCheckFindsStalled() {
        BatchExchange exchange = BatchExchange.unpooled("c", FlatColumnBatch::new);
        exchange.setProgressCheck(waiting -> {
            if (waiting.getAsBoolean()) {
                exchange.abandon(new IllegalStateException("stalled"));
            }
        });

        assertThatThrownBy(exchange::poll)
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("stalled");
    }

    /// A check that finds the read can progress leaves the consumer waiting, and asks again.
    @Test
    @Timeout(value = 30, unit = TimeUnit.SECONDS)
    void aWaitingConsumerWhoseCheckFindsProgressWaitsOn() throws Exception {
        BatchExchange exchange = BatchExchange.unpooled("c", FlatColumnBatch::new);
        int[] checks = { 0 };
        FlatColumnBatch published = new FlatColumnBatch();
        exchange.setProgressCheck(waiting -> {
            if (++checks[0] == 2) {
                exchange.tryPublish(published);
            }
        });

        assertThat(exchange.poll()).isSameAs(published);
        assertThat(checks[0]).isEqualTo(2);
    }
}
