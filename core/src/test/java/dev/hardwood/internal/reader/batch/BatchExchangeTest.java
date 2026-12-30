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
import java.util.function.Consumer;

import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import dev.hardwood.internal.reader.pipeline.FlatCell;
import dev.hardwood.internal.reader.step.ReadTasks;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/// The hand-off of a read's batches, its end and its failures, and the holders the batches of a
/// column are filled in ([BatchHolders]).
///
/// That the end reaches a waiting consumer in a full read is asserted separately, in
/// [dev.hardwood.ReaderEndOfStreamTest].
class BatchExchangeTest {

    /// Two batches fill the exchange, and the end still comes after them.
    @Test
    void deliversEveryQueuedBatchBeforeTheEnd() throws Exception {
        BatchExchange exchange = new StubRead().exchange();
        DecodedColumnBatch[] first = batch();
        DecodedColumnBatch[] second = batch();

        exchange.publish(first);
        exchange.publish(second);
        exchange.finish();

        assertThat(exchange.poll()).as("first batch").isSameAs(first);
        assertThat(exchange.poll()).as("second batch").isSameAs(second);
        assertThat(exchange.poll()).as("end of stream").isNull();
    }

    /// A consumer that keeps asking past the end keeps being told the same thing.
    @Test
    void staysEndedOnceItHasEnded() throws Exception {
        BatchExchange exchange = new StubRead().exchange();
        exchange.finish();

        assertThat(exchange.poll()).as("first poll past the end").isNull();
        assertThat(exchange.poll()).as("second poll past the end").isNull();
        assertThat(exchange.poll()).as("third poll past the end").isNull();
    }

    /// A cell takes the holder returned last, then the one returned before it, and a new one from the
    /// factory once none is left; no holder is allocated before a cell asks for one.
    @Test
    void handsOutTheHolderReturnedLastFirst() {
        BatchHolders holders = BatchHolders.flat("c", 8);
        DecodedColumnBatch first = holders.newBatch();
        DecodedColumnBatch second = holders.newBatch();
        assertThat(second).isNotSameAs(first);

        holders.recycle(first);
        holders.recycle(second);

        assertThat(holders.newBatch()).isSameAs(second);
        assertThat(holders.newBatch()).isSameAs(first);
        assertThat(holders.newBatch()).isNotSameAs(first).isNotSameAs(second);
    }

    /// A burst of short batches, as small row groups publish, leaves many small holders in the free
    /// queue. Full batches that follow, one in flight at a time, grow only the holder they keep
    /// taking; the others keep the rows they were allocated for.
    @Test
    void growsOnlyTheHoldersInUseAfterABurstOfShortBatches() {
        int capacity = 8192;
        int shortRows = 128;
        // many short holders in flight at once, as read-ahead over small row groups has
        int burst = 128;
        BatchHolders holders = BatchHolders.flat("c", capacity);
        List<FlatColumnBatch> inFlight = new ArrayList<>();
        for (int i = 0; i < burst; i++) {
            inFlight.add(fill(holders, shortRows));
        }
        for (FlatColumnBatch batch : inFlight) {
            holders.recycle(batch);
        }
        for (int i = 0; i < 100; i++) {
            holders.recycle(fill(holders, capacity));
        }

        List<Integer> kept = new ArrayList<>();
        FlatColumnBatch taken;
        while ((taken = (FlatColumnBatch) holders.newBatch()).values != null) {
            kept.add(taken.capacity);
        }
        assertThat(kept).hasSize(burst);
        assertThat(kept.getFirst()).isEqualTo(capacity);
        assertThat(kept.subList(1, burst)).containsOnly(shortRows);
    }

    /// Fills a holder of `holders` with `rows` values, growing its arrays where they are
    /// too small, as a flat cell does.
    private static FlatColumnBatch fill(BatchHolders holders, int rows) {
        FlatColumnBatch batch = (FlatColumnBatch) holders.newBatch();
        if (batch.values == null || batch.capacity < rows) {
            batch.values = new long[rows];
            batch.capacity = rows;
        }
        batch.recordCount = rows;
        return batch;
    }

    /// Of holders whose binary batches keep their chunks, as a row read's do, a cell's fill takes
    /// full chunks, and the next cell to fill the returned holder takes the same chunks rather than
    /// new ones.
    @Test
    void theNextFillOfAHolderThatKeepsItsChunksTakesTheSameChunks() {
        BatchHolders holders = BatchHolders.flat("c", 8, false, null, true);
        FlatColumnBatch filled = new FlatCell("f.parquet", false, 8, 0).allocate(holders, BatchValueForm.BINARY);
        BinaryBatchValues values = (BinaryBatchValues) filled.values;
        byte[] chunk = values.chunk(values.takeChunk());

        holders.recycle(filled);
        FlatColumnBatch refilled = new FlatCell("f.parquet", false, 8, 8).allocate(holders, BatchValueForm.BINARY);

        assertThat(refilled).isSameAs(filled);
        assertThat(refilled.values).isSameAs(values);
        assertThat(values.chunk(values.takeChunk())).isSameAs(chunk);
    }

    /// Of holders whose binary batches keep no chunks, as a column read's, the next cell to fill
    /// a returned holder takes a new chunk.
    @Test
    void theNextFillOfAHolderThatKeepsNoChunksTakesANewChunk() {
        BatchHolders holders = BatchHolders.flat("c", 8);
        FlatColumnBatch filled = new FlatCell("f.parquet", false, 8, 0).allocate(holders, BatchValueForm.BINARY);
        BinaryBatchValues values = (BinaryBatchValues) filled.values;
        byte[] chunk = values.chunk(values.takeChunk());

        holders.recycle(filled);
        FlatColumnBatch refilled = new FlatCell("f.parquet", false, 8, 8).allocate(holders, BatchValueForm.BINARY);

        assertThat(refilled).isSameAs(filled);
        assertThat(values.chunk(values.takeChunk())).isNotSameAs(chunk);
    }

    /// A column read's flat batch returned to its holders is the next one a cell takes, without the
    /// bytes of its last fill.
    @Test
    void aColumnReadsReturnedFlatBatchIsHandedOutWithoutItsBytes() {
        BatchHolders holders = BatchHolders.flat("c", 8);
        FlatColumnBatch returned = (FlatColumnBatch) holders.newBatch();
        BinaryBatchValues values = new BinaryBatchValues(8);
        values.addBuffer(new byte[16]);
        returned.values = values;

        holders.recycle(returned);

        assertThat(values.bufferCount()).as("buffers left, the empty one of nulls").isEqualTo(1);
        assertThat(holders.newBatch()).isSameAs(returned);
        assertThat(holders.newBatch()).isNotSameAs(returned);
    }

    /// The exchange has room for two batches, and the consumer's next take tells the read there is
    /// room again.
    @Test
    void hasRoomForTwoBatchesAndTellsTheReadOfTheNextTake() throws Exception {
        StubRead read = new StubRead();
        BatchExchange exchange = read.exchange();
        List<String> events = new ArrayList<>();
        read.onRoom(() -> events.add("room"));
        DecodedColumnBatch[] first = batch();

        exchange.publish(first);
        assertThat(exchange.hasRoom()).isTrue();
        exchange.publish(batch());
        assertThat(exchange.hasRoom()).isFalse();
        assertThatThrownBy(() -> exchange.publish(batch()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("A batch is published to an exchange without room");
        assertThat(exchange.poll()).isSameAs(first);
        assertThat(events).containsExactly("room");
    }

    /// An error ends the stream too, and has to reach the consumer rather than sit behind a
    /// poll that has already returned.
    @Test
    void raisesAnErrorThroughTheEndOfStreamPath() {
        BatchExchange exchange = new StubRead().exchange();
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
        BatchExchange exchange = new StubRead().exchange();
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
        BatchExchange exchange = new StubRead().exchange();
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
        BatchExchange exchange = new StubRead().exchange();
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
        BatchExchange exchange = new StubRead().exchange();
        exchange.publish(batch());
        OutOfMemoryError failure = new OutOfMemoryError("decode");

        exchange.abandon(failure);

        assertThatThrownBy(exchange::poll).isSameAs(failure);
    }

    /// A read abandoned after its column failed raises what it was abandoned with: an
    /// `OutOfMemoryError` is not hidden behind the failure before it.
    @Test
    void anAbandonAfterAFailureRaisesWhatTheReadWasAbandonedWith() {
        BatchExchange exchange = new StubRead().exchange();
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
        BatchExchange exchange = new StubRead().exchange();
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

    /// A consumer that waits without a batch asks the read whether it can progress before
    /// it parks, and raises the failure a check that finds it stalled abandons it with.
    @Test
    @Timeout(value = 30, unit = TimeUnit.SECONDS)
    void aWaitingConsumerRaisesTheFailureOfAReadItsCheckFindsStalled() {
        StubRead read = new StubRead();
        BatchExchange exchange = read.exchange();
        read.check(waiting -> {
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
        StubRead read = new StubRead();
        BatchExchange exchange = read.exchange();
        int[] checks = { 0 };
        DecodedColumnBatch[] published = batch();
        read.check(waiting -> {
            if (++checks[0] == 2) {
                exchange.publish(published);
            }
        });

        assertThat(exchange.poll()).isSameAs(published);
        assertThat(checks[0]).isEqualTo(2);
    }

    /// Publishing a batch and each way the stream ends signal the waiting threads, so that a parked
    /// consumer does not sit out its bounded wait.
    @Test
    void aPublishAndEveryEndSignalTheWaitingThreads() {
        assertThat(signalsOf(exchange -> exchange.publish(batch()))).as("publish").isPositive();
        assertThat(signalsOf(BatchExchange::finish)).as("finish").isPositive();
        assertThat(signalsOf(BatchExchange::stop)).as("stop").isPositive();
        assertThat(signalsOf(exchange -> exchange.signalError(new IllegalStateException("decode failed"))))
                .as("failure").isPositive();
        assertThat(signalsOf(exchange -> exchange.abandon(new OutOfMemoryError("decode")))).as("abandon").isPositive();
    }

    /// The signals `action` gives on a new exchange.
    private static long signalsOf(Consumer<BatchExchange> action) {
        ReadTasks tasks = new ReadTasks();
        action.accept(new BatchExchange(new StubRead(), tasks, null));
        return tasks.signals();
    }

    /// An interrupted consumer keeps its interrupt where naming the column it waited for throws.
    @Test
    void anInterruptedConsumerKeepsItsInterruptWhereTheReadCannotNameTheColumn() {
        StubRead read = new StubRead();
        BatchExchange exchange = read.exchange();
        OutOfMemoryError failure = new OutOfMemoryError("name");
        read.onAwaitedColumn(() -> {
            throw failure;
        });

        assertThatThrownBy(() -> exchange.interrupted(new InterruptedException())).isSameAs(failure);
        assertThat(Thread.interrupted()).as("interrupt status").isTrue();
    }

    /// A batch of one column.
    private static DecodedColumnBatch[] batch() {
        return new DecodedColumnBatch[]{ new FlatColumnBatch() };
    }
}
