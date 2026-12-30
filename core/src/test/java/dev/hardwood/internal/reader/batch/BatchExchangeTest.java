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

    /// Recycling mode bounds its ready queue in batches, so two published batches fill it and
    /// `finish()` cannot offer its sentinel at all: the consumer reaches the end through the
    /// `finished` flag.
    @Test
    void deliversEveryQueuedBatchBeforeTheEnd() throws Exception {
        BatchExchange exchange = BatchExchange.recycling("c", FlatColumnBatch::new);
        DecodedColumnBatch first = exchange.newBatch();
        DecodedColumnBatch second = exchange.newBatch();

        assertThat(exchange.tryPublish(first)).isTrue();
        assertThat(exchange.tryPublish(second)).isTrue();
        exchange.finish();

        assertThat(exchange.poll()).as("first batch").isSameAs(first);
        assertThat(exchange.poll()).as("second batch").isSameAs(second);
        assertThat(exchange.poll()).as("end of stream").isNull();
    }

    /// The case above fills the queue to capacity, so `finish()` cannot offer its sentinel at
    /// all and the consumer reaches the end through the `finished` flag. This is the other side:
    /// room to spare, the sentinel queued behind the batch, and the batch still delivered first.
    @Test
    void queuesTheSentinelBehindABatchRatherThanAheadOfIt() throws Exception {
        BatchExchange exchange = BatchExchange.detaching("c", FlatColumnBatch::new, batch -> 1, 1);
        DecodedColumnBatch only = new FlatColumnBatch();

        assertThat(exchange.tryPublish(only)).isTrue();
        exchange.finish();

        assertThat(exchange.poll()).as("the batch").isSameAs(only);
        assertThat(exchange.poll()).as("end of stream").isNull();
    }

    /// A consumer that keeps asking past the end keeps being told the same thing. The sentinel
    /// is consumed by the poll that reports it, so every later poll has to reach the same
    /// conclusion from the stream's state instead.
    @Test
    void staysEndedOnceItHasEnded() throws Exception {
        BatchExchange exchange = BatchExchange.detaching("c", FlatColumnBatch::new, batch -> 1, 1);
        exchange.finish();

        assertThat(exchange.poll()).as("first poll past the end").isNull();
        assertThat(exchange.poll()).as("second poll past the end").isNull();
        assertThat(exchange.poll()).as("third poll past the end").isNull();
    }

    /// A column that publishes without waiting fills a returned holder when one is free, and a new
    /// one from the factory otherwise.
    @Test
    void handsOutAReturnedHolderBeforeANewOne() {
        List<DecodedColumnBatch> created = new ArrayList<>();
        BatchExchange exchange = BatchExchange.recycling("c", () -> {
            DecodedColumnBatch batch = new FlatColumnBatch();
            created.add(batch);
            return batch;
        });
        DecodedColumnBatch returned = created.getFirst();

        assertThat(exchange.newBatch()).isSameAs(returned);
        assertThat(exchange.newBatch()).isSameAs(created.get(1));
        assertThat(exchange.newBatch()).isSameAs(created.get(2));
        DecodedColumnBatch fresh = exchange.newBatch();

        assertThat(fresh).isSameAs(created.get(3));
        exchange.recycle(returned);
        assertThat(exchange.newBatch()).isSameAs(returned);
    }

    /// An exchange recycling every holder keeps every holder returned, the ones read-ahead filled
    /// past the initial three included, so that a read reuses them all.
    @Test
    void keepsEveryReturnedHolder() {
        BatchExchange exchange = BatchExchange.recyclingEveryHolder("c", FlatColumnBatch::new);
        List<DecodedColumnBatch> filled = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            filled.add(exchange.newBatch());
        }
        for (DecodedColumnBatch batch : filled) {
            exchange.recycle(batch);
        }

        for (DecodedColumnBatch batch : filled) {
            assertThat(exchange.newBatch()).isSameAs(batch);
        }
    }

    /// A flat batch returned to a detaching exchange is the next one a cell takes, without the bytes
    /// of its last fill.
    @Test
    void aDetachingExchangeHandsOutAReturnedFlatBatchWithoutItsBytes() {
        BatchExchange exchange = BatchExchange.detachingFlat("c", 8);
        FlatColumnBatch returned = (FlatColumnBatch) exchange.newBatch();
        BinaryBatchValues values = new BinaryBatchValues(8);
        values.addBuffer(new byte[16]);
        returned.values = values;

        exchange.recycle(returned);

        assertThat(values.bufferCount()).as("buffers left, the empty one of nulls").isEqualTo(1);
        assertThat(exchange.newBatch()).isSameAs(returned);
        assertThat(exchange.newBatch()).isNotSameAs(returned);
    }

    /// A recycling exchange's bounded ready queue refuses a batch without waiting when it is full,
    /// and the consumer's next take runs the room listener, in recycling mode as in detaching mode.
    @Test
    void refusesAPublishToAFullQueueAndRunsTheRoomListenerOnTheNextTake() throws Exception {
        BatchExchange exchange = BatchExchange.recycling("c", FlatColumnBatch::new);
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
        BatchExchange exchange = BatchExchange.detaching("c", FlatColumnBatch::new, batch -> 1, 1);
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
        BatchExchange exchange = BatchExchange.detaching("c", FlatColumnBatch::new, batch -> 1, 1);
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
        BatchExchange exchange = BatchExchange.detaching("c", FlatColumnBatch::new, batch -> 1, 1);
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
        BatchExchange exchange = BatchExchange.recycling("c", FlatColumnBatch::new);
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
        BatchExchange exchange = BatchExchange.detaching("c", FlatColumnBatch::new, batch -> 1, 1);
        assertThat(exchange.tryPublish(new FlatColumnBatch())).isTrue();
        OutOfMemoryError failure = new OutOfMemoryError("decode");

        exchange.abandon(failure);

        assertThatThrownBy(exchange::poll).isSameAs(failure);
    }

    /// A read abandoned after its column failed raises what it was abandoned with: an
    /// `OutOfMemoryError` is not hidden behind the failure before it.
    @Test
    void anAbandonAfterAFailureRaisesWhatTheReadWasAbandonedWith() {
        BatchExchange exchange = BatchExchange.detaching("c", FlatColumnBatch::new, batch -> 1, 1);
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
        BatchExchange exchange = BatchExchange.detaching("c", FlatColumnBatch::new, batch -> 1, 1);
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
        BatchExchange exchange = BatchExchange.detaching("c", FlatColumnBatch::new, batch -> 1, 1);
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
        BatchExchange exchange = BatchExchange.detaching("c", FlatColumnBatch::new, batch -> 1, 1);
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
