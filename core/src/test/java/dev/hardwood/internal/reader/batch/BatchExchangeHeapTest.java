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
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.Test;

import dev.hardwood.forked.ForkedJvm;
import dev.hardwood.internal.reader.step.ReadTasks;

import static org.assertj.core.api.Assertions.assertThat;

/// Runs in a JVM of its own, whose heap the test fills to the last few bytes: without thread-local
/// buffers, so that no thread has room left to allocate in.
@ForkedJvm(jvmArgs = { "-Xmx32m", "-XX:-UseTLAB" }, timeoutSeconds = 60)
class BatchExchangeHeapTest {

    /// A consumer waiting for the next batch learns that the stream finished although the heap has
    /// no room left.
    @Test
    void releasesAWaitingConsumerWhenTheFinishFindsNoRoomOnTheHeap() throws Exception {
        BatchExchange exchange = new StubRead().exchange();

        Outcome outcome = endWithTheHeapFull(exchange, exchange::finish);

        assertThat(outcome.heapFull()).as("the heap had no room left").isTrue();
        assertThat(outcome.polled()).as("end of stream").isNull();
        assertThat(outcome.raised()).as("raised by the end").isNull();
    }

    /// The read's close stops its exchange, and a stop that finds no room on the heap raises
    /// nothing, and its consumer learns that the stream stopped.
    @Test
    void releasesAWaitingConsumerWhenTheStopFindsNoRoomOnTheHeap() throws Exception {
        BatchExchange exchange = new StubRead().exchange();

        Outcome outcome = endWithTheHeapFull(exchange, exchange::stop);

        assertThat(outcome.heapFull()).as("the heap had no room left").isTrue();
        assertThat(outcome.polled()).as("end of stream").isNull();
        assertThat(outcome.raised()).as("raised by the stop").isNull();
        assertThat(exchange.isStopped()).isTrue();
    }

    private record Outcome(boolean heapFull, Throwable raised, Object polled) {
    }

    /// Ends the stream with `end` while a consumer waits in [BatchExchange#poll()] and the heap has
    /// no room left, then releases the heap and waits for the consumer.
    private static Outcome endWithTheHeapFull(BatchExchange exchange, Runnable end) throws Exception {
        AtomicReference<Object> polled = new AtomicReference<>(new Object());
        Thread consumer = Thread.ofPlatform().daemon(true).start(() -> {
            try {
                polled.set(exchange.poll());
            }
            catch (Throwable t) {
                polled.set(t);
            }
        });
        while (consumer.getState() != Thread.State.TIMED_WAITING) {
            Thread.onSpinWait();
        }

        List<Object> ballast = new ArrayList<>(100_000);
        boolean heapFull = false;
        Throwable raised = null;
        try {
            fill(ballast);
            try {
                ballast.add(new Object[1]);
            }
            catch (OutOfMemoryError e) {
                heapFull = true;
            }
            // past the bound of the consumer's wait, which waits again with the heap full
            Thread.sleep(2 * ReadTasks.ABANDONED_CHECK_MILLIS);
            try {
                end.run();
            }
            catch (Throwable t) {
                raised = t;
            }
        }
        finally {
            ballast.clear();
        }
        consumer.join(10_000);
        return new Outcome(heapFull, raised, polled.get());
    }

    private static void fill(List<Object> ballast) {
        for (int size = 1 << 16; size > 0; size >>= 1) {
            try {
                while (true) {
                    ballast.add(new byte[size]);
                }
            }
            catch (OutOfMemoryError e) {
                // On to what still fits
            }
        }
    }
}
