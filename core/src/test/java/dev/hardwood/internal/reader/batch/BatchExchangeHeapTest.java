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

    /// Two streams end while a consumer waits for the next batch of each and the heap has no room left,
    /// one finished and one stopped, as by the read's close: neither end raises anything, and each
    /// consumer learns that its stream has ended.
    @Test
    void releasesWaitingConsumersWhenTheEndOfTheirStreamFindsNoRoomOnTheHeap() throws Exception {
        WaitingConsumer finished = new WaitingConsumer(new StubRead().exchange());
        WaitingConsumer stopped = new WaitingConsumer(new StubRead().exchange());
        List<Object> ballast = new ArrayList<>(100_000);
        boolean heapFull;
        Throwable raisedByFinish = null;
        Throwable raisedByStop = null;
        try {
            fill(ballast);
            // past the bound of the consumers' wait, which wait again with the heap full
            Thread.sleep(2 * ReadTasks.ABANDONED_CHECK_MILLIS);
            heapFull = isFull(ballast);
            try {
                finished.exchange.finish();
            }
            catch (Throwable t) {
                raisedByFinish = t;
            }
            // at once, as the first consumer makes room on the heap when it next looks
            try {
                stopped.exchange.stop();
            }
            catch (Throwable t) {
                raisedByStop = t;
            }
        }
        finally {
            ballast.clear();
        }

        assertThat(heapFull).as("the heap had no room left").isTrue();
        assertThat(raisedByFinish).as("raised by the finish").isNull();
        assertThat(finished.awaitPolled()).as("end of the finished stream").isNull();
        assertThat(raisedByStop).as("raised by the stop").isNull();
        assertThat(stopped.awaitPolled()).as("end of the stopped stream").isNull();
        assertThat(stopped.exchange.isStopped()).isTrue();
    }

    /// A thread that waits in [BatchExchange#poll()], once constructed.
    private static final class WaitingConsumer {

        private final BatchExchange exchange;
        private final AtomicReference<Object> polled = new AtomicReference<>("nothing polled");
        private final Thread thread;

        WaitingConsumer(BatchExchange exchange) {
            this.exchange = exchange;
            this.thread = Thread.ofPlatform().daemon(true).start(() -> {
                try {
                    polled.set(exchange.poll());
                }
                catch (Throwable t) {
                    polled.set(t);
                }
            });
            while (thread.getState() != Thread.State.TIMED_WAITING) {
                Thread.onSpinWait();
            }
        }

        /// What the poll returned or threw.
        Object awaitPolled() throws InterruptedException {
            thread.join(10_000);
            return polled.get();
        }
    }

    private static boolean isFull(List<Object> ballast) {
        try {
            ballast.add(new Object[1]);
            return false;
        }
        catch (OutOfMemoryError e) {
            return true;
        }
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
