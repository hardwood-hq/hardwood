/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.writer;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.LockSupport;

import org.junit.jupiter.api.Test;

import dev.hardwood.forked.ForkedJvm;

import static org.assertj.core.api.Assertions.assertThat;

/// Runs in a JVM of its own, whose heap the test fills to the last few bytes: without thread-local
/// buffers, so that no thread has room left to allocate in.
@ForkedJvm(jvmArgs = { "-Xmx32m", "-XX:-UseTLAB" }, timeoutSeconds = 60)
class ParallelAppendHeapTest {

    /// The caller's column fills the heap before the caller first waits, so that waiting for the
    /// other column, waking up and raising its failure all happen with nothing left to allocate.
    @Test
    void reportsAColumnsFailureWithTheHeapExhausted() throws Exception {
        ExecutorService pool = Executors.newFixedThreadPool(1);
        RuntimeException failure = new IllegalStateException("column failed");
        List<byte[]> ballast = new ArrayList<>(100_000);
        AtomicBoolean returned = new AtomicBoolean();
        Throwable raised = null;
        try {
            // Links the code around the wait, on the caller alone: this JVM has not waited yet
            new ParallelAppend(2, pool, 0).append(c -> {
            });
            ParallelAppend parallel = new ParallelAppend(2, pool, 1);
            Thread caller = Thread.currentThread();
            CountDownLatch workerEntered = new CountDownLatch(1);
            try {
                parallel.append(c -> {
                    if (Thread.currentThread() == caller) {
                        awaitUninterrupted(workerEntered);
                        fill(ballast);
                        return;
                    }
                    while (LockSupport.getBlocker(caller) == null && !returned.get()) {
                        workerEntered.countDown();
                    }
                    throw failure;
                });
            }
            catch (Throwable t) {
                raised = t;
            }
        }
        finally {
            returned.set(true);
            ballast.clear();
            pool.shutdownNow();
        }

        assertThat(raised).isSameAs(failure);
    }

    private static void fill(List<byte[]> ballast) {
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

    private static void awaitUninterrupted(CountDownLatch latch) {
        while (latch.getCount() > 0) {
            Thread.onSpinWait();
        }
    }
}
