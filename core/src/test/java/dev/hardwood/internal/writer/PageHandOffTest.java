/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.writer;

import java.util.Arrays;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import java.util.function.IntSupplier;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import dev.hardwood.internal.compression.Compressor;
import dev.hardwood.internal.encoding.ByteArrayBuilder;
import dev.hardwood.metadata.CompressionCodec;
import dev.hardwood.metadata.Encoding;
import dev.hardwood.writer.DataPageVersion;

import static org.assertj.core.api.Assertions.assertThat;

/// A [DataPageWriter] hands page bodies to the workers of its flush ([PageHandOff]). It writes a
/// page whether or not the pool takes a worker, a failure leaves the chunk only once no thread
/// compresses one of its bodies, and a waiting worker makes way for other tasks of the pool.
@Timeout(value = 30, unit = TimeUnit.SECONDS)
class PageHandOffTest {

    /// A pool shut down while a chunk is encoded takes no worker; the chunk compresses its pages itself.
    @Test
    void compressesABodyWithoutAWorker() throws Exception {
        AtomicInteger compressed = new AtomicInteger();
        Compressor counting = new TestCompressor() {
            @Override
            public byte[] compress(byte[] data, int offset, int length) {
                compressed.incrementAndGet();
                return Arrays.copyOfRange(data, offset, offset + length);
            }
        };
        DataPageWriter pages = pageWriter(counting, handOff(command -> {
            throw new RejectedExecutionException("pool is shut down");
        }, () -> 0));

        writePage(pages);
        writePage(pages);
        pages.finish();

        assertThat(compressed).hasValue(2);
        assertThat(pages.locations()).hasSize(2);
    }

    @Test
    void waitsForABodyAWorkerIsCompressing() throws Exception {
        CountDownLatch compressing = new CountDownLatch(1);
        CountDownLatch failed = new CountDownLatch(1);
        AtomicBoolean compressed = new AtomicBoolean();
        Thread chunk = Thread.currentThread();
        Compressor slow = new TestCompressor() {
            @Override
            public byte[] compress(byte[] data, int offset, int length) {
                if (Thread.currentThread() != chunk) {
                    compressing.countDown();
                    await(failed);
                    sleep();
                    compressed.set(true);
                }
                return Arrays.copyOfRange(data, offset, offset + length);
            }
        };
        try (ThreadPoolExecutor pool = pool()) {
            PageHandOff handOff = handOff(pool, pool.getQueue()::size);
            try {
                DataPageWriter pages = pageWriter(slow, handOff);
                writePagesUntil(pages, () -> compressing.getCount() == 0);

                failed.countDown();
                pages.abandon();

                assertThat(compressed).isTrue();
            }
            finally {
                failed.countDown();
                handOff.end();
            }
        }
    }

    /// A worker waiting for pages leaves the pool's one thread to a task queued after it, and is
    /// back for the pages after that.
    @Test
    void makesWayForAnotherTaskAndComesBack() throws Exception {
        AtomicInteger compressedByWorker = new AtomicInteger();
        Thread chunk = Thread.currentThread();
        Compressor counting = new TestCompressor() {
            @Override
            public byte[] compress(byte[] data, int offset, int length) {
                if (Thread.currentThread() != chunk) {
                    compressedByWorker.incrementAndGet();
                }
                return Arrays.copyOfRange(data, offset, offset + length);
            }
        };
        try (ThreadPoolExecutor pool = pool()) {
            PageHandOff handOff = handOff(pool, pool.getQueue()::size);
            try {
                DataPageWriter pages = pageWriter(counting, handOff);
                writePagesUntil(pages, () -> compressedByWorker.get() > 0);

                pool.submit(() -> {
                }).get();

                int before = compressedByWorker.get();
                writePagesUntil(pages, () -> compressedByWorker.get() > before);
                pages.finish();
            }
            finally {
                handOff.end();
            }
        }
    }

    /// On a pool whose queue holds other tasks, a page waits for its turn with the worker queued
    /// for it, which would otherwise find nothing to compress and make way again.
    @Test
    void handsAPageToTheWorkerItQueuesOnABusyPool() throws Exception {
        CountDownLatch busy = new CountDownLatch(1);
        CountDownLatch compressedByWorker = new CountDownLatch(1);
        Thread chunk = Thread.currentThread();
        Compressor counting = new TestCompressor() {
            @Override
            public byte[] compress(byte[] data, int offset, int length) {
                if (Thread.currentThread() != chunk) {
                    compressedByWorker.countDown();
                }
                return Arrays.copyOfRange(data, offset, offset + length);
            }
        };
        try (ThreadPoolExecutor pool = pool()) {
            PageHandOff handOff = handOff(pool, pool.getQueue()::size);
            try {
                pool.execute(() -> await(busy));
                DataPageWriter pages = pageWriter(counting, handOff);
                writePage(pages);
                pool.execute(() -> {
                });
                busy.countDown();

                assertThat(compressedByWorker.await(10, TimeUnit.SECONDS)).isTrue();
                pages.finish();
            }
            finally {
                busy.countDown();
                handOff.end();
            }
        }
    }

    private static ThreadPoolExecutor pool() {
        return new ThreadPoolExecutor(1, 1, 0, TimeUnit.SECONDS, new LinkedBlockingQueue<>());
    }

    /// The workers of a flush with no chunk left to claim, so that pages are handed off: one at
    /// most, which the first page brings.
    private static PageHandOff handOff(Executor executor, IntSupplier poolQueueSize) {
        TaskRun chunks = new TaskRun(1, c -> {
        }, false);
        chunks.work();
        return new PageHandOff(executor, poolQueueSize, 1, chunks);
    }

    private static DataPageWriter pageWriter(Compressor compressor, PageHandOff handOff) {
        return new DataPageWriter(new ChunkSink.Buffered(), CompressionCodec.GZIP, compressor, DataPageVersion.V1,
                handOff, 0);
    }

    /// Writes pages until `done`, which the test's timeout bounds: whether a worker takes a page
    /// is a matter of timing.
    private static void writePagesUntil(DataPageWriter pages, BooleanSupplier done) throws Exception {
        while (!done.getAsBoolean()) {
            writePage(pages);
            Thread.sleep(1);
        }
    }

    private static void writePage(DataPageWriter pages) throws Exception {
        ByteArrayBuilder body = new ByteArrayBuilder();
        body.writeBytes(new byte[]{ 1, 2, 3, 4 });
        pages.write(body, new DataPageWriter.Shape(4, 0, 4, 0, 0, Encoding.PLAIN, 0));
    }

    private static void await(CountDownLatch latch) {
        try {
            latch.await();
        }
        catch (InterruptedException e) {
            throw new IllegalStateException(e);
        }
    }

    private static void sleep() {
        try {
            Thread.sleep(50);
        }
        catch (InterruptedException e) {
            throw new IllegalStateException(e);
        }
    }

    private abstract static class TestCompressor implements Compressor {

        @Override
        public String getName() {
            return "TEST";
        }
    }
}
