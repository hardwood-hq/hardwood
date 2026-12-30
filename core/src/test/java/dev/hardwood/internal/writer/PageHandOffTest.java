/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.writer;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.Arrays;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.IntSupplier;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import dev.hardwood.internal.compression.Compressor;
import dev.hardwood.internal.encoding.ByteArrayBuilder;
import dev.hardwood.internal.util.ByteArrayPool;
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

    /// A JVM may give native code a copy of the array a page is in, which Snappy, LZ4 and the JDK's
    /// deflate have written back whole once they end. The page built meanwhile is not lost, though
    /// the one before is compressed from the array it was built in.
    @Test
    void buildsNoPageInAnArrayBeingCompressed() throws Exception {
        CountDownLatch compressing = new CountDownLatch(1);
        CountDownLatch nextBuilt = new CountDownLatch(1);
        CountDownLatch bothCompressed = new CountDownLatch(2);
        AtomicReference<byte[]> compressedFrom = new AtomicReference<>();
        Compressor writingBack = new TestCompressor() {
            @Override
            public byte[] compress(byte[] data, int offset, int length) {
                byte[] copy = data.clone();
                compressedFrom.compareAndSet(null, data);
                compressing.countDown();
                await(nextBuilt);
                System.arraycopy(copy, 0, data, 0, copy.length);
                bothCompressed.countDown();
                return Arrays.copyOfRange(copy, offset, offset + length);
            }
        };
        ByteArrayOutputStream bodies = new ByteArrayOutputStream();
        try (ThreadPoolExecutor pool = pool()) {
            PageHandOff handOff = handOff(pool, pool.getQueue()::size);
            try {
                DataPageWriter pages = pageWriter(bodiesTo(bodies), writingBack, handOff);
                // Room for both pages
                ByteArrayBuilder body = new ByteArrayBuilder(4000);
                byte[] first = body.array();
                writePage(pages, body, 1000, 1);
                compressing.await();
                // Queued for the worker, which first ends the page before
                writePage(pages, body, 1000, 2);
                nextBuilt.countDown();
                bothCompressed.await();
                pages.finish();

                assertThat(compressedFrom.get()).as("compressed without a copy").isSameAs(first);
            }
            finally {
                nextBuilt.countDown();
                handOff.end();
            }
        }
        byte[] expected = new byte[2000];
        Arrays.fill(expected, 0, 1000, (byte) 1);
        Arrays.fill(expected, 1000, 2000, (byte) 2);
        assertThat(bodies.toByteArray()).isEqualTo(expected);
    }

    /// Under V2, a page compressing does not shrink is stored as it was built. Its array is reused
    /// only once those bytes are out of it.
    @Test
    void storesAPageAsBuiltBeforeItsArrayIsReused() throws Exception {
        Compressor notShrinking = new TestCompressor() {
            @Override
            public byte[] compress(byte[] data, int offset, int length) {
                return new byte[length];
            }
        };
        ByteArrayPool overwriting = new ByteArrayPool() {
            @Override
            public void give(byte[] array) {
                Arrays.fill(array, (byte) -1);
                super.give(array);
            }
        };
        ByteArrayOutputStream bodies = new ByteArrayOutputStream();
        try (ThreadPoolExecutor pool = pool()) {
            PageHandOff handOff = handOff(pool, pool.getQueue()::size);
            try {
                DataPageWriter pages = new DataPageWriter(bodiesTo(bodies), CompressionCodec.GZIP, notShrinking,
                        DataPageVersion.V2, handOff, overwriting, 0);
                ByteArrayBuilder body = new ByteArrayBuilder();
                // The first is handed off, which brings the worker
                writePage(pages, body, 1000, 1);
                writePage(pages, body, 1000, 1);
                pages.finish();
            }
            finally {
                handOff.end();
            }
        }
        byte[] expected = new byte[2000];
        Arrays.fill(expected, (byte) 1);
        assertThat(bodies.toByteArray()).isEqualTo(expected);
    }

    @Test
    void reusesTheArraysOfPagesCompressed() throws Exception {
        Set<byte[]> compressedFrom = Collections.newSetFromMap(new IdentityHashMap<>());
        AtomicBoolean reused = new AtomicBoolean();
        Thread chunk = Thread.currentThread();
        Compressor recording = new TestCompressor() {
            @Override
            public byte[] compress(byte[] data, int offset, int length) {
                // One worker, so the set has one thread
                if (Thread.currentThread() != chunk && !compressedFrom.add(data)) {
                    reused.set(true);
                }
                return Arrays.copyOfRange(data, offset, offset + length);
            }
        };
        try (ThreadPoolExecutor pool = pool()) {
            PageHandOff handOff = handOff(pool, pool.getQueue()::size);
            try {
                DataPageWriter pages = pageWriter(recording, handOff);
                ByteArrayBuilder body = new ByteArrayBuilder();
                while (!reused.get()) {
                    writePage(pages, body, 1000, 1);
                    Thread.sleep(1);
                }
                pages.finish();
            }
            finally {
                handOff.end();
            }
        }
    }

    /// The pool would not keep an array that large, so the chunk does and the worker gets a copy.
    @Test
    void keepsAnArrayTooLargeToReuse() throws Exception {
        int length = ByteArrayPool.RETAINED_BYTES + 1;
        try (ThreadPoolExecutor pool = pool()) {
            PageHandOff handOff = handOff(pool, pool.getQueue()::size);
            try {
                AtomicReference<byte[]> compressedFrom = new AtomicReference<>();
                Compressor recording = new TestCompressor() {
                    @Override
                    public byte[] compress(byte[] data, int offset, int bodyLength) {
                        compressedFrom.set(data);
                        return new byte[1];
                    }
                };
                DataPageWriter pages = pageWriter(recording, handOff);
                ByteArrayBuilder body = new ByteArrayBuilder(length);
                byte[] array = body.array();
                writePage(pages, body, length, 1);
                pages.finish();

                assertThat(body.array()).isSameAs(array);
                assertThat(compressedFrom.get()).isNotSameAs(array).isEqualTo(array);
            }
            finally {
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
        return pageWriter(new ChunkSink.Buffered(), compressor, handOff);
    }

    private static DataPageWriter pageWriter(ChunkSink sink, Compressor compressor, PageHandOff handOff) {
        return new DataPageWriter(sink, CompressionCodec.GZIP, compressor, DataPageVersion.V1, handOff,
                new ByteArrayPool(), 0);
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
        writePage(pages, new ByteArrayBuilder(), 4, 1);
    }

    /// Collects the pages' bodies, of 1000 bytes each, and leaves out their headers.
    private static ChunkSink bodiesTo(ByteArrayOutputStream out) {
        return (bytes, offset, length, reused) -> {
            if (length == 1000) {
                out.write(bytes, offset, length);
            }
        };
    }

    /// Builds a page of `length` bytes `value` in `body` and writes it.
    private static void writePage(DataPageWriter pages, ByteArrayBuilder body, int length, int value)
            throws IOException {
        body.reset();
        body.fill(value, length);
        pages.write(body, new DataPageWriter.Shape(length, 0, length, 0, 0, Encoding.PLAIN, 0));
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
