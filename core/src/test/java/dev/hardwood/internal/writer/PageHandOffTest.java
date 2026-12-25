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
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import dev.hardwood.internal.compression.Compressor;
import dev.hardwood.internal.encoding.ByteArrayBuilder;
import dev.hardwood.metadata.CompressionCodec;
import dev.hardwood.metadata.Encoding;
import dev.hardwood.writer.DataPageVersion;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/// A [DataPageWriter] hands page bodies to the pool once every chunk of the flush is claimed. It
/// writes a page whether or not the pool takes the body, and a failure leaves the chunk only once
/// no thread compresses one of its bodies.
@Timeout(value = 30, unit = TimeUnit.SECONDS)
class PageHandOffTest {

    /// A pool shut down while a chunk is encoded takes no page; the chunk compresses it itself.
    @Test
    void compressesABodyThePoolRefuses() throws Exception {
        AtomicInteger compressed = new AtomicInteger();
        Compressor counting = new TestCompressor() {
            @Override
            public byte[] compress(byte[] data, int offset, int length) {
                compressed.incrementAndGet();
                return Arrays.copyOfRange(data, offset, offset + length);
            }
        };
        DataPageWriter pages = pageWriter(counting, command -> {
            throw new RejectedExecutionException("pool is shut down");
        });

        writePage(pages);
        writePage(pages);
        pages.finish();

        assertThat(compressed).hasValue(2);
        assertThat(pages.locations()).hasSize(2);
    }

    /// The pool starts compressing the body, and handing it off then fails for lack of heap.
    @Test
    void waitsForABodyTheFailedHandOffStarted() {
        OutOfMemoryError failure = new OutOfMemoryError("injected");
        CountDownLatch compressing = new CountDownLatch(1);
        CountDownLatch failed = new CountDownLatch(1);
        AtomicBoolean compressed = new AtomicBoolean();
        Compressor slow = new TestCompressor() {
            @Override
            public byte[] compress(byte[] data, int offset, int length) {
                compressing.countDown();
                await(failed);
                sleep();
                compressed.set(true);
                return data;
            }
        };
        DataPageWriter pages = pageWriter(slow, command -> {
            Thread.ofPlatform().start(command);
            await(compressing);
            throw failure;
        });

        assertThatThrownBy(() -> writePage(pages)).isSameAs(failure);
        failed.countDown();
        pages.abandon();

        assertThat(compressed).isTrue();
    }

    /// A writer whose flush has no chunk left to claim, so that pages are handed off.
    private static DataPageWriter pageWriter(Compressor compressor, Executor executor) {
        TaskRun chunks = new TaskRun(1, c -> {
        });
        chunks.work();
        return new DataPageWriter(new ChunkSink.Buffered(), CompressionCodec.GZIP, compressor, DataPageVersion.V1,
                new PageHandOff(executor, 1, chunks), 0);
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
