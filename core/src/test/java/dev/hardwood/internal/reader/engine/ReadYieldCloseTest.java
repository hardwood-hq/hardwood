/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.engine;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import dev.hardwood.InputFile;
import dev.hardwood.internal.FetchReason;
import dev.hardwood.internal.HardwoodContextImpl;
import dev.hardwood.reader.ColumnReader;
import dev.hardwood.reader.ParquetFileReader;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/// A read whose bytes have not arrived holds no thread of its pool, a close of its reader waits for
/// them, and a close of its context fails it.
class ReadYieldCloseTest {

    /// Four row groups of 50 rows, with a page index.
    private static final Path INDEXED_FILE = Path.of("src/test/resources/differential/diff_order_multi.parquet");

    /// While a column's read is held, the read holds no thread of the pool: the pool's one thread
    /// runs other work. A close waits for the held read, and returns once it completes.
    @Tag("pool")
    @Test
    @Timeout(value = 30, unit = TimeUnit.SECONDS)
    void aReadWaitingForBytesHoldsNoThreadAndItsCloseWaitsForTheRead() throws Exception {
        HeldInputFile file = new HeldInputFile(InputFile.of(INDEXED_FILE));
        try (HardwoodContextImpl context = HardwoodContextImpl.create(1)) {
            ParquetFileReader reader = ParquetFileReader.open(file, context);
            ColumnReader column = reader.buildColumnReader("__row__").build();
            Thread consumer = Thread.ofPlatform().start(() -> drainQuietly(column));
            assertThat(file.entered.await(10, TimeUnit.SECONDS)).as("a column read is held").isTrue();

            assertThat(context.executor().submit(() -> 42).get(10, TimeUnit.SECONDS)).isEqualTo(42);

            Thread closer = Thread.ofPlatform().start(() -> closeQuietly(reader));
            closer.join(300);
            assertThat(closer.isAlive()).as("close waiting for the held read").isTrue();

            file.release.countDown();
            closer.join(10_000);
            assertThat(closer.isAlive()).as("close after the read completed").isFalse();
            consumer.join(10_000);
            assertThat(consumer.isAlive()).isFalse();
        }
    }

    /// A read whose bytes arrive after its context was closed fails with the context's closing
    /// rather than waiting for a pool that refuses it.
    @Test
    @Timeout(value = 30, unit = TimeUnit.SECONDS)
    void aReadCompletingOnAClosedContextFailsTheRead() throws Exception {
        HeldInputFile file = new HeldInputFile(InputFile.of(INDEXED_FILE));
        HardwoodContextImpl context = HardwoodContextImpl.create(1);
        try (ParquetFileReader reader = ParquetFileReader.open(file, context);
             ColumnReader column = reader.buildColumnReader("__row__").build()) {
            Thread releaser = Thread.ofPlatform().start(() -> {
                try {
                    file.entered.await();
                    context.close();
                    file.release.countDown();
                }
                catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            });
            assertThatThrownBy(() -> {
                while (column.nextBatch()) {
                    // reads on
                }
            })
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessage("The HardwoodContext was closed while a reader using it was reading")
                    .cause()
                    .isInstanceOf(RejectedExecutionException.class);
            releaser.join();
        }
    }

    private static void drainQuietly(ColumnReader column) {
        try {
            while (column.nextBatch()) {
                // reads on
            }
        }
        catch (Exception e) {
            // The reader is closed under it
        }
    }

    private static void closeQuietly(ParquetFileReader reader) {
        try {
            reader.close();
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /// Holds every read of a column's pages until released, and signals the first.
    private static final class HeldInputFile implements InputFile {

        private final InputFile delegate;
        final CountDownLatch entered = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);

        HeldInputFile(InputFile delegate) {
            this.delegate = delegate;
        }

        @Override
        public void open() throws IOException {
            delegate.open();
        }

        @Override
        public ByteBuffer readRange(long offset, int length) throws IOException {
            String reason = FetchReason.current();
            if (reason.contains(" col=")) {
                entered.countDown();
                try {
                    release.await();
                }
                catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IOException("Interrupted", e);
                }
            }
            return delegate.readRange(offset, length);
        }

        @Override
        public long length() throws IOException {
            return delegate.length();
        }

        @Override
        public String name() {
            return delegate.name();
        }

        @Override
        public void close() throws IOException {
            delegate.close();
        }
    }
}
