/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.plan;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.file.Paths;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import dev.hardwood.HardwoodContext;
import dev.hardwood.InputFile;
import dev.hardwood.internal.FetchReason;
import dev.hardwood.internal.HardwoodContextImpl;
import dev.hardwood.internal.io.CountingInputFile;
import dev.hardwood.internal.reader.plan.FileMetadataCache.Next;
import dev.hardwood.internal.reader.plan.FileMetadataCache.PreparedFile;
import dev.hardwood.metadata.FileMetaData;
import dev.hardwood.metadata.ParsedFooter;
import dev.hardwood.reader.ParquetFileReader;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class FileMetadataCacheTest {

    private final List<HardwoodContextImpl> contexts = new ArrayList<>();

    @AfterEach
    void closeContexts() {
        contexts.forEach(HardwoodContextImpl::close);
    }

    /// A cache of `file` whose prefetches run on `ioExecutor`.
    private FileMetadataCache cache(InputFile file, Executor ioExecutor) {
        HardwoodContextImpl context = HardwoodContextImpl.withIoExecutor(1, ioExecutor);
        contexts.add(context);
        return new FileMetadataCache(List.of(file), context);
    }

    private static final long WAIT_SECONDS = 5;
    private static final String FIRST_FILE = "src/test/resources/multi_file_part0.parquet";
    private static final String LATER_FILE = "src/test/resources/multi_file_part1.parquet";

    @Test
    @Timeout(value = 30, unit = TimeUnit.SECONDS)
    void concurrentCheckedAndDataLookupsJoinOneInProgressLoad() throws Exception {
        LatchInputFile inputFile = LatchInputFile.blocked(LATER_FILE);
        FileMetadataCache cache = cache(inputFile, Runnable::run);

        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            Future<FileMetaData> firstChecked = executor.submit(() -> cache.getFileMetaData(0));
            assertThat(inputFile.awaitFooterRead()).isTrue();

            CountDownLatch callersReady = new CountDownLatch(2);
            CountDownLatch callTogether = new CountDownLatch(1);
            Future<FileMetaData> secondChecked = executor.submit(() -> {
                callersReady.countDown();
                callTogether.await();
                return cache.getFileMetaData(0);
            });
            Future<PreparedFile> dataPath = executor.submit(() -> {
                callersReady.countDown();
                callTogether.await();
                return cache.getFile(0);
            });
            assertThat(callersReady.await(WAIT_SECONDS, TimeUnit.SECONDS)).isTrue();
            callTogether.countDown();

            assertThat(secondChecked.isDone()).isFalse();
            assertThat(dataPath.isDone()).isFalse();
            inputFile.releaseFooterRead();

            FileMetaData metadata = firstChecked.get(WAIT_SECONDS, TimeUnit.SECONDS);
            assertThat(secondChecked.get(WAIT_SECONDS, TimeUnit.SECONDS)).isSameAs(metadata);
            assertThat(dataPath.get(WAIT_SECONDS, TimeUnit.SECONDS).metaData()).isSameAs(metadata);
            assertThat(inputFile.openCount()).isEqualTo(1);
        }
        finally {
            inputFile.releaseFooterRead();
            cache.close();
            assertThat(inputFile.closeCount()).isZero();
            inputFile.close();
        }
    }

    /// A read never waits for a footer: it finds the job another thread runs, and asks again once
    /// that ends.
    @Test
    @Timeout(value = 30, unit = TimeUnit.SECONDS)
    void aReadFindsTheJobAnotherThreadRuns() throws Exception {
        LatchInputFile inputFile = LatchInputFile.blocked(LATER_FILE);
        HardwoodContextImpl context = HardwoodContextImpl.create(1);
        contexts.add(context);
        FileMetadataCache cache = new FileMetadataCache(List.of(inputFile), context);

        try (ExecutorService callers = Executors.newVirtualThreadPerTaskExecutor()) {
            Future<FileMetaData> offPool = callers.submit(() -> cache.getFileMetaData(0));
            assertThat(inputFile.awaitFooterRead()).isTrue();

            FileMetadataCache.Footer footer = cache.want(0);
            CompletableFuture<Void> job = ((Next.Running) footer.next()).job();
            assertThat(job.isDone()).as("done before the load completes").isFalse();

            inputFile.releaseFooterRead();
            FileMetaData metadata = offPool.get(WAIT_SECONDS, TimeUnit.SECONDS);
            job.get(WAIT_SECONDS, TimeUnit.SECONDS);
            assertThat(loaded(footer)).isSameAs(metadata);
        }
        finally {
            inputFile.releaseFooterRead();
            cache.close();
            inputFile.close();
        }
    }

    @Test
    void aFooterOutsideAReadIsLoadedOnTheCallingThread() throws Exception {
        LatchInputFile inputFile = LatchInputFile.unblocked(LATER_FILE);
        FileMetadataCache cache = cache(inputFile, task -> {
                    throw new AssertionError("a footer the caller waits for runs on the caller's thread");
                });

        try {
            assertThat(cache.getFileMetaData(0).numRows()).isEqualTo(100);
            assertThat(inputFile.openCount()).isEqualTo(1);
        }
        finally {
            cache.close();
            inputFile.close();
        }
    }

    /// A lookup of a file whose footer a job of a read reads waits for the job, then parses what it
    /// read, rather than reading the file again; the read's parse then does nothing.
    @Test
    @Timeout(value = 30, unit = TimeUnit.SECONDS)
    void aLookupWaitsForARunningReadAndParsesWhatItRead() throws Exception {
        LatchInputFile inputFile = LatchInputFile.blocked(LATER_FILE);
        FileMetadataCache cache = cache(inputFile, Runnable::run);

        try (ExecutorService threads = Executors.newVirtualThreadPerTaskExecutor()) {
            FileMetadataCache.Footer footer = cache.want(0);
            assertThat(footer.next()).isEqualTo(Next.Step.READ);
            Future<Boolean> read = threads.submit(footer::read);
            assertThat(inputFile.awaitFooterRead()).isTrue();
            AtomicReference<FileMetaData> looked = new AtomicReference<>();
            Thread lookup = Thread.ofVirtual().start(() -> {
                try {
                    looked.set(cache.getFileMetaData(0));
                }
                catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
            });
            awaitParked(lookup);

            inputFile.releaseFooterRead();
            assertThat(read.get(WAIT_SECONDS, TimeUnit.SECONDS)).as("the job read the footer").isTrue();
            assertThat(lookup.join(Duration.ofSeconds(WAIT_SECONDS))).as("the lookup returned").isTrue();
            FileMetaData metadata = looked.get();

            assertThat(metadata.numRows()).isEqualTo(100);
            footer.load();
            assertThat(loaded(footer)).isSameAs(metadata);
            assertThat(inputFile.openCount()).isEqualTo(1);
        }
        finally {
            inputFile.releaseFooterRead();
            cache.close();
            inputFile.close();
        }
    }

    /// A lookup of a file whose footer a read wants and has started no job for loads the file itself,
    /// on the calling thread, which on a context of zero threads may be the only one to run the
    /// read's jobs: those then do nothing.
    @Test
    @Timeout(value = 30, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void aLookupLoadsAFooterAReadWantsAndHasNotStarted() throws Exception {
        LatchInputFile inputFile = LatchInputFile.unblocked(LATER_FILE);
        FileMetadataCache cache = cache(inputFile, Runnable::run);

        try {
            FileMetadataCache.Footer footer = cache.want(0);

            FileMetaData metadata = cache.getFileMetaData(0);

            assertThat(metadata.numRows()).isEqualTo(100);
            assertThat(footer.read()).as("the read's job read the footer").isFalse();
            footer.load();
            assertThat(loaded(footer)).isSameAs(metadata);
            assertThat(inputFile.openCount()).isEqualTo(1);
        }
        finally {
            cache.close();
            inputFile.close();
        }
    }

    /// A lookup of a file whose footer a read failed to read reads the file again; the read's
    /// leaving then leaves the caller's footer.
    @Test
    @Timeout(value = 30, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void aLookupReadsAFooterAReadFailedToRead() throws Exception {
        LatchInputFile inputFile = LatchInputFile.failingOnce(LATER_FILE);
        FileMetadataCache cache = cache(inputFile, Runnable::run);

        try {
            FileMetadataCache.Footer footer = cache.want(0);
            assertThatThrownBy(footer::read).isInstanceOf(IOException.class)
                    .hasMessage("[" + inputFile.name() + "] Failed to read metadata");

            FileMetaData metadata = cache.getFileMetaData(0);
            footer.leave(false);

            assertThat(metadata.numRows()).isEqualTo(100);
            assertThat(loaded(cache.want(0))).isSameAs(metadata);
            assertThat(inputFile.openCount()).isEqualTo(2);
        }
        finally {
            cache.close();
            inputFile.close();
        }
    }

    private static FileMetaData loaded(FileMetadataCache.Footer footer) {
        return ((Next.Loaded) footer.next()).file().metaData();
    }

    /// Two reads want a footer one of them read: it stays, and its tail charged, until both have left.
    @Test
    void theLastReadToLeaveDropsAFooterNotParsedAndReturnsItsCharge() throws Exception {
        LatchInputFile inputFile = LatchInputFile.unblocked(LATER_FILE);
        FileMetadataCache cache = cache(inputFile, Runnable::run);

        try {
            FileMetadataCache.Footer footer = cache.want(0);
            cache.want(0);
            footer.read();
            footer.chargeTail(100);

            assertThat(footer.leave(false)).as("returned by the first to leave").isZero();
            assertThat(footer.next()).isEqualTo(Next.Step.PARSE);
            assertThat(footer.leave(false)).as("returned by the last to leave").isEqualTo(100);
            assertThat(cache.holdsFooter(0)).isFalse();
        }
        finally {
            cache.close();
            inputFile.close();
        }
    }

    /// A lookup under way as the last read leaves is the last to want the footer, and returns the
    /// charge the read handed over.
    @Test
    @Timeout(value = 30, unit = TimeUnit.SECONDS)
    void aLookupThatOutlastsTheReadsReturnsTheTailsCharge() throws Exception {
        LatchInputFile inputFile = LatchInputFile.blocked(LATER_FILE);
        HardwoodContextImpl context = HardwoodContextImpl.create(1);
        contexts.add(context);
        FileMetadataCache cache = new FileMetadataCache(List.of(inputFile), context);

        try (ExecutorService callers = Executors.newVirtualThreadPerTaskExecutor()) {
            FileMetadataCache.Footer footer = cache.want(0);
            Future<FileMetaData> lookup = callers.submit(() -> cache.getFileMetaData(0));
            assertThat(inputFile.awaitFooterRead()).isTrue();
            assertThat(context.readAheadBuffer().tryCharge(100)).isTrue();
            footer.chargeTail(100);
            assertThat(footer.leave(false)).as("returned by the read").isZero();

            inputFile.releaseFooterRead();

            assertThat(lookup.get(WAIT_SECONDS, TimeUnit.SECONDS).numRows()).isEqualTo(100);
            assertThat(context.readAheadBuffer().held()).as("read-ahead held after the lookup").isZero();
        }
        finally {
            inputFile.releaseFooterRead();
            cache.close();
            inputFile.close();
        }
    }

    /// Waits until `thread` parks, as a lookup waiting for a running job does.
    private static void awaitParked(Thread thread) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(WAIT_SECONDS);
        while (thread.getState() != Thread.State.WAITING) {
            if (!thread.isAlive() || System.nanoTime() - deadline >= 0) {
                throw new AssertionError("Expected the lookup to wait, but it is " + thread.getState());
            }
            Thread.sleep(1);
        }
    }

    /// A file whose bytes are in memory is read where its parse runs: a read on a thread of
    /// its own would only move a slice of the mapping to another thread and back.
    @Test
    void aFooterOfAFileInMemoryIsReadInPlace() throws Exception {
        InputFile inputFile = InputFile.of(Paths.get(LATER_FILE));
        FileMetadataCache cache = cache(inputFile, Runnable::run);

        try {
            FileMetadataCache.Footer footer = cache.want(0);
            assertThat(footer.next()).isEqualTo(Next.Step.PARSE);
            footer.load();
            assertThat(loaded(footer).numRows()).isEqualTo(100);
        }
        finally {
            cache.close();
            inputFile.close();
        }
    }

    /// A footer a `MetadataSource` supplies is read on a virtual thread for a file in memory too:
    /// the source may wait for a remote store, which no thread of the pool may.
    @Test
    @Tag("pool")
    void aSuppliedFooterIsReadOnAVirtualThreadForAFileInMemory() throws Exception {
        ParsedFooter footer;
        try (InputFile source = InputFile.of(Paths.get(LATER_FILE))) {
            source.open();
            footer = ParsedFooter.readFrom(source);
        }
        List<Thread> callers = new CopyOnWriteArrayList<>();
        HardwoodContextImpl context = (HardwoodContextImpl) HardwoodContext.builder().threads(1).metadataSource(file -> {
            callers.add(Thread.currentThread());
            return footer;
        }).build();
        contexts.add(context);
        InputFile inputFile = InputFile.of(Paths.get(LATER_FILE));
        FileMetadataCache cache = new FileMetadataCache(List.of(inputFile), context);

        try {
            FileMetadataCache.Footer wanted = cache.want(0);
            assertThat(wanted.next()).isEqualTo(Next.Step.READ);
            Thread reader = Thread.ofVirtual().start(() -> {
                try {
                    wanted.read();
                }
                catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
            });
            reader.join();
            wanted.load();
            assertThat(loaded(wanted).numRows()).isEqualTo(100);
            assertThat(callers).singleElement().satisfies(caller -> assertThat(caller.isVirtual()).isTrue());
        }
        finally {
            cache.close();
            inputFile.close();
        }
    }

    @Test
    void closePreventsLaterLoadsWithoutClosingInputs() throws Exception {
        LatchInputFile inputFile = LatchInputFile.unblocked(LATER_FILE);
        FileMetadataCache cache = cache(inputFile, Runnable::run);

        cache.close();

        assertThat(inputFile.openCount()).isZero();
        assertThat(inputFile.closeCount()).isZero();
        assertThatThrownBy(() -> cache.getFile(0))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("FileMetadataCache is closed");

        cache.close();
        assertThat(inputFile.closeCount()).isZero();
        inputFile.close();
    }

    /// A footer a read has read and not parsed has no job running that the close could wait for.
    @Test
    @Timeout(value = 30, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void closeDoesNotWaitForAFooterReadAndNotParsed() throws Exception {
        LatchInputFile inputFile = LatchInputFile.unblocked(LATER_FILE);
        FileMetadataCache cache = cache(inputFile, Runnable::run);

        try {
            assertThat(cache.want(0).read()).isTrue();
        }
        finally {
            cache.close();
            inputFile.close();
        }
    }

    @Test
    @Timeout(value = 30, unit = TimeUnit.SECONDS)
    void parentCloseWaitsForRegisteredLoadBeforeClosingInputs() throws Exception {
        CountingInputFile first = new CountingInputFile(InputFile.of(Paths.get(FIRST_FILE)));
        LatchInputFile later = LatchInputFile.blocked(LATER_FILE);
        ParquetFileReader reader = ParquetFileReader.openAll(List.of(first, later));
        Future<Void> closeFuture = null;

        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            Future<FileMetaData> metadata = executor.submit(() -> reader.getFileMetaData(1));
            assertThat(later.awaitFooterRead()).isTrue();

            CountDownLatch closeInvoked = new CountDownLatch(1);
            closeFuture = executor.submit(() -> {
                closeInvoked.countDown();
                reader.close();
                return null;
            });
            assertThat(closeInvoked.await(WAIT_SECONDS, TimeUnit.SECONDS)).isTrue();
            Future<Void> registeredClose = closeFuture;
            assertThatThrownBy(() -> registeredClose.get(250, TimeUnit.MILLISECONDS))
                    .isInstanceOf(TimeoutException.class);
            assertThat(first.closeCount()).isZero();
            assertThat(later.closeCount()).isZero();

            later.releaseFooterRead();
            assertThat(metadata.get(WAIT_SECONDS, TimeUnit.SECONDS).numRows()).isEqualTo(100);
            closeFuture.get(WAIT_SECONDS, TimeUnit.SECONDS);
        }
        finally {
            later.releaseFooterRead();
            if (closeFuture == null) {
                reader.close();
            }
            else {
                closeFuture.get(WAIT_SECONDS, TimeUnit.SECONDS);
            }
        }

        assertThat(first.closeCount()).isEqualTo(1);
        assertThat(later.closeCount()).isEqualTo(1);
    }

    private static final class LatchInputFile implements InputFile {

        private final InputFile delegate;
        private final CountDownLatch footerReadStarted = new CountDownLatch(1);
        private final CountDownLatch releaseFooterRead;
        private final AtomicBoolean firstFooterRead = new AtomicBoolean(true);
        private final AtomicInteger openCount = new AtomicInteger();
        private final AtomicInteger closeCount = new AtomicInteger();

        private final boolean failFirst;

        private LatchInputFile(String path, boolean blocked, boolean failFirst) {
            this.delegate = InputFile.of(Paths.get(path));
            this.releaseFooterRead = new CountDownLatch(blocked ? 1 : 0);
            this.failFirst = failFirst;
        }

        /// A file whose first footer read fails.
        static LatchInputFile failingOnce(String path) {
            return new LatchInputFile(path, false, true);
        }

        static LatchInputFile blocked(String path) {
            return new LatchInputFile(path, true, false);
        }

        static LatchInputFile unblocked(String path) {
            return new LatchInputFile(path, false, false);
        }

        boolean awaitFooterRead() throws InterruptedException {
            return footerReadStarted.await(WAIT_SECONDS, TimeUnit.SECONDS);
        }

        void releaseFooterRead() {
            releaseFooterRead.countDown();
        }

        int openCount() {
            return openCount.get();
        }

        int closeCount() {
            return closeCount.get();
        }

        @Override
        public void open() throws IOException {
            openCount.incrementAndGet();
            delegate.open();
        }

        @Override
        public ByteBuffer readRange(long offset, int length) throws IOException {
            if (FetchReason.current().startsWith("footer-") && firstFooterRead.compareAndSet(true, false)) {
                if (failFirst) {
                    throw new IOException("The first footer read fails");
                }
                footerReadStarted.countDown();
                try {
                    if (!releaseFooterRead.await(WAIT_SECONDS, TimeUnit.SECONDS)) {
                        throw new IOException("Timed out waiting to release footer read");
                    }
                }
                catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IOException("Interrupted while waiting to release footer read", e);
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
            closeCount.incrementAndGet();
            delegate.close();
        }
    }
}
