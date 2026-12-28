/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.plan;

import java.io.IOException;
import java.io.InterruptedIOException;
import java.io.UncheckedIOException;
import java.lang.management.ThreadInfo;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BooleanSupplier;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.parallel.Isolated;

import dev.hardwood.InMemoryFiles;
import dev.hardwood.InMemoryOutputFile;
import dev.hardwood.InputFile;
import dev.hardwood.OutputFile;
import dev.hardwood.internal.FetchReason;
import dev.hardwood.internal.HardwoodContextImpl;
import dev.hardwood.internal.ObservedPool;
import dev.hardwood.internal.io.CountingInputFile;
import dev.hardwood.internal.io.HeldBytes;
import dev.hardwood.internal.reader.engine.ReadEngine;
import dev.hardwood.internal.reader.plan.GatedReads.GatedFile;
import dev.hardwood.internal.reader.plan.GatedReads.ReadGate;
import dev.hardwood.internal.reader.plan.GatedReads.RemoteLike;
import dev.hardwood.internal.reader.step.ReadTasks;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.reader.ColumnReaders;
import dev.hardwood.reader.FilterPredicate;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.reader.RowReader;
import dev.hardwood.schema.ColumnProjection;
import dev.hardwood.schema.FileSchema;
import dev.hardwood.writer.ParquetFileWriter;
import dev.hardwood.writer.WriterConfig;

import static dev.hardwood.internal.reader.plan.GatedReads.awaitSettled;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/// A multi-file read reads the footers of up to `hardwood.internal.maxFilesAhead` files ahead of
/// the one it waits for (READ_PIPELINE.md,
/// Opening files ahead): their footers are in flight together, a file statistics keep has its
/// first data fetched ahead in one request, a run of files statistics prune is opened ahead rather than one
/// file after another, what is fetched beyond the next file stays within the context's read-ahead
/// buffer, and a footer that fails ahead fails the read only at its file.
@Isolated("sets system properties that every read takes its limits from")
class FilesAheadTest {

    private static final int ROWS = 4_000;
    private static final String MAX_FILES_AHEAD = "hardwood.internal.maxFilesAhead";
    private static final String READ_AHEAD_BYTES = "hardwood.internal.readAheadBytes";

    @AfterEach
    void clearProperties() {
        System.clearProperty(MAX_FILES_AHEAD);
        System.clearProperty(READ_AHEAD_BYTES);
        System.clearProperty(ReadEngine.FETCH_AHEAD_BYTES_PROPERTY);
    }

    @Test
    void footersOfFilesAheadAreInFlightTogether() throws Exception {
        System.setProperty(MAX_FILES_AHEAD, "4");
        ReadGate gate = footerGate();
        List<InputFile> files = gatedFiles(12, gate);
        ObservedPool pool = new ObservedPool(4, "files-ahead-test");
        QuiescentExecutor io = new QuiescentExecutor();
        try (HardwoodContextImpl context = pool.context(io);
             ParquetFileReader reader = ParquetFileReader.openAll(files, context)) {
            // Building the readers plans the first file, which opens the files after it
            gate.arm();
            Consumer consumer = Consumer.start(() -> reader.buildColumnReaders(ColumnProjection.all()).build());

            // The file the read waits for, and the four after it
            assertThat(gate.awaitInFlight(5)).as("footer reads in flight at once").isTrue();
            awaitSettled(io, gate, pool);
            assertThat(gate.maxInFlight()).as("most footer reads in flight at once").isEqualTo(5);

            gate.release();
            assertThat(consumer.rows()).isEqualTo(12L * ROWS);
        }
    }

    /// A read with a row limit may need no further file, so it reads only the next file's footer
    /// ahead.
    @Test
    void aReadWithARowLimitReadsOnlyTheNextFootersAhead() throws Exception {
        System.setProperty(MAX_FILES_AHEAD, "4");
        ReadGate gate = footerGate();
        List<InputFile> files = gatedFiles(12, gate);
        ObservedPool pool = new ObservedPool(4, "files-ahead-test");
        QuiescentExecutor io = new QuiescentExecutor();
        try (HardwoodContextImpl context = pool.context(io);
             ParquetFileReader reader = ParquetFileReader.openAll(files, context)) {
            gate.arm();
            AtomicLong rows = new AtomicLong();
            Thread consumer = Thread.ofPlatform().name("consumer").start(() -> {
                try (RowReader rowReader = reader.buildRowReader().head(ROWS + 10).build()) {
                    while (rowReader.hasNext()) {
                        rowReader.next();
                        rows.incrementAndGet();
                    }
                }
                catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
            });

            // The read has reached the second file, which its next work item lies in: that file's
            // footer and the next one's, and none of the four files ahead after them
            assertThat(gate.awaitInFlight(2)).as("footer reads in flight").isTrue();
            awaitSettled(io, gate, pool);
            assertThat(gate.maxInFlight()).as("most footer reads in flight at once").isEqualTo(2);

            gate.release();
            consumer.join(TimeUnit.SECONDS.toMillis(30));
            assertThat(consumer.isAlive()).as("consumer still reading").isFalse();
            assertThat(rows.get()).isEqualTo(ROWS + 10);
        }
    }

    /// A read of files in memory reads footers ahead too, as a file's pages are decoded only once
    /// its footer is read: the footer of the file the read waits for and those of the eight after
    /// it are loaded together.
    @Test
    void footersOfFilesInMemoryAheadAreLoadedTogether() throws Exception {
        OpenGate gate = new OpenGate();
        List<InputFile> files = new ArrayList<>();
        for (int i = 0; i < 20; i++) {
            files.add(new GatedOpenFile(InputFile.of(ByteBuffer.wrap(writeFile(i))), gate));
        }
        ObservedPool pool = new ObservedPool(12, "files-ahead-test");
        try (HardwoodContextImpl context = pool.context();
             ParquetFileReader reader = ParquetFileReader.openAll(files, context)) {
            gate.arm();
            Consumer consumer;
            try {
                consumer = Consumer.start(() -> reader.buildColumnReaders(ColumnProjection.all()).build());

                // The first file's rows are decoded at once; the read waits for the second file's footer
                awaitTrue(() -> gate.inFlight() == 9, "nine footer loads in flight");
                pool.awaitIdleExcept(OpenGate::holds,
                        "A thread of the pool is busy while the footer loads wait at the gate");
                assertThat(gate.maxInFlight()).as("most footer loads in flight at once").isEqualTo(9);
            }
            finally {
                gate.release();
            }
            assertThat(consumer.rows()).isEqualTo(20L * ROWS);
        }
    }

    /// Holds every open of a [GatedOpenFile] once armed, until released.
    private static final class OpenGate {

        private final CountDownLatch released = new CountDownLatch(1);
        private final AtomicInteger inFlight = new AtomicInteger();
        private final AtomicInteger maxInFlight = new AtomicInteger();
        private volatile boolean armed;

        void arm() {
            armed = true;
        }

        /// Whether the thread `info` describes waits at a gate.
        static boolean holds(ThreadInfo info) {
            for (StackTraceElement frame : info.getStackTrace()) {
                if (frame.getClassName().equals(OpenGate.class.getName()) && frame.getMethodName().equals("pass")) {
                    return true;
                }
            }
            return false;
        }

        void release() {
            released.countDown();
        }

        int inFlight() {
            return inFlight.get();
        }

        int maxInFlight() {
            return maxInFlight.get();
        }

        void pass() throws IOException {
            if (!armed) {
                return;
            }
            maxInFlight.accumulateAndGet(inFlight.incrementAndGet(), Math::max);
            try {
                released.await();
            }
            catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new InterruptedIOException("Interrupted at the open gate");
            }
            finally {
                inFlight.decrementAndGet();
            }
        }
    }

    /// A file in memory whose open waits at `gate`.
    private record GatedOpenFile(InputFile delegate, OpenGate gate) implements InputFile, HeldBytes {

        @Override
        public void open() throws IOException {
            gate.pass();
            delegate.open();
        }

        @Override
        public ByteBuffer readRange(long offset, int length) throws IOException {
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
        public ByteBuffer sliceHeld(long offset, int length) {
            return ((HeldBytes) delegate).sliceHeld(offset, length);
        }

        @Override
        public void close() throws IOException {
            delegate.close();
        }
    }

    @Test
    void aRunOfPrunedFilesIsOpenedAhead() throws Exception {
        System.setProperty(MAX_FILES_AHEAD, "4");
        ReadGate gate = footerGate();
        List<InputFile> files = gatedFiles(12, gate);
        // Only the last file holds ids from 11 * ROWS on
        FilterPredicate lastFileOnly = FilterPredicate.gtEq("id", 11L * ROWS);
        ObservedPool pool = new ObservedPool(4, "files-ahead-test");
        QuiescentExecutor io = new QuiescentExecutor();
        try (HardwoodContextImpl context = pool.context(io);
             ParquetFileReader reader = ParquetFileReader.openAll(files, context)) {
            // Building the readers plans as far as the first row group the filter keeps
            gate.arm();
            Consumer consumer = Consumer.start(() -> reader.buildColumnReaders(ColumnProjection.all())
                    .filter(lastFileOnly).build());

            assertThat(gate.awaitInFlight(5)).as("footer reads of pruned files in flight at once").isTrue();
            awaitSettled(io, gate, pool);
            assertThat(gate.maxInFlight()).as("most footer reads in flight at once").isEqualTo(5);

            gate.release();
            assertThat(consumer.rows()).isEqualTo(ROWS);
        }
    }

    /// While the read waits for its first file's data, the files after it are planned ahead and each
    /// is read in one data request.
    @Test
    void aFileOpenedAheadIsReadInOneDataRequest() throws Exception {
        ReadGate firstData = new ReadGate(reason -> reason.startsWith("rg=0 col="));
        List<CountingInputFile> files = smallFilesHoldingTheFirstData(firstData);
        try (HardwoodContextImpl context = HardwoodContextImpl.create(4);
             ParquetFileReader reader = ParquetFileReader.openAll(files, context)) {
            assertThat(readWhileOpeningAhead(reader, files, firstData)).isEqualTo(8L * ROWS);
            // the read returns its last bytes to R as its driver lets go of the lock, after the
            // consumer has met the end
            awaitTrue(() -> context.readAheadBuffer().held() == 0, "the read-ahead held once read is returned");
        }
        // Every file after the first was planned ahead while the first was held, its data in one
        // request
        for (int i = 1; i < files.size(); i++) {
            assertThat(dataReads(files.get(i)))
                    .as("data reads of file %d", i)
                    .singleElement()
                    .satisfies(read -> assertThat(read.reason()).isEqualTo("rg=0 col=id col=v"));
        }
    }

    /// A second read through the same reader finds every footer loaded by the first, and opens the
    /// files ahead all the same.
    @Test
    void aSecondReadOfTheSameFilesOpensThemAhead() throws Exception {
        ReadGate firstData = new ReadGate(reason -> reason.startsWith("rg=0 col="));
        List<CountingInputFile> files = smallFilesHoldingTheFirstData(firstData);
        try (HardwoodContextImpl context = HardwoodContextImpl.create(4);
             ParquetFileReader reader = ParquetFileReader.openAll(files, context)) {
            assertThat(readWhileOpeningAhead(reader, files, firstData)).isEqualTo(8L * ROWS);
            assertThat(readWhileOpeningAhead(reader, files, firstData)).isEqualTo(8L * ROWS);
            // the read returns its last bytes to R as its driver lets go of the lock, after the
            // consumer has met the end
            awaitTrue(() -> context.readAheadBuffer().held() == 0, "the read-ahead held once read is returned");
        }
        for (int i = 1; i < files.size(); i++) {
            assertThat(dataReads(files.get(i)))
                    .as("data reads of file %d", i)
                    .hasSize(2)
                    .allSatisfy(read -> assertThat(read.reason()).isEqualTo("rg=0 col=id col=v"));
        }
    }

    /// A paused read whose fetch-ahead limit holds back a footer it wants does not hold up another
    /// read of the reader, which reads that footer itself.
    @Test
    @Timeout(value = 30, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void aReadLoadsAFooterAPausedReadHasNoRoomToRead() throws Exception {
        System.setProperty(ReadEngine.FETCH_AHEAD_BYTES_PROPERTY, "1");
        List<CountingInputFile> files = new ArrayList<>();
        for (int i = 0; i < 4; i++) {
            files.add(new CountingInputFile(new RemoteLike(InputFile.of(ByteBuffer.wrap(writeFile(i))))));
        }
        try (HardwoodContextImpl context = HardwoodContextImpl.create(2);
             ParquetFileReader reader = ParquetFileReader.openAll(List.copyOf(files), context);
             ColumnReaders paused = reader.buildColumnReaders(ColumnProjection.all()).batchSize(100).build();
             ColumnReaders active = reader.buildColumnReaders(ColumnProjection.all()).batchSize(100).build()) {
            assertThat(paused.nextBatch()).isTrue();
            assertThat(files.get(3).footerReadCount()).as("footer reads of the last file").isZero();

            long rows = 0;
            while (active.nextBatch()) {
                rows += active.getRecordCount();
            }

            assertThat(rows).isEqualTo(4L * ROWS);
        }
    }

    /// A read closes while it reads a footer another read of the reader waits for, and that request
    /// fails: the closing read does not repeat it, and the other reads the footer itself.
    @Test
    @Timeout(value = 30, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void aReadLoadsAFooterAClosingReadFailedToRead() throws Exception {
        FooterFailingOnce second = new FooterFailingOnce(InputFile.of(ByteBuffer.wrap(writeFile(1))));
        List<InputFile> files = List.of(new RemoteLike(InputFile.of(ByteBuffer.wrap(writeFile(0)))), second);
        try (HardwoodContextImpl context = HardwoodContextImpl.create(2);
             ParquetFileReader reader = ParquetFileReader.openAll(files, context)) {
            ColumnReaders closing = reader.buildColumnReaders(ColumnProjection.all()).build();
            second.held.await();
            try (ColumnReaders waiting = reader.buildColumnReaders(ColumnProjection.all()).build()) {
                Thread closer = Thread.ofPlatform().name("closer").start(() -> {
                    try {
                        closing.close();
                    }
                    catch (IOException e) {
                        throw new UncheckedIOException(e);
                    }
                });
                awaitTrue(() -> LockSupport.getBlocker(closer) instanceof ReadTasks, "the close waits for the read");
                second.released.countDown();
                closer.join();

                long rows = 0;
                while (waiting.nextBatch()) {
                    rows += waiting.getRecordCount();
                }

                assertThat(rows).isEqualTo(2L * ROWS);
            }
        }
    }

    /// A footer that fails while read ahead fails the read only when it reaches that file:
    /// the rows of every file before it are returned first.
    @Test
    void aFooterThatFailsAheadFailsTheReadAtItsFile() throws Exception {
        ReadGate firstData = new ReadGate(reason -> reason.startsWith("rg=0 col="));
        List<InputFile> files = new ArrayList<>();
        files.add(new GatedFile(InputFile.of(ByteBuffer.wrap(writeFile(0))), firstData));
        files.add(new RemoteLike(InputFile.of(ByteBuffer.wrap(writeFile(1)))));
        UnreadableFooter unreadable = new UnreadableFooter(InputFile.of(ByteBuffer.wrap(writeFile(2))));
        files.add(unreadable);
        files.add(new RemoteLike(InputFile.of(ByteBuffer.wrap(writeFile(3)))));
        AtomicLong rows = new AtomicLong();
        try (HardwoodContextImpl context = HardwoodContextImpl.create(4);
             ParquetFileReader reader = ParquetFileReader.openAll(files, context)) {
            firstData.arm();
            ColumnReaders cols = reader.buildColumnReaders(ColumnProjection.all()).build();
            for (int i = 0; i < 5_000 && unreadable.footerReads.get() == 0; i++) {
                Thread.sleep(1);
            }
            assertThat(unreadable.footerReads.get()).as("footer reads of the file ahead").isPositive();
            firstData.release();

            assertThatThrownBy(() -> {
                try (cols) {
                    while (cols.nextBatch()) {
                        rows.addAndGet(cols.getRecordCount());
                    }
                }
            }).isInstanceOf(IOException.class)
                    .hasMessage("[unreadable] Failed to read metadata");
        }
        assertThat(rows.get()).isEqualTo(2L * ROWS);
    }

    /// A file whose footer cannot be read ends the read there: its failure reaches the consumer
    /// while a later file's footer is still being read, and no file after it is opened any more,
    /// though the consumer's progress would have brought it within the files read ahead.
    @Test
    void aFailedFooterIsReportedWhileALaterFootersReadIsHeld() throws Exception {
        System.setProperty(MAX_FILES_AHEAD, "2");
        ReadGate footer = footerGate();
        UnreadableFooter unreadable = new UnreadableFooter(InputFile.of(ByteBuffer.wrap(writeFile(1))));
        CountingInputFile last = new CountingInputFile(new RemoteLike(InputFile.of(ByteBuffer.wrap(writeFile(3)))));
        List<InputFile> files = List.of(new RemoteLike(InputFile.of(ByteBuffer.wrap(writeFile(0)))), unreadable,
                new GatedFile(InputFile.of(ByteBuffer.wrap(writeFile(2))), footer), last);
        ObservedPool pool = new ObservedPool(4, "files-ahead-test");
        QuiescentExecutor io = new QuiescentExecutor();
        try (HardwoodContextImpl context = pool.context(io);
             ParquetFileReader reader = ParquetFileReader.openAll(files, context)) {
            footer.arm();
            // batches this small leave the consumer's need within the first file
            try (ColumnReaders cols = reader.buildColumnReaders(ColumnProjection.all()).batchSize(ROWS / 4).build()) {
                try {
                    assertThat(footer.awaitInFlight(1)).as("the later footer's read is held").isTrue();
                    awaitSettled(io, footer, pool);
                    assertThat(unreadable.footerReads.get()).as("footer reads of the unreadable file").isEqualTo(2);

                    AtomicLong rows = new AtomicLong();
                    CompletableFuture<Void> consumer = CompletableFuture.runAsync(() -> {
                        try {
                            while (cols.nextBatch()) {
                                rows.addAndGet(cols.getRecordCount());
                            }
                        }
                        catch (IOException e) {
                            throw new UncheckedIOException(e);
                        }
                    }, task -> Thread.ofPlatform().name("consumer").start(task));

                    assertThat(consumer).as("the read's end while the later footer's read is held")
                            .failsWithin(10, TimeUnit.SECONDS)
                            .withThrowableOfType(ExecutionException.class)
                            .havingCause().havingCause().withMessage("[unreadable] Failed to read metadata");
                    assertThat(rows.get()).isEqualTo(ROWS);
                    assertThat(last.reads()).as("reads of the file after").isEmpty();
                }
                finally {
                    // before the close, which waits for the read held
                    footer.release();
                }
            }
        }
    }

    /// A footer waiting for room to fetch ahead when an earlier file's fails is never read.
    @Test
    void aFooterQueuedBehindAFailedOneIsNotRead() throws Exception {
        // one footer read ahead takes all the room
        System.setProperty(ReadEngine.FETCH_AHEAD_BYTES_PROPERTY, "1");
        CountingInputFile last = new CountingInputFile(new RemoteLike(InputFile.of(ByteBuffer.wrap(writeFile(2)))));
        List<InputFile> files = List.of(new RemoteLike(InputFile.of(ByteBuffer.wrap(writeFile(0)))),
                new UnreadableFooter(InputFile.of(ByteBuffer.wrap(writeFile(1)))), last);
        AtomicLong rows = new AtomicLong();
        try (HardwoodContextImpl context = HardwoodContextImpl.create(4);
             ParquetFileReader reader = ParquetFileReader.openAll(files, context)) {
            assertThatThrownBy(() -> {
                try (ColumnReaders cols = reader.buildColumnReaders(ColumnProjection.all()).build()) {
                    while (cols.nextBatch()) {
                        rows.addAndGet(cols.getRecordCount());
                    }
                }
            }).isInstanceOf(IOException.class)
                    .hasMessage("[unreadable] Failed to read metadata");
        }
        assertThat(rows.get()).isEqualTo(ROWS);
        assertThat(last.reads()).as("reads of the file after").isEmpty();
    }

    /// Eight small files, the first of which holds its data read at `firstData`.
    private static List<CountingInputFile> smallFilesHoldingTheFirstData(ReadGate firstData) throws IOException {
        List<CountingInputFile> files = new ArrayList<>();
        for (int i = 0; i < 8; i++) {
            InputFile bytes = InputFile.of(ByteBuffer.wrap(writeFile(i)));
            files.add(new CountingInputFile(i == 0 ? new GatedFile(bytes, firstData) : new RemoteLike(bytes)));
        }
        return files;
    }

    /// Reads every column of `files` with the read held at its first row group, whose data
    /// `firstData` holds, until every file after the first has had its data fetched ahead.
    ///
    /// @return the rows read
    private static long readWhileOpeningAhead(ParquetFileReader reader, List<CountingInputFile> files,
                                              ReadGate firstData) throws Exception {
        int openedAhead = (int) files.stream().mapToLong(file -> openAheadReads(file)).sum();
        firstData.arm();
        Consumer consumer = Consumer.start(() -> reader.buildColumnReaders(ColumnProjection.all()).build());
        awaitTrue(() -> files.stream().mapToLong(file -> openAheadReads(file)).sum()
                >= openedAhead + files.size() - 1, "every file after the first has its data fetched ahead");
        firstData.release();
        return consumer.rows();
    }

    private static long openAheadReads(CountingInputFile file) {
        return dataReads(file).size();
    }

    /// While the read waits for its first file's data, what it fetches past the next file stays
    /// within the context's read-ahead buffer.

    /// On a context of zero threads the held page-index read holds the read's only thread.
    @Tag("pool")
    @Test
    void closingAReadReleasesWhatItFetchedAhead() throws Exception {
        ReadGate indexes = new ReadGate(reason -> reason.endsWith(" indexes"));
        List<CountingInputFile> files = new ArrayList<>();
        for (int i = 0; i < 12; i++) {
            files.add(new CountingInputFile(new GatedFile(InputFile.of(ByteBuffer.wrap(writeLargeFile(i))), indexes)));
        }
        try (HardwoodContextImpl context = HardwoodContextImpl.create(4)) {
            ParquetFileReader reader = ParquetFileReader.openAll(files, context);
            // Armed before the columns start, which may read a page index at once
            indexes.arm();
            ColumnReaders cols = reader.buildColumnReaders(ColumnProjection.all()).build();
            Consumer consumer = Consumer.start(() -> cols);
            awaitTrue(() -> context.readAheadBuffer().held() > 0, "read-ahead held while the read waits");

            // The close waits for the held planning, which the release lets end
            Thread closer = Thread.ofPlatform().name("closer").start(() -> {
                try {
                    cols.close();
                    reader.close();
                }
                catch (IOException e) {
                    throw new IllegalStateException(e);
                }
            });
            awaitTrue(() -> LockSupport.getBlocker(closer) instanceof ReadTasks, "the close waits for the read");
            indexes.release();
            closer.join(TimeUnit.SECONDS.toMillis(30));
            assertThat(closer.isAlive()).as("close still running").isFalse();
            consumer.thread().join(TimeUnit.SECONDS.toMillis(30));
            assertThat(context.readAheadBuffer().held()).as("read-ahead held once closed").isZero();
        }
    }

    /// The reads of `file` inside its row group's column chunks: all but its footer reads, whose
    /// reasons start with `footer-`, and its page-index reads, whose reasons end in `indexes`.
    private static List<CountingInputFile.Read> dataReads(CountingInputFile file) {
        return file.reads().stream()
                .filter(read -> !read.reason().startsWith("footer-") && !read.reason().endsWith(" indexes"))
                .toList();
    }

    private static void awaitTrue(BooleanSupplier condition, String what) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("timed out waiting until " + what);
            }
            Thread.sleep(1);
        }
    }

    private static ReadGate footerGate() {
        return new ReadGate(reason -> reason.startsWith("footer-"));
    }

    private static List<InputFile> gatedFiles(int count, ReadGate gate) throws IOException {
        List<InputFile> files = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            files.add(new GatedFile(InputFile.of(ByteBuffer.wrap(writeFile(i))), gate));
        }
        return files;
    }

    /// One row group of [#ROWS] rows: `id` counts on from the rows of the files before, so a range
    /// predicate on it prunes whole files, and `v` holds values that do not repeat.
    private static byte[] writeFile(int fileIndex) throws IOException {
        long[] ids = new long[ROWS];
        double[] values = new double[ROWS];
        for (int i = 0; i < ROWS; i++) {
            ids[i] = (long) fileIndex * ROWS + i;
            values[i] = ids[i] * 1.5 + 0.25;
        }
        return write(ids, values, WriterConfig.builder().build());
    }

    /// One row group of 100,000 rows in pages of 1,000, whose values do not compress: about 1.6 MB.
    private static byte[] writeLargeFile(int fileIndex) throws IOException {
        int rows = 100_000;
        Random random = new Random(fileIndex);
        long[] ids = new long[rows];
        double[] values = new double[rows];
        for (int i = 0; i < rows; i++) {
            ids[i] = random.nextLong();
            values[i] = random.nextDouble();
        }
        return write(ids, values, WriterConfig.builder().pageTargetRows(1_000).build());
    }

    private static byte[] write(long[] ids, double[] values, WriterConfig config) throws IOException {
        FileSchema schema = FileSchema.builder("schema")
                .primitive("id", PhysicalType.INT64, RepetitionType.REQUIRED)
                .primitive("v", PhysicalType.DOUBLE, RepetitionType.REQUIRED)
                .build();
        InMemoryOutputFile out = OutputFile.inMemory();
        try (ParquetFileWriter writer = ParquetFileWriter.create(out, schema, config)) {
            writer.columnWriter().writeBatch(batch -> batch.longs("id", ids).doubles("v", values));
        }
        return InMemoryFiles.toByteArray(out);
    }

    /// Reads every batch on a thread of its own and counts the rows.
    private record Consumer(Thread thread, AtomicLong rowCount, AtomicInteger failures) {

        /// Builds the readers with `build` on the consumer's thread, then reads them.
        static Consumer start(Build build) {
            AtomicLong rows = new AtomicLong();
            AtomicInteger failures = new AtomicInteger();
            Thread thread = Thread.ofPlatform().name("consumer").start(() -> {
                try (ColumnReaders cols = build.build()) {
                    while (cols.nextBatch()) {
                        rows.addAndGet(cols.getRecordCount());
                    }
                }
                catch (Throwable e) {
                    failures.incrementAndGet();
                    throw new IllegalStateException(e);
                }
            });
            return new Consumer(thread, rows, failures);
        }

        long rows() throws InterruptedException {
            thread.join(TimeUnit.SECONDS.toMillis(30));
            assertThat(thread.isAlive()).as("consumer still reading").isFalse();
            assertThat(failures.get()).as("consumer failures").isZero();
            return rowCount.get();
        }
    }

    @FunctionalInterface
    private interface Build {
        ColumnReaders build() throws IOException;
    }

    /// A remote-like file whose first footer read is held until released, and then fails.
    private static final class FooterFailingOnce extends RemoteLike {

        final CountDownLatch held = new CountDownLatch(1);
        final CountDownLatch released = new CountDownLatch(1);
        private final AtomicInteger footerReads = new AtomicInteger();

        FooterFailingOnce(InputFile delegate) {
            super(delegate);
        }

        @Override
        public ByteBuffer readRange(long offset, int length) throws IOException {
            if (FetchReason.current().startsWith("footer-") && footerReads.getAndIncrement() == 0) {
                held.countDown();
                try {
                    released.await();
                }
                catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new InterruptedIOException("Interrupted at the held footer read");
                }
                throw new IOException("Connection reset");
            }
            return super.readRange(offset, length);
        }
    }

    /// A remote-like file every footer read of which fails.
    private static final class UnreadableFooter extends RemoteLike {

        final AtomicInteger footerReads = new AtomicInteger();

        UnreadableFooter(InputFile delegate) {
            super(delegate);
        }

        @Override
        public ByteBuffer readRange(long offset, int length) throws IOException {
            if (FetchReason.current().startsWith("footer-")) {
                footerReads.incrementAndGet();
                throw new IOException("Device not ready");
            }
            return super.readRange(offset, length);
        }

        @Override
        public String name() {
            return "unreadable";
        }
    }
}
