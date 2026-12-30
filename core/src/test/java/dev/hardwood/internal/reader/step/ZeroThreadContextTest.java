/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.step;

import java.io.IOException;
import java.io.InterruptedIOException;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BooleanSupplier;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import dev.hardwood.HardwoodContext;
import dev.hardwood.InputFile;
import dev.hardwood.OutputFile;
import dev.hardwood.internal.FetchReason;
import dev.hardwood.internal.HardwoodContextImpl;
import dev.hardwood.internal.io.CountingInputFile;
import dev.hardwood.internal.reader.batch.BatchExchange;
import dev.hardwood.internal.reader.batch.StubRead;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.reader.ColumnReader;
import dev.hardwood.reader.ColumnReaders;
import dev.hardwood.reader.FilterPredicate;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.reader.RowReader;
import dev.hardwood.schema.ColumnProjection;
import dev.hardwood.schema.FileSchema;
import dev.hardwood.writer.Compression;
import dev.hardwood.writer.ParquetFileWriter;
import dev.hardwood.writer.WriterConfig;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/// A context of zero threads runs a read on the thread calling the reader: every parse and decode
/// of a read runs there, a read of files in memory starts no thread at all, and a read of files
/// that are not in memory reads on virtual threads, which do nothing else. A writer on such a
/// context writes without asking for a pool.
///
/// The fixture is three files of three row groups of 1000 rows: `id` runs on across the files,
/// `bucket` is `id % 4`, dictionary-encoded, and `v` is a list of two `int32` per row, `id` and
/// `-id`.
class ZeroThreadContextTest {

    private static final int FILES = 3;
    private static final int ROWS_PER_GROUP = 1000;
    private static final int ROWS_PER_FILE = 3 * ROWS_PER_GROUP;
    private static final int ROWS = FILES * ROWS_PER_FILE;

    @TempDir
    static Path dir;

    private static final List<Path> files = new ArrayList<>();

    /// The threads every parse and decode ran on.
    private final ConcurrentLinkedQueue<Thread> workThreads = new ConcurrentLinkedQueue<>();
    /// Tasks started on the context's I/O executor.
    private final AtomicInteger ioTasks = new AtomicInteger();

    @BeforeAll
    static void writeFixtures() throws IOException {
        FileSchema schema = FileSchema.builder("schema")
                .primitive("id", PhysicalType.INT64, RepetitionType.REQUIRED)
                .primitive("bucket", PhysicalType.INT64, RepetitionType.REQUIRED)
                .list("v", RepetitionType.REQUIRED, el -> el.primitive(PhysicalType.INT32, RepetitionType.REQUIRED))
                .build();
        WriterConfig config = WriterConfig.builder().rowGroupTargetRows(ROWS_PER_GROUP).build();
        for (int f = 0; f < FILES; f++) {
            Path path = dir.resolve("zero_" + f + ".parquet");
            long[] ids = new long[ROWS_PER_FILE];
            long[] buckets = new long[ROWS_PER_FILE];
            int[] offsets = new int[ROWS_PER_FILE + 1];
            int[] elements = new int[2 * ROWS_PER_FILE];
            for (int i = 0; i < ROWS_PER_FILE; i++) {
                long id = (long) f * ROWS_PER_FILE + i;
                ids[i] = id;
                buckets[i] = id % 4;
                offsets[i + 1] = 2 * (i + 1);
                elements[2 * i] = (int) id;
                elements[2 * i + 1] = (int) -id;
            }
            offsets[0] = 0;
            try (ParquetFileWriter writer = ParquetFileWriter.create(OutputFile.of(path), schema, config)) {
                writer.columnWriter().writeBatch(batch -> batch.longs("id", ids).longs("bucket", buckets)
                        .list("v", offsets).ints("v.list.element", elements));
            }
            files.add(path);
        }
    }

    /// A context of zero threads whose parsing and decoding threads [#workThreads] lists.
    private HardwoodContextImpl observedContext() {
        HardwoodContextImpl context = HardwoodContextImpl.withIoExecutor(0, countingIoExecutor());
        context.decodeObserver = caller -> workThreads.add(Thread.currentThread());
        context.computeObserver = (what, caller) -> workThreads.add(Thread.currentThread());
        return context;
    }

    /// The reads of the fixture each test runs, each returning a checksum of what it read.
    enum Read {
        FLAT_ROWS {
            @Override
            long run(ParquetFileReader reader) throws IOException {
                long sum = 0;
                try (RowReader rows = reader.buildRowReader().projection(ColumnProjection.columns("id", "bucket")).build()) {
                    while (rows.hasNext()) {
                        rows.next();
                        sum += rows.getLong("id") + rows.getLong("bucket");
                    }
                }
                return sum;
            }

            @Override
            long expected() {
                return idSum() + bucketSum();
            }
        },
        NESTED_ROWS {
            @Override
            long run(ParquetFileReader reader) throws IOException {
                long sum = 0;
                try (RowReader rows = reader.rowReader()) {
                    while (rows.hasNext()) {
                        rows.next();
                        sum += rows.getLong("id") + rows.getList("v").size();
                    }
                }
                return sum;
            }

            @Override
            long expected() {
                return idSum() + 2L * ROWS;
            }
        },
        COLUMNS {
            @Override
            long run(ParquetFileReader reader) throws IOException {
                long sum = 0;
                try (ColumnReaders columns = reader.buildColumnReaders(ColumnProjection.columns("id", "bucket")).build()) {
                    ColumnReader id = columns.getColumnReader("id");
                    ColumnReader bucket = columns.getColumnReader("bucket");
                    while (columns.nextBatch()) {
                        long[] ids = id.getLongs();
                        long[] buckets = bucket.getLongs();
                        for (int i = 0; i < columns.getRecordCount(); i++) {
                            sum += ids[i] + buckets[i];
                        }
                    }
                }
                return sum;
            }

            @Override
            long expected() {
                return idSum() + bucketSum();
            }
        },
        FILTERED_COLUMN {
            @Override
            long run(ParquetFileReader reader) throws IOException {
                long sum = 0;
                try (ColumnReaders columns = reader.buildColumnReaders(ColumnProjection.columns("id"))
                        .filter(FilterPredicate.eq("bucket", 3L)).build()) {
                    ColumnReader id = columns.getColumnReader("id");
                    while (columns.nextBatch()) {
                        long[] ids = id.getLongs();
                        for (int i = 0; i < columns.getRecordCount(); i++) {
                            sum += ids[i];
                        }
                    }
                }
                return sum;
            }

            @Override
            long expected() {
                long sum = 0;
                for (long id = 3; id < ROWS; id += 4) {
                    sum += id;
                }
                return sum;
            }
        };

        abstract long run(ParquetFileReader reader) throws IOException;

        abstract long expected();

        static long idSum() {
            return (long) ROWS * (ROWS - 1) / 2;
        }

        private static long bucketSum() {
            return (long) ROWS / 4 * (0 + 1 + 2 + 3);
        }
    }

    @ParameterizedTest
    @EnumSource(Read.class)
    @Timeout(value = 30, unit = TimeUnit.SECONDS)
    void aReadOfFilesInMemoryRunsOnTheCallingThreadAlone(Read read) throws Exception {
        try (HardwoodContextImpl context = observedContext();
             ParquetFileReader reader = ParquetFileReader.openAll(inputFiles(), context)) {
            assertThat(read.run(reader)).isEqualTo(read.expected());
        }

        assertThat(workThreads).as("threads parsing and decoding").isNotEmpty().containsOnly(Thread.currentThread());
        assertThat(ioTasks).as("tasks on the I/O executor").hasValue(0);
    }

    @ParameterizedTest
    @EnumSource(Read.class)
    @Timeout(value = 30, unit = TimeUnit.SECONDS)
    void aReadOfFilesNotInMemoryReadsOnVirtualThreadsThatDoNothingElse(Read read) throws Exception {
        List<ThreadRecordingInputFile> inputs = new ArrayList<>();
        for (Path path : files) {
            inputs.add(new ThreadRecordingInputFile(InputFile.of(path)));
        }
        try (HardwoodContextImpl context = observedContext();
             ParquetFileReader reader = ParquetFileReader.openAll(List.copyOf(inputs), context)) {
            assertThat(read.run(reader)).isEqualTo(read.expected());
        }

        assertThat(workThreads).as("threads parsing and decoding").isNotEmpty().containsOnly(Thread.currentThread());
        for (ThreadRecordingInputFile input : inputs) {
            assertThat(input.readers).as("threads reading").allMatch(
                    thread -> thread == Thread.currentThread() || thread.isVirtual());
        }
        assertThat(ioTasks).as("tasks on the I/O executor").hasPositiveValue();
    }

    /// A lookup on the read's own thread of a footer the read wants and has not started to load,
    /// which only that thread would load, loads it itself; the read's own read of the footer,
    /// started afterwards, finds it loaded, and the read then reads every file.
    @Test
    @Timeout(value = 30, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void aLookupOnTheReadsThreadLoadsAFooterTheReadHasNotStarted() throws Exception {
        List<CountingInputFile> inputs = countingInputs();
        GatedExecutor io = new GatedExecutor();
        try (HardwoodContextImpl context = HardwoodContextImpl.withIoExecutor(0, io);
             ParquetFileReader reader = ParquetFileReader.openAll(List.copyOf(inputs), context);
             ColumnReaders columns = reader.buildColumnReaders(ColumnProjection.columns("id")).build()) {
            assertThat(inputs.get(1).footerReadCount()).as("footer reads of the file before the lookup").isZero();

            assertThat(reader.getFileMetaData(1).numRows()).isEqualTo(ROWS_PER_FILE);
            assertThat(reader.getRowGroupIndexes(2, 0).getOffsetIndex(0).pageLocations()).isNotEmpty();
            io.open();

            assertThat(sumIds(columns)).isEqualTo(Read.idSum());
            assertThat(inputs.get(1).footerReadCount()).as("footer reads of the file: one load's trailer and body").isEqualTo(2);
        }
    }

    /// A lookup on the read's own thread of a footer the read has read and not parsed, which only
    /// that thread would parse, parses it from the tail the read read; the read's parse then finds
    /// it loaded, and the read reads every file.
    @Test
    @Timeout(value = 30, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void aLookupOnTheReadsThreadParsesAFooterTheReadHasReadAndNotParsed() throws Exception {
        List<CountingInputFile> inputs = countingInputs();
        try (HardwoodContextImpl context = HardwoodContextImpl.withIoExecutor(0, countingIoExecutor());
             ParquetFileReader reader = ParquetFileReader.openAll(List.copyOf(inputs), context);
             ColumnReaders columns = reader.buildColumnReaders(ColumnProjection.columns("id")).build()) {
            awaitFooterRead(inputs.get(1));

            assertThat(reader.getFileMetaData(1).numRows()).isEqualTo(ROWS_PER_FILE);

            assertThat(sumIds(columns)).isEqualTo(Read.idSum());
            assertThat(inputs.get(1).footerReadCount()).as("footer reads of the file: one load's trailer and body").isEqualTo(2);
        }
    }

    /// A closed context parses and decodes nothing in place, as the pool of one that has threads
    /// would refuse it.
    @Test
    void aClosedContextRefusesToParseAndToDecode() throws Exception {
        HardwoodContextImpl context = observedContext();
        try (ParquetFileReader reader = ParquetFileReader.openAll(inputFiles(), context)) {
            context.close();

            assertThatThrownBy(() -> reader.getFileMetaData(1))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessage("The HardwoodContext was closed while a reader using it was reading")
                    .hasCauseInstanceOf(RejectedExecutionException.class);
            assertThatThrownBy(() -> context.decode(buffers -> "decoded"))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessage("The HardwoodContext was closed while a reader using it was reading")
                    .hasCauseInstanceOf(RejectedExecutionException.class);
        }
        assertThat(workThreads).isEmpty();
    }

    /// Two reads of one reader, of which one is not driven: the other loads the footers both want
    /// itself, those the first has read included, and the first then
    /// reads every file too. The read-ahead charged for the footers' tails is returned once.
    @Test
    @Timeout(value = 30, unit = TimeUnit.SECONDS, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void aReadLoadsTheFootersAnotherReadThatIsNotDrivenWants() throws Exception {
        List<CountingInputFile> inputs = countingInputs();
        try (HardwoodContextImpl context = HardwoodContextImpl.withIoExecutor(0, countingIoExecutor());
             ParquetFileReader reader = ParquetFileReader.openAll(List.copyOf(inputs), context)) {
            try (ColumnReaders notDriven = reader.buildColumnReaders(ColumnProjection.columns("id")).build();
                 ColumnReaders driven = reader.buildColumnReaders(ColumnProjection.columns("id")).build()) {
                awaitFooterRead(inputs.get(1));

                assertThat(sumIds(driven)).isEqualTo(Read.idSum());
                assertThat(sumIds(notDriven)).isEqualTo(Read.idSum());
            }
            assertThat(context.readAheadBuffer().held()).as("read-ahead held once both reads are closed").isZero();
        }
    }

    private static List<CountingInputFile> countingInputs() {
        List<CountingInputFile> inputs = new ArrayList<>();
        for (Path path : files) {
            inputs.add(new CountingInputFile(InputFile.of(path)));
        }
        return inputs;
    }

    private static long sumIds(ColumnReaders columns) throws IOException {
        ColumnReader id = columns.getColumnReader("id");
        long sum = 0;
        while (columns.nextBatch()) {
            long[] ids = id.getLongs();
            for (int i = 0; i < columns.getRecordCount(); i++) {
                sum += ids[i];
            }
        }
        return sum;
    }

    /// Waits until the footer of `input` has been read, on a thread of the read's I/O.
    private static void awaitFooterRead(CountingInputFile input) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (input.footerReadCount() == 0) {
            if (System.nanoTime() - deadline >= 0) {
                throw new AssertionError("Expected the footer of " + input.name() + " to be read");
            }
            Thread.sleep(1);
        }
    }

    /// An I/O executor that holds the tasks it is given until it is opened, then runs them and
    /// every later task on virtual threads.
    private static final class GatedExecutor implements Executor {

        private final List<Runnable> held = new ArrayList<>();
        private boolean open;

        @Override
        public void execute(Runnable task) {
            synchronized (this) {
                if (!open) {
                    held.add(task);
                    return;
                }
            }
            Thread.ofVirtual().start(task);
        }

        void open() {
            List<Runnable> released;
            synchronized (this) {
                open = true;
                released = List.copyOf(held);
                held.clear();
            }
            released.forEach(task -> Thread.ofVirtual().start(task));
        }
    }

    /// The parent reader closed on another thread while the consumer waits for a held read: the
    /// close waits for the read, and the consumer's poll returns. Whether it ends the stream or
    /// fails is not asserted, as for a read on a pool ([dev.hardwood.reader.ParentCloseTest]).
    @Test
    @Timeout(value = 30, unit = TimeUnit.SECONDS)
    void aCloseOnAnotherThreadWhileTheConsumerWaitsWaitsForTheReadInFlight() throws Exception {
        try (HardwoodContextImpl context = HardwoodContextImpl.create(0);
             HeldRead read = HeldRead.start(context)) {
            Thread closer = Thread.ofPlatform().start(read::closeReader);

            awaitParkedOn(closer, "the close waits for the held read", ReadTasks.class);
            read.release();
            closer.join();
            read.consumer.join();

            assertThat(read.closeFailure).isNull();
            assertThat(read.outcome).isNotNull();
            read.assertFilesClosedOnce();
        }
    }

    /// The column group and its parent reader closed on two threads at once while a read is
    /// held: both closes return once it is released.
    @Test
    @Timeout(value = 30, unit = TimeUnit.SECONDS)
    void twoClosesAtOnceBothReturnOnceTheReadInFlightCompletes() throws Exception {
        try (HardwoodContextImpl context = HardwoodContextImpl.create(0);
             HeldRead read = HeldRead.start(context)) {
            AtomicReference<Throwable> columnsCloseFailure = new AtomicReference<>();
            Thread columnsCloser = Thread.ofPlatform().start(() -> {
                try {
                    read.columns.close();
                }
                catch (Throwable e) {
                    columnsCloseFailure.set(e);
                }
            });
            Thread readerCloser = Thread.ofPlatform().start(read::closeReader);

            // Whichever close claims the read's close waits for the read, the other for that close
            awaitParkedOn(columnsCloser, "the columns' close waits for the held read or for the parent's close",
                    ReadTasks.class, CountDownLatch.class);
            read.release();
            columnsCloser.join();
            readerCloser.join();
            read.consumer.join();

            assertThat(columnsCloseFailure.get()).isNull();
            assertThat(read.closeFailure).isNull();
            read.assertFilesClosedOnce();
        }
    }

    /// The parent reader's close claims the read's close and waits for a held read; the columns'
    /// own close, started on another thread after it, waits for that close instead of returning.
    @Test
    @Timeout(value = 30, unit = TimeUnit.SECONDS)
    void aCloseStartedAfterTheParentsWaitsForIt() throws Exception {
        try (HardwoodContextImpl context = HardwoodContextImpl.create(0);
             HeldRead read = HeldRead.start(context)) {
            Thread readerCloser = Thread.ofPlatform().start(read::closeReader);
            awaitParkedOn(readerCloser, "the parent's close waits for the held read", ReadTasks.class);
            AtomicReference<Throwable> columnsCloseFailure = new AtomicReference<>();
            Thread columnsCloser = Thread.ofPlatform().start(() -> {
                try {
                    read.columns.close();
                }
                catch (Throwable e) {
                    columnsCloseFailure.set(e);
                }
            });

            // The parent's close holds the read's close until it is done
            awaitParkedOn(columnsCloser, "the columns' close waits for the parent's", CountDownLatch.class);
            read.release();
            columnsCloser.join();
            readerCloser.join();
            read.consumer.join();

            assertThat(columnsCloseFailure.get()).isNull();
            assertThat(read.closeFailure).isNull();
            read.assertFilesClosedOnce();
        }
    }

    /// A close interrupted while it waits for a held read goes on waiting, and returns with the
    /// interrupt restored once the read completes.
    @Test
    @Timeout(value = 30, unit = TimeUnit.SECONDS)
    void anInterruptedCloseWaitsForTheReadInFlight() throws Exception {
        try (HardwoodContextImpl context = HardwoodContextImpl.create(0);
             HeldRead read = HeldRead.start(context)) {
            AtomicBoolean interruptedAfterClose = new AtomicBoolean();
            Thread closer = Thread.ofPlatform().start(() -> {
                read.closeReader();
                interruptedAfterClose.set(Thread.currentThread().isInterrupted());
            });
            awaitParkedOn(closer, "the close waits for the held read", ReadTasks.class);

            closer.interrupt();

            // The wait clears the flag before it parks again, so a cleared flag on a parked close
            // shows that the close took the interrupt and went on waiting
            awaitParkedOn(closer, "the interrupted close waits for the held read", () -> !closer.isInterrupted(),
                    ReadTasks.class);
            read.release();
            closer.join();
            read.consumer.join();
            assertThat(read.closeFailure).isNull();
            assertThat(interruptedAfterClose).isTrue();
            read.assertFilesClosedOnce();
        }
    }

    /// A consumer interrupted while it waits for a held read ends its poll with an
    /// [InterruptedIOException], and the read closes afterwards.
    @Test
    @Timeout(value = 30, unit = TimeUnit.SECONDS)
    void anInterruptedConsumerStopsWaiting() throws Exception {
        try (HardwoodContextImpl context = HardwoodContextImpl.create(0);
             HeldRead read = HeldRead.start(context)) {
            read.consumer.interrupt();
            read.consumer.join();

            assertThat(read.outcome).isInstanceOfSatisfying(InterruptedIOException.class,
                    e -> assertThat(e).hasMessage("Interrupted while waiting for the next batch of column 'element'"));
            read.release();
            read.closeReader();
            assertThat(read.closeFailure).isNull();
            read.assertFilesClosedOnce();
        }
    }

    /// A row reader interrupted while it waits for a held read ends its `hasNext()` with an
    /// [InterruptedIOException] rather than as the end of the rows, on a flat column (`id`) and a
    /// nested one (`v`) alike; a later `hasNext()` fails rather than go on from columns the failed
    /// step may have left apart, and the read closes afterwards.
    @ParameterizedTest
    @ValueSource(strings = { "id", "v" })
    @Timeout(value = 30, unit = TimeUnit.SECONDS)
    void anInterruptedRowReaderStopsWaiting(String column) throws Exception {
        AtomicReference<RowReader> reader = new AtomicReference<>();
        try (HardwoodContextImpl context = HardwoodContextImpl.create(0);
             HeldRead read = HeldRead.start(context, held -> {
                 RowReader rows = held.reader.buildRowReader().projection(ColumnProjection.columns(column)).build();
                 reader.set(rows);
                 return () -> {
                     if (!rows.hasNext()) {
                         return false;
                     }
                     rows.next();
                     return true;
                 };
             })) {
            read.consumer.interrupt();
            read.consumer.join();

            String leaf = column.equals("id") ? "id" : "element";
            assertThat(read.outcome).isInstanceOfSatisfying(InterruptedIOException.class,
                    e -> assertThat(e).hasMessage("Interrupted while waiting for the next batch of column '" + leaf + "'"));
            assertThatThrownBy(reader.get()::hasNext)
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessage("The read failed earlier and cannot go on")
                    .hasCauseInstanceOf(InterruptedIOException.class);
            read.release();
            read.closeReader();
            assertThat(read.closeFailure).isNull();
            read.assertFilesClosedOnce();
        }
    }

    @Test
    @Timeout(value = 30, unit = TimeUnit.SECONDS)
    void aReadWhoseContextIsClosedFailsAtItsNextStep() throws Exception {
        HardwoodContextImpl context = HardwoodContextImpl.create(0);
        try (ParquetFileReader reader = ParquetFileReader.openAll(inputFiles(), context);
             ColumnReaders columns = reader.buildColumnReaders(ColumnProjection.columns("id")).batchSize(100).build()) {
            assertThat(columns.nextBatch()).isTrue();
            context.close();
            assertThatThrownBy(() -> {
                while (columns.nextBatch()) {
                    // reads until the read fails
                }
            }).isInstanceOf(IllegalStateException.class)
                    .hasMessage("The HardwoodContext was closed while a reader using it was reading");
        }
    }

    /// A poll that finds no batch, nothing queued and no read in flight asks the read whether it
    /// can progress, and raises the failure a check that finds it stalled abandons it with.
    @Test
    @Timeout(value = 30, unit = TimeUnit.SECONDS)
    void aPollNothingCanServeRaisesTheFailureOfItsCheck() throws Exception {
        try (HardwoodContextImpl context = HardwoodContextImpl.create(0)) {
            StubRead read = new StubRead();
            BatchExchange exchange = read.exchange(new ReadQueue(context));
            read.check(waiting -> {
                if (waiting.getAsBoolean()) {
                    exchange.abandon(new IllegalStateException("stalled"));
                }
            });

            assertThatThrownBy(exchange::poll)
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessage("stalled");
        }
    }

    /// A check that finds the read can progress, as one waiting on another read does, leaves the
    /// poll parked for at most the bounded wait, and it asks again.
    @Test
    @Timeout(value = 30, unit = TimeUnit.SECONDS)
    void aPollWhoseCheckFindsProgressAsksAgain() throws Exception {
        try (HardwoodContextImpl context = HardwoodContextImpl.create(0)) {
            StubRead read = new StubRead();
            BatchExchange exchange = read.exchange(new ReadQueue(context));
            int[] checks = { 0 };
            read.check(waiting -> {
                if (++checks[0] == 2) {
                    exchange.finish();
                }
            });

            assertThat(exchange.poll()).isNull();
            assertThat(checks[0]).isEqualTo(2);
        }
    }

    @Test
    void aContextOfZeroThreadsHasNoExecutor() {
        try (HardwoodContext context = HardwoodContext.builder().threads(0).build()) {
            assertThatThrownBy(context::executor)
                    .isInstanceOf(UnsupportedOperationException.class)
                    .hasMessage("A HardwoodContext of zero threads has no executor");
        }
    }

    /// A compressed write of several columns, which a context with a pool appends and encodes
    /// beside the caller, writes without one: the writer never asks for the context's executor,
    /// which would throw, and the file reads back.
    @Test
    @Timeout(value = 30, unit = TimeUnit.SECONDS)
    void aWriterOfSeveralCompressedColumnsWritesWithoutAPool() throws Exception {
        FileSchema schema = FileSchema.builder("schema")
                .primitive("a", PhysicalType.INT64, RepetitionType.REQUIRED)
                .primitive("b", PhysicalType.INT64, RepetitionType.REQUIRED)
                .primitive("c", PhysicalType.DOUBLE, RepetitionType.OPTIONAL)
                .build();
        WriterConfig config = WriterConfig.builder().compression(Compression.zstd()).rowGroupTargetRows(ROWS_PER_GROUP)
                .build();
        Path path = dir.resolve("written_on_zero_threads.parquet");
        try (HardwoodContextImpl context = HardwoodContextImpl.create(0)) {
            try (ParquetFileWriter writer = ParquetFileWriter.create(OutputFile.of(path), schema, context, config)) {
                for (int i = 0; i < ROWS; i++) {
                    long value = i;
                    writer.rowWriter().writeRow(row -> row.setLong("a", value).setLong("b", -value)
                            .setDouble("c", value * 0.5));
                }
            }
            long sum = 0;
            try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(path), context);
                 RowReader rows = reader.rowReader()) {
                while (rows.hasNext()) {
                    rows.next();
                    sum += rows.getLong("a") + rows.getLong("b") + 1;
                }
            }
            assertThat(sum).isEqualTo(ROWS);
        }
    }

    private Executor countingIoExecutor() {
        return task -> {
            ioTasks.incrementAndGet();
            Thread.ofVirtual().start(task);
        };
    }

    private static List<InputFile> inputFiles() {
        List<InputFile> inputs = new ArrayList<>();
        for (Path path : files) {
            inputs.add(InputFile.of(path));
        }
        return inputs;
    }

    /// Waits until `thread` is parked on a blocker of one of `blockers`, each the class of the
    /// blocker itself or, for a lock's synchronizer, of the class it belongs to.
    private static void awaitParkedOn(Thread thread, String what, Class<?>... blockers) throws InterruptedException {
        awaitParkedOn(thread, what, () -> true, blockers);
    }

    /// Waits until `thread` is parked on a blocker of one of `blockers` while `also` holds.
    private static void awaitParkedOn(Thread thread, String what, BooleanSupplier also, Class<?>... blockers)
            throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (!(parkedOn(thread, blockers) && also.getAsBoolean())) {
            if (!thread.isAlive() || System.nanoTime() - deadline >= 0) {
                throw new AssertionError("Expected " + what + ", but the thread is " + thread.getState());
            }
            Thread.sleep(1);
        }
    }

    private static boolean parkedOn(Thread thread, Class<?>... blockers) {
        Object current = LockSupport.getBlocker(thread);
        if (current == null) {
            return false;
        }
        for (Class<?> blocker : blockers) {
            if (blocker.isInstance(current) || current.getClass().getEnclosingClass() == blocker) {
                return true;
            }
        }
        return false;
    }

    /// A read of the fixture's files, not in memory, over `v` in batches of 100, whose
    /// consumer runs on a thread of its own and waits for a read on a virtual thread held after
    /// the first batch.
    private static final class HeldRead implements AutoCloseable {

        final CountDownLatch held = new CountDownLatch(1);
        final CountDownLatch released = new CountDownLatch(1);
        final AtomicBoolean armed = new AtomicBoolean();
        final List<HeldInputFile> inputs = new ArrayList<>();
        ParquetFileReader reader;
        /// The column readers of the read [#start(HardwoodContextImpl)] opens, `null` for another.
        ColumnReaders columns;
        Thread consumer;
        /// `Boolean.FALSE` once the consumer reached the end of the stream, or what it threw;
        /// `null` while it reads.
        volatile Object outcome;
        volatile Throwable closeFailure;

        /// A read's step: `false` at its end.
        @FunctionalInterface
        interface Step {
            boolean next() throws IOException;
        }

        /// Opens the read of the column readers of `v`, as [#start(HardwoodContextImpl, Opener)] does.
        static HeldRead start(HardwoodContextImpl context) throws Exception {
            return start(context, read -> {
                read.columns = read.reader.buildColumnReaders(ColumnProjection.columns("v")).batchSize(100).build();
                return read.columns::nextBatch;
            });
        }

        /// Opens the read `open` builds with the last file's data reads held, takes its first step,
        /// from the first file, and starts the consumer, and returns once a data read is held and
        /// the consumer waits for it.
        static HeldRead start(HardwoodContextImpl context, Opener open) throws Exception {
            HeldRead read = new HeldRead();
            for (int i = 0; i < files.size(); i++) {
                read.inputs.add(new HeldInputFile(InputFile.of(files.get(i)), read, i == files.size() - 1));
            }
            read.reader = ParquetFileReader.openAll(List.copyOf(read.inputs), context);
            read.armed.set(true);
            Step step = open.open(read);
            assertThat(step.next()).isTrue();
            read.consumer = Thread.ofPlatform().start(() -> {
                try {
                    while (step.next()) {
                        // reads until the hold stops it
                    }
                    read.outcome = Boolean.FALSE;
                }
                catch (Throwable e) {
                    read.outcome = e;
                }
            });
            assertThat(read.held.await(10, TimeUnit.SECONDS)).as("a read held").isTrue();
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            while (!(LockSupport.getBlocker(read.consumer) instanceof ReadTasks)) {
                assertThat(System.nanoTime() - deadline).as("the consumer parked on the held read").isNegative();
                Thread.onSpinWait();
            }
            return read;
        }

        /// Builds a read's step from the held read, whose reader is open.
        @FunctionalInterface
        interface Opener {
            Step open(HeldRead read) throws IOException;
        }

        void release() {
            released.countDown();
        }

        void closeReader() {
            try {
                reader.close();
            }
            catch (Throwable e) {
                closeFailure = e;
            }
        }

        void assertFilesClosedOnce() {
            for (HeldInputFile input : inputs) {
                assertThat(input.closeCount()).isEqualTo(1);
            }
        }

        @Override
        public void close() {
            release();
            closeReader();
        }
    }

    /// A file not in memory whose data reads on a virtual thread, once its [HeldRead] is armed, wait
    /// until it is released. A planning read goes through, whether the consumer makes it on its
    /// own thread or waits for it, such as a footer read ahead of the file it plans: held, it
    /// would leave the consumer waiting inside the planning rather than for the read.
    private static final class HeldInputFile extends CountingInputFile {

        private final HeldRead read;
        /// whether its data reads are held once armed
        private final boolean held;

        HeldInputFile(InputFile delegate, HeldRead read, boolean held) {
            super(delegate);
            this.read = read;
            this.held = held;
        }

        @Override
        public ByteBuffer readRange(long offset, int length) throws IOException {
            if (held && read.armed.get() && Thread.currentThread().isVirtual()
                    && FetchReason.current().contains(" col=")) {
                read.held.countDown();
                boolean interrupted = false;
                while (true) {
                    try {
                        read.released.await();
                        break;
                    }
                    catch (InterruptedException e) {
                        interrupted = true;
                    }
                }
                if (interrupted) {
                    Thread.currentThread().interrupt();
                }
            }
            return super.readRange(offset, length);
        }
    }

    /// A file not in memory, which records the threads reading it.
    private static final class ThreadRecordingInputFile extends CountingInputFile {

        final ConcurrentLinkedQueue<Thread> readers = new ConcurrentLinkedQueue<>();

        ThreadRecordingInputFile(InputFile delegate) {
            super(delegate);
        }

        @Override
        public ByteBuffer readRange(long offset, int length) throws IOException {
            readers.add(Thread.currentThread());
            return super.readRange(offset, length);
        }
    }
}
