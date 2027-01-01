/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import dev.hardwood.internal.io.HeldBytes;
import dev.hardwood.internal.reader.fetch.CoalescingPolicy;
import dev.hardwood.internal.reader.footer.ParquetMetadataReader;
import dev.hardwood.internal.thrift.FooterRewriter;
import dev.hardwood.metadata.ColumnChunk;
import dev.hardwood.metadata.ParsedFooter;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.reader.ColumnReader;
import dev.hardwood.reader.ColumnReaders;
import dev.hardwood.reader.FilterPredicate;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.reader.StaleMetadataException;
import dev.hardwood.schema.ColumnProjection;
import dev.hardwood.schema.FileSchema;
import dev.hardwood.writer.ColumnEncoding;
import dev.hardwood.writer.Compression;
import dev.hardwood.writer.ParquetFileWriter;
import dev.hardwood.writer.RowWriter;
import dev.hardwood.writer.WriterConfig;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/// Tests for #1855: [InputFile#of(ByteBuffer, String)] identity and [InputFile#supportsNonBlockingSlices()] for
/// caller-built in-memory / shared-mapping [InputFile] implementations.
class InMemoryInputFileTest {

    private static final Path PLAIN_FILE = Paths.get("src/test/resources/plain_uncompressed.parquet");

    @Test
    void pathInputDoesNotPromiseNonBlockingSlices() throws Exception {
        try (InputFile file = InputFile.of(PLAIN_FILE)) {
            assertThat(file.supportsNonBlockingSlices()).isFalse();
            file.open();
            assertThat(file.supportsNonBlockingSlices()).isFalse();
        }
    }

    @Test
    void bufferInputCarriesExplicitIdentityAndKeysMetadataSource() throws Exception {
        byte[] bytes = Files.readAllBytes(PLAIN_FILE);
        ByteBuffer buf1 = ByteBuffer.wrap(bytes);
        ByteBuffer buf2 = ByteBuffer.wrap(bytes);

        InputFile anonymous = InputFile.of(buf1);
        assertThat(anonymous.identity()).isEmpty();
        assertThat(anonymous.supportsNonBlockingSlices()).isTrue();

        InputFile named = InputFile.of(buf1, "mem-v1");
        assertThat(named.identity()).contains("mem-v1");
        assertThat(named.supportsNonBlockingSlices()).isTrue();

        assertThatThrownBy(() -> InputFile.of(buf1, null))
                .isInstanceOf(NullPointerException.class)
                .hasMessage("identity must not be null");
        assertThatThrownBy(() -> InputFile.of(buf1, ""))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("identity must not be empty");

        // MetadataSource can key on identity() across separate InputFile instances over the same bytes,
        // and Hardwood detects stale footers when the buffer's identity changes.
        ParsedFooter cached;
        try (InputFile f = InputFile.of(buf1, "mem-v1")) {
            cached = ParsedFooter.readFrom(f);
        }

        AtomicInteger sourceCalls = new AtomicInteger();
        MetadataSource source = file -> {
            sourceCalls.incrementAndGet();
            return cached;
        };

        try (HardwoodContext ctx = HardwoodContext.builder().threads(0).metadataSource(source).build();
             ParquetFileReader reader = ParquetFileReader.open(InputFile.of(buf2, "mem-v1"), ctx);
             ColumnReader ids = reader.columnReader("id")) {
            assertThat(sourceCalls.get()).isEqualTo(1);
            assertThat(ids.nextBatch()).isTrue();
            assertThat(ids.getLongs()).containsExactly(1L, 2L, 3L);
        }

        // Supplying a footer recorded under "mem-v1" for a buffer with identity "mem-v2" is rejected.
        try (HardwoodContext ctx = HardwoodContext.builder().threads(0).metadataSource(f -> cached).build()) {
            assertThatThrownBy(() -> ParquetFileReader.open(InputFile.of(buf2, "mem-v2"), ctx))
                    .isInstanceOf(StaleMetadataException.class);
        }
    }

    @Test
    void customInMemoryInputFileTakesHeldBytesFastPathWithoutTailPrefetch() throws Exception {
        byte[] bytes = Files.readAllBytes(PLAIN_FILE);

        CountingWrapper remoteWrapper = new CountingWrapper(ByteBuffer.wrap(bytes), "id-1", false);
        CountingWrapper inMemoryWrapper = new CountingWrapper(ByteBuffer.wrap(bytes), "id-1", true);

        assertThat(HeldBytes.inMemory(remoteWrapper)).isFalse();
        assertThat(HeldBytes.heldFrom(remoteWrapper)).isEqualTo(Long.MAX_VALUE);
        assertThat(HeldBytes.inMemory(inMemoryWrapper)).isTrue();
        assertThat(HeldBytes.heldFrom(inMemoryWrapper)).isZero();

        // Reading through an in-memory custom InputFile avoids TailedInputFile's whole-tail fetch and
        // serves slices directly through readRange().
        try (HardwoodContext ctx = HardwoodContext.create(0);
             ParquetFileReader reader = ParquetFileReader.open(inMemoryWrapper, ctx);
             ColumnReaders cols = reader.buildColumnReaders(ColumnProjection.columns("id"))
                     .filter(FilterPredicate.gtEq("id", 2L)).build()) {
            assertThat(cols.nextBatch()).isTrue();
            assertThat(cols.getColumnReader("id").getLongs()).containsExactly(2L, 3L);
            assertThat(cols.nextBatch()).isFalse();
        }
        assertThat(inMemoryWrapper.bytesRead.get()).isGreaterThan(0);

        // Verify a caller-supplied MetadataSource also works with the custom in-memory InputFile.
        ParsedFooter footer;
        try (InputFile f = new CountingWrapper(ByteBuffer.wrap(bytes), "custom-id", true)) {
            f.open();
            footer = ParsedFooter.readFrom(f);
        }
        CountingWrapper second = new CountingWrapper(ByteBuffer.wrap(bytes), "custom-id", true);
        try (HardwoodContext ctx = HardwoodContext.builder().threads(0).metadataSource(f -> footer).build();
             ParquetFileReader reader = ParquetFileReader.open(second, ctx);
             ColumnReader vals = reader.columnReader("value")) {
            assertThat(vals.nextBatch()).isTrue();
            assertThat(vals.getLongs()).containsExactly(100L, 200L, 300L);
        }
        // Only the value column's data page was sliced, never the footer or full tail.
        assertThat(second.bytesRead.get()).isLessThan(bytes.length);
    }

    @ParameterizedTest
    @ValueSource(ints = { 0, 2 })
    @Timeout(15)
    void failedSliceReachesTheCallerAsIOException(int threads) throws Exception {
        ByteBuffer bytes = ByteBuffer.wrap(Files.readAllBytes(PLAIN_FILE));
        for (Failure failure : Failure.values()) {
            CountingWrapper file = new CountingWrapper(bytes, "test", true);
            try (HardwoodContext ctx = HardwoodContext.create(threads);
                 ParquetFileReader reader = ParquetFileReader.open(file, ctx)) {
                file.failure = failure;
                assertThatThrownBy(() -> {
                    try (ColumnReaders columns = reader.buildColumnReaders(ColumnProjection.columns("id", "value"))
                            .filter(FilterPredicate.gtEq("id", 0L)).build()) {
                        columns.nextBatch();
                    }
                }).as("%s, threads=%s", failure, threads)
                        .isInstanceOf(IOException.class)
                        .hasStackTraceContaining(failure == Failure.SHORT ? "bytes remaining" : "failed slice");
            }
        }
    }

    /// A chunk without an OffsetIndex cut into several ranges, all sliced before its headers are
    /// scanned: a slice that fails ends the read at the first row it holds, not at the chunk's.
    @ParameterizedTest
    @ValueSource(ints = { 0, 2 })
    @Timeout(15)
    void failedSliceKeepsTheRowsOfTheRangesBeforeIt(int threads) throws Exception {
        int pageRows = 1_000;
        int pages = 40;
        int span = 64 * 1024;
        byte[] bytes = singleChunkWithoutPageIndex(pageRows, pages);
        ColumnChunk chunk = ParquetMetadataReader.readMetadata(InputFile.of(ByteBuffer.wrap(bytes))).rowGroups()
                .getFirst().columns().getFirst();
        long start = chunk.chunkStartOffset();
        long length = chunk.metaData().totalCompressedSize();
        assertThat(length).isGreaterThan(3L * span);
        long lastRange = start + (length - 1) / span * span;
        // pages of equal size, those that end by the failing range being whole before it
        long readable = (lastRange - start) / (length / pages) * pageRows;

        CountingWrapper file = new CountingWrapper(ByteBuffer.wrap(bytes), "test", true);
        long[] rows = new long[1];
        System.setProperty(CoalescingPolicy.MAX_SPAN_BYTES_PROPERTY, Integer.toString(span));
        try (HardwoodContext ctx = HardwoodContext.create(threads);
             ParquetFileReader reader = ParquetFileReader.open(file, ctx)) {
            file.failFrom = lastRange;
            assertThatThrownBy(() -> {
                try (ColumnReaders columns = reader.buildColumnReaders(ColumnProjection.all())
                        .batchSize(pageRows).build()) {
                    while (columns.nextBatch()) {
                        rows[0] += columns.getRecordCount();
                    }
                }
            }).isInstanceOf(IOException.class)
                    .hasMessage("[test] Failed to fetch data at offset " + lastRange + " (length "
                            + (start + length - lastRange) + ")");
        }
        finally {
            System.clearProperty(CoalescingPolicy.MAX_SPAN_BYTES_PROPERTY);
        }
        assertThat(rows[0]).isEqualTo(readable);
    }

    /// An `Error` of a fetch is the JVM's and no row's: it ends the read as soon as the scan looks at
    /// its ranges, though the read's rows lie before the range that failed.
    @ParameterizedTest
    @ValueSource(ints = { 0, 2 })
    @Timeout(15)
    void anErrorOfAFetchEndsAReadWhoseRowsLieBeforeIt(int threads) throws Exception {
        int pageRows = 1_000;
        int span = 64 * 1024;
        // long enough for the failing range to lie before the tail the read holds
        byte[] bytes = singleChunkWithoutPageIndex(pageRows, 80);
        long start = ParquetMetadataReader.readMetadata(InputFile.of(ByteBuffer.wrap(bytes))).rowGroups()
                .getFirst().columns().getFirst().chunkStartOffset();

        CountingWrapper file = new CountingWrapper(ByteBuffer.wrap(bytes), "test", false);
        System.setProperty(CoalescingPolicy.MAX_SPAN_BYTES_PROPERTY, Integer.toString(span));
        try (HardwoodContext ctx = HardwoodContext.create(threads);
             ParquetFileReader reader = ParquetFileReader.open(file, ctx)) {
            file.error = new OutOfMemoryError("failed fetch");
            file.failFrom = start + 2L * span;
            assertThatThrownBy(() -> {
                try (ColumnReaders columns = reader.buildColumnReaders(ColumnProjection.all())
                        .batchSize(pageRows).head(pageRows).build()) {
                    columns.nextBatch();
                }
            }).isInstanceOf(OutOfMemoryError.class)
                    .hasMessage("failed fetch");
        }
        finally {
            System.clearProperty(CoalescingPolicy.MAX_SPAN_BYTES_PROPERTY);
        }
    }

    /// `open()` of a custom input may do I/O, whatever its slices cost: a later file's runs on a
    /// thread for I/O, not on one that decodes, and is tried again once after an I/O failure.
    /// Every file is asked whether it is in memory before it is opened.
    @ParameterizedTest
    @ValueSource(ints = { 0, 2 })
    @Timeout(15)
    void laterInMemoryFilesAreOpenedByAnIoJob(int threads) throws Exception {
        byte[] bytes = Files.readAllBytes(PLAIN_FILE);
        CountingWrapper first = new CountingWrapper(ByteBuffer.wrap(bytes), "first", true);
        CountingWrapper second = new CountingWrapper(ByteBuffer.wrap(bytes), "second", true);
        CountingWrapper third = new CountingWrapper(ByteBuffer.wrap(bytes), "third", true);
        third.openFailures.set(1);

        long rows = 0;
        try (HardwoodContext ctx = HardwoodContext.create(threads);
             ParquetFileReader reader = ParquetFileReader.openAll(List.of(first, second, third), ctx);
             ColumnReaders columns = reader.columnReaders(ColumnProjection.columns("id"))) {
            while (columns.nextBatch()) {
                rows += columns.getRecordCount();
            }
        }

        assertThat(rows).isEqualTo(9);
        assertThat(second.openedBy.isVirtual()).isTrue();
        assertThat(third.openedBy.isVirtual()).isTrue();
        assertThat(third.openFailures).hasValue(-1);
    }

    /// A file of one required, plain, uncompressed `INT64` column in one row group of `pages` pages
    /// of `pageRows` rows, without a page index.
    private static byte[] singleChunkWithoutPageIndex(int pageRows, int pages) throws IOException {
        FileSchema schema = FileSchema.builder("single")
                .primitive("a", PhysicalType.INT64, RepetitionType.REQUIRED)
                .build();
        WriterConfig config = WriterConfig.builder()
                .compression(Compression.uncompressed())
                .defaultEncoding(ColumnEncoding.PLAIN)
                .pageTargetRows(pageRows)
                .rowGroupTargetRows(pageRows * pages)
                .build();
        InMemoryOutputFile out = OutputFile.inMemory();
        try (ParquetFileWriter writer = ParquetFileWriter.create(out, schema, config)) {
            RowWriter rowWriter = writer.rowWriter();
            for (int i = 0; i < pageRows * pages; i++) {
                long value = i;
                rowWriter.writeRow(row -> row.setLong("a", value));
            }
        }
        return FooterRewriter.withoutPageIndex(InMemoryFiles.toByteArray(out));
    }

    private enum Failure {
        CHECKED, UNCHECKED, SHORT
    }

    private static final class CountingWrapper implements InputFile {
        private final InputFile delegate;
        private final String id;
        private final boolean inMemory;
        volatile Failure failure;
        /// The offset from which every slice fails.
        volatile long failFrom = Long.MAX_VALUE;
        /// What the slices from `failFrom` on fail with in place of an I/O failure. Those before it
        /// then return only once the thread of the first that failed has ended, and with it its fetch.
        volatile Error error;
        private final CompletableFuture<Thread> errorThrownBy = new CompletableFuture<>();
        /// The thread of the last `open()`.
        volatile Thread openedBy;
        /// The calls of `open()` that fail before one succeeds, counted down by each call.
        final AtomicInteger openFailures = new AtomicInteger();
        final AtomicLong bytesRead = new AtomicLong();

        CountingWrapper(ByteBuffer buf, String id, boolean inMemory) {
            this.delegate = InputFile.of(buf);
            this.id = id;
            this.inMemory = inMemory;
        }

        @Override
        public void open() throws IOException {
            openedBy = Thread.currentThread();
            if (openFailures.getAndDecrement() > 0) {
                throw new IOException("failed open");
            }
            delegate.open();
        }

        @Override
        public ByteBuffer readRange(long offset, int length) throws IOException {
            if (failure != null) {
                return switch (failure) {
                    case CHECKED -> throw new IOException("failed slice");
                    case UNCHECKED -> throw new UncheckedIOException(new IOException("failed slice"));
                    case SHORT -> ByteBuffer.allocate(0);
                };
            }
            if (offset >= failFrom) {
                if (error != null) {
                    errorThrownBy.complete(Thread.currentThread());
                    throw error;
                }
                throw new IOException("failed slice");
            }
            if (error != null) {
                awaitError();
            }
            bytesRead.addAndGet(length);
            return delegate.readRange(offset, length);
        }

        private void awaitError() throws IOException {
            try {
                errorThrownBy.join().join();
            }
            catch (InterruptedException e) {
                throw new IOException("interrupted", e);
            }
        }

        @Override
        public long length() throws IOException {
            return delegate.length();
        }

        @Override
        public String name() {
            return id;
        }

        @Override
        public Optional<String> identity() {
            return Optional.of(id);
        }

        @Override
        public boolean supportsNonBlockingSlices() {
            return inMemory;
        }

        @Override
        public void close() throws IOException {
            delegate.close();
        }
    }
}
