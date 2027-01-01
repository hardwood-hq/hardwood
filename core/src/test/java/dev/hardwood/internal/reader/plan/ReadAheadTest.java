/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.plan;

import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.stream.IntStream;
import java.util.stream.LongStream;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import dev.hardwood.InMemoryFiles;
import dev.hardwood.InMemoryOutputFile;
import dev.hardwood.InputFile;
import dev.hardwood.OutputFile;
import dev.hardwood.internal.HardwoodContextImpl;
import dev.hardwood.internal.ObservedPool;
import dev.hardwood.internal.io.CountingInputFile;
import dev.hardwood.internal.reader.engine.DecodeStepSizes;
import dev.hardwood.internal.reader.engine.ReadEngine;
import dev.hardwood.internal.reader.memory.ReadAheadBuffer;
import dev.hardwood.internal.reader.memory.WorkingSet;
import dev.hardwood.internal.reader.plan.GatedReads.GatedFile;
import dev.hardwood.internal.reader.plan.GatedReads.ReadGate;
import dev.hardwood.internal.reader.plan.GatedReads.RemoteLike;
import dev.hardwood.internal.schema.ProjectedSchema;
import dev.hardwood.internal.thrift.FooterRewriter;
import dev.hardwood.metadata.ColumnChunk;
import dev.hardwood.metadata.FileMetaData;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.metadata.RowGroup;
import dev.hardwood.reader.ColumnReader;
import dev.hardwood.reader.ColumnReaders;
import dev.hardwood.reader.FilterPredicate;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.reader.ParquetReadException;
import dev.hardwood.schema.ColumnProjection;
import dev.hardwood.schema.FileSchema;
import dev.hardwood.writer.ColumnEncoding;
import dev.hardwood.writer.Compression;
import dev.hardwood.writer.ParquetFileWriter;
import dev.hardwood.writer.WriterConfig;

import static dev.hardwood.internal.reader.plan.GatedReads.awaitSettled;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/// How far a read fetches ahead of its consumer (READ_PIPELINE.md, Back-pressure chain;
/// FETCH_PLANNING.md, Requests): the next unit's first request starts before any column
/// reaches its row group, also where F leaves no room, and a consumer that stops reading stops the
/// fetching once the read holds what the read-ahead cap and F allow.
@Isolated("sets system properties that every read takes its limits from")
class ReadAheadTest {

    @AfterEach
    void clearProperties() {
        System.clearProperty(ReadEngine.FETCH_AHEAD_BYTES_PROPERTY);
        System.clearProperty(WorkingSet.MAX_WORKING_SET_BYTES_PROPERTY);
        System.clearProperty(ReadAheadBuffer.READ_AHEAD_BYTES_PROPERTY);
    }

    /// Four row groups of 50 rows, with a page index.
    private static final Path FOUR_ROW_GROUPS = Path.of("src/test/resources/differential/diff_order_multi.parquet");

    /// With F of zero and the first row group's data held back, so that no column can leave it, the
    /// read starts the first request of the second row group, its next unit, and nothing past it.

    private static final int ROW_GROUPS = 40;
    private static final int ROWS_PER_ROW_GROUP = 400_000;
    private static final int BATCH = 50_000;
    private static final long FETCH_AHEAD = 1024;

    @Test
    void aReadAheadBufferThatIsNotAByteCountIsRejected() {
        System.setProperty(ReadAheadBuffer.READ_AHEAD_BYTES_PROPERTY, "-1");

        assertThatThrownBy(ReadAheadBuffer::new)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("hardwood.internal.readAheadBytes must be a non-negative byte count, but was: -1");
    }

    /// A consumer that takes one batch and stops: the read settles with every row group it fetched
    /// within the cap of the consumer's first unpublished row, the next unit, and F. Its close
    /// starts none of the fetches held back.
    @Test
    void aConsumerThatStopsReadingStopsTheFetching() throws Exception {
        System.setProperty(ReadEngine.FETCH_AHEAD_BYTES_PROPERTY, Long.toString(FETCH_AHEAD));
        byte[] bytes = constantRowGroups();
        CountingInputFile file = new CountingInputFile(new RemoteLike(InputFile.of(ByteBuffer.wrap(bytes))));
        ObservedPool pool = new ObservedPool(4, "read-ahead-test");
        QuiescentExecutor io = new QuiescentExecutor();
        try (HardwoodContextImpl context = pool.context(io);
             ParquetFileReader reader = ParquetFileReader.open(file, context)) {
            FileMetaData metaData = reader.getFileMetaData();
            assertThat(metaData.rowGroups()).hasSize(ROW_GROUPS);
            long capRows = ReadEngine.CAP_BUDGETS * BatchSizing.readAheadBudgetRows(
                    ProjectedSchema.create(reader.getFileSchema(), ColumnProjection.all()), metaData.rowGroups());
            try (ColumnReader column = reader.buildColumnReader("v").batchSize(BATCH).build()) {
                assertThat(column.nextBatch()).isTrue();

                awaitSettled(io, new ReadGate(reason -> false), pool);

                // The consumer holds one batch and the exchange two: no row from the fourth batch
                // on is published, and no page starting a batch past the cap from there is placed
                long walkLimit = 3L * BATCH + capRows + BATCH;
                int lastWalked = Math.toIntExact((walkLimit - 1) / ROWS_PER_ROW_GROUP);
                int nextUnit = lastWalked + 1;
                assertThat(nextUnit + 2).as("row groups the bound leaves unread").isLessThan(ROW_GROUPS);
                long speculative = 0;
                for (int rg = nextUnit + 1; rg < ROW_GROUPS; rg++) {
                    speculative += dataReads(file, rg).stream().mapToLong(CountingInputFile.Read::length).sum();
                }
                assertThat(speculative).as("bytes fetched past the next unit").isLessThanOrEqualTo(FETCH_AHEAD);
                assertThat(dataReads(file, ROW_GROUPS - 1)).as("data reads of the last row group").isEmpty();

                List<CountingInputFile.Read> beforeClose = file.reads();
                column.close();
                assertThat(file.reads()).as("reads once closed").isEqualTo(beforeClose);
            }
        }
    }

    /// With no room to fetch ahead, a read goes on from its first row group to the next across the
    /// rows its filter drops between them, more than a batch: a batch open at the end of the first
    /// is sealed only once a page of the next is placed. A repeated column (`l`) seals even a full
    /// batch there. A flat one (`id`) seals there a batch the plan closes for the next row group's
    /// always-match flag, and places its pages before their bytes arrive unless they are found by a
    /// scan, as without a page index.
    @ParameterizedTest
    @CsvSource({ "l, 100, true", "id, 200, false" })
    void aReadWithoutRoomAheadCrossesTheRowsItsFilterDropsBetweenRowGroups(String column, int batchSize,
            boolean secondIndexed) throws Exception {
        System.setProperty(ReadEngine.FETCH_AHEAD_BYTES_PROPERTY, "0");
        byte[] indexed = matchesAtTheStartAndInTheSecondRowGroup();
        byte[] bytes = secondIndexed ? indexed : FooterRewriter.rewrite(indexed, ReadAheadTest::withoutSecondPageIndex);
        InputFile file = new RemoteLike(InputFile.of(ByteBuffer.wrap(bytes)));

        long rows = 0;
        try (ParquetFileReader reader = ParquetFileReader.open(file);
             ColumnReaders columns = reader.buildColumnReaders(ColumnProjection.columns(column))
                     .filter(FilterPredicate.eq("id", 1L)).batchSize(batchSize).build()) {
            while (columns.nextBatch()) {
                rows += columns.getRecordCount();
            }
        }

        assertThat(rows).isEqualTo(100 + 10_000);
    }

    /// The first row group's request is held back until the read has refused a page of the second
    /// one, which decompresses to more than the working-set limit: the first row group's rows are
    /// read all the same, and the failure names the page refused.
    @Test
    void aPageRefusedAheadLeavesTheRowsBeforeItReadable() throws Exception {
        int rows = 100;
        FileSchema schema = FileSchema.builder("refused")
                .primitive("tag", PhysicalType.BYTE_ARRAY, RepetitionType.REQUIRED)
                .primitive("payload", PhysicalType.BYTE_ARRAY, RepetitionType.REQUIRED)
                .build();
        InMemoryOutputFile out = OutputFile.inMemory();
        try (ParquetFileWriter writer = ParquetFileWriter.create(out, schema, WriterConfig.builder()
                .rowGroupTargetRows(rows).defaultEncoding(ColumnEncoding.PLAIN).compression(Compression.gzip()).build())) {
            writer.columnWriter().writeBatch(batch -> batch.bytes("tag", filled(rows, 32)).bytes("payload", filled(rows, 1)));
            writer.columnWriter().writeBatch(batch -> batch.bytes("tag", filled(rows, 1)).bytes("payload", filled(rows, 4096)));
        }
        System.setProperty(WorkingSet.MAX_WORKING_SET_BYTES_PROPERTY, "200000");
        ReadGate gate = new ReadGate(reason -> reason.startsWith("rg=0 col="));
        gate.arm();
        // one thread and a job per page, so that the second row group's pages are charged in column order
        ObservedPool pool = new ObservedPool(1, "read-ahead-test");
        QuiescentExecutor io = new QuiescentExecutor();
        try (DecodeStepSizes steps = DecodeStepSizes.wholePages();
             HardwoodContextImpl context = pool.context(io);
             ParquetFileReader reader = ParquetFileReader.open(
                     new GatedFile(InputFile.of(ByteBuffer.wrap(InMemoryFiles.toByteArray(out))), gate), context);
             ColumnReaders columns = reader.buildColumnReaders(ColumnProjection.all()).batchSize(rows).build()) {
            assertThat(gate.awaitInFlight(1)).as("the first row group's request is held back").isTrue();
            awaitSettled(io, gate, pool);
            gate.release();

            assertThat(columns.nextBatch()).isTrue();
            assertThat(columns.getRecordCount()).isEqualTo(rows);
            assertThatThrownBy(columns::nextBatch)
                    .isInstanceOf(ParquetReadException.class)
                    .hasMessage("[<memory>: row group 1, column 'payload', page 0] Data page needs 822000 bytes to "
                            + "decode, which takes the read's working set to 824100 bytes, more than its limit of 200000 "
                            + "(hardwood.internal.maxWorkingSetBytes)");
        }
    }

    /// `count` values of `length` bytes each.
    private static byte[][] filled(int count, int length) {
        byte[][] values = new byte[count][length];
        for (byte[] value : values) {
            Arrays.fill(value, (byte) 'x');
        }
        return values;
    }

    /// `metaData` with no page index for the second of its two row groups.
    private static FileMetaData withoutSecondPageIndex(FileMetaData metaData) {
        RowGroup second = metaData.rowGroups().get(1);
        RowGroup stripped = new RowGroup(second.columns().stream()
                .map(chunk -> new ColumnChunk(chunk.metaData(), null, null, null, null, chunk.filePath())).toList(),
                second.totalByteSize(), second.numRows());
        return new FileMetaData(metaData.version(), metaData.schema(), metaData.numRows(),
                List.of(metaData.rowGroups().getFirst(), stripped), metaData.keyValueMetadata(),
                metaData.createdBy(), metaData.columnOrders());
    }

    /// Two row groups of 10,000 rows in pages of 100, of an `id` and a list `l` of one element:
    /// `id` is 1 in the first page of the first and in every row of the second, 0 elsewhere.
    private static byte[] matchesAtTheStartAndInTheSecondRowGroup() throws Exception {
        int rows = 10_000;
        FileSchema schema = FileSchema.builder("gap")
                .primitive("id", PhysicalType.INT64, RepetitionType.REQUIRED)
                .list("l", RepetitionType.REQUIRED,
                        element -> element.primitive(PhysicalType.INT64, RepetitionType.REQUIRED))
                .build();
        int[] offsets = IntStream.rangeClosed(0, rows).toArray();
        long[] elements = LongStream.range(0, rows).toArray();
        long[] firstPage = new long[rows];
        Arrays.fill(firstPage, 0, 100, 1L);
        long[] everyRow = new long[rows];
        Arrays.fill(everyRow, 1L);
        InMemoryOutputFile out = OutputFile.inMemory();
        try (ParquetFileWriter writer = ParquetFileWriter.create(out, schema,
                WriterConfig.builder().rowGroupTargetRows(rows).pageTargetRows(100).build())) {
            for (long[] ids : List.of(firstPage, everyRow)) {
                writer.columnWriter().writeBatch(batch -> batch.longs("id", ids).list("l", offsets)
                        .longs("l.list.element", elements));
            }
        }
        return InMemoryFiles.toByteArray(out);
    }

    /// The data reads of row group `rowGroup`.
    private static List<CountingInputFile.Read> dataReads(CountingInputFile file, int rowGroup) {
        return file.reads().stream().filter(read -> read.reason().startsWith("rg=" + rowGroup + " col=")).toList();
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

    /// [#ROW_GROUPS] row groups of [#ROWS_PER_ROW_GROUP] rows of one required `INT64` column `v`
    /// holding one value, which encodes to a few bytes per row group while each row group decodes
    /// to its full width: the cap, counted in decoded bytes, ends inside the file.
    private static byte[] constantRowGroups() throws Exception {
        long[] values = new long[ROWS_PER_ROW_GROUP];
        Arrays.fill(values, 42L);
        InMemoryOutputFile out = OutputFile.inMemory();
        try (ParquetFileWriter writer = ParquetFileWriter.create(out,
                FileSchema.builder("constant").primitive("v", PhysicalType.INT64, RepetitionType.REQUIRED).build(),
                WriterConfig.builder().rowGroupTargetRows(ROWS_PER_ROW_GROUP).build())) {
            for (int rg = 0; rg < ROW_GROUPS; rg++) {
                writer.columnWriter().writeBatch(batch -> batch.longs("v", values));
            }
        }
        return InMemoryFiles.toByteArray(out);
    }
}
