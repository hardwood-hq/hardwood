/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.engine;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;

import dev.hardwood.InMemoryFiles;
import dev.hardwood.InMemoryOutputFile;
import dev.hardwood.InputFile;
import dev.hardwood.OutputFile;
import dev.hardwood.internal.HardwoodContextImpl;
import dev.hardwood.internal.reader.batch.BatchExchange;
import dev.hardwood.internal.reader.batch.FlatColumnBatch;
import dev.hardwood.internal.reader.batch.NestedColumnBatch;
import dev.hardwood.internal.reader.batch.NestedLevelComputer;
import dev.hardwood.internal.reader.fetch.CoalescingPolicy;
import dev.hardwood.internal.reader.plan.ReadEngines;
import dev.hardwood.internal.schema.ProjectedSchema;
import dev.hardwood.internal.schema.ReadProjection;
import dev.hardwood.internal.thrift.FooterRewriter;
import dev.hardwood.metadata.ColumnChunk;
import dev.hardwood.metadata.ColumnMetaData;
import dev.hardwood.metadata.FileMetaData;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.metadata.RowGroup;
import dev.hardwood.reader.FilterPredicate;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.schema.ColumnProjection;
import dev.hardwood.schema.FileSchema;
import dev.hardwood.writer.ParquetFileWriter;
import dev.hardwood.writer.WriterConfig;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

/// A failure of one column's page, met by its walk, its decode or its placement, ends the read at
/// its row: a read that takes its columns in lockstep, as every column and row read does, takes
/// every batch before the failure and then meets it, placed at its file, row group, column and
/// page (READ_PIPELINE.md, Error propagation).
@Isolated("sets system properties that every read takes its limits from")
class ColumnFailureTest {

    private static final int ROW_GROUPS = 6;
    private static final int ROWS_PER_ROW_GROUP = 100;
    private static final int BATCH_SIZE = 32;
    /// The rows a lockstep read takes before each failure: none before column `a`'s first page, and
    /// the seven whole batches before the last row group's partial one.
    private static final long ROWS_CORRUPT = 0;
    private static final long ROWS_OVERLONG = 224;
    private static final long ROWS_SHORT = 224;
    /// The rows a lockstep read filtered to `a >= 50` takes before each failure, the batches before
    /// row group 2's last one: two of the 50 rows row group 0 keeps, three of row group 1, and one
    /// across row groups 1 and 2.
    private static final long ROWS_FILTERED = 178;
    private static final FilterPredicate KEEPS_LAST_HALF_OF_FIRST_ROW_GROUP = FilterPredicate.gtEq("a", 50L);
    /// As [#KEEPS_LAST_HALF_OF_FIRST_ROW_GROUP], on column `b`, for a file whose column `a` is a list.
    private static final FilterPredicate B_KEEPS_LAST_HALF_OF_FIRST_ROW_GROUP = FilterPredicate.gtEq("b", 50L);
    private static final FileSchema SCHEMA = FileSchema.builder("longs")
            .primitive("a", PhysicalType.INT64, RepetitionType.REQUIRED)
            .primitive("b", PhysicalType.INT64, RepetitionType.REQUIRED)
            .build();
    /// Column `a` a list of one value per row, column `b` a value per row.
    private static final FileSchema REPEATED_SCHEMA = FileSchema.builder("lists")
            .list("a", RepetitionType.REQUIRED, element -> element.primitive(PhysicalType.INT64, RepetitionType.REQUIRED))
            .primitive("b", PhysicalType.INT64, RepetitionType.REQUIRED)
            .build();

    enum Corruption {
        /// The page header of column `a`'s first page, which its walk parses.
        HEADER("[<memory>: row group 0, column 'a', page 0] PageHeader has unknown page type: -1408") {
            @Override
            long offset(ColumnMetaData chunk) {
                return chunk.dataPageOffset() + 1;
            }
        },
        /// The last byte of column `a`'s first chunk, which fails its page's CRC as it decodes.
        DATA("[<memory>: row group 0, column 'a', page 0] CRC mismatch: expected d36a2984 but computed fe68c609") {
            @Override
            long offset(ColumnMetaData chunk) {
                return chunk.dataPageOffset() + chunk.totalCompressedSize() - 1;
            }
        };

        final String message;

        Corruption(String message) {
            this.message = message;
        }

        abstract long offset(ColumnMetaData chunk);
    }

    @ParameterizedTest(name = "{0}, threads: {1}")
    @MethodSource("cases")
    @Timeout(value = 10, unit = TimeUnit.SECONDS)
    void aCorruptPageEndsTheReadAtItsRow(Corruption corruption, int threads) throws Exception {
        assertReadEndsAt(corrupted(corruption), threads, null, ROWS_CORRUPT, corruption.message);
    }

    static Stream<Arguments> cases() {
        return Stream.of(Corruption.values())
                .flatMap(corruption -> Stream.of(Arguments.of(corruption, 0), Arguments.of(corruption, 4)));
    }

    /// Row group 2 declares 50 rows, and the chunk there of column `a`, a list, is row group 1's,
    /// of 100: the placement of its page fails as its decode is applied. The walk of a column
    /// without repetition finds the surplus before any placement
    /// ([#aChunkDeclaringValuesPastItsRowGroupEndsTheReadAtItsRowGroup]).
    @ParameterizedTest(name = "threads: {0}")
    @CsvSource({ "0", "4" })
    @Timeout(value = 10, unit = TimeUnit.SECONDS)
    void aPlacementFailureEndsTheReadAtItsRow(int threads) throws Exception {
        assertReadEndsAt(withOverlongChunk(repeatedFile(250, false), false), threads, null, ROWS_OVERLONG,
                "[<memory>: row group 2, column 'a.list.element', page 0] Invalid column chunk: the column holds more "
                        + "than the 50 rows the read takes from its row group");
    }

    /// The last row group declares 60 rows and its chunks hold 50: the columns are short of the
    /// plan at the read's end, and the read ends with the shortfall placed at the last page of the
    /// first column, flat or, where it is a list, decoded through levels.
    @ParameterizedTest(name = "repeated: {0}, threads: {1}")
    @CsvSource({ "false, 0", "false, 4", "true, 0", "true, 4" })
    @Timeout(value = 10, unit = TimeUnit.SECONDS)
    void aShortfallAtTheReadsEndEndsTheReadAtItsLastPage(boolean repeated, int threads) throws Exception {
        assertReadEndsAt(withShortLastRowGroup(repeated ? repeatedFile(250, false) : file(250), false), threads, null,
                ROWS_SHORT, "[<memory>: row group 2, column '" + columnA(repeated) + "', page 0] Invalid column "
                        + "chunk: the column holds 50 of the 60 rows the read takes from its row group");
    }

    /// As [#aPlacementFailureEndsTheReadAtItsRow], with a filter that keeps the last 50 rows of
    /// row group 0 by its page index: the read's rows run behind the rows of the file from row
    /// group 1 on, and the failure ends the read at the batch holding it.
    @ParameterizedTest(name = "threads: {0}")
    @CsvSource({ "0", "4" })
    @Timeout(value = 10, unit = TimeUnit.SECONDS)
    void aPlacementFailureAfterAPageFilteredRowGroupEndsTheReadAtItsRow(int threads) throws Exception {
        assertReadEndsAt(withOverlongChunk(repeatedFile(250, true), true), threads,
                B_KEEPS_LAST_HALF_OF_FIRST_ROW_GROUP, ROWS_FILTERED,
                "[<memory>: row group 2, column 'a.list.element', page 5] Invalid column chunk: the column holds more "
                        + "than the 50 rows the read takes from its row group");
    }

    /// Row groups of 100, 100 and 50 rows, in one page per chunk or in pages of 10, the last one's
    /// chunk of column `a` replaced by row group 1's: the chunk of a column without repetition
    /// declares 100 values for its row group's 50 rows, and its scan fails as it starts,
    /// unfiltered, filtered to `a >= 50`, or capped inside the row group, where its walk would pass
    /// the pages past the last row the read needs unchecked.
    @ParameterizedTest(name = "paged: {0}, filtered: {1}, row cap: {2}, threads: {3}")
    @CsvSource({ "false, false, 0, 0, 192", "false, false, 0, 4, 192",
            "true, false, 0, 0, 192", "true, false, 0, 4, 192",
            "true, true, 0, 0, 146", "true, true, 0, 4, 146",
            "true, false, 220, 0, 192", "true, false, 220, 4, 192" })
    @Timeout(value = 10, unit = TimeUnit.SECONDS)
    void aChunkDeclaringValuesPastItsRowGroupEndsTheReadAtItsRowGroup(boolean paged, boolean filtered, long maxRows,
                                                                       int threads, long rows)
            throws Exception {
        assertReadEndsAt(InputFile.of(withOverlongChunk(paged ? pagedFile(250) : file(250), filtered)), threads,
                filtered ? KEEPS_LAST_HALF_OF_FIRST_ROW_GROUP : null, maxRows, rows,
                "[<memory>: row group 2, column 'a', page 0] Invalid column chunk: the column declares 100 values "
                        + "for its row group's 50 rows");
    }

    /// As [#aShortfallAtTheReadsEndEndsTheReadAtItsLastPage], with a filter that keeps the last 50
    /// rows of row group 0 by its page index.
    @ParameterizedTest(name = "repeated: {0}, threads: {1}")
    @CsvSource({ "false, 0", "false, 4", "true, 0", "true, 4" })
    @Timeout(value = 10, unit = TimeUnit.SECONDS)
    void aShortfallAfterAPageFilteredRowGroupEndsTheReadAtItsLastPage(boolean repeated, int threads)
            throws Exception {
        assertReadEndsAt(withShortLastRowGroup(repeated ? repeatedFile(250, true) : pagedFile(250), true), threads,
                keepsLastHalfOfFirstRowGroup(repeated), ROWS_FILTERED, "[<memory>: row group 2, column '"
                        + columnA(repeated) + "', page 4] Invalid column chunk: the column holds 50 of the 60 rows the "
                        + "read takes from its row group");
    }

    /// Row groups of 100 rows in pages of 50, of a valid file whose reads of column `a`'s chunk in
    /// row group `rowGroup` fail: the read ends at the batch holding that row group's first row,
    /// unfiltered or filtered to `a >= 50` (`b >= 50` where `a` is a list), which keeps the last 50
    /// rows of row group 0 by its page index. Failing in row group 1, every column has placed the
    /// filtered row group 0 and stops below the failure; in row group 2, column `b` reads on to it.
    /// No column is short of the plan.
    @ParameterizedTest(name = "row group: {0}, filtered: {1}, repeated: {2}, threads: {3}")
    @CsvSource({ "1, false, false, 0, 96", "1, false, true, 4, 96",
            "1, true, false, 0, 50", "1, true, false, 4, 50", "1, true, true, 0, 50", "1, true, true, 4, 50",
            "2, false, false, 0, 192", "2, false, false, 4, 192", "2, false, true, 0, 192", "2, false, true, 4, 192",
            "2, true, false, 0, 146", "2, true, false, 4, 146", "2, true, true, 0, 146", "2, true, true, 4, 146" })
    @Timeout(value = 10, unit = TimeUnit.SECONDS)
    void aTransportFailureEndsTheReadAtItsRow(int rowGroup, boolean filtered, boolean repeated, int threads,
                                              long rows) throws Exception {
        FailingRange file = failingChunk(rowGroups(repeated, 100, 100, 100, 100), rowGroup, 0);
        // a request per chunk, so that column `b` reads on past the failure
        System.setProperty(CoalescingPolicy.MAX_SPAN_BYTES_PROPERTY, Long.toString(file.end() - file.start()));
        try {
            Throwable failure = assertReadEndsAt(file, threads,
                    filtered ? keepsLastHalfOfFirstRowGroup(repeated) : null, 0, rows,
                    "[<memory>] Failed to fetch data at offset " + file.start() + " (length "
                            + (file.end() - file.start()) + ")");
            assertThat(failure.getSuppressed()).isEmpty();
        }
        finally {
            System.clearProperty(CoalescingPolicy.MAX_SPAN_BYTES_PROPERTY);
        }
    }

    /// Column `a` is corrupt at its page 5 (row 50) and column `b` at its page 4 (row 40), of one
    /// batch and both found by a header scan: the read ends with `b`'s failure, the earlier one.
    @ParameterizedTest(name = "threads: {0}")
    @CsvSource({ "0", "4" })
    @Timeout(value = 10, unit = TimeUnit.SECONDS)
    void theEarlierOfTwoFailuresInsideChunksEndsTheRead(int threads) throws Exception {
        byte[] file = pagedFile(100);
        corruptPageHeader(file, 0, 5);
        corruptPageHeader(file, 1, 4);
        Throwable failure = assertReadEndsAt(InputFile.of(withIndexes(file, false, false)), threads, null, 0, 32,
                "[<memory>: row group 0, column 'b', page 4] PageHeader has unknown page type: -1408");
        assertThat(failure.getSuppressed()).isEmpty();
    }

    /// A filter on column `a` keeps rows 0 to 49, and column `b`, found by a header scan, is corrupt at
    /// row 50: the read needs no row of that page.
    @ParameterizedTest(name = "threads: {0}")
    @CsvSource({ "0", "4" })
    @Timeout(value = 10, unit = TimeUnit.SECONDS)
    void aCorruptPagePastTheLastRowNeededDoesNotFailTheRead(int threads) throws Exception {
        byte[] file = pagedFile(100);
        corruptPageHeader(file, 1, 5);
        try (Read read = Read.start(InputFile.of(withIndexes(file, true, false)), threads, FilterPredicate.lt("a", 50L), 0)) {
            AtomicLong taken = new AtomicLong();
            drainInLockstep(read.exchanges(), taken);
            assertThat(taken).hasValue(50);
        }
    }

    /// Column `a` declares 50 of its row group's 100 values, and the filter on column `b` keeps the
    /// other 50 rows, so that `a` places no page: it is short of its row group all the same, the
    /// last one or one before another.
    @ParameterizedTest(name = "rows: {0}, threads: {1}")
    @CsvSource({ "100, 0", "100, 4", "200, 0", "200, 4" })
    @Timeout(value = 10, unit = TimeUnit.SECONDS)
    void aShortChunkWhosePagesAreFilteredOutEndsTheRead(int rows, int threads) throws Exception {
        assertReadEndsAt(withShortFirstChunk(rows), threads, B_KEEPS_LAST_HALF_OF_FIRST_ROW_GROUP, 0,
                "[<memory>: row group 0, column 'a'] Invalid column chunk: the column holds 0 of the 50 rows the read "
                        + "takes from its row group");
    }

    /// As [#aShortChunkWhosePagesAreFilteredOutEndsTheRead], unfiltered: `a` places the 50 rows it has, and
    /// nothing of the row group after it.
    @ParameterizedTest(name = "threads: {0}")
    @CsvSource({ "0", "4" })
    @Timeout(value = 10, unit = TimeUnit.SECONDS)
    void aShortChunkBeforeAnotherRowGroupEndsTheReadAtTheRowItLacks(int threads) throws Exception {
        assertReadEndsAt(withShortFirstChunk(200), threads, null, 32,
                "[<memory>: row group 0, column 'a', page 4] Invalid column chunk: the column holds 50 of the 100 rows the "
                        + "read takes from its row group");
    }

    /// Reads `file` in lockstep, filtered by `filter` where it is not `null`: `rows` rows, then the
    /// failure, `message`.
    private static void assertReadEndsAt(ByteBuffer file, int threads, FilterPredicate filter, long rows,
                                         String message) throws Exception {
        assertReadEndsAt(InputFile.of(file), threads, filter, 0, rows, message);
    }

    /// The path of column `a`, a list's element where `repeated`.
    private static String columnA(boolean repeated) {
        return repeated ? "a.list.element" : "a";
    }

    /// The filter that keeps the last 50 rows of row group 0 by its page index: on `a`, or on `b`
    /// where `a` is a list.
    private static FilterPredicate keepsLastHalfOfFirstRowGroup(boolean repeated) {
        return repeated ? B_KEEPS_LAST_HALF_OF_FIRST_ROW_GROUP : KEEPS_LAST_HALF_OF_FIRST_ROW_GROUP;
    }

    /// Reads `file` in lockstep, filtered by `filter` where it is not `null` and capped at
    /// `maxRows` rows where that is positive: `rows` rows, then the failure, `message`, which it
    /// returns.
    private static Throwable assertReadEndsAt(InputFile file, int threads, FilterPredicate filter, long maxRows,
                                              long rows, String message)
            throws Exception {
        try (Read read = Read.start(file, threads, filter, maxRows)) {
            AtomicLong taken = new AtomicLong();
            Throwable failure = catchThrowable(() -> drainInLockstep(read.exchanges(), taken));
            assertThat(failure).hasMessage(message);
            assertThat(taken).hasValue(rows);
            return failure;
        }
    }

    /// A read of both columns of a file, through the context it creates and closes.
    private record Read(HardwoodContextImpl context, ReadEngine engine, List<BatchExchange> exchanges)
            implements AutoCloseable {

        /// Starts a read of every column of `file`, a column that repeats decoded through levels,
        /// filtered by `filter` where it is not `null`, and capped at `maxRows` rows where that is
        /// positive.
        static Read start(InputFile file, int threads, FilterPredicate filter, long maxRows)
                throws Exception {
            HardwoodContextImpl context = HardwoodContextImpl.create(threads);
            AtomicReference<FileSchema> fileSchema = new AtomicReference<>();
            PreparedRead prepared = ReadEngines.prepared(List.of(file), context, read -> {
                fileSchema.set(read);
                return ReadProjection.of(ProjectedSchema.create(read, ColumnProjection.all()));
            }, filter, maxRows);
            FileSchema schema = fileSchema.get();
            NestedLevelComputer.Layers[] allLayers = NestedLevelComputer.computeLayers(schema);
            List<BatchExchange> exchanges = new ArrayList<>();
            List<NestedLevelComputer.Layers> layers = new ArrayList<>();
            for (int column = 0; column < schema.getColumnCount(); column++) {
                String name = schema.getColumn(column).name();
                boolean repeated = schema.getColumn(column).maxRepetitionLevel() > 0;
                exchanges.add(repeated
                        ? BatchExchange.detachingNested(name, BATCH_SIZE)
                        : BatchExchange.detachingFlat(name, BATCH_SIZE));
                layers.add(repeated ? allLayers[column] : null);
            }
            ReadEngine engine = prepared.start(layers, false, BATCH_SIZE,
                    BATCH_SIZE, exchanges, null);
            return new Read(context, engine, exchanges);
        }

        @Override
        public void close() throws Exception {
            try (HardwoodContextImpl closing = context) {
                engine.close();
            }
        }
    }

    /// Takes the batches of `exchanges` in lockstep, a batch of every column in column order at a
    /// time, as a column read does; adds the rows of each step to `rows`, and raises the first
    /// failure it meets.
    private static void drainInLockstep(List<BatchExchange> exchanges, AtomicLong rows) throws Exception {
        while (true) {
            int records = 0;
            for (BatchExchange exchange : exchanges) {
                Object batch = exchange.poll();
                records = batch instanceof NestedColumnBatch nested ? nested.recordCount
                        : batch == null ? 0 : ((FlatColumnBatch) batch).recordCount;
                if (records == 0) {
                    exchange.checkError();
                    return;
                }
            }
            rows.addAndGet(records);
        }
    }

    private static ByteBuffer corrupted(Corruption corruption) throws Exception {
        byte[] bytes = file(ROW_GROUPS * ROWS_PER_ROW_GROUP);
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(ByteBuffer.wrap(bytes)))) {
            ColumnMetaData chunk = reader.getFileMetaData().rowGroups().get(0).columns().get(0).metaData();
            bytes[Math.toIntExact(corruption.offset(chunk))] ^= (byte) 0xFF;
        }
        return ByteBuffer.wrap(bytes);
    }

    /// Row groups of 100, 100 and 50 rows, the last one's chunk of column `a` replaced by row
    /// group 1's; only row group 0 keeps its page index, where `keepsFirstIndex`.
    private static ByteBuffer withOverlongChunk(byte[] file, boolean keepsFirstIndex) throws Exception {
        return ByteBuffer.wrap(FooterRewriter.rewrite(file, metaData -> {
            assertThat(metaData.rowGroups()).hasSize(3);
            List<RowGroup> rowGroups = new ArrayList<>();
            for (int i = 0; i < 3; i++) {
                RowGroup rowGroup = metaData.rowGroups().get(i);
                List<ColumnChunk> chunks = new ArrayList<>();
                chunks.add(indexed(metaData.rowGroups().get(i == 2 ? 1 : i).columns().get(0), i == 0 && keepsFirstIndex));
                chunks.add(indexed(rowGroup.columns().get(1), i == 0 && keepsFirstIndex));
                rowGroups.add(new RowGroup(chunks, rowGroup.totalByteSize(), rowGroup.numRows()));
            }
            return new FileMetaData(metaData.version(), metaData.schema(), metaData.numRows(), rowGroups,
                    metaData.keyValueMetadata(), metaData.createdBy(), metaData.columnOrders());
        }));
    }

    /// Row groups of 100, 100 and 50 rows, the last one declaring 60; only row group 0 keeps its
    /// page index, where `keepsFirstIndex`.
    private static ByteBuffer withShortLastRowGroup(byte[] file, boolean keepsFirstIndex) throws Exception {
        return ByteBuffer.wrap(FooterRewriter.rewrite(file, metaData -> {
            assertThat(metaData.rowGroups()).hasSize(3);
            List<RowGroup> rowGroups = new ArrayList<>();
            for (int i = 0; i < 3; i++) {
                RowGroup rowGroup = metaData.rowGroups().get(i);
                boolean indexed = i == 0 && keepsFirstIndex;
                rowGroups.add(new RowGroup(rowGroup.columns().stream().map(chunk -> indexed(chunk, indexed)).toList(),
                        rowGroup.totalByteSize(), i == 2 ? 60 : rowGroup.numRows()));
            }
            return new FileMetaData(metaData.version(), metaData.schema(), 260, rowGroups,
                    metaData.keyValueMetadata(), metaData.createdBy(), metaData.columnOrders());
        }));
    }

    /// `file`, whose reads of any byte of column `column`'s chunk in row group `rowGroup` fail.
    private static FailingRange failingChunk(byte[] file, int rowGroup, int column) throws Exception {
        long start;
        long end;
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(ByteBuffer.wrap(file)))) {
            ColumnMetaData chunk = reader.getFileMetaData().rowGroups().get(rowGroup).columns().get(column).metaData();
            start = chunk.dictionaryPageOffset() != null
                    ? Math.min(chunk.dictionaryPageOffset(), chunk.dataPageOffset())
                    : chunk.dataPageOffset();
            end = start + chunk.totalCompressedSize();
        }
        return new FailingRange(InputFile.of(ByteBuffer.wrap(file)), start, end);
    }

    /// An input file whose reads overlapping `[start, end)` fail.
    private record FailingRange(InputFile delegate, long start, long end) implements InputFile {

        @Override
        public ByteBuffer readRange(long offset, int length) throws IOException {
            if (offset < end && offset + length > start) {
                throw new IOException("simulated transport failure");
            }
            return delegate.readRange(offset, length);
        }

        @Override
        public void open() throws IOException {
            delegate.open();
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

    /// Corrupts the header of page `page` of `column`'s chunk in row group 0 of `file`, which has a page index.
    private static void corruptPageHeader(byte[] file, int column, int page) throws Exception {
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(ByteBuffer.wrap(file)))) {
            long offset = reader.getRowGroupIndexes(0, 0).getOffsetIndex(column).pageLocations().get(page).offset();
            file[Math.toIntExact(offset) + 1] ^= (byte) 0xFF;
        }
    }

    /// `file`, whose columns `a` and `b` keep their page index where `a` and `b` are set.
    private static ByteBuffer withIndexes(byte[] file, boolean a, boolean b) throws Exception {
        return ByteBuffer.wrap(FooterRewriter.rewrite(file, metaData -> withRowGroups(metaData,
                metaData.rowGroups().stream()
                        .map(rowGroup -> new RowGroup(List.of(indexed(rowGroup.columns().get(0), a),
                                indexed(rowGroup.columns().get(1), b)), rowGroup.totalByteSize(), rowGroup.numRows()))
                        .toList())));
    }

    /// `rows` rows in row groups of 100 and pages of 10, where only column `b` keeps its page index and
    /// column `a` declares 50 values in row group 0.
    private static ByteBuffer withShortFirstChunk(int rows) throws Exception {
        return ByteBuffer.wrap(FooterRewriter.rewrite(withIndexes(pagedFile(rows), false, true).array(),
                metaData -> {
                    List<RowGroup> rowGroups = new ArrayList<>(metaData.rowGroups());
                    RowGroup first = rowGroups.getFirst();
                    rowGroups.set(0, new RowGroup(List.of(declaringValues(first.columns().get(0), 50), first.columns().get(1)),
                            first.totalByteSize(), first.numRows()));
                    return withRowGroups(metaData, rowGroups);
                }));
    }

    private static FileMetaData withRowGroups(FileMetaData metaData, List<RowGroup> rowGroups) {
        return new FileMetaData(metaData.version(), metaData.schema(), metaData.numRows(), rowGroups,
                metaData.keyValueMetadata(), metaData.createdBy(), metaData.columnOrders());
    }

    /// `chunk`, without its page index, declaring `values` values.
    private static ColumnChunk declaringValues(ColumnChunk chunk, long values) {
        ColumnMetaData m = chunk.metaData();
        return new ColumnChunk(new ColumnMetaData(m.type(), m.encodings(), m.pathInSchema(), m.codec(), values,
                m.totalUncompressedSize(), m.totalCompressedSize(), m.keyValueMetadata(), m.dataPageOffset(),
                m.dictionaryPageOffset(), m.statistics(), m.geospatialStatistics(), m.bloomFilterOffset(),
                m.bloomFilterLength(), m.encodingStats(), m.sizeStatistics()), null, null, null, null, chunk.filePath());
    }

    /// `chunk`, without its page index unless `keepsIndex`.
    private static ColumnChunk indexed(ColumnChunk chunk, boolean keepsIndex) {
        return keepsIndex ? chunk : new ColumnChunk(chunk.metaData(), null, null, null, null, chunk.filePath());
    }

    /// `rows` rows of two required `INT64` columns, in row groups of [#ROWS_PER_ROW_GROUP].
    private static byte[] file(int rows) throws Exception {
        return write(rows, WriterConfig.builder().rowGroupTargetRows(ROWS_PER_ROW_GROUP));
    }

    /// `rows` rows of two required `INT64` columns, in row groups of [#ROWS_PER_ROW_GROUP] and
    /// pages of 10 rows.
    private static byte[] pagedFile(int rows) throws Exception {
        return write(rows, WriterConfig.builder().rowGroupTargetRows(ROWS_PER_ROW_GROUP).pageTargetRows(10));
    }

    /// Row groups of `rows` rows each of two required `INT64` columns, or of [#REPEATED_SCHEMA]
    /// where `repeated`, numbered from 0 across them, in pages of 50 rows.
    private static byte[] rowGroups(boolean repeated, int... rows) throws Exception {
        InMemoryOutputFile out = OutputFile.inMemory();
        try (ParquetFileWriter writer = ParquetFileWriter.create(out, repeated ? REPEATED_SCHEMA : SCHEMA,
                WriterConfig.builder().pageTargetRows(50).build())) {
            long first = 0;
            for (int count : rows) {
                long[] values = new long[count];
                int[] offsets = new int[count + 1];
                for (int i = 0; i < count; i++) {
                    values[i] = first + i;
                    offsets[i + 1] = i + 1;
                }
                writer.columnWriter().writeBatch(batch -> (repeated
                        ? batch.list("a", offsets).longs("a.list.element", values)
                        : batch.longs("a", values)).longs("b", values));
                writer.endRowGroup();
                first += count;
            }
        }
        return InMemoryFiles.toByteArray(out);
    }

    /// `rows` rows of [#REPEATED_SCHEMA], in row groups of [#ROWS_PER_ROW_GROUP], in pages of 10
    /// rows where `paged`.
    private static byte[] repeatedFile(int rows, boolean paged) throws Exception {
        WriterConfig.Builder config = WriterConfig.builder().rowGroupTargetRows(ROWS_PER_ROW_GROUP);
        long[] values = new long[rows];
        int[] offsets = new int[rows + 1];
        for (int i = 0; i < values.length; i++) {
            values[i] = i;
            offsets[i + 1] = i + 1;
        }
        InMemoryOutputFile out = OutputFile.inMemory();
        try (ParquetFileWriter writer = ParquetFileWriter.create(out, REPEATED_SCHEMA,
                (paged ? config.pageTargetRows(10) : config).build())) {
            writer.columnWriter().writeBatch(batch -> batch.list("a", offsets).longs("a.list.element", values)
                    .longs("b", values));
        }
        return InMemoryFiles.toByteArray(out);
    }

    private static byte[] write(int rows, WriterConfig.Builder config) throws Exception {
        long[] values = new long[rows];
        for (int i = 0; i < values.length; i++) {
            values[i] = i;
        }
        InMemoryOutputFile out = OutputFile.inMemory();
        try (ParquetFileWriter writer = ParquetFileWriter.create(out, SCHEMA, config.build())) {
            writer.columnWriter().writeBatch(batch -> batch.longs("a", values).longs("b", values));
        }
        return InMemoryFiles.toByteArray(out);
    }
}
