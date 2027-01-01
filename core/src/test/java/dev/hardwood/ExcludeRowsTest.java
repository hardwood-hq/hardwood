/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.function.IntPredicate;
import java.util.stream.IntStream;
import java.util.stream.LongStream;

import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import dev.hardwood.internal.io.CountingInputFile;
import dev.hardwood.internal.reader.engine.PreparedRead;
import dev.hardwood.internal.schema.ProjectedSchema;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.metadata.RowGroup;
import dev.hardwood.reader.ColumnReader;
import dev.hardwood.reader.ColumnReaders;
import dev.hardwood.reader.FilterPredicate;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.reader.RowGroupPredicate;
import dev.hardwood.reader.RowIndexSet;
import dev.hardwood.reader.RowReader;
import dev.hardwood.schema.ColumnProjection;
import dev.hardwood.schema.FileSchema;
import dev.hardwood.writer.ColumnEncoding;
import dev.hardwood.writer.Compression;
import dev.hardwood.writer.ParquetFileWriter;
import dev.hardwood.writer.WriterConfig;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/// Reads that leave out rows by their index in the file, through each reader.
///
/// The file holds row groups of 7000 rows in pages of 3000, with a column of each kind a batch holds,
/// some with nulls, and a list. Every value follows from its row and its column
/// ([#value]), so what a read must return is known without another read.
class ExcludeRowsTest {

    private static final int ROWS = 20_000;
    private static final List<String> FLAT =
            List.of("row", "bool", "int", "long", "float", "double", "string");

    /// Written with dictionaries where the writer picks them, and plain.
    private static ByteBuffer encoded;
    private static ByteBuffer plain;

    @BeforeAll
    static void write() throws IOException {
        encoded = write(ColumnEncoding.AUTO);
        plain = write(ColumnEncoding.PLAIN);
    }

    private static ByteBuffer write(ColumnEncoding encoding) throws IOException {
        FileSchema schema = FileSchema.builder("schema")
                .primitive("row", PhysicalType.INT64, RepetitionType.REQUIRED)
                .primitive("bool", PhysicalType.BOOLEAN, RepetitionType.OPTIONAL)
                .primitive("int", PhysicalType.INT32, RepetitionType.OPTIONAL)
                .primitive("long", PhysicalType.INT64, RepetitionType.REQUIRED)
                .primitive("float", PhysicalType.FLOAT, RepetitionType.OPTIONAL)
                .primitive("double", PhysicalType.DOUBLE, RepetitionType.REQUIRED)
                .primitive("string", PhysicalType.BYTE_ARRAY, RepetitionType.OPTIONAL)
                .list("list", RepetitionType.REQUIRED, el -> el.primitive(PhysicalType.INT64, RepetitionType.REQUIRED))
                .build();
        long[] row = new long[ROWS];
        boolean[] bools = new boolean[ROWS];
        int[] ints = new int[ROWS];
        long[] longs = new long[ROWS];
        float[] floats = new float[ROWS];
        double[] doubles = new double[ROWS];
        byte[][] strings = new byte[ROWS][];
        boolean[] boolNulls = new boolean[ROWS];
        boolean[] intNulls = new boolean[ROWS];
        boolean[] floatNulls = new boolean[ROWS];
        boolean[] stringNulls = new boolean[ROWS];
        int[] offsets = new int[ROWS + 1];
        for (int i = 0; i < ROWS; i++) {
            row[i] = i;
            boolNulls[i] = value("bool", i) == null;
            bools[i] = !boolNulls[i] && (boolean) value("bool", i);
            intNulls[i] = value("int", i) == null;
            ints[i] = intNulls[i] ? 0 : (int) value("int", i);
            longs[i] = (long) value("long", i);
            floatNulls[i] = value("float", i) == null;
            floats[i] = floatNulls[i] ? 0 : (float) value("float", i);
            doubles[i] = (double) value("double", i);
            stringNulls[i] = value("string", i) == null;
            strings[i] = stringNulls[i] ? new byte[0]
                    : ((String) value("string", i)).getBytes(StandardCharsets.UTF_8);
            offsets[i + 1] = offsets[i] + list(i).size();
        }
        long[] elements = IntStream.range(0, ROWS).boxed().flatMap(i -> list(i).stream())
                .mapToLong(Long::longValue).toArray();
        WriterConfig config = WriterConfig.builder().defaultEncoding(encoding)
                .rowGroupTargetRows(7_000).pageTargetRows(3_000).build();
        InMemoryOutputFile out = OutputFile.inMemory();
        try (ParquetFileWriter writer = ParquetFileWriter.create(out, schema, config)) {
            writer.columnWriter().writeBatch(batch -> batch.longs("row", row).booleans("bool", bools, boolNulls)
                    .ints("int", ints, intNulls).longs("long", longs).floats("float", floats, floatNulls)
                    .doubles("double", doubles).bytes("string", strings, stringNulls)
                    .list("list", offsets).longs("list.list.element", elements));
        }
        return out.buffer();
    }

    private static Object value(String column, int row) {
        return switch (column) {
            case "row" -> (long) row;
            case "bool" -> row % 7 == 3 ? null : (Object) (row % 3 == 0);
            case "int" -> row % 11 < 3 ? null : (Object) (row % 50);
            case "long" -> row * 1_000_003L;
            case "float" -> row % 5 == 0 ? null : (Object) (row % 100 / 4f);
            case "double" -> row % 300 / 8.0;
            case "string" -> row % 13 == 0 ? null : "s" + row % 200;
            default -> throw new IllegalArgumentException(column);
        };
    }

    private static List<Long> list(int row) {
        return LongStream.range(0, row % 4).map(i -> row * 10L + i).boxed().toList();
    }

    /// The rows a read leaves out.
    enum Excluded {
        NONE(row -> false),
        ALL(row -> true),
        FIRST(row -> row == 0),
        LAST(row -> row == ROWS - 1),
        EVERY_20TH(row -> row % 20 == 0),
        ALL_BUT_EVERY_20TH(row -> row % 20 != 0),
        EVERY_OTHER(row -> row % 2 == 1),
        /// gaps of each length around the one up to which a decode reads across a gap
        GAPS_OF_GROWING_LENGTH(row -> row % 40 < row / 40 % 24),
        /// whole pages, and a row group's end and the next one's start
        LONG_RUNS(row -> row >= 1_000 && row < 6_100 || row >= 6_900 && row < 7_200),
        A_ROW_GROUP(row -> row >= 7_000 && row < 14_000),
        /// a third of the rows, without a pattern
        SCATTERED(row -> (row * 0x9E3779B9 >>> 16) % 3 == 0);

        private final IntPredicate rows;

        Excluded(IntPredicate rows) {
            this.rows = rows;
        }
    }

    private static RowIndexSet set(IntPredicate rows) {
        return (from, to, action) -> LongStream.range(from, to)
                .filter(row -> rows.test(Math.toIntExact(row))).forEach(action);
    }

    @ParameterizedTest
    @EnumSource(Excluded.class)
    void anUnfilteredReadLeavesRowsOut(Excluded excluded) throws IOException {
        assertRead(excluded, null, row -> true);
    }

    @ParameterizedTest
    @EnumSource(Excluded.class)
    void aFilterSelectsAmongTheRowsLeft(Excluded excluded) throws IOException {
        // the first drops pages and rows within one, the second rows all over the file
        assertRead(excluded, FilterPredicate.and(FilterPredicate.gtEq("row", 2_900L), FilterPredicate.lt("row", 14_500L)),
                row -> row >= 2_900 && row < 14_500);
        assertRead(excluded, FilterPredicate.lt("int", 20), row -> row % 11 >= 3 && row % 50 < 20);
    }

    /// Statistics prove that every row of the second row group matches, which is then not filtered.
    @Test
    void rowsAreLeftOutOfARowGroupThatMatchesAsAWhole() throws IOException {
        assertRead(Excluded.EVERY_20TH, FilterPredicate.gtEq("row", 7_000L), row -> row >= 7_000);
    }

    @Test
    void indexesCountFromTheFilesFirstRowUnderAByteRange() throws IOException {
        IntPredicate excluded = row -> row % 3 == 0;
        try (ParquetFileReader reader = open(encoded)) {
            long cut = reader.getFileMetaData().rowGroups().get(1).columns().get(0).metaData().dataPageOffset();
            try (RowReader rows = reader.buildRowReader().filter(RowGroupPredicate.byteRange(cut, Long.MAX_VALUE))
                    .excludeRows(set(excluded)).build()) {
                List<Long> read = new ArrayList<>();
                while (rows.hasNext()) {
                    rows.next();
                    read.add(rows.getLong("row"));
                }
                assertThat(read).isEqualTo(LongStream.range(7_000, ROWS).filter(row -> row % 3 != 0).boxed().toList());
            }
        }
    }

    /// A file without an OffsetIndex, whose pages are found by scanning it.
    @ParameterizedTest
    @ValueSource(strings = { "v1", "v2" })
    void rowsAreLeftOutOfAScannedFile(String pageVersion) throws IOException {
        Path path = Path.of("src/test/resources/inline_null_pages_" + pageVersion + ".parquet");
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(path));
             ColumnReader id = reader.buildColumnReader("id").rowIndexes()
                     .excludeRows(set(row -> row % 20 == 0 || row >= 100 && row < 450)).build()) {
            List<Long> read = new ArrayList<>();
            while (id.nextBatch()) {
                LongStream.of(id.getRowIndexes()).forEach(read::add);
            }
            assertThat(read).isEqualTo(LongStream.range(0, 1_000)
                    .filter(row -> row % 20 != 0 && (row < 100 || row >= 450)).boxed().toList());
        }
    }

    @Test
    void aRepeatedColumnNeedsAnOffsetIndex() throws IOException {
        Path path = Path.of("src/test/resources/nested_v1_no_index.parquet");
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(path))) {
            assertThatThrownBy(() -> reader.buildRowReader().excludeRows(set(row -> row == 1)).build())
                    .isInstanceOf(UnsupportedOperationException.class)
                    .hasMessage("[nested_v1_no_index.parquet] excludeRows needs an offset index for every repeated "
                            + "column it reads");
        }
    }

    /// A row group without rows is not read, so it needs no index.
    @Test
    void aRowGroupWithoutRowsNeedsNoOffsetIndex() throws IOException {
        Path path = Path.of("src/test/resources/nested_v1_no_index.parquet");
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(path))) {
            FileSchema schema = reader.getFileSchema();
            ProjectedSchema all = ProjectedSchema.create(schema, ColumnProjection.all());
            RowGroup withoutIndex = reader.getFileMetaData().rowGroups().getFirst();
            RowGroup empty = new RowGroup(withoutIndex.columns(), withoutIndex.totalByteSize(), 0);
            assertThat(PreparedRead.takesMasks(schema, all, List.of(withoutIndex))).isFalse();
            assertThat(PreparedRead.takesMasks(schema, all, List.of(empty))).isTrue();
        }
    }

    /// The pages of 400,000 of 600,000 plain longs, 3.2 of 4.8 million bytes, are not fetched.
    @Test
    void pagesWithoutARowLeftAreNotFetched() throws IOException {
        FileSchema schema = FileSchema.builder("schema")
                .primitive("row", PhysicalType.INT64, RepetitionType.REQUIRED).build();
        WriterConfig config = WriterConfig.builder().defaultEncoding(ColumnEncoding.PLAIN)
                .compression(Compression.uncompressed()).pageTargetRows(10_000).build();
        InMemoryOutputFile out = OutputFile.inMemory();
        try (ParquetFileWriter writer = ParquetFileWriter.create(out, schema, config)) {
            writer.columnWriter().writeBatch(batch -> batch.longs("row", LongStream.range(0, 600_000).toArray()));
        }
        CountingInputFile counting = new CountingInputFile(out.buffer());
        long rows = 0;
        try (ParquetFileReader reader = ParquetFileReader.open(counting);
             ColumnReader row = reader.buildColumnReader("row")
                     .excludeRows(set(r -> r >= 100_000 && r < 500_000)).build()) {
            while (row.nextBatch()) {
                rows += row.getRecordCount();
            }
        }
        assertThat(rows).isEqualTo(200_000);
        assertThat(counting.bytesRead()).isLessThan(2_000_000);
    }

    @Test
    void whatCountsRowsIsRefused() throws IOException {
        String message = "excludeRows is not yet supported with head, skip or tail";
        RowIndexSet none = set(row -> false);
        try (ParquetFileReader reader = open(encoded)) {
            assertRefused(() -> reader.buildRowReader().excludeRows(none).head(1).build(), message);
            assertRefused(() -> reader.buildRowReader().excludeRows(none).skip(1).build(), message);
            assertRefused(() -> reader.buildRowReader().excludeRows(none).tail(1).build(), message);
            assertRefused(() -> reader.buildColumnReader("row").excludeRows(none).head(1).build(), message);
            assertRefused(() -> reader.buildColumnReader("row").excludeRows(none).skip(1).build(), message);
            assertRefused(() -> reader.buildColumnReaders(ColumnProjection.all()).excludeRows(none).head(1).build(),
                    message);
            assertRefused(() -> reader.buildColumnReaders(ColumnProjection.all()).excludeRows(none).skip(1).build(),
                    message);
        }
    }

    @Test
    void severalFilesAreRefused() throws IOException {
        try (ParquetFileReader reader = ParquetFileReader.openAll(
                List.of(InputFile.of(encoded.duplicate()), InputFile.of(plain.duplicate())))) {
            assertRefused(() -> reader.buildRowReader().excludeRows(set(row -> false)).build(),
                    "excludeRows is single-file only: a row index names a row of one file");
        }
    }

    private static void assertRefused(ThrowingCallable build, String message) {
        assertThatThrownBy(build).isInstanceOf(UnsupportedOperationException.class).hasMessage(message);
    }

    @Test
    void noSetIsRejected() throws IOException {
        try (ParquetFileReader reader = open(encoded)) {
            assertThatThrownBy(() -> reader.buildRowReader().excludeRows(null))
                    .isInstanceOf(NullPointerException.class).hasMessage("excluded must not be null");
        }
    }

    @Test
    void aFailureOfTheSetIsNotOneOfTheFile() throws IOException {
        assertFails((from, to, action) -> {
            action.accept(from + 5);
            action.accept(from + 5);
        }, IllegalArgumentException.class,
                "[<memory>: row group 0] The set of excluded rows passed index 5 out of order or outside [0, 7000)");
        assertFails((from, to, action) -> {
            throw new IllegalStateException("closed");
        }, IllegalStateException.class, "[<memory>: row group 0] closed");
    }

    private static void assertFails(RowIndexSet excluded, Class<? extends Exception> type, String message)
            throws IOException {
        try (ParquetFileReader reader = open(encoded)) {
            assertThatThrownBy(() -> {
                try (RowReader rows = reader.buildRowReader().excludeRows(excluded).build()) {
                    rows.hasNext();
                }
            }).isExactlyInstanceOf(type).hasMessage(message);
        }
    }

    private static ParquetFileReader open(ByteBuffer file) throws IOException {
        return ParquetFileReader.open(InputFile.of(file.duplicate()));
    }

    private static void assertRead(Excluded excluded, FilterPredicate filter, IntPredicate matches) throws IOException {
        int[] expected = IntStream.range(0, ROWS).filter(matches.and(excluded.rows.negate())).toArray();
        for (ByteBuffer file : List.of(encoded, plain)) {
            try (ParquetFileReader reader = open(file)) {
                assertRows(reader, excluded, filter, expected);
                assertColumns(reader, excluded, filter, expected);
                try (ColumnReader column = reader.buildColumnReader("int").filter(filter)
                        .excludeRows(set(excluded.rows)).build()) {
                    List<Object> read = new ArrayList<>();
                    while (column.nextBatch()) {
                        addValues(column, "int", read);
                    }
                    assertThat(read).as("column reader").isEqualTo(values("int", expected));
                }
            }
        }
    }

    private static void assertRows(ParquetFileReader reader, Excluded excluded, FilterPredicate filter, int[] expected)
            throws IOException {
        try (RowReader rows = reader.buildRowReader().filter(filter).excludeRows(set(excluded.rows)).rowIndexes()
                .build()) {
            for (int row : expected) {
                assertThat(rows.hasNext()).isTrue();
                rows.next();
                assertThat(rows.getRowIndex()).isEqualTo(row);
                assertThat(rows.getLong("row")).isEqualTo(row);
                assertThat(rows.isNull("int") ? null : (Object) rows.getInt("int")).isEqualTo(value("int", row));
                assertThat(rows.isNull("string") ? null : new String(rows.getBinary("string"), StandardCharsets.UTF_8))
                        .isEqualTo(value("string", row));
                assertThat(rows.getList("list").values()).isEqualTo(list(row));
            }
            assertThat(rows.hasNext()).isFalse();
        }
    }

    private static void assertColumns(ParquetFileReader reader, Excluded excluded, FilterPredicate filter,
                                      int[] expected) throws IOException {
        List<List<Object>> read = new ArrayList<>();
        FLAT.forEach(column -> read.add(new ArrayList<>()));
        List<Long> elements = new ArrayList<>();
        List<Long> indexes = new ArrayList<>();
        try (ColumnReaders columns = reader.buildColumnReaders(ColumnProjection.all()).filter(filter)
                .excludeRows(set(excluded.rows)).rowIndexes().batchSize(1_500).build()) {
            while (columns.nextBatch()) {
                LongStream.of(columns.getRowIndexes()).forEach(indexes::add);
                for (int c = 0; c < FLAT.size(); c++) {
                    addValues(columns.getColumnReader(FLAT.get(c)), FLAT.get(c), read.get(c));
                }
                LongStream.of(columns.getColumnReader("list.list.element").getLongs()).forEach(elements::add);
            }
        }
        assertThat(indexes).as("row indexes").isEqualTo(IntStream.of(expected).asLongStream().boxed().toList());
        for (int c = 0; c < FLAT.size(); c++) {
            assertThat(read.get(c)).as(FLAT.get(c)).isEqualTo(values(FLAT.get(c), expected));
        }
        assertThat(elements).as("list").isEqualTo(
                IntStream.of(expected).boxed().flatMap(row -> list(row).stream()).toList());
    }

    private static List<Object> values(String column, int[] rows) {
        List<Object> values = new ArrayList<>();
        for (int row : rows) {
            values.add(value(column, row));
        }
        return values;
    }

    private static void addValues(ColumnReader reader, String column, List<Object> values) {
        Validity validity = reader.getLeafValidity();
        for (int i = 0; i < reader.getRecordCount(); i++) {
            values.add(validity.isNull(i) ? null : switch (column) {
                case "row", "long" -> (Object) reader.getLongs()[i];
                case "bool" -> reader.getBooleans()[i];
                case "int" -> reader.getInts()[i];
                case "float" -> reader.getFloats()[i];
                case "double" -> reader.getDoubles()[i];
                case "string" -> new String(reader.getBinaries()[i], StandardCharsets.UTF_8);
                default -> throw new IllegalArgumentException(column);
            });
        }
    }
}
