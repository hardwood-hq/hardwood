/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.flink;

import java.io.File;
import java.io.IOException;
import java.math.BigDecimal;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import java.util.stream.LongStream;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.file.src.FileSourceSplit;
import org.apache.flink.connector.file.src.reader.BulkFormat;
import org.apache.flink.connector.file.src.util.CheckpointedPosition;
import org.apache.flink.connector.file.src.util.RecordAndPosition;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.RowType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import dev.hardwood.OutputFile;
import dev.hardwood.flink.StreamOnlyFileSystem.Limits;
import dev.hardwood.flink.internal.Filter;
import dev.hardwood.metadata.LogicalType;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.reader.FilterPredicate;
import dev.hardwood.schema.FileSchema;
import dev.hardwood.writer.ParquetFileWriter;
import dev.hardwood.writer.RowWriter;
import dev.hardwood.writer.StructBuilder;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class HardwoodParquetInputFormatTest {

    private static final File RESOURCES = new File("../core/src/test/resources");

    @Test
    void rejectsUnsupportedTypeAtAnyDepth() {
        RowType rowType = rowType(DataTypes.FIELD("mylist",
                DataTypes.ARRAY(DataTypes.MAP(DataTypes.STRING(), DataTypes.ROW(DataTypes.FIELD("i", DataTypes.INTERVAL(DataTypes.MONTH())))))));
        assertThatThrownBy(() -> HardwoodParquetInputFormat.builder(rowType, InternalTypeInfo.of(rowType)))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessage("Flink type INTERVAL MONTH is not supported");
    }

    @Test
    void rejectsNonPositiveBatchSize() {
        RowType rowType = rowType(DataTypes.FIELD("id", DataTypes.BIGINT()));
        assertThatThrownBy(() -> HardwoodParquetInputFormat.builder(rowType, InternalTypeInfo.of(rowType)).batchSize(0))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("batchSize must be positive: 0");
    }

    @Test
    void rejectsColumnOfAnotherType() {
        RowType rowType = rowType(DataTypes.FIELD("id", DataTypes.INT()));
        assertThatThrownBy(() -> read(rowType, "bloom_filter_multi_rg_test.parquet"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(inFile(RESOURCES.toPath().resolve("bloom_filter_multi_rg_test.parquet")) + "Column id of type INT64 cannot be read as Flink type INT");
    }

    @Test
    void readsADecimalAsAWiderOneOfItsScaleOnly(@TempDir Path dir) throws Exception {
        Path file = dir.resolve("decimal.parquet");
        write(file, FileSchema.builder("t").primitive("a", LogicalType.decimal(10, 4), RepetitionType.OPTIONAL).build(),
                row -> row.setDecimal("a", new BigDecimal("1.2345")), row -> row.setNull("a"));
        for (int precision : new int[]{ 10, 18, 20, 38 }) {
            assertThat(read(rowType(DataTypes.FIELD("a", DataTypes.DECIMAL(precision, 4))), file)).containsExactly("(1.2345)", "(null)");
        }
        assertThatThrownBy(() -> read(rowType(DataTypes.FIELD("a", DataTypes.DECIMAL(10, 2))), file))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(inFile(file) + "Column a of type INT64 (DECIMAL(10, 4)) cannot be read as Flink type DECIMAL(10, 2)");
        assertThatThrownBy(() -> read(rowType(DataTypes.FIELD("a", DataTypes.DECIMAL(9, 4))), file))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(inFile(file) + "Column a of type INT64 (DECIMAL(10, 4)) cannot be read as Flink type DECIMAL(9, 4)");
    }

    @Test
    void rejectsAnIntegerTheFlinkTypeCannotHold(@TempDir Path dir) throws Exception {
        Path file = dir.resolve("narrow.parquet");
        write(file, FileSchema.builder("t").primitive("t", PhysicalType.INT32, RepetitionType.OPTIONAL)
                .primitive("s", PhysicalType.INT32, RepetitionType.OPTIONAL).build(),
                row -> row.setInt("t", -128).setInt("s", 32_767), row -> row.setNull("t").setNull("s"),
                row -> row.setInt("t", 300).setInt("s", 32_768));
        assertThatThrownBy(() -> read(rowType(DataTypes.FIELD("t", DataTypes.TINYINT())), file))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(inFile(file) + "Value 300 of column t is out of the range of Flink type TINYINT");
        assertThatThrownBy(() -> read(rowType(DataTypes.FIELD("s", DataTypes.SMALLINT())), file))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(inFile(file) + "Value 32768 of column s is out of the range of Flink type SMALLINT");
        assertThat(read(rowType(DataTypes.FIELD("t", DataTypes.SMALLINT())), file)).containsExactly("(-128)", "(null)", "(300)");
    }

    @Test
    void rejectsANotNullFieldTheFileDoesNotHave(@TempDir Path dir) throws Exception {
        Path file = dir.resolve("absent.parquet");
        write(file, FileSchema.builder("t").struct("s", RepetitionType.OPTIONAL,
                s -> s.primitive("a", PhysicalType.INT32, RepetitionType.OPTIONAL)).build(),
                row -> row.setStruct("s", s -> s.setInt("a", 1)));
        assertThatThrownBy(() -> read(rowType(DataTypes.FIELD("absent", DataTypes.INT().notNull())), file))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(inFile(file) + "The file has no field absent, which is declared as INT NOT NULL");
        assertThatThrownBy(() -> read(rowType(DataTypes.FIELD("s", DataTypes.ROW(
                DataTypes.FIELD("a", DataTypes.INT()), DataTypes.FIELD("absent", DataTypes.INT().notNull())))), file))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(inFile(file) + "The file has no field s.absent, which is declared as INT NOT NULL");
        assertThat(read(rowType(DataTypes.FIELD("absent", DataTypes.INT())), file)).containsExactly("(null)");
    }

    @Test
    void matchesRowFieldsIgnoringCaseWhereNoNameIsExact(@TempDir Path dir) throws Exception {
        Path file = dir.resolve("case.parquet");
        write(file, FileSchema.builder("t").struct("s", RepetitionType.OPTIONAL,
                s -> s.primitive("Id", PhysicalType.INT32, RepetitionType.OPTIONAL)
                        .primitive("v", PhysicalType.INT32, RepetitionType.OPTIONAL)
                        .primitive("V", PhysicalType.INT32, RepetitionType.OPTIONAL)
                        .primitive("xy", PhysicalType.INT32, RepetitionType.OPTIONAL)
                        .primitive("XY", PhysicalType.INT32, RepetitionType.OPTIONAL)).build(),
                row -> row.setStruct("s", s -> s.setInt("Id", 1).setInt("v", 2).setInt("V", 3).setInt("xy", 4).setInt("XY", 5)));
        assertThat(read(rowType(DataTypes.FIELD("s", DataTypes.ROW(
                DataTypes.FIELD("ID", DataTypes.INT()), DataTypes.FIELD("V", DataTypes.INT())))), file)).containsExactly("((1, 3))");
        assertThat(read(rowType(DataTypes.FIELD("S", DataTypes.ROW(DataTypes.FIELD("Id", DataTypes.INT())))), file))
                .containsExactly("(null)");
        assertThatThrownBy(() -> read(rowType(DataTypes.FIELD("s", DataTypes.ROW(DataTypes.FIELD("Xy", DataTypes.INT())))), file))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(inFile(file) + "Field name 'Xy' is ambiguous: more than one field of s has it, ignoring case");
    }

    @Test
    void rejectsRepeatedFieldReadAsRow() {
        RowType rowType = rowType(DataTypes.FIELD("foo", DataTypes.ROW(DataTypes.FIELD("a", DataTypes.INT()))));
        assertThatThrownBy(() -> read(rowType, "unannotated_repeated_group_test.parquet"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(inFile(RESOURCES.toPath().resolve("unannotated_repeated_group_test.parquet")) + "Field foo is repeated and cannot be read as Flink type ROW<`a` INT>");
    }

    @Test
    void rejectsGroupReadAsPrimitive() {
        RowType rowType = rowType(DataTypes.FIELD("mylist", DataTypes.ARRAY(DataTypes.INT())));
        assertThatThrownBy(() -> read(rowType, "list_of_lists_modern_test.parquet"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(inFile(RESOURCES.toPath().resolve("list_of_lists_modern_test.parquet")) + "Field mylist.list.element is a group and cannot be read as Flink type INT");
    }

    @Test
    void restoresAfterTheCheckpointedRows() throws Exception {
        RowType rowType = rowType(DataTypes.FIELD("id", DataTypes.BIGINT()));
        FileSourceSplit split = Rows.splits(new File(RESOURCES, "bloom_filter_multi_rg_test.parquet"), 1).get(0)
                .updateWithCheckpointedPosition(new CheckpointedPosition(CheckpointedPosition.NO_OFFSET, 456));
        try (BulkFormat.Reader<RowData> reader = format(rowType).restoreReader(new Configuration(), split)) {
            BulkFormat.RecordIterator<RowData> batch = reader.readBatch();
            RecordAndPosition<RowData> first = batch.next();
            assertThat(first.getRecord().getLong(0)).isEqualTo(456L);
            assertThat(first.getRecordSkipCount()).isEqualTo(457L);
            long last = first.getRecord().getLong(0);
            long rows = 1;
            for (; batch != null; batch = reader.readBatch()) {
                for (RecordAndPosition<RowData> record = batch.next(); record != null; record = batch.next()) {
                    last = record.getRecord().getLong(0);
                    rows++;
                }
                batch.releaseBatch();
            }
            assertThat(rows).isEqualTo(1000 - 456);
            assertThat(last).isEqualTo(999L);
        }
    }

    @Test
    void returnsOnlyTheRowsOfAPushedFilter(@TempDir Path dir) throws Exception {
        Path file = dir.resolve("filters.parquet");
        FilterFixture.write(file);
        RowType rowType = rowType(DataTypes.FIELD("id", DataTypes.BIGINT()), DataTypes.FIELD("i", DataTypes.INT()));
        HardwoodParquetInputFormat format = HardwoodParquetInputFormat.builder(rowType, InternalTypeInfo.of(rowType))
                .filters(List.of(new Filter.Comparison("i", Filter.Op.GT, 50)))
                .build();
        List<String> expected = new ArrayList<>();
        for (int id = 0; id < FilterFixture.ROWS; id++) {
            if (id % 17 != 0 && id / 10 > 50) {
                expected.add("(" + id + ", " + id / 10 + ")");
            }
        }
        assertThat(Rows.read(format, rowType, Rows.splits(file.toFile(), 3))).isEqualTo(expected);
    }

    @Test
    void returnsExactlyTheRowsOfAFilterOnAColumnNotRead(@TempDir Path dir) throws Exception {
        Path file = dir.resolve("filters.parquet");
        FilterFixture.write(file);
        FilterPredicate filter = FilterPredicate.gt("i", 50);
        List<Long> expected = LongStream.range(0, FilterFixture.ROWS).filter(id -> id % 17 != 0 && id / 10 > 50).boxed().toList();

        RowType id = rowType(DataTypes.FIELD("id", DataTypes.BIGINT()));
        HardwoodParquetInputFormat format = HardwoodParquetInputFormat.builder(id, InternalTypeInfo.of(id)).filter(filter).build();
        assertThat(Rows.read(format, id, Rows.splits(file.toFile(), 3)))
                .isEqualTo(expected.stream().map(value -> "(" + value + ")").toList());

        RowType absent = rowType(DataTypes.FIELD("absent", DataTypes.INT()));
        format = HardwoodParquetInputFormat.builder(absent, InternalTypeInfo.of(absent)).filter(filter).build();
        assertThat(Rows.read(format, absent, Rows.splits(file.toFile(), 3)))
                .hasSameSizeAs(expected)
                .containsOnly("(null)");
    }

    /// Of a file with no column of the row type, only the columns the filter tests are read: here
    /// the first column could not be, as its name is also the path of another.
    @Test
    void readsOnlyTheFiltersColumnsOfAFileWithNoneOfTheRowType(@TempDir Path dir) throws Exception {
        Path file = dir.resolve("ambiguous.parquet");
        List<Consumer<StructBuilder>> values = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            int k = i;
            values.add(row -> row.setInt("a.b", k).setStruct("a", a -> a.setInt("b", k)).setInt("k", k));
        }
        write(file, FileSchema.builder("t").primitive("a.b", PhysicalType.INT32, RepetitionType.REQUIRED)
                .struct("a", RepetitionType.REQUIRED, a -> a.primitive("b", PhysicalType.INT32, RepetitionType.REQUIRED))
                .primitive("k", PhysicalType.INT32, RepetitionType.REQUIRED).build(), values);
        RowType absent = rowType(DataTypes.FIELD("absent", DataTypes.INT()));
        HardwoodParquetInputFormat format = HardwoodParquetInputFormat.builder(absent, InternalTypeInfo.of(absent))
                .filter(FilterPredicate.gt("k", 3))
                .build();
        FileSourceSplit split = Rows.splits(file.toFile(), 1).get(0);
        assertThat(skipCounts(format.createReader(new Configuration(), split))).containsExactly(5L, 6L, 7L, 8L, 9L, 10L);
        assertThat(skipCounts(format.restoreReader(new Configuration(), split.updateWithCheckpointedPosition(
                new CheckpointedPosition(CheckpointedPosition.NO_OFFSET, 7))))).containsExactly(8L, 9L, 10L);
    }

    /// The position after each row `reader` returns.
    private static List<Long> skipCounts(BulkFormat.Reader<RowData> reader) throws IOException {
        List<Long> counts = new ArrayList<>();
        try (reader) {
            for (BulkFormat.RecordIterator<RowData> batch = reader.readBatch(); batch != null; batch = reader.readBatch()) {
                for (RecordAndPosition<RowData> record = batch.next(); record != null; record = batch.next()) {
                    counts.add(record.getRecordSkipCount());
                }
                batch.releaseBatch();
            }
        }
        return counts;
    }

    @Test
    void rejectsAFilterOnAColumnTheFileDoesNotHave() {
        RowType rowType = rowType(DataTypes.FIELD("id", DataTypes.BIGINT()));
        Path file = RESOURCES.toPath().resolve("bloom_filter_multi_rg_test.parquet");
        HardwoodParquetInputFormat format = HardwoodParquetInputFormat.builder(rowType, InternalTypeInfo.of(rowType))
                .filter(FilterPredicate.eq("absent", 1))
                .build();
        assertThatThrownBy(() -> Rows.read(format, rowType, Rows.splits(file.toFile(), 1)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(inFile(file) + "Column 'absent' not found in schema");
    }

    /// A savepoint can be resumed with other filters, or by `hardwood-parquet` after `parquet`, so a
    /// position counts the split's rows whether or not the filters skipped them.
    @Test
    void countsTheRowsAFilterSkipsInPositions(@TempDir Path dir) throws Exception {
        Path file = dir.resolve("filters.parquet");
        FilterFixture.write(file);
        RowType rowType = rowType(DataTypes.FIELD("id", DataTypes.BIGINT()), DataTypes.FIELD("i", DataTypes.INT()));
        HardwoodParquetInputFormat filtered = HardwoodParquetInputFormat.builder(rowType, InternalTypeInfo.of(rowType))
                .filters(List.of(new Filter.Comparison("i", Filter.Op.GT, 50)))
                .batchSize(100)
                .build();
        for (FileSourceSplit split : Rows.splits(file.toFile(), 3)) {
            Map<Long, Long> all = positions(format(rowType).createReader(new Configuration(), split));
            Map<Long, Long> kept = positions(filtered.createReader(new Configuration(), split));
            Map<Long, Long> expected = new LinkedHashMap<>(all);
            expected.keySet().removeIf(id -> id % 17 == 0 || id / 10 <= 50);
            assertThat(kept).containsExactlyEntriesOf(expected);

            for (long position : new long[]{ 0, 1, 99, 100, 101, all.size() / 2, all.size() }) {
                Map<Long, Long> remaining = new LinkedHashMap<>(expected);
                remaining.values().removeIf(p -> p <= position);
                assertThat(positions(filtered.restoreReader(new Configuration(), split.updateWithCheckpointedPosition(
                        new CheckpointedPosition(CheckpointedPosition.NO_OFFSET, position)))))
                        .as("restored at %d of split %s", position, split.splitId())
                        .containsExactlyEntriesOf(remaining);
            }
        }
    }

    /// Flink waits for a free stream where the open streams of a file system are limited, which the
    /// splits read at the same time share: a split holding a stream it does not read from would keep
    /// the others, and its own further ranges, waiting.
    @Test
    void readsSplitsInTurnsUnderALimitOfOneOpenStream() throws Exception {
        String fixture = "bloom_filter_multi_rg_test.parquet";
        RowType rowType = rowType(DataTypes.FIELD("id", DataTypes.BIGINT()));
        FileSourceSplit local = Rows.splits(new File(RESOURCES, fixture), 1).get(0);
        FileSourceSplit split = new FileSourceSplit(local.splitId(), StreamOnlyFileSystem.of(local.path(), new Limits(0, 0, 1, 10_000, 0)),
                local.offset(), local.length(), local.fileModificationTime(), local.fileSize());
        int expected = read(rowType, fixture).size();
        try (BulkFormat.Reader<RowData> first = format(rowType).createReader(new Configuration(), split);
                BulkFormat.Reader<RowData> second = format(rowType).createReader(new Configuration(), split)) {
            int firstRows = 0;
            int secondRows = 0;
            for (int read = -1; read != 0;) {
                int ofFirst = rowsOfNextBatch(first);
                int ofSecond = rowsOfNextBatch(second);
                firstRows += ofFirst;
                secondRows += ofSecond;
                read = ofFirst + ofSecond;
            }
            assertThat(firstRows).isEqualTo(expected);
            assertThat(secondRows).isEqualTo(expected);
        }
    }

    private static int rowsOfNextBatch(BulkFormat.Reader<RowData> reader) throws IOException {
        BulkFormat.RecordIterator<RowData> batch = reader.readBatch();
        if (batch == null) {
            return 0;
        }
        int rows = 0;
        while (batch.next() != null) {
            rows++;
        }
        batch.releaseBatch();
        return rows;
    }

    /// The position after each row `reader` returns, by the row's first field.
    private static Map<Long, Long> positions(BulkFormat.Reader<RowData> reader) throws IOException {
        Map<Long, Long> positions = new LinkedHashMap<>();
        try (reader) {
            for (BulkFormat.RecordIterator<RowData> batch = reader.readBatch(); batch != null; batch = reader.readBatch()) {
                for (RecordAndPosition<RowData> record = batch.next(); record != null; record = batch.next()) {
                    positions.put(record.getRecord().getLong(0), record.getRecordSkipCount());
                }
                batch.releaseBatch();
            }
        }
        return positions;
    }

    @Test
    void readsUnderALongInList(@TempDir Path dir) throws Exception {
        Path file = dir.resolve("filters.parquet");
        FilterFixture.write(file);
        RowType rowType = rowType(DataTypes.FIELD("id", DataTypes.BIGINT()));
        List<Filter> equalities = new ArrayList<>();
        for (long value = 0; value < 6_000; value += 3) {
            equalities.add(new Filter.Comparison("id", Filter.Op.EQ, value));
        }
        HardwoodParquetInputFormat format = HardwoodParquetInputFormat.builder(rowType, InternalTypeInfo.of(rowType))
                .filters(List.of(new Filter.Or(equalities)))
                .build();
        List<String> expected = new ArrayList<>(read(rowType, file));
        expected.removeIf(row -> Long.parseLong(row.substring(1, row.length() - 1)) % 3 != 0);
        assertThat(Rows.read(format, rowType, Rows.splits(file.toFile(), 1))).isNotEmpty().isEqualTo(expected);
    }

    /// What a message about `file` starts with.
    private static String inFile(Path file) {
        return "[" + Rows.splits(file.toFile(), 1).get(0).path() + "] ";
    }

    @SafeVarargs
    private static void write(Path file, FileSchema schema, Consumer<StructBuilder>... values) throws IOException {
        write(file, schema, List.of(values));
    }

    private static void write(Path file, FileSchema schema, List<Consumer<StructBuilder>> values) throws IOException {
        try (ParquetFileWriter writer = ParquetFileWriter.create(OutputFile.of(file), schema)) {
            RowWriter rows = writer.rowWriter();
            for (Consumer<StructBuilder> value : values) {
                rows.writeRow(value);
            }
        }
    }

    private static List<String> read(RowType rowType, String fixture) throws Exception {
        return read(rowType, RESOURCES.toPath().resolve(fixture));
    }

    private static List<String> read(RowType rowType, Path file) throws Exception {
        return Rows.read(format(rowType), rowType, Rows.splits(file.toFile(), 1));
    }

    private static HardwoodParquetInputFormat format(RowType rowType) {
        return HardwoodParquetInputFormat.builder(rowType, InternalTypeInfo.of(rowType)).build();
    }

    private static RowType rowType(DataTypes.Field... fields) {
        return (RowType) DataTypes.ROW(fields).getLogicalType();
    }
}
