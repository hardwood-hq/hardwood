/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;
import java.util.function.UnaryOperator;
import java.util.stream.LongStream;
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import dev.hardwood.internal.io.CountingInputFile;
import dev.hardwood.internal.reader.fetch.IoBudget;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.reader.ColumnReader;
import dev.hardwood.reader.ColumnReaders;
import dev.hardwood.reader.FilterPredicate;
import dev.hardwood.reader.LayerKind;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.reader.ParquetFileReader.ColumnReadersBuilder;
import dev.hardwood.reader.RowReader;
import dev.hardwood.schema.ColumnProjection;
import dev.hardwood.schema.FileSchema;
import dev.hardwood.writer.ParquetFileWriter;
import dev.hardwood.writer.RowWriter;
import dev.hardwood.writer.WriterConfig;

import static org.assertj.core.api.Assertions.assertThat;

/// `head` and `skip` on the column readers: that an unfiltered skip fetches no data page before
/// it, and that they count records on repeated columns, where the mask-capability gate is open
/// and where it is closed. The semantics over flat columns are checked against DuckDB in
/// [DifferentialColumnReadTest].
class ColumnReaderRowSelectionTest {

    private static final Path RES = Paths.get("src/test/resources");
    /// One row group of 10000 rows in pages of 1024, with a page index; `id` is the row.
    private static final Path ONE_ROW_GROUP = RES.resolve("column_index_pushdown.parquet");
    /// Twelve row groups of 400 rows in pages of 100, with a page index; row `i` holds
    /// `c01 = 20 * i + 1`.
    private static final Path ROW_GROUPS = RES.resolve("page_index_windows.parquet");
    /// One row group of 2000 rows, a list column in v1 pages and no page index, which closes the
    /// mask-capability gate; `narrow` is the row, and each row's first tag names it.
    private static final Path NESTED_V1 = RES.resolve("nested_v1_no_index.parquet");
    /// Two row groups of 250 rows, a dictionary-encoded list column in v2 pages and no page
    /// index, which closes the gate; `narrow` is the row, and each row's first tag names it.
    private static final Path NESTED_ROW_GROUPS = RES.resolve("nested_dict_v2.parquet");

    @Test
    void skipAndHeadInsideOneRowGroupFetchOnlyThePagesTheyOverlap() throws Exception {
        CountingInputFile file = counting(ONE_ROW_GROUP);
        List<Long> ids;
        try (ParquetFileReader reader = ParquetFileReader.open(file)) {
            ids = longs(reader.buildColumnReader("id").skip(1500).head(3000).build());
        }
        assertThat(ids).containsExactlyElementsOf(range(1500, 4500));
        IoBudget.of(ONE_ROW_GROUP, List.of("id"), 1500, 4500).assertWithin(file);
    }

    @Test
    void skipAndHeadAcrossRowGroupsFetchOnlyThePagesTheyOverlap() throws Exception {
        CountingInputFile file = counting(ROW_GROUPS);
        List<Long> rows = new ArrayList<>();
        try (ParquetFileReader reader = ParquetFileReader.open(file)) {
            for (long c01 : longs(reader.buildColumnReader("c01").skip(450).head(800).build())) {
                rows.add((c01 - 1) / 20);
            }
        }
        assertThat(rows).containsExactlyElementsOf(range(450, 1250));
        IoBudget.of(ROW_GROUPS, List.of("c01"), 450, 1250).assertWithin(file);
    }

    @ParameterizedTest
    @CsvSource({
            "0, 400, 400",
            "400, 400, 800",
            "799, 2, 801",
            "451, 349, 800",
            "451, 350, 801",
            "4799, 5, 4800",
            "4800, 1, 4800",
            "4801, 1, 4800",
            "401, 9223372036854775807, 4800"
    })
    void rowAndColumnReadersAgreeAtWindowBoundaries(int skip, long head, int end) throws Exception {
        List<Long> expected = LongStream.range(skip, end).map(i -> 20 * i + 1).boxed().toList();
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(ROW_GROUPS))) {
            assertThat(longs(reader.buildColumnReader("c01").skip(skip).head(head).build()))
                    .containsExactlyElementsOf(expected);
            List<Long> actual = new ArrayList<>();
            try (RowReader rows = reader.buildRowReader().projection(ColumnProjection.columns("c01"))
                    .skip(skip).head(head).build()) {
                while (rows.hasNext()) {
                    rows.next();
                    actual.add(rows.getLong("c01"));
                }
            }
            assertThat(actual).containsExactlyElementsOf(expected);
        }
    }

    static Stream<Arguments> nestedWithoutOffsetIndex() {
        return Stream.of(
                Arguments.of("head", NESTED_V1,
                        (UnaryOperator<ColumnReadersBuilder>) b -> b.head(700), range(0, 700)),
                Arguments.of("skip", NESTED_V1,
                        (UnaryOperator<ColumnReadersBuilder>) b -> b.skip(1700), range(1700, 2000)),
                Arguments.of("skip + head", NESTED_V1,
                        (UnaryOperator<ColumnReadersBuilder>) b -> b.skip(300).head(100), range(300, 400)),
                Arguments.of("filter + skip + head", NESTED_V1,
                        (UnaryOperator<ColumnReadersBuilder>) b -> b.filter(FilterPredicate.lt("narrow", 1000))
                                .skip(10).head(5), range(10, 15)),
                Arguments.of("skip + head across row groups", NESTED_ROW_GROUPS,
                        (UnaryOperator<ColumnReadersBuilder>) b -> b.skip(100).head(300), range(100, 400)),
                // statistics prune row group 0
                Arguments.of("filter pruning a row group + skip", NESTED_ROW_GROUPS,
                        (UnaryOperator<ColumnReadersBuilder>) b -> b.filter(FilterPredicate.gtEq("narrow", 300))
                                .skip(50), range(350, 500)));
    }

    /// A nested column without an OffsetIndex closes the mask-capability gate: the rows before the
    /// skip are decoded and dropped by the scan.
    @ParameterizedTest(name = "{0}")
    @MethodSource("nestedWithoutOffsetIndex")
    void nestedColumnWithoutOffsetIndex(String name, Path file, UnaryOperator<ColumnReadersBuilder> controls,
                                        List<Long> expected) throws Exception {
        List<Long> rows = new ArrayList<>();
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(file));
             ColumnReaders columns = controls.apply(reader.buildColumnReaders(
                     ColumnProjection.columns("narrow", "tags.list.element"))).build()) {
            while (columns.nextBatch()) {
                int[] narrow = columns.getColumnReader("narrow").getInts();
                ColumnReader tags = columns.getColumnReader("tags.list.element");
                String[] tagValues = tags.getStrings();
                assertThat(tags.getValueCount()).isEqualTo(2 * columns.getRecordCount());
                for (int i = 0; i < columns.getRecordCount(); i++) {
                    assertThat(tagValues[2 * i]).isEqualTo(String.format("row=%05d", narrow[i]));
                    rows.add((long) narrow[i]);
                }
            }
        }
        assertThat(rows).containsExactlyElementsOf(expected);
    }

    static Stream<Arguments> nestedWithOffsetIndex() {
        return Stream.of(
                Arguments.of("head", (UnaryOperator<ColumnReadersBuilder>) b -> b.head(877), 0, 877),
                Arguments.of("skip + head inside a row group",
                        (UnaryOperator<ColumnReadersBuilder>) b -> b.skip(123).head(754), 123, 877),
                Arguments.of("skip + head across row groups",
                        (UnaryOperator<ColumnReadersBuilder>) b -> b.skip(500).head(2000), 500, 2500),
                Arguments.of("skip + head over a row-group boundary",
                        (UnaryOperator<ColumnReadersBuilder>) b -> b.skip(999).head(2), 999, 1001),
                Arguments.of("one row", (UnaryOperator<ColumnReadersBuilder>) b -> b.skip(1777).head(1), 1777, 1778),
                Arguments.of("skip to the end", (UnaryOperator<ColumnReadersBuilder>) b -> b.skip(2990), 2990, 3000),
                Arguments.of("filter matching all + skip + head", (UnaryOperator<ColumnReadersBuilder>) b -> b
                        .filter(FilterPredicate.gtEq("id", 0L)).skip(500).head(2000), 500, 2500),
                Arguments.of("filter + head", (UnaryOperator<ColumnReadersBuilder>) b -> b
                        .filter(FilterPredicate.gtEq("id", 1200L)).head(1300), 1200, 2500),
                Arguments.of("filter + skip + head", (UnaryOperator<ColumnReadersBuilder>) b -> b
                        .filter(FilterPredicate.gtEq("id", 1000L)).skip(123).head(754), 1123, 1877));
    }

    /// Every nested column has an OffsetIndex, so the mask-capability gate is open and the skip
    /// masks the leading rows on the nested pages, which hold null, empty and variable-length lists
    /// and a list of lists. The positions count records, not leaf values.
    @ParameterizedTest(name = "{0}")
    @MethodSource("nestedWithOffsetIndex")
    void nestedColumnsWithOffsetIndex(String name, UnaryOperator<ColumnReadersBuilder> controls, int from, int to)
            throws Exception {
        Path file = RES.resolve("nested_row_selection.parquet");
        ColumnProjection projection = ColumnProjection.columns("id", "tags.list.element",
                "nested.list.element.list.element");
        List<String> all = records(file, projection, b -> b);
        assertThat(all).hasSize(3000);
        assertThat(records(file, projection, controls)).containsExactlyElementsOf(all.subList(from, to));
        assertThat(records(file, projection, b -> controls.apply(b.batchSize(37))))
                .containsExactlyElementsOf(all.subList(from, to));
    }

    /// A skip landing inside a row group of a later file is not masked out: the scan drops the
    /// rows before it on the nested columns too, compacting their batches on an unfiltered read.
    /// A filtered skip counts matching records across the files.
    @Test
    void nestedColumnsAcrossFiles(@TempDir Path dir) throws Exception {
        Path first = Files.copy(RES.resolve("nested_row_selection.parquet"), dir.resolve("part-0.parquet"));
        Path second = Files.copy(first, dir.resolve("part-1.parquet"));
        List<InputFile> files = InputFile.ofPaths(first, second);
        ColumnProjection projection = ColumnProjection.columns("id", "tags.list.element",
                "nested.list.element.list.element");
        List<String> all = records(files, projection, b -> b);
        assertThat(all).hasSize(6000);
        assertThat(records(files, projection, b -> b.skip(3500).head(1000)))
                .containsExactlyElementsOf(all.subList(3500, 4500));
        assertThat(records(files, projection, b -> b.skip(2500).head(1000)))
                .containsExactlyElementsOf(all.subList(2500, 3500));
        assertThat(records(files, projection, b -> b.batchSize(37).skip(4321)))
                .containsExactlyElementsOf(all.subList(4321, 6000));
        List<String> filtered = new ArrayList<>(all.subList(2500, 3000));
        filtered.addAll(all.subList(5000, 6000));
        assertThat(records(files, projection, b -> b.filter(FilterPredicate.gtEq("id", 2000L)).skip(500).head(1500)))
                .containsExactlyElementsOf(filtered);
    }

    /// A leaf below an optional struct reads as a flat column that keeps its definition levels. A
    /// skip that masks its leading pages, a head, a filter and a read across files keep the struct's
    /// validity aligned with the leaf: `address` is null on every fifth row and `city` on every
    /// seventh of the others.
    @Test
    void structLeafAcrossSkipHeadFilterAndFiles(@TempDir Path dir) throws Exception {
        Path first = dir.resolve("part-0.parquet");
        FileSchema schema = FileSchema.builder("schema")
                .primitive("id", PhysicalType.INT64, RepetitionType.REQUIRED)
                .struct("address", RepetitionType.OPTIONAL, address -> address
                        .primitive("city", PhysicalType.INT32, RepetitionType.OPTIONAL))
                .build();
        try (ParquetFileWriter writer = ParquetFileWriter.create(OutputFile.of(first), schema,
                WriterConfig.builder().pageTargetRows(50).rowGroupTargetRows(1_000).build())) {
            RowWriter rows = writer.rowWriter();
            for (int i = 0; i < 3000; i++) {
                int id = i;
                rows.writeRow(row -> {
                    row.setLong("id", id);
                    if (id % 5 != 0) {
                        row.setStruct("address", address -> {
                            if (id % 7 == 0) {
                                address.setNull("city");
                            }
                            else {
                                address.setInt("city", id);
                            }
                        });
                    }
                });
            }
        }
        Path second = Files.copy(first, dir.resolve("part-1.parquet"));
        ColumnProjection projection = ColumnProjection.columns("id", "address.city");

        List<String> all = records(first, projection, b -> b);
        assertThat(all).hasSize(3000);
        assertThat(all.subList(0, 8)).containsExactly("0 {null}", "1 1", "2 2", "3 3", "4 4", "5 {null}", "6 6",
                "7 null");
        assertThat(records(first, projection, b -> b.skip(1234).head(500)))
                .containsExactlyElementsOf(all.subList(1234, 1734));
        assertThat(records(first, projection, b -> b.batchSize(37).skip(987).head(1100)))
                .containsExactlyElementsOf(all.subList(987, 2087));
        assertThat(records(first, projection, b -> b.filter(FilterPredicate.gtEq("id", 1000L)).skip(123).head(754)))
                .containsExactlyElementsOf(all.subList(1123, 1877));

        List<String> both = new ArrayList<>(all);
        both.addAll(all);
        List<InputFile> files = InputFile.ofPaths(first, second);
        assertThat(records(files, projection, b -> b.skip(2500).head(1000)))
                .containsExactlyElementsOf(both.subList(2500, 3500));
        assertThat(records(files, projection, b -> b.filter(FilterPredicate.isNull("address")).skip(500)))
                .containsExactlyElementsOf(both.stream().filter(r -> r.endsWith("{null}")).skip(500).toList());
    }

    /// The fast path for fixed-size lists under a skip and a head, with and without a filter.
    @ParameterizedTest
    @ValueSource(strings = { "fixed_size_list_k4_v1.parquet", "fixed_size_list_k4_v2.parquet" })
    void fixedSizeList(String name) throws Exception {
        Path file = RES.resolve(name);
        ColumnProjection projection = ColumnProjection.columns("id", "vec.list.element");
        List<String> all = records(file, projection, b -> b);
        assertThat(all).hasSize(300);
        assertThat(records(file, projection, b -> b.skip(37))).containsExactlyElementsOf(all.subList(37, 300));
        assertThat(records(file, projection, b -> b.skip(37).head(100)))
                .containsExactlyElementsOf(all.subList(37, 137));
        assertThat(records(file, projection, b -> b.filter(FilterPredicate.gtEq("id", 50)).skip(10).head(100)))
                .containsExactlyElementsOf(all.subList(60, 160));
    }

    /// Each record of the read, its columns rendered side by side.
    private static List<String> records(Path file, ColumnProjection projection,
                                        UnaryOperator<ColumnReadersBuilder> controls) throws IOException {
        return records(List.of(InputFile.of(file)), projection, controls);
    }

    /// Each record of a read over `files` in order, its columns rendered side by side.
    private static List<String> records(List<InputFile> files, ColumnProjection projection,
                                        UnaryOperator<ColumnReadersBuilder> controls) throws IOException {
        List<String> records = new ArrayList<>();
        try (ParquetFileReader reader = ParquetFileReader.openAll(files);
             ColumnReaders columns = controls.apply(reader.buildColumnReaders(projection)).build()) {
            while (columns.nextBatch()) {
                for (int i = 0; i < columns.getRecordCount(); i++) {
                    StringBuilder record = new StringBuilder();
                    for (int c = 0; c < columns.getColumnCount(); c++) {
                        record.append(c > 0 ? " " : "").append(render(columns.getColumnReader(c), 0, i));
                    }
                    records.add(record.toString());
                }
            }
        }
        return records;
    }

    /// Item `i` of layer `layer` of the current batch of `column`, with its nested items. A null
    /// struct renders as `{null}`, apart from a null leaf or list below a present one.
    private static String render(ColumnReader column, int layer, int i) {
        if (layer == column.getLayerCount()) {
            if (column.getLeafValidity().isNull(i)) {
                return "null";
            }
            return switch (column.getColumnSchema().type()) {
                case INT32 -> Integer.toString(column.getInts()[i]);
                case INT64 -> Long.toString(column.getLongs()[i]);
                case FLOAT -> Float.toString(column.getFloats()[i]);
                default -> throw new IllegalArgumentException("Unexpected type: " + column.getColumnSchema().type());
            };
        }
        if (column.getLayerValidity(layer).isNull(i)) {
            return column.getLayerKind(layer) == LayerKind.STRUCT ? "{null}" : "null";
        }
        if (column.getLayerKind(layer) != LayerKind.REPEATED) {
            return render(column, layer + 1, i);
        }
        int[] offsets = column.getLayerOffsets(layer);
        StringBuilder items = new StringBuilder("[");
        for (int j = offsets[i]; j < offsets[i + 1]; j++) {
            items.append(j > offsets[i] ? "," : "").append(render(column, layer + 1, j));
        }
        return items.append(']').toString();
    }

    private static CountingInputFile counting(Path path) throws IOException {
        CountingInputFile file = new CountingInputFile(InputFile.of(path));
        file.open();
        return file;
    }

    private static List<Long> longs(ColumnReader column) throws IOException {
        List<Long> values = new ArrayList<>();
        try (column) {
            while (column.nextBatch()) {
                long[] batch = column.getLongs();
                for (int i = 0; i < column.getRecordCount(); i++) {
                    values.add(batch[i]);
                }
            }
        }
        return values;
    }

    private static List<Long> range(long from, long to) {
        return LongStream.range(from, to).boxed().toList();
    }
}
