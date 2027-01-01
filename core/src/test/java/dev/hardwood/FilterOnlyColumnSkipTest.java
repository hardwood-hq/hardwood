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
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.function.IntFunction;
import java.util.stream.Stream;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import dev.hardwood.internal.io.CountingInputFile;
import dev.hardwood.metadata.ColumnChunk;
import dev.hardwood.metadata.ColumnMetaData;
import dev.hardwood.metadata.LogicalType;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.reader.ColumnReader;
import dev.hardwood.reader.ColumnReaders;
import dev.hardwood.reader.FilterPredicate;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.reader.RowReader;
import dev.hardwood.row.PqStruct;
import dev.hardwood.schema.ColumnProjection;
import dev.hardwood.schema.FileSchema;
import dev.hardwood.writer.ParquetFileWriter;
import dev.hardwood.writer.WriterConfig;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/// A column the predicate references and the projection does not is not read in a row group
/// statistics proved to match the filter in full, and it is not reachable through a reader's
/// accessors in any row group. See `_designs/RECORD_FILTERING.md`.
///
/// Both fixtures hold three row groups of 1000 rows, `id` running `0..2999`. The filter
/// `id < 1500` decides the first row group `ALWAYS_MATCHES`, leaves the second to the record
/// filter, and prunes the third. `id >= 1500` mirrors it: the fully matching row group is the
/// last, so a consumer that took a filter-only batch for one of its steps would find none left.
///
/// `bucket` is `0` below 1500 and `1` from there, so `bucket = 0` decides the three row groups
/// as `id < 1500` does, through a dictionary-encoded column and an equality the dictionaries probe.
///
/// `500 <= id < 2500` places the fully matching row group between two undecided ones, where the
/// filter-only column's batches must close at the rows the payload columns' batches close at.
///
/// Whether a column was read in a row group is observed through the reads issued against the
/// file: a column that is read fetches bytes of its chunk in that row group, and a skipped
/// column's plan holds no chunk handle and fetches none. Reads that refine the row-group
/// decision through dictionaries do not count as reading the column.
class FilterOnlyColumnSkipTest {

    private static final int ROWS = 3000;
    private static final int ROWS_PER_GROUP = 1000;
    private static final long THRESHOLD = 1500;

    @TempDir
    static Path dir;

    private static Path flatFixture;
    private static Path nestedFixture;

    /// This test's fixture files, recording every read issued against them.
    private CountingInputFile flatFile;
    private CountingInputFile nestedFile;

    @BeforeEach
    void wrapFixtures() {
        flatFile = new CountingInputFile(InputFile.of(flatFixture));
        nestedFile = new CountingInputFile(InputFile.of(nestedFixture));
    }

    @BeforeAll
    static void writeFixtures() throws IOException {
        WriterConfig config = WriterConfig.builder().rowGroupTargetRows(ROWS_PER_GROUP).build();

        flatFixture = dir.resolve("filter_only_flat.parquet");
        FileSchema flat = FileSchema.builder("schema")
                .primitive("id", PhysicalType.INT64, RepetitionType.REQUIRED)
                .primitive("amount", PhysicalType.DOUBLE, RepetitionType.OPTIONAL)
                .primitive("label", new LogicalType.StringType(), RepetitionType.REQUIRED)
                .primitive("bucket", PhysicalType.INT64, RepetitionType.REQUIRED)
                .build();
        try (ParquetFileWriter writer = ParquetFileWriter.create(OutputFile.of(flatFixture), flat, config)) {
            for (int i = 0; i < ROWS; i++) {
                final long id = i;
                writer.rowWriter().writeRow(row -> {
                    row.setLong("id", id).setString("label", label(id)).setLong("bucket", id < THRESHOLD ? 0 : 1);
                    if (amountIsNull(id)) {
                        row.setNull("amount");
                    }
                    else {
                        row.setDouble("amount", amount(id));
                    }
                });
            }
        }

        // `s` is optional, so a column reader decodes its leaves as nested. Its `tags` list
        // repeats, so a row reader projecting all of `s` is the nested one, and a row reader
        // projecting `s.amount` alone is the flat one.
        nestedFixture = dir.resolve("filter_only_nested.parquet");
        FileSchema nested = FileSchema.builder("schema")
                .primitive("id", PhysicalType.INT64, RepetitionType.REQUIRED)
                .struct("s", RepetitionType.OPTIONAL, s -> s
                        .primitive("code", PhysicalType.INT64, RepetitionType.REQUIRED)
                        .primitive("amount", PhysicalType.DOUBLE, RepetitionType.REQUIRED)
                        .list("tags", RepetitionType.OPTIONAL,
                                element -> element.primitive(PhysicalType.INT64, RepetitionType.REQUIRED)))
                .build();
        try (ParquetFileWriter writer = ParquetFileWriter.create(OutputFile.of(nestedFixture), nested, config)) {
            for (int i = 0; i < ROWS; i++) {
                final long id = i;
                writer.rowWriter().writeRow(row -> row.setLong("id", id)
                        .setStruct("s", s -> s.setLong("code", id).setDouble("amount", amount(id))
                                .setList("tags", tags -> tags.addLong(id))));
            }
        }
    }

    private static String label(long id) {
        return String.format("L%05d", id);
    }

    private static double amount(long id) {
        return id * 0.5;
    }

    private static boolean amountIsNull(long id) {
        return id % 7 == 0;
    }

    private static List<String> expectedLabels(long count) {
        return expectedLabels(0, count);
    }

    private static List<String> expectedLabels(long from, long to) {
        List<String> labels = new ArrayList<>();
        for (long id = from; id < to; id++) {
            labels.add(label(id));
        }
        return labels;
    }

    private static List<Double> expectedAmounts(long count, IntFunction<Boolean> isNull) {
        return expectedAmounts(0, count, isNull);
    }

    private static List<Double> expectedAmounts(long from, long to, IntFunction<Boolean> isNull) {
        List<Double> amounts = new ArrayList<>();
        for (int id = Math.toIntExact(from); id < to; id++) {
            amounts.add(isNull.apply(id) ? null : amount(id));
        }
        return amounts;
    }

    // ==================== Flat row reader ====================

    @Test
    void flatRowReaderSkipsTheFilterOnlyColumnInTheFullyMatchingRowGroup() throws Exception {
        assertRowReaderReadsTheMatchingRows(FilterPredicate.lt("id", THRESHOLD));
        assertSkipped(flatFile, "id", "label");
    }

    @Test
    void flatRowReaderSkipsTheFilterOnlyColumnOnTheRecordMatcherPath() throws Exception {
        assertRowReaderReadsTheMatchingRows(forRecordMatcher(
                FilterPredicate.lt("id", THRESHOLD), FilterPredicate.lt("id", -5L)));
        assertSkipped(flatFile, "id", "label");
    }

    @Test
    void flatRowReaderSkipsABinaryFilterOnlyColumn() throws Exception {
        List<Long> ids = new ArrayList<>();
        try (ParquetFileReader reader = ParquetFileReader.open(flatFile);
             RowReader rows = reader.buildRowReader()
                     .projection(ColumnProjection.columns("id"))
                     .filter(FilterPredicate.lt("label", label(THRESHOLD)))
                     .build()) {
            while (rows.hasNext()) {
                rows.next();
                ids.add(rows.getLong("id"));
            }
        }
        assertThat(ids).hasSize((int) THRESHOLD);
        assertThat(ids.get(0)).isZero();
        assertThat(ids.get(ids.size() - 1)).isEqualTo(THRESHOLD - 1);
        assertSkipped(flatFile, "label", "id");
    }

    @ParameterizedTest
    @ValueSource(ints = { 500, 1000, 1200, 5000 })
    void flatRowReaderHonoursHeadAcrossTheSkippedRowGroup(int head) throws Exception {
        List<String> labels = new ArrayList<>();
        try (ParquetFileReader reader = ParquetFileReader.open(flatFile);
             RowReader rows = reader.buildRowReader()
                     .projection(ColumnProjection.columns("label"))
                     .filter(FilterPredicate.lt("id", THRESHOLD))
                     .head(head)
                     .build()) {
            while (rows.hasNext()) {
                rows.next();
                labels.add(rows.getString("label"));
            }
        }
        assertThat(labels).isEqualTo(expectedLabels(Math.min(head, THRESHOLD)));
    }

    @Test
    void flatRowReaderDoesNotResolveTheFilterOnlyColumnInAnyRowGroup() throws Exception {
        try (ParquetFileReader reader = ParquetFileReader.open(flatFile);
             RowReader rows = reader.buildRowReader()
                     .projection(ColumnProjection.columns("label"))
                     .filter(FilterPredicate.lt("id", THRESHOLD))
                     .build()) {
            int count = 0;
            while (rows.hasNext()) {
                rows.next();
                count++;
                assertThatThrownBy(() -> rows.getLong("id"))
                        .isInstanceOf(IllegalArgumentException.class)
                        .hasMessage("[" + flatFixture.getFileName() + "] Field 'id' not in projection");
                // The JVM's own bounds check raises it; its message is dropped once the
                // throw site is compiled, so only the type is pinned.
                assertThatThrownBy(() -> rows.getLong(1))
                        .isInstanceOf(IndexOutOfBoundsException.class);
            }
            assertThat(count).isEqualTo(THRESHOLD);
        }
    }

    private void assertRowReaderReadsTheMatchingRows(FilterPredicate filter) throws IOException {
        List<String> labels = new ArrayList<>();
        List<Double> amounts = new ArrayList<>();
        try (ParquetFileReader reader = ParquetFileReader.open(flatFile);
             RowReader rows = reader.buildRowReader()
                     .projection(ColumnProjection.columns("amount", "label"))
                     .filter(filter)
                     .build()) {
            while (rows.hasNext()) {
                rows.next();
                labels.add(rows.getString("label"));
                amounts.add(rows.isNull("amount") ? null : rows.getDouble("amount"));
            }
        }
        assertThat(labels).isEqualTo(expectedLabels(THRESHOLD));
        assertThat(amounts).isEqualTo(expectedAmounts(THRESHOLD, id -> amountIsNull(id)));
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void flatRowReaderUnderHeadCountsTheSkippedRowGroupWithoutEvaluatingIt(boolean recordMatcher)
            throws Exception {
        // Under a cap the reader counts matches row by row, in a fully matching batch too.
        List<String> labels = new ArrayList<>();
        try (ParquetFileReader reader = ParquetFileReader.open(flatFile);
             RowReader rows = reader.buildRowReader()
                     .projection(ColumnProjection.columns("label"))
                     .filter(atLeastThreshold(recordMatcher))
                     .head(1200)
                     .build()) {
            while (rows.hasNext()) {
                rows.next();
                labels.add(rows.getString("label"));
            }
        }
        assertThat(labels).isEqualTo(expectedLabels(THRESHOLD, THRESHOLD + 1200));
        assertSkipped(flatFile, "id", "label", 2);
    }

    /// `id >= 1500`, compiled to batch matchers, or through the record matcher when `recordMatcher`.
    private static FilterPredicate atLeastThreshold(boolean recordMatcher) {
        FilterPredicate atLeast = FilterPredicate.gtEq("id", THRESHOLD);
        return recordMatcher ? forRecordMatcher(atLeast, FilterPredicate.gt("id", 5000L)) : atLeast;
    }

    /// `matching OR never`, in a shape the batch matchers do not compile — two branches that
    /// each read both `id` and `label` — so the record matcher evaluates it. Every label is
    /// at least `"L"` and none is below `"A"`, so the result is the rows `matching` accepts,
    /// and statistics decide each row group as they decide `matching`.
    private static FilterPredicate forRecordMatcher(FilterPredicate matching, FilterPredicate never) {
        return FilterPredicate.or(
                FilterPredicate.and(matching, FilterPredicate.gtEq("label", "L")),
                FilterPredicate.and(never, FilterPredicate.lt("label", "A")));
    }

    // ==================== Column readers ====================

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void columnReadersAnswerTheSkippedRowGroupWithoutEvaluatingIt(boolean recordMatcher) throws Exception {
        List<String> labels = new ArrayList<>();
        try (ParquetFileReader reader = ParquetFileReader.open(flatFile);
             ColumnReaders columns = reader.buildColumnReaders(ColumnProjection.columns("amount", "label"))
                     .filter(atLeastThreshold(recordMatcher))
                     .build()) {
            while (columns.nextBatch()) {
                String[] values = columns.getColumnReader("label").getStrings();
                for (int i = 0; i < columns.getRecordCount(); i++) {
                    labels.add(values[i]);
                }
            }
        }
        assertThat(labels).isEqualTo(expectedLabels(THRESHOLD, ROWS));
        assertSkipped(flatFile, "id", "label", 2);
    }

    @Test
    void columnReaderSkipsTheFilterOnlyColumnInTheFullyMatchingRowGroup() throws Exception {
        List<Double> amounts = new ArrayList<>();
        try (ParquetFileReader reader = ParquetFileReader.open(flatFile);
             ColumnReader column = reader.buildColumnReader("amount")
                     .filter(FilterPredicate.lt("id", THRESHOLD))
                     .build()) {
            while (column.nextBatch()) {
                double[] values = column.getDoubles();
                Validity validity = column.getLeafValidity();
                for (int i = 0; i < column.getRecordCount(); i++) {
                    amounts.add(validity.isNull(i) ? null : values[i]);
                }
            }
        }
        assertThat(amounts).isEqualTo(expectedAmounts(THRESHOLD, id -> amountIsNull(id)));
        assertSkipped(flatFile, "id", "amount");
    }

    @Test
    void columnReadersSkipTheFilterOnlyColumnOnTheRecordMatcherBackend() throws Exception {
        List<String> labels = new ArrayList<>();
        try (ParquetFileReader reader = ParquetFileReader.open(flatFile);
             ColumnReaders columns = reader.buildColumnReaders(ColumnProjection.columns("amount", "label"))
                     .filter(forRecordMatcher(
                             FilterPredicate.lt("id", THRESHOLD), FilterPredicate.lt("id", -5L)))
                     .build()) {
            while (columns.nextBatch()) {
                String[] values = columns.getColumnReader("label").getStrings();
                for (int i = 0; i < columns.getRecordCount(); i++) {
                    labels.add(values[i]);
                }
            }
        }
        assertThat(labels).isEqualTo(expectedLabels(THRESHOLD));
        assertSkipped(flatFile, "id", "label");
    }

    @Test
    void nestedColumnReaderSkipsANestedFilterOnlyColumn() throws Exception {
        List<Double> amounts = new ArrayList<>();
        try (ParquetFileReader reader = ParquetFileReader.open(nestedFile);
             ColumnReader column = reader.buildColumnReader("s.amount")
                     .filter(FilterPredicate.lt("s.code", THRESHOLD))
                     .build()) {
            while (column.nextBatch()) {
                double[] values = column.getDoubles();
                for (int i = 0; i < column.getRecordCount(); i++) {
                    amounts.add(values[i]);
                }
            }
        }
        assertThat(amounts).isEqualTo(expectedAmounts(THRESHOLD, id -> false));
        assertSkipped(nestedFile, "code", "amount");
    }

    // ==================== Row readers over a struct ====================

    @Test
    void structReadSkipsATopLevelFilterOnlyColumn() throws Exception {
        List<Double> amounts = new ArrayList<>();
        try (ParquetFileReader reader = ParquetFileReader.open(nestedFile);
             RowReader rows = reader.buildRowReader()
                     .projection(ColumnProjection.columns("s"))
                     .filter(FilterPredicate.lt("id", THRESHOLD))
                     .build()) {
            while (rows.hasNext()) {
                rows.next();
                amounts.add(rows.getStruct("s").getDouble("amount"));
                assertThatThrownBy(() -> rows.getLong("id"))
                        .isInstanceOf(IllegalArgumentException.class)
                        .hasMessage("[filter_only_nested.parquet] Field 'id' not in projection");
            }
        }
        assertThat(amounts).isEqualTo(expectedAmounts(THRESHOLD, id -> false));
        assertSkipped(nestedFile, "id", "amount");
    }

    @Test
    void flatRowReaderSkipsAFilterOnlyLeafUnderAProjectedStruct() throws Exception {
        List<Double> amounts = new ArrayList<>();
        try (ParquetFileReader reader = ParquetFileReader.open(nestedFile);
             RowReader rows = reader.buildRowReader()
                     .projection(ColumnProjection.columns("s.amount"))
                     .filter(FilterPredicate.lt("s.code", THRESHOLD))
                     .head(1200)
                     .build()) {
            while (rows.hasNext()) {
                rows.next();
                PqStruct s = rows.getStruct("s");
                amounts.add(s.getDouble("amount"));
                assertThat(s.getFieldCount()).isEqualTo(1);
                assertThatThrownBy(() -> s.getLong("code"))
                        .isInstanceOf(IllegalArgumentException.class)
                        .hasMessage("[filter_only_nested.parquet] Field 's.code' not in projection");
            }
        }
        assertThat(amounts).isEqualTo(expectedAmounts(1200, id -> false));
        assertSkipped(nestedFile, "code", "amount");
    }

    @ParameterizedTest
    @ValueSource(ints = { 500, 1000, 1200, 5000 })
    void nestedRowReaderHonoursHeadAcrossTheSkippedRowGroup(int head) throws Exception {
        List<Double> amounts = new ArrayList<>();
        try (ParquetFileReader reader = ParquetFileReader.open(nestedFile);
             RowReader rows = reader.buildRowReader()
                     .projection(ColumnProjection.columns("s"))
                     .filter(FilterPredicate.lt("id", THRESHOLD))
                     .head(head)
                     .build()) {
            while (rows.hasNext()) {
                rows.next();
                amounts.add(rows.getStruct("s").getDouble("amount"));
            }
        }
        assertThat(amounts).isEqualTo(expectedAmounts(Math.min(head, THRESHOLD), id -> false));
    }

    // ==================== Dictionaries of the fully matching row group ====================

    @Test
    void flatRowReaderReadsNoDictionaryOfTheFilterOnlyColumnInTheFullyMatchingRowGroup() throws Exception {
        List<String> labels = new ArrayList<>();
        try (ParquetFileReader reader = ParquetFileReader.open(flatFile);
             RowReader rows = reader.buildRowReader()
                     .projection(ColumnProjection.columns("label"))
                     .filter(FilterPredicate.eq("bucket", 0L))
                     .build()) {
            while (rows.hasNext()) {
                rows.next();
                labels.add(rows.getString("label"));
            }
        }
        assertThat(labels).isEqualTo(expectedLabels(THRESHOLD));
        assertThat(chunkReads(flatFile, "bucket", 1).anyMatch(r -> r.reason().contains("pruning")))
                .as("dictionary of the filter-only column probed in row group 1").isTrue();
        assertThat(chunkReads(flatFile, "bucket", 0).toList())
                .as("reads of the filter-only column in row group 0").isEmpty();
    }

    @Test
    void flatRowReaderReadsNoDictionaryForAnUndecidedLeafInAFullyMatchingRowGroup() throws Exception {
        // In row group 1 statistics leave the `bucket` leaf undecided and prove the `id` leaf,
        // so the `OR` matches the row group in full with a leaf a dictionary could probe.
        List<String> labels = new ArrayList<>();
        try (ParquetFileReader reader = ParquetFileReader.open(flatFile);
             RowReader rows = reader.buildRowReader()
                     .projection(ColumnProjection.columns("label"))
                     .filter(FilterPredicate.or(FilterPredicate.eq("bucket", 0L), FilterPredicate.lt("id", 2000L)))
                     .build()) {
            while (rows.hasNext()) {
                rows.next();
                labels.add(rows.getString("label"));
            }
        }
        assertThat(labels).isEqualTo(expectedLabels(2000));
        assertThat(chunkReads(flatFile, "bucket", 1).toList())
                .as("reads of the filter-only column in row group 1").isEmpty();
    }

    @Test
    void flatRowReaderReadsNoDictionaryForALeafStatisticsProvedInAnUndecidedRowGroup() throws Exception {
        // Row group 0 is undecided through `id`, while statistics prove its `bucket` leaf; row
        // group 1 is undecided through `bucket`.
        List<String> labels = new ArrayList<>();
        try (ParquetFileReader reader = ParquetFileReader.open(flatFile);
             RowReader rows = reader.buildRowReader()
                     .projection(ColumnProjection.columns("label"))
                     .filter(FilterPredicate.and(FilterPredicate.eq("bucket", 0L), FilterPredicate.gtEq("id", LOWER)))
                     .build()) {
            while (rows.hasNext()) {
                rows.next();
                labels.add(rows.getString("label"));
            }
        }
        assertThat(labels).isEqualTo(expectedLabels(LOWER, THRESHOLD));
        assertThat(chunkReads(flatFile, "bucket", 1).anyMatch(r -> r.reason().contains("pruning")))
                .as("dictionary of the undecided leaf probed in row group 1").isTrue();
        assertThat(chunkReads(flatFile, "bucket", 0).filter(r -> r.reason().contains("pruning")).toList())
                .as("pruning reads of the proved leaf's column in row group 0").isEmpty();
        assertThat(chunkRead(flatFile, "bucket", 0)).as("filter-only column read in row group 0").isTrue();
    }

    // ==================== Column index disagreeing with the chunk statistics ====================

    /// Row group 0's `id` chunk statistics claim `[500, 999]` while its column index keeps the
    /// real page bounds `0..999`, in pages of 100 rows. `500 <= id < 1250` is proven for row
    /// group 0 by the chunk statistics, so the read trusts them: it neither evaluates the column
    /// index nor filters the row group's rows, and returns all of them. Row group 1
    /// (`1000..1999`) is left to the record filter.
    private static final Path INDEX_DISAGREES = Path.of("src/test/resources/filter_only_column_index_disagrees.parquet");

    private static FilterPredicate idFrom500To1250(boolean recordMatcher) {
        FilterPredicate matching = FilterPredicate.and(FilterPredicate.gtEq("id", 500L), FilterPredicate.lt("id", 1250L));
        return recordMatcher ? forRecordMatcher(matching, FilterPredicate.lt("id", -5L)) : matching;
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void rowReaderReadsAProvenRowGroupWholeWhateverItsColumnIndexSays(boolean recordMatcher)
            throws Exception {
        List<String> labels = new ArrayList<>();
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(INDEX_DISAGREES));
             RowReader rows = reader.buildRowReader()
                     .projection(ColumnProjection.columns("label"))
                     .filter(idFrom500To1250(recordMatcher))
                     .build()) {
            while (rows.hasNext()) {
                rows.next();
                labels.add(rows.getString("label"));
            }
        }
        assertThat(labels).isEqualTo(expectedLabels(0, 1250));
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void columnReadersReadAProvenRowGroupWholeWhateverItsColumnIndexSays(boolean recordMatcher)
            throws Exception {
        List<String> labels = new ArrayList<>();
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(INDEX_DISAGREES));
             ColumnReaders columns = reader.buildColumnReaders(ColumnProjection.columns("label"))
                     .filter(idFrom500To1250(recordMatcher))
                     .batchSize(64)
                     .build()) {
            while (columns.nextBatch()) {
                String[] values = columns.getColumnReader("label").getStrings();
                for (int i = 0; i < columns.getRecordCount(); i++) {
                    labels.add(values[i]);
                }
            }
        }
        assertThat(labels).isEqualTo(expectedLabels(0, 1250));
    }

    // ==================== Fully matching row group between undecided ones ====================

    private static final long LOWER = 500;
    private static final long UPPER = 2500;

    /// `LOWER <= column < UPPER`: row groups 0 and 2 undecided, row group 1 fully matching.
    private static FilterPredicate between(String column) {
        return FilterPredicate.and(FilterPredicate.gtEq(column, LOWER), FilterPredicate.lt(column, UPPER));
    }

    /// [#between] on `id`, compiled to batch matchers, or through the record matcher when `recordMatcher`.
    private static FilterPredicate idBetween(boolean recordMatcher) {
        return recordMatcher
                ? forRecordMatcher(between("id"), FilterPredicate.lt("id", -5L))
                : between("id");
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void flatRowReaderSkipsTheFilterOnlyColumnBetweenUndecidedRowGroups(boolean recordMatcher) throws Exception {
        List<String> labels = new ArrayList<>();
        List<Double> amounts = new ArrayList<>();
        try (ParquetFileReader reader = ParquetFileReader.open(flatFile);
             RowReader rows = reader.buildRowReader()
                     .projection(ColumnProjection.columns("amount", "label"))
                     .filter(idBetween(recordMatcher))
                     .build()) {
            while (rows.hasNext()) {
                rows.next();
                labels.add(rows.getString("label"));
                amounts.add(rows.isNull("amount") ? null : rows.getDouble("amount"));
            }
        }
        assertThat(labels).isEqualTo(expectedLabels(LOWER, UPPER));
        assertThat(amounts).isEqualTo(expectedAmounts(LOWER, UPPER, id -> amountIsNull(id)));
        assertSkippedBetween(flatFile, "id", "label");
    }

    @ParameterizedTest
    @CsvSource({ "1000, false", "1000, true", "1800, false", "1800, true" })
    void flatRowReaderHonoursHeadAroundTheSkippedRowGroup(int head, boolean recordMatcher) throws Exception {
        // 1000 matches end inside the fully matching row group, 1800 inside the last one.
        List<String> labels = new ArrayList<>();
        try (ParquetFileReader reader = ParquetFileReader.open(flatFile);
             RowReader rows = reader.buildRowReader()
                     .projection(ColumnProjection.columns("label"))
                     .filter(idBetween(recordMatcher))
                     .head(head)
                     .build()) {
            while (rows.hasNext()) {
                rows.next();
                labels.add(rows.getString("label"));
            }
        }
        assertThat(labels).isEqualTo(expectedLabels(LOWER, LOWER + head));
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void columnReadersSkipTheFilterOnlyColumnBetweenUndecidedRowGroups(boolean recordMatcher) throws Exception {
        // 64-row batches end mid row group, so the batch in progress when the fully matching
        // row group starts is a short one on every column.
        List<String> labels = new ArrayList<>();
        List<Double> amounts = new ArrayList<>();
        try (ParquetFileReader reader = ParquetFileReader.open(flatFile);
             ColumnReaders columns = reader.buildColumnReaders(ColumnProjection.columns("amount", "label"))
                     .filter(idBetween(recordMatcher))
                     .batchSize(64)
                     .build()) {
            while (columns.nextBatch()) {
                String[] labelValues = columns.getColumnReader("label").getStrings();
                ColumnReader amount = columns.getColumnReader("amount");
                double[] amountValues = amount.getDoubles();
                Validity validity = amount.getLeafValidity();
                for (int i = 0; i < columns.getRecordCount(); i++) {
                    labels.add(labelValues[i]);
                    amounts.add(validity.isNull(i) ? null : amountValues[i]);
                }
            }
        }
        assertThat(labels).isEqualTo(expectedLabels(LOWER, UPPER));
        assertThat(amounts).isEqualTo(expectedAmounts(LOWER, UPPER, id -> amountIsNull(id)));
        assertSkippedBetween(flatFile, "id", "label");
    }

    @Test
    void flatRowReaderSkipsTheFilterOnlyStructLeafBetweenUndecidedRowGroups() throws Exception {
        List<Double> amounts = new ArrayList<>();
        try (ParquetFileReader reader = ParquetFileReader.open(nestedFile);
             RowReader rows = reader.buildRowReader()
                     .projection(ColumnProjection.columns("s.amount"))
                     .filter(between("s.code"))
                     .build()) {
            while (rows.hasNext()) {
                rows.next();
                amounts.add(rows.getStruct("s").getDouble("amount"));
            }
        }
        assertThat(amounts).isEqualTo(expectedAmounts(LOWER, UPPER, id -> false));
        assertSkippedBetween(nestedFile, "code", "amount");
    }

    @Test
    void nestedColumnReaderSkipsTheFilterOnlyColumnBetweenUndecidedRowGroups() throws Exception {
        List<Double> amounts = new ArrayList<>();
        try (ParquetFileReader reader = ParquetFileReader.open(nestedFile);
             ColumnReader column = reader.buildColumnReader("s.amount")
                     .filter(between("s.code"))
                     .batchSize(64)
                     .build()) {
            while (column.nextBatch()) {
                double[] values = column.getDoubles();
                for (int i = 0; i < column.getRecordCount(); i++) {
                    amounts.add(values[i]);
                }
            }
        }
        assertThat(amounts).isEqualTo(expectedAmounts(LOWER, UPPER, id -> false));
        assertSkippedBetween(nestedFile, "code", "amount");
    }

    // ==================== Read longer than the look-ahead ====================

    private static final int LONG_ROW_GROUPS = 60;
    private static final int LONG_ROWS_PER_GROUP = 100_000;
    private static final long LONG_ROWS = (long) LONG_ROW_GROUPS * LONG_ROWS_PER_GROUP;
    private static final long PARTIAL = 50_000;

    /// `LONG_ROW_GROUPS` row groups of `LONG_ROWS_PER_GROUP` rows of two required `INT64` columns,
    /// `key` running `0..LONG_ROWS - 1` and `value` derived from it ([#value]): a read of it is
    /// longer than the look-ahead, so a batch left open past a fully matching row group does not
    /// close only at the read's end.
    private static Path longFixture;

    private static final int WIDE_ROW_GROUPS = 30;
    private static final int WIDE_ROWS_PER_GROUP = 100;
    private static final long WIDE_ROWS = (long) WIDE_ROW_GROUPS * WIDE_ROWS_PER_GROUP;
    private static final long WIDE_PARTIAL = 50;

    private static long value(long key) {
        return key * 3 + 1;
    }

    static Stream<Arguments> partialRowGroupFilters() {
        return partialRowGroupFilters(LONG_ROWS, PARTIAL);
    }

    static Stream<Arguments> partialWideRowGroupFilters() {
        return partialRowGroupFilters(WIDE_ROWS, WIDE_PARTIAL);
    }

    /// Filters on the `key` of a file of `rows` rows which leave out the first or the last `partial`
    /// rows, part of a row group, with the first row and the end of the rows they keep.
    private static Stream<Arguments> partialRowGroupFilters(long rows, long partial) {
        return Stream.of(
                // part of the first row group, then fully matching ones
                Arguments.of(FilterPredicate.gtEq("key", partial), partial, rows),
                // fully matching row groups, then part of the last
                Arguments.of(FilterPredicate.lt("key", rows - partial), 0L, rows - partial),
                // part of the first and of the last, fully matching ones between
                Arguments.of(FilterPredicate.and(FilterPredicate.gtEq("key", partial),
                        FilterPredicate.lt("key", rows - partial)), partial, rows - partial));
    }

    @ParameterizedTest
    @Tag("auto-batch-size")
    @MethodSource("partialRowGroupFilters")
    @Timeout(value = 30, unit = TimeUnit.SECONDS)
    void columnReadersReadPastAFullyMatchingRowGroupAfterAPartialOne(FilterPredicate filter, long from, long to)
            throws Exception {
        assertColumnReadersRead(longFixture(), ColumnProjection.columns("value"), filter, from, to);
    }

    @ParameterizedTest
    @MethodSource("partialWideRowGroupFilters")
    @Timeout(value = 30, unit = TimeUnit.SECONDS)
    void columnReadersReadWideRowsPastAFullyMatchingRowGroupAfterAPartialOne(FilterPredicate filter, long from,
            long to) throws Exception {
        assertColumnReadersRead(wideFixture(), ColumnProjection.columns("value", "wide"), filter, from, to);
    }

    private static void assertColumnReadersRead(Path file, ColumnProjection projection, FilterPredicate filter,
            long from, long to) throws IOException {
        long next = from;
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(file));
             ColumnReaders columns = reader.buildColumnReaders(projection)
                     .filter(filter)
                     .build()) {
            while (columns.nextBatch()) {
                long[] values = columns.getColumnReader("value").getLongs();
                for (int i = 0; i < columns.getRecordCount(); i++) {
                    assertValue(next, values[i]);
                    next++;
                }
            }
        }
        assertThat(next).isEqualTo(to);
    }

    @ParameterizedTest
    @Tag("auto-batch-size")
    @MethodSource("partialRowGroupFilters")
    @Timeout(value = 30, unit = TimeUnit.SECONDS)
    void rowReaderReadsPastAFullyMatchingRowGroupAfterAPartialOne(FilterPredicate filter, long from, long to)
            throws Exception {
        assertRowReaderReads(longFixture(), ColumnProjection.columns("value"), filter, from, to);
    }

    @ParameterizedTest
    @MethodSource("partialWideRowGroupFilters")
    @Timeout(value = 30, unit = TimeUnit.SECONDS)
    void rowReaderReadsWideRowsPastAFullyMatchingRowGroupAfterAPartialOne(FilterPredicate filter, long from, long to)
            throws Exception {
        assertRowReaderReads(wideFixture(), ColumnProjection.columns("value", "wide"), filter, from, to);
    }

    private static void assertRowReaderReads(Path file, ColumnProjection projection, FilterPredicate filter,
            long from, long to) throws IOException {
        long next = from;
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(file));
             RowReader rows = reader.buildRowReader()
                     .projection(projection)
                     .filter(filter)
                     .build()) {
            while (rows.hasNext()) {
                rows.next();
                assertValue(next, rows.getLong("value"));
                next++;
            }
        }
        assertThat(next).isEqualTo(to);
    }

    /// Describes the assertion only for a value that fails it, as the reads return millions of rows.
    private static void assertValue(long row, long actual) {
        if (actual != value(row)) {
            assertThat(actual).as("row " + row).isEqualTo(value(row));
        }
    }

    /// Writes [#longFixture] on first use, so that the tests not reading it do not pay for it.
    private static synchronized Path longFixture() throws IOException {
        if (longFixture == null) {
            FileSchema schema = FileSchema.builder("schema")
                    .primitive("key", PhysicalType.INT64, RepetitionType.REQUIRED)
                    .primitive("value", PhysicalType.INT64, RepetitionType.REQUIRED)
                    .build();
            long[] keys = new long[LONG_ROWS_PER_GROUP];
            long[] values = new long[LONG_ROWS_PER_GROUP];
            Path path = dir.resolve("filter_only_long.parquet");
            try (ParquetFileWriter writer = ParquetFileWriter.create(OutputFile.of(path), schema)) {
                for (int rg = 0; rg < LONG_ROW_GROUPS; rg++) {
                    for (int i = 0; i < LONG_ROWS_PER_GROUP; i++) {
                        long key = (long) rg * LONG_ROWS_PER_GROUP + i;
                        keys[i] = key;
                        values[i] = value(key);
                    }
                    writer.columnWriter().writeBatch(batch -> {
                        batch.longs("key", keys);
                        batch.longs("value", values);
                    });
                    writer.endRowGroup();
                }
            }
            longFixture = path;
        }
        return longFixture;
    }

    /// Writes, on first use, a file of `WIDE_ROW_GROUPS` row groups of `WIDE_ROWS_PER_GROUP` rows, with
    /// the `key` and `value` of [#longFixture] and `wide`, a list of 2048 equal `INT64` values. The
    /// look-ahead is a budget of decoded bytes, which `wide` spends within about half of the rows whatever the batch
    /// size, so that few rows make a read longer than the look-ahead at a small batch capacity too. A
    /// wide binary column would not do: its reads end every batch at the row group.
    private static Path wideFixture() throws IOException {
        FileSchema schema = FileSchema.builder("schema")
                .primitive("key", PhysicalType.INT64, RepetitionType.REQUIRED)
                .primitive("value", PhysicalType.INT64, RepetitionType.REQUIRED)
                .list("wide", RepetitionType.REQUIRED,
                        element -> element.primitive(PhysicalType.INT64, RepetitionType.REQUIRED))
                .build();
        Path path = dir.resolve("filter_only_wide.parquet");
        if (Files.exists(path)) {
            return path;
        }
        WriterConfig config = WriterConfig.builder().rowGroupTargetRows(WIDE_ROWS_PER_GROUP).build();
        long[] wide = new long[2048];
        try (ParquetFileWriter writer = ParquetFileWriter.create(OutputFile.of(path), schema, config)) {
            for (int i = 0; i < WIDE_ROWS; i++) {
                final long key = i;
                writer.rowWriter().writeRow(row -> row.setLong("key", key).setLong("value", value(key))
                        .setList("wide", list -> {
                            for (long element : wide) {
                                list.addLong(element);
                            }
                        }));
            }
        }
        return path;
    }

    // ==================== Helpers ====================

    /// Asserts that `column` of `file` was not read in the first row group and was read in
    /// the second, which statistics left to the record filter. `payloadColumn`, read in both,
    /// shows the reads of the first row group were recorded at all.
    private void assertSkipped(CountingInputFile file, String column, String payloadColumn)
            throws IOException {
        assertSkipped(file, column, payloadColumn, 0);
    }

    /// As [#assertSkipped(CountingInputFile, String, String)], with the fully matching row
    /// group at `skippedRowGroup`; the undecided one is always row group 1.
    private void assertSkipped(CountingInputFile file, String column, String payloadColumn,
            int skippedRowGroup) throws IOException {
        assertThat(chunkRead(file, payloadColumn, skippedRowGroup))
                .as("payload column read in row group " + skippedRowGroup).isTrue();
        assertThat(chunkRead(file, column, skippedRowGroup))
                .as("filter-only column read in row group " + skippedRowGroup).isFalse();
        assertThat(chunkRead(file, column, 1)).as("filter-only column read in row group 1").isTrue();
    }

    /// Asserts that `column` of `file` was not read in row group 1, which statistics proved
    /// to match in full, and was read in row groups 0 and 2, which they left undecided.
    private void assertSkippedBetween(CountingInputFile file, String column, String payloadColumn)
            throws IOException {
        assertThat(chunkRead(file, payloadColumn, 1)).as("payload column read in row group 1").isTrue();
        assertThat(chunkRead(file, column, 1)).as("filter-only column read in row group 1").isFalse();
        assertThat(chunkRead(file, column, 0)).as("filter-only column read in row group 0").isTrue();
        assertThat(chunkRead(file, column, 2)).as("filter-only column read in row group 2").isTrue();
    }

    /// Whether a read other than a pruning read overlapped the chunk of the leaf `column` in
    /// row group `rowGroupIndex` of `file`. A column's chunk is fetched before any of its rows
    /// is decoded, so every read the reader needed is recorded by the time it returns.
    private boolean chunkRead(CountingInputFile file, String column, int rowGroupIndex) throws IOException {
        return chunkReads(file, column, rowGroupIndex).anyMatch(r -> !r.reason().contains("pruning"));
    }

    /// The reads, pruning reads included, that overlapped the chunk of the leaf `column` in row
    /// group `rowGroupIndex` of `file`.
    private Stream<CountingInputFile.Read> chunkReads(CountingInputFile file, String column, int rowGroupIndex)
            throws IOException {
        ColumnMetaData chunk = chunk(file, column, rowGroupIndex);
        long start = chunk.dictionaryPageOffset() != null ? chunk.dictionaryPageOffset() : chunk.dataPageOffset();
        long end = start + chunk.totalCompressedSize();
        return file.reads().stream().filter(r -> r.offset() < end && r.end() > start);
    }

    private ColumnMetaData chunk(CountingInputFile file, String column, int rowGroupIndex)
            throws IOException {
        Path path = file == flatFile ? flatFixture : nestedFixture;
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(path))) {
            return reader.getFileMetaData().rowGroups().get(rowGroupIndex).columns().stream()
                    .map(ColumnChunk::metaData)
                    .filter(c -> c.pathInSchema().leafName().equals(column))
                    .findFirst()
                    .orElseThrow();
        }
    }
}
