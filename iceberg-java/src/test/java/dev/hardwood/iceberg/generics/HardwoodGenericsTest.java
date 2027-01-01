/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.iceberg.generics;

import java.io.IOException;
import java.io.OutputStream;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.IntFunction;
import java.util.stream.IntStream;
import java.util.stream.LongStream;

import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.MetadataColumns;
import org.apache.iceberg.PartitionData;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.types.Types;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import dev.hardwood.OutputFile;
import dev.hardwood.iceberg.generics.HardwoodGenerics.ScanBuilder;
import dev.hardwood.iceberg.generics.internal.BatchRecord;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.schema.FileSchema;
import dev.hardwood.writer.ParquetFileWriter;
import jdk.jfr.Recording;
import jdk.jfr.consumer.RecordingFile;

import static org.apache.iceberg.types.Types.NestedField.optional;
import static org.apache.iceberg.types.Types.NestedField.required;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;

/// Compares what [HardwoodGenerics] returns with what `IcebergGenerics` does for the same scan. A
/// record's class tells which reader served its file.
class HardwoodGenericsTest {

    private static final int ROWS = 1_000;

    private static final Schema ALL_TYPES = new Schema(
            required(1, "id", Types.LongType.get()),
            optional(2, "i", Types.IntegerType.get()),
            optional(3, "l", Types.LongType.get()),
            optional(4, "f", Types.FloatType.get()),
            optional(5, "d", Types.DoubleType.get()),
            optional(6, "b", Types.BooleanType.get()),
            optional(7, "s", Types.StringType.get()),
            optional(8, "date", Types.DateType.get()),
            optional(9, "time", Types.TimeType.get()),
            optional(10, "ts", Types.TimestampType.withoutZone()),
            optional(11, "tstz", Types.TimestampType.withZone()),
            optional(12, "tsn", Types.TimestampNanoType.withoutZone()),
            optional(13, "tstzn", Types.TimestampNanoType.withZone()),
            optional(14, "bin", Types.BinaryType.get()),
            optional(15, "fixed", Types.FixedType.ofLength(3)),
            optional(16, "uuid", Types.UUIDType.get()),
            optional(17, "dec9", Types.DecimalType.of(9, 2)),
            optional(18, "dec18", Types.DecimalType.of(18, 4)),
            optional(19, "dec38", Types.DecimalType.of(38, 6)));

    private static final Schema TWO_COLUMNS = new Schema(
            required(1, "id", Types.LongType.get()),
            optional(2, "x", Types.IntegerType.get()));

    private final Tables tables = new Tables();

    @AfterEach
    void closeTables() throws IOException {
        tables.close();
    }

    /// Values on both sides of zero, `NaN`, the two zeros, nulls in every seventh row and characters
    /// outside the basic plane.
    private static Record allTypes(Table table, int i) {
        long v = i - ROWS / 2;
        LocalDateTime time = LocalDateTime.of(1969, 12, 31, 23, 0).plusSeconds(v * 7).plusNanos(i * 1_000L);
        Record record = Tables.record(table, (long) i, (int) v, v * 10_000_000_000L,
                i % 50 == 1 ? Float.NaN : i % 50 == 2 ? -0.0f : i % 50 == 3 ? 0.0f : v / 4f,
                i % 50 == 1 ? Double.NaN : i % 50 == 2 ? -0.0 : i % 50 == 3 ? 0.0 : v / 8.0,
                i % 3 == 0, i % 50 == 4 ? "\uD83D\uDE00" + i : i % 50 == 5 ? "\uFFFD" + i : "s" + i % 40,
                LocalDate.ofEpochDay(v), LocalTime.ofNanoOfDay(i * 1_234_567_000L), time, time.atOffset(ZoneOffset.UTC),
                time.plusNanos(i), time.plusNanos(i).atOffset(ZoneOffset.UTC),
                ByteBuffer.wrap(new byte[] { (byte) i, (byte) (i >> 8) }), new byte[] { (byte) i, 1, 2 },
                new UUID(i * 31L, i), BigDecimal.valueOf(v, 2), BigDecimal.valueOf(v * 1_000_003, 4),
                new BigDecimal("12345678901234567890.123456").multiply(BigDecimal.valueOf(v)));
        if (i % 7 == 0) {
            for (int field = 1; field < record.size(); field++) {
                record.set(field, null);
            }
        }
        return record;
    }

    private static List<Record> records(int count, IntFunction<Record> record) {
        return new ArrayList<>(IntStream.range(0, count).mapToObj(record).toList());
    }

    private Table allTypes(Map<String, String> properties) throws IOException {
        Table table = tables.create(ALL_TYPES, PartitionSpec.unpartitioned(), 3, properties);
        tables.append(table, records(ROWS, i -> allTypes(table, i)));
        return table;
    }

    private Table twoColumns(int formatVersion) {
        return tables.create(TWO_COLUMNS, formatVersion);
    }

    private static Record twoColumns(Table table, int i) {
        return Tables.record(table, (long) i, i % 10 == 9 ? null : i % 100);
    }

    /// Scans with both, and asserts that the records are equal and were read by Hardwood.
    static List<List<Object>> assertSame(Table table, Expression filter, String... columns) throws IOException {
        return assertSame(table, filter, filter, columns);
    }

    /// @param icebergFilter the filter for which `IcebergGenerics` returns what `filter` does in SQL
    static List<List<Object>> assertSame(Table table, Expression filter, Expression icebergFilter,
            String... columns) throws IOException {
        IcebergGenerics.ScanBuilder expected = IcebergGenerics.read(table).where(icebergFilter);
        ScanBuilder actual = HardwoodGenerics.read(table).where(filter);
        if (columns.length > 0) {
            expected.select(columns);
            actual.select(columns);
        }
        return assertSame(expected, actual, true);
    }

    static List<List<Object>> assertSame(IcebergGenerics.ScanBuilder iceberg, ScanBuilder hardwood,
            boolean byHardwood) throws IOException {
        try (CloseableIterable<Record> expected = iceberg.build(); CloseableIterable<Record> actual = hardwood.build()) {
            List<Record> records = new ArrayList<>();
            actual.forEach(records::add);
            assertThat(records).allMatch(record -> record instanceof BatchRecord == byHardwood);
            List<List<Object>> values = Tables.values(records);
            // Iceberg plans the manifests of a scan in parallel, so the order of the files varies
            assertThat(sorted(values)).isEqualTo(sorted(Tables.values(
                    byHardwood ? CloseableIterable.transform(expected, r -> withoutAddedPosition(r, records)) : expected)));
            return values;
        }
    }

    /// Iceberg leaves the row index it reads to apply deletes in the records, as their last field.
    private static Record withoutAddedPosition(Record record, List<Record> records) {
        List<Types.NestedField> fields = record.struct().fields();
        if (records.isEmpty() || records.get(0).size() != fields.size() - 1
                || fields.getLast().fieldId() != MetadataColumns.ROW_POSITION.fieldId()) {
            return record;
        }
        Record cut = GenericRecord.create(Types.StructType.of(fields.subList(0, fields.size() - 1)));
        for (int i = 0; i < cut.size(); i++) {
            cut.set(i, record.get(i));
        }
        return cut;
    }

    private static List<List<Object>> sorted(List<List<Object>> rows) {
        return rows.stream().sorted(Comparator.comparing(List::toString)).toList();
    }

    @ParameterizedTest
    @ValueSource(booleans = { true, false })
    void everyFlatTypeReadsTheSame(boolean dictionary) throws IOException {
        Map<String, String> properties = new HashMap<>(Tables.SMALL_ROW_GROUPS);
        properties.put("write.parquet.dict-size-bytes", dictionary ? "1048576" : "1");

        List<List<Object>> rows = assertSame(allTypes(properties), Expressions.alwaysTrue());

        assertThat(rows).extracting(row -> row.get(0)).isEqualTo(LongStream.range(0, ROWS).boxed().toList());
    }

    /// @param iceberg the filter for which `IcebergGenerics` returns what `filter` does in SQL
    private record Filter(Expression filter, Expression iceberg) {

        /// A filter on `column` no null matches.
        static Filter of(String column, Expression filter) {
            return new Filter(filter, Expressions.and(Expressions.notNull(column), filter));
        }

        /// A filter on a floating-point `column` that matches `NaN`, the largest value. `isNaN` keeps
        /// Iceberg's reader from skipping the row groups whose other values do not match.
        static Filter matchingNaN(String column, Expression filter) {
            return new Filter(filter, Expressions.or(Expressions.isNaN(column), filter));
        }

        static Filter of(Expression filter) {
            return new Filter(filter, filter);
        }
    }

    private static List<Filter> filters() {
        List<Filter> filters = new ArrayList<>();
        Map<String, Object> literals = new HashMap<>();
        literals.put("i", 20);
        literals.put("l", 200_000_000_000L);
        literals.put("s", "s25");
        literals.put("date", "1970-01-21");
        literals.put("time", "00:05:00");
        literals.put("ts", "1969-12-31T23:10:00");
        literals.put("tstz", "1969-12-31T23:10:00+00:00");
        literals.put("tsn", "1969-12-31T23:10:00.000600600");
        literals.put("tstzn", "1969-12-31T23:10:00.000600600+00:00");
        literals.put("fixed", ByteBuffer.wrap(new byte[] { 40, 1, 2 }));
        literals.put("bin", ByteBuffer.wrap(new byte[] { 40, 1 }));
        literals.put("dec9", new BigDecimal("0.20"));
        literals.put("dec18", new BigDecimal("400.0012"));
        literals.put("dec38", new BigDecimal("246913578024691357802.469120"));
        literals.forEach((name, value) -> {
            for (Expression filter : List.of(Expressions.lessThan(name, value),
                    Expressions.lessThanOrEqual(name, value), Expressions.greaterThan(name, value),
                    Expressions.greaterThanOrEqual(name, value), Expressions.equal(name, value),
                    Expressions.notEqual(name, value), Expressions.in(name, value, value),
                    Expressions.notIn(name, value, value), Expressions.not(Expressions.lessThan(name, value)),
                    Expressions.not(Expressions.greaterThan(name, value)), Expressions.not(Expressions.equal(name, value)))) {
                filters.add(Filter.of(name, filter));
            }
            filters.add(Filter.of(Expressions.isNull(name)));
            filters.add(Filter.of(Expressions.notNull(name)));
            filters.add(Filter.of(Expressions.or(Expressions.isNull(name), Expressions.lessThan(name, value))));
        });
        for (String name : List.of("f", "d")) {
            for (double value : new double[] { 0.0, -0.0, 5.0 }) {
                filters.add(Filter.of(name, Expressions.equal(name, value)));
                filters.add(Filter.of(name, Expressions.notEqual(name, value)));
                filters.add(Filter.of(name, Expressions.lessThan(name, value)));
                filters.add(Filter.of(name, Expressions.lessThanOrEqual(name, value)));
                filters.add(Filter.matchingNaN(name, Expressions.greaterThan(name, value)));
                filters.add(Filter.matchingNaN(name, Expressions.greaterThanOrEqual(name, value)));
                filters.add(Filter.matchingNaN(name, Expressions.not(Expressions.lessThan(name, value))));
                filters.add(Filter.of(name, Expressions.in(name, value, 1.0)));
                filters.add(Filter.of(name, Expressions.notIn(name, value, 1.0)));
            }
            filters.add(Filter.of(name, Expressions.isNaN(name)));
            filters.add(Filter.of(name, Expressions.notNaN(name)));
        }
        filters.add(Filter.of("b", Expressions.equal("b", true)));
        filters.add(Filter.of("b", Expressions.notEqual("b", true)));
        filters.add(Filter.of("uuid", Expressions.equal("uuid", new UUID(310, 10))));
        filters.add(Filter.of("uuid", Expressions.in("uuid", new UUID(310, 10), new UUID(341, 11))));
        filters.add(Filter.of("i", Expressions.in("i", 1, 2, 3, 400)));
        filters.add(Filter.of("i", Expressions.notIn("i", 1, 2, 3, 400)));
        filters.add(Filter.of("l", Expressions.in("l", 10_000_000_000L, 20_000_000_000L)));
        for (Expression filter : List.of(Expressions.in("s", "s1", "s2", "none"), Expressions.startsWith("s", "s3"),
                Expressions.notStartsWith("s", "s3"), Expressions.not(Expressions.startsWith("s", "s3")),
                Expressions.greaterThan("s", "\uFFFD"), Expressions.lessThan("s", "\uD83D\uDE00"),
                Expressions.equal(Expressions.truncate("s", 1), "s"),
                Expressions.notEqual(Expressions.truncate("s", 2), "s1"))) {
            filters.add(Filter.of("s", filter));
        }
        filters.add(Filter.of("i", Expressions.equal(Expressions.bucket("i", 16), 3)));
        filters.add(Filter.of("uuid", Expressions.equal(Expressions.bucket("uuid", 16), 3)));
        filters.add(Filter.of("date", Expressions.lessThan(Expressions.year("date"), 0)));
        filters.add(Filter.of("date", Expressions.greaterThan(Expressions.month("date"), 3)));
        filters.add(Filter.of("ts", Expressions.equal(Expressions.day("ts"), "1969-12-31")));
        filters.add(Filter.of("tstz", Expressions.notEqual(Expressions.hour("tstz"), -1)));
        filters.add(Filter.of(Expressions.or(Expressions.equal("i", 3), Expressions.isNaN("d"))));
        filters.add(Filter.of(Expressions.or(Expressions.equal("i", 3), Expressions.equal("s", "s7"))));
        filters.add(new Filter(Expressions.not(Expressions.and(Expressions.equal("i", 3), Expressions.lessThan("id", 900L))),
                Expressions.or(Expressions.and(Expressions.notNull("i"), Expressions.notEqual("i", 3)),
                        Expressions.greaterThanOrEqual("id", 900L))));
        filters.add(Filter.of(Expressions.alwaysFalse()));
        return filters;
    }

    /// With one row group, and with several that hold only some of the values each.
    @ParameterizedTest
    @ValueSource(booleans = { true, false })
    void everyFilterReturnsTheRowsSqlDoes(boolean smallRowGroups) throws IOException {
        Table table = allTypes(smallRowGroups ? Tables.SMALL_ROW_GROUPS : Map.of("write.parquet.page-row-limit", "20"));
        for (Filter filter : filters()) {
            try {
                assertSame(table, filter.filter(), filter.iceberg());
            }
            catch (AssertionError | RuntimeException e) {
                throw new AssertionError("filter " + filter.filter(), e);
            }
        }
    }

    /// `IcebergGenerics` returns the null of 3 for `lessThan`, not that of 1, and both for `notEqual`.
    @Test
    void aNullMatchesNoComparisonWhateverElseItsFileHolds() throws IOException {
        Table table = twoColumns(2);
        tables.append(table, List.of(Tables.record(table, 1L, null), Tables.record(table, 2L, 50)));
        tables.append(table, List.of(Tables.record(table, 3L, null), Tables.record(table, 4L, 5)));

        assertThat(ids(table, Expressions.lessThan("x", 10))).containsExactly(4L);
        assertThat(ids(table, Expressions.notEqual("x", 5))).containsExactly(2L);
        assertThat(ids(table, Expressions.or(Expressions.isNull("x"), Expressions.lessThan("x", 10))))
                .containsExactlyInAnyOrder(1L, 3L, 4L);
    }

    private static List<Object> ids(Table table, Expression filter) throws IOException {
        try (CloseableIterable<Record> records = HardwoodGenerics.read(table).where(filter).build()) {
            return Tables.values(records).stream().map(row -> row.get(0)).toList();
        }
    }

    @Test
    void aNaNIsTheLargestValueWhateverElseItsFileHolds() throws IOException {
        Table table = tables.create(new Schema(required(1, "id", Types.LongType.get()),
                optional(2, "x", Types.DoubleType.get())), 2);
        tables.append(table, List.of(Tables.record(table, 1L, Double.NaN), Tables.record(table, 2L, 1.0)));
        tables.append(table, List.of(Tables.record(table, 3L, Double.NaN), Tables.record(table, 4L, 9.0)));
        tables.append(table, List.of(Tables.record(table, 5L, Double.NaN), Tables.record(table, 6L, null)));

        for (Expression filter : List.of(Expressions.greaterThan("x", 5.0), Expressions.greaterThanOrEqual("x", 5.0),
                Expressions.not(Expressions.lessThan("x", 5.0)))) {
            assertThat(ids(table, filter)).containsExactlyInAnyOrder(1L, 3L, 4L, 5L);
        }
        assertThat(ids(table, Expressions.lessThan("x", 5.0))).containsExactly(2L);
        assertThat(ids(table, Expressions.and(Expressions.notNaN("x"), Expressions.greaterThan("x", 5.0))))
                .containsExactly(4L);
        try (CloseableIterable<Record> records = HardwoodGenerics.read(table).select("id")
                .where(Expressions.greaterThan("X", 5.0)).caseInsensitive().build()) {
            assertThat(Tables.values(records)).extracting(row -> row.get(0)).containsExactlyInAnyOrder(1L, 3L, 4L, 5L);
        }
    }

    /// The name of a filter's column need not be among those of the projection, if no file is left whose
    /// rows have to be checked.
    @Test
    void aFilterOnAColumnOutsideTheProjectionMatchesNaN() throws IOException {
        Schema schema = new Schema(required(1, "id", Types.LongType.get()), optional(2, "x", Types.DoubleType.get()));
        Table table = tables.create(schema, PartitionSpec.builderFor(schema).identity("x").build(), 2, Map.of());
        long id = 1;
        for (double x : new double[] { Double.NaN, 1.0, 9.0 }) {
            PartitionData partition = new PartitionData(table.spec().partitionType());
            partition.set(0, x);
            tables.append(table, FileFormat.PARQUET, partition, List.of(Tables.record(table, id++, x)));
        }

        try (CloseableIterable<Record> records = HardwoodGenerics.read(table)
                .where(Expressions.greaterThan("x", 5.0)).project(schema.select("id")).build()) {
            assertThat(Tables.values(records)).containsExactlyInAnyOrder(List.of(1L), List.of(3L));
        }
    }

    /// `IcebergGenerics` skips the files that hold the values, which have both signs as Iceberg
    /// compares them.
    @ParameterizedTest
    @ValueSource(booleans = { true, false })
    void aUuidIsFoundWhateverElseItsFileHolds(boolean partitioned) throws IOException {
        Schema schema = new Schema(required(1, "id", Types.LongType.get()), optional(2, "u", Types.UUIDType.get()),
                required(3, "p", Types.IntegerType.get()));
        PartitionSpec spec = partitioned ? PartitionSpec.builderFor(schema).identity("p").build()
                : PartitionSpec.unpartitioned();
        Table table = tables.create(schema, spec, 2, Tables.SMALL_ROW_GROUPS);
        IntFunction<UUID> uuid = i -> new UUID(((long) i << 54) + i, i);
        for (int p : new int[] { 1, 2 }) {
            PartitionData partition = new PartitionData(table.spec().partitionType());
            if (partitioned) {
                partition.set(0, p);
            }
            tables.append(table, FileFormat.PARQUET, partitioned ? partition : null,
                    records(ROWS, i -> Tables.record(table, (long) i, i == 0 ? null : uuid.apply(i), p)));
        }

        for (int i : new int[] { 1, 400, 511, 512, 777, ROWS - 1 }) {
            long id = i;
            assertThat(ids(table, Expressions.and(Expressions.equal("p", 2), Expressions.equal("u", uuid.apply(i)))))
                    .containsExactly(id);
            assertThat(ids(table, Expressions.or(Expressions.equal("u", uuid.apply(i).toString()),
                    Expressions.in("u", uuid.apply(5), uuid.apply(900))))).containsExactlyInAnyOrder(id, id, 5L, 5L, 900L, 900L);
        }
        assertThat(ids(table, Expressions.equal("u", new UUID(1, 2)))).isEmpty();
        assertThat(ids(table, Expressions.notEqual("u", uuid.apply(1)))).hasSize(2 * (ROWS - 2));
        assertThat(ids(table, Expressions.not(Expressions.in("u", uuid.apply(1), uuid.apply(2)))))
                .hasSize(2 * (ROWS - 3));
    }

    /// The filter for planning has no condition left on a required `uuid`.
    @Test
    void aFilterOnARequiredUuidOutsideTheProjectionReadsIt() throws IOException {
        Types.StructType struct = Types.StructType.of(required(4, "u", Types.UUIDType.get()));
        Table table = tables.create(new Schema(required(1, "id", Types.LongType.get()),
                required(2, "u", Types.UUIDType.get()), required(3, "s", struct)), 2);
        tables.append(table, records(10, i -> {
            Record nested = GenericRecord.create(table.schema().findType("s").asStructType());
            nested.set(0, new UUID(i, 2));
            return Tables.record(table, (long) i, new UUID(i, 1), nested);
        }));

        assertThat(assertSame(table, Expressions.equal("u", new UUID(7, 1)), "id")).hasSize(1);
        assertThat(assertSame(table, Expressions.equal("s.u", new UUID(7, 2)), "id")).hasSize(1);
    }

    @Test
    void aUuidIsNotComparedByOrder() {
        Table table = tables.create(new Schema(optional(1, "u", Types.UUIDType.get())), 2);
        ScanBuilder scan = HardwoodGenerics.read(table)
                .where(Expressions.not(Expressions.lessThan("u", new UUID(0, 1))));

        assertThatThrownBy(scan::build).isInstanceOf(UnsupportedOperationException.class)
                .hasMessage("Filter compares uuid column 'u' by order, only equality is supported");
    }

    /// Iceberg binds a comparison with such a literal to true or false for every row.
    @Test
    void aLiteralOutsideTheRangeOfTheColumnMatchesNoNullOrNaN() throws IOException {
        Table table = tables.create(new Schema(required(1, "id", Types.LongType.get()),
                optional(2, "i", Types.IntegerType.get()), optional(3, "f", Types.FloatType.get())), 2);
        tables.append(table, List.of(Tables.record(table, 1L, 7, 7f), Tables.record(table, 2L, null, null),
                Tables.record(table, 3L, 8, Float.NaN)));

        assertThat(ids(table, Expressions.greaterThan("i", -3_000_000_000L))).containsExactly(1L, 3L);
        assertThat(ids(table, Expressions.lessThan("i", 3_000_000_000L))).containsExactly(1L, 3L);
        assertThat(ids(table, Expressions.notEqual("i", 3_000_000_000L))).containsExactly(1L, 3L);
        assertThat(ids(table, Expressions.greaterThan("f", -1e300))).containsExactly(1L, 3L);
        assertThat(ids(table, Expressions.greaterThan("f", 1e300))).containsExactly(3L);
        assertThat(ids(table, Expressions.lessThan("f", 1e300))).containsExactly(1L);
    }

    @Test
    void aFilterSkipsTheRowGroupsItCannotMatch(@TempDir Path directory) throws IOException {
        Table table = allTypes(Tables.SMALL_ROW_GROUPS);
        String file = table.currentSnapshot().addedDataFiles(table.io()).iterator().next().location();

        assertThat(skippedRowGroups(directory, file,
                () -> assertThat(assertSame(table, Expressions.equal("id", 777L), "id")).isEqualTo(List.of(List.of(777L)))))
                .containsExactly("4 of 5");
    }

    /// Of the row groups {1.0}, {NaN} and {9.0}, only the first proves by its `NaN` count and its
    /// bounds that it holds no larger value.
    @Test
    void aFilterSkipsTheRowGroupsWithoutNaNItCannotMatch(@TempDir Path directory) throws IOException {
        Path file = directory.resolve("nan-counts.parquet");
        FileSchema schema = FileSchema.builder("table")
                .primitive("x", PhysicalType.DOUBLE, RepetitionType.OPTIONAL, column -> column.fieldId(1)).build();
        try (ParquetFileWriter writer = ParquetFileWriter.create(OutputFile.of(file), schema)) {
            for (double value : new double[] { 1.0, Double.NaN, 9.0 }) {
                writer.rowWriter().writeRow(row -> row.setDouble("x", value));
                writer.endRowGroup();
            }
        }
        Table table = tables.create(new Schema(optional(1, "x", Types.DoubleType.get())), 2);
        String location = table.location() + "/nan-counts.parquet";
        try (OutputStream out = table.io().newOutputFile(location).create()) {
            Files.copy(file, out);
        }
        table.newAppend().appendFile(DataFiles.builder(PartitionSpec.unpartitioned()).withPath(location)
                .withFormat(FileFormat.PARQUET).withFileSizeInBytes(Files.size(file)).withRecordCount(3).build()).commit();

        assertThat(skippedRowGroups(directory, location,
                () -> assertThat(ids(table, Expressions.greaterThan("x", 5.0))).containsExactly(Double.NaN, 9.0)))
                .containsExactly("1 of 3");
    }

    /// The row groups of `file` each read of `scan` skipped by their statistics.
    static List<String> skippedRowGroups(Path directory, String file, ThrowingCallable scan) throws IOException {
        Path events = directory.resolve("events.jfr");
        try (Recording recording = new Recording()) {
            recording.enable("dev.hardwood.RowGroupFilter");
            recording.start();
            assertThatCode(scan).doesNotThrowAnyException();
            recording.dump(events);
        }
        return RecordingFile.readAllEvents(events).stream()
                .filter(event -> event.getEventType().getName().equals("dev.hardwood.RowGroupFilter")
                        && file.equals(event.getString("file")))
                .map(event -> event.getInt("rowGroupsSkipped") + " of " + event.getInt("totalRowGroups")).toList();
    }

    @Test
    void columnsAreReadInTheSelectedOrderIgnoringCase() throws IOException {
        Table table = allTypes(Tables.SMALL_ROW_GROUPS);
        Schema schema = new Schema(ALL_TYPES.findField("s"), ALL_TYPES.findField("id"));

        assertSame(IcebergGenerics.read(table).project(schema), HardwoodGenerics.read(table).project(schema), true);
        assertSame(IcebergGenerics.read(table).caseInsensitive().where(Expressions.equal("ID", 5L)).select("S"),
                HardwoodGenerics.read(table).caseInsensitive().where(Expressions.equal("ID", 5L)).select("S"), true);
    }

    @Test
    void everySplitOfAFileReturnsItsRowsOnce() throws IOException {
        Table table = twoColumns(2);
        DataFile file = tables.append(table, records(ROWS, i -> twoColumns(table, i)));
        assertThat(file.splitOffsets()).hasSize(5);
        table.updateProperties().set("read.split.target-size", "1").set("read.split.open-file-cost", "1").commit();

        assertThat(assertSame(table, Expressions.alwaysTrue())).hasSize(ROWS);
        tables.deletePositions(table, file, 0, 199, 200, 999);
        assertThat(assertSame(table, Expressions.greaterThan("x", 5))).isNotEmpty();
    }

    @Test
    void positionDeletesApplyToFilteredReads() throws IOException {
        Table table = twoColumns(2);
        DataFile first = tables.append(table, records(ROWS, i -> twoColumns(table, i)));
        DataFile second = tables.append(table, records(ROWS, i -> twoColumns(table, i)));
        tables.deletePositions(table, first, LongStream.range(0, ROWS).filter(i -> i % 3 == 0).toArray());
        tables.deletePositions(table, second, 42, 542);

        assertThat(assertSame(table, Expressions.alwaysTrue())).hasSize(ROWS - 334 + ROWS - 2);
        // 42, 142, .., 942 of each file: the first file loses 42, 342 and 642 and 942, the second two
        assertThat(assertSame(table, Expressions.equal("x", 42))).hasSize(10 - 4 + 10 - 2);
    }

    @Test
    void deletionVectorsApply() throws IOException {
        Table table = twoColumns(3);
        DataFile file = tables.append(table, records(ROWS, i -> twoColumns(table, i)));
        tables.deleteByVector(table, file, 42, 542, 999);

        assertThat(assertSame(table, Expressions.alwaysTrue())).hasSize(ROWS - 3);
        assertThat(assertSame(table, Expressions.equal("x", 42))).hasSize(8);
    }

    /// Every scan reads no column of the file, so the footer and the deletes decide the rows, the
    /// first selecting only what has one value in the file.
    @Test
    void positionDeletesApplyToScansWithoutColumnsOfTheFile() throws IOException {
        PartitionSpec spec = PartitionSpec.builderFor(TWO_COLUMNS).identity("x").build();
        Table table = tables.create(TWO_COLUMNS, spec, 3, Tables.SMALL_ROW_GROUPS);
        PartitionData partition = new PartitionData(table.spec().partitionType());
        partition.set(0, 1);
        DataFile file = tables.append(table, FileFormat.PARQUET, partition,
                records(ROWS, i -> Tables.record(table, (long) i, 1)));
        tables.deleteByVector(table, file, LongStream.range(0, ROWS)
                .filter(i -> i % 20 == 0 || i >= 190 && i < 410 || i == 999).toArray());
        table.updateProperties().set("read.split.target-size", "1").set("read.split.open-file-cost", "1").commit();
        int left = ROWS - 50 - 209 - 1;

        assertThat(assertSame(table, Expressions.alwaysTrue(), "x")).hasSize(left);
        Schema metadata = new Schema(MetadataColumns.ROW_POSITION, TWO_COLUMNS.findField("x"));
        assertThat(assertSame(IcebergGenerics.read(table).project(metadata),
                HardwoodGenerics.read(table).project(metadata), true)).hasSize(left);
    }

    @Test
    void positionAndEqualityDeletesApplyTogether() throws IOException {
        Table table = twoColumns(2);
        DataFile file = tables.append(table, records(ROWS, i -> twoColumns(table, i)));
        tables.deletePositions(table, file, 42, 142, 500);
        tables.deleteEqual(table, "x", 42, 43);

        // 42 and 142 have the x 42, 500 does not
        assertThat(assertSame(table, Expressions.alwaysTrue(), "id")).hasSize(ROWS - 20 - 1);
        Schema position = new Schema(MetadataColumns.ROW_POSITION, TWO_COLUMNS.findField("id"));
        assertThat(assertSame(IcebergGenerics.read(table).project(position),
                HardwoodGenerics.read(table).project(position), true)).hasSize(ROWS - 20 - 1);
    }

    /// The deleted column is not selected, so the scan reads it for the deletes only.
    @Test
    void equalityDeletesApply() throws IOException {
        Table table = twoColumns(2);
        tables.append(table, records(ROWS, i -> twoColumns(table, i)));
        tables.deleteEqual(table, "x", 42, 43, null);

        assertThat(assertSame(table, Expressions.alwaysTrue(), "id")).hasSize(ROWS - 20 - 100);
    }

    @Test
    void renamedReorderedWidenedAndAddedColumnsReadByFieldId() throws IOException {
        Table table = tables.create(new Schema(
                required(1, "id", Types.IntegerType.get()),
                optional(2, "x", Types.FloatType.get()),
                optional(3, "dec", Types.DecimalType.of(9, 2)),
                optional(4, "dropped", Types.StringType.get())), PartitionSpec.unpartitioned(), 2, Tables.SMALL_ROW_GROUPS);
        tables.append(table, records(300, i -> Tables.record(table, i, i / 2f, BigDecimal.valueOf(i, 2), "old")));
        table.updateSchema().updateColumn("id", Types.LongType.get()).updateColumn("x", Types.DoubleType.get())
                .updateColumn("dec", Types.DecimalType.of(20, 2)).renameColumn("x", "y").deleteColumn("dropped")
                .addColumn("dropped", Types.IntegerType.get()).addColumn("z", Types.IntegerType.get())
                .commit();
        table.updateSchema().moveFirst("y").commit();
        tables.append(table, records(300, i -> Tables.record(table, i / 4.0, 10_000_000_000L + i,
                BigDecimal.valueOf(i * 1_000_000_000_000L, 2), i, i % 2 == 0 ? null : i)));

        assertThat(assertSame(table, Expressions.alwaysTrue())).hasSize(600);
        for (Filter filter : List.of(
                Filter.of(Expressions.equal("id", 7L)), Filter.of(Expressions.greaterThan("id", 10_000_000_000L)),
                Filter.of(Expressions.in("id", 7L, 10_000_000_007L)), Filter.of(Expressions.notIn("id", 7L, 10_000_000_007L)),
                Filter.of(Expressions.in("id", 10_000_000_007L, 10_000_000_008L)),
                Filter.of("y", Expressions.lessThan("y", 3.5)), Filter.of("y", Expressions.lessThan("y", 0.1)),
                Filter.of("dec", Expressions.equal("dec", new BigDecimal("1.50"))),
                Filter.of("dec", Expressions.greaterThan("dec", new BigDecimal("10000000000.00"))),
                Filter.of("z", Expressions.lessThan("z", 205)), Filter.of("z", Expressions.equal("z", 5)),
                Filter.of("z", Expressions.notEqual("z", 5)), Filter.of(Expressions.isNull("z")),
                Filter.of(Expressions.notNull("z")))) {
            assertSame(table, filter.filter(), filter.iceberg());
        }
    }

    @Test
    void identityPartitionValuesAndMetadataColumnsNeedNoColumnOfTheFile() throws IOException {
        PartitionSpec spec = PartitionSpec.builderFor(TWO_COLUMNS).identity("x").build();
        Table table = tables.create(TWO_COLUMNS, spec, 2, Tables.SMALL_ROW_GROUPS);
        for (int x : new int[] { 1, 2 }) {
            PartitionData partition = new PartitionData(table.spec().partitionType());
            partition.set(0, x);
            tables.append(table, FileFormat.PARQUET, partition,
                    records(ROWS, i -> Tables.record(table, (long) i, x)));
        }

        assertThat(assertSame(table, Expressions.equal("x", 2), "x")).hasSize(ROWS);
        assertThat(assertSame(table, Expressions.and(Expressions.equal("x", 2), Expressions.lessThan("id", 5L))))
                .hasSize(5);
        Schema metadata = new Schema(MetadataColumns.ROW_POSITION, MetadataColumns.FILE_PATH,
                TWO_COLUMNS.findField("x"));
        table.updateProperties().set("read.split.target-size", "1").set("read.split.open-file-cost", "1").commit();
        assertThat(assertSame(IcebergGenerics.read(table).project(metadata),
                HardwoodGenerics.read(table).project(metadata), true)).hasSize(2 * ROWS);
    }

    @Test
    void snapshotsAndAppendsAreSelected() throws IOException {
        Table table = twoColumns(2);
        List<Long> snapshots = new ArrayList<>();
        for (int file = 0; file < 3; file++) {
            tables.append(table, records(10 * (file + 1), i -> twoColumns(table, i)));
            snapshots.add(table.currentSnapshot().snapshotId());
        }
        long first = snapshots.get(0);
        long second = snapshots.get(1);

        assertThat(assertSame(IcebergGenerics.read(table).useSnapshot(second),
                HardwoodGenerics.read(table).useSnapshot(second), true)).hasSize(30);
        assertThat(assertSame(IcebergGenerics.read(table).appendsAfter(first),
                HardwoodGenerics.read(table).appendsAfter(first), true)).hasSize(50);
        assertThat(assertSame(IcebergGenerics.read(table).appendsBetween(first, second),
                HardwoodGenerics.read(table).appendsBetween(first, second), true)).hasSize(20);
    }

    /// The files this module does not read: of another format, without a column's default
    /// value, and with row lineage asked for.
    @Test
    void unsupportedFilesAreReadByIceberg() throws IOException {
        Table avro = twoColumns(2);
        tables.append(avro, FileFormat.AVRO, null, records(ROWS, i -> twoColumns(avro, i)));
        assertByIceberg(avro, null);

        Table defaults = twoColumns(3);
        tables.append(defaults, records(ROWS, i -> twoColumns(defaults, i)));
        defaults.updateSchema().addColumn("added", Types.IntegerType.get(), Expressions.lit(7)).commit();
        assertByIceberg(defaults, null);
        assertByIceberg(defaults, new Schema(TWO_COLUMNS.findField("id"), MetadataColumns.ROW_ID,
                MetadataColumns.LAST_UPDATED_SEQUENCE_NUMBER));
    }

    private static void assertByIceberg(Table table, Schema projection) throws IOException {
        IcebergGenerics.ScanBuilder expected = IcebergGenerics.read(table);
        ScanBuilder actual = HardwoodGenerics.read(table);
        if (projection != null) {
            expected.project(projection);
            actual.project(projection);
        }
        assertThat(assertSame(expected, actual, false)).hasSize(ROWS);
    }

    @Test
    void recordsStayValidAndCanBeChanged() throws IOException {
        Table table = allTypes(Tables.SMALL_ROW_GROUPS);
        List<Record> kept = new ArrayList<>();
        List<List<Object>> expected;
        try (CloseableIterable<Record> records = HardwoodGenerics.read(table).build();
             CloseableIterable<Record> iceberg = IcebergGenerics.read(table).build()) {
            records.forEach(kept::add);
            expected = Tables.values(iceberg);
        }
        assertThat(Tables.values(kept)).isEqualTo(expected);
        assertThat(Tables.values(kept.stream().map(Record::copy).toList())).isEqualTo(expected);

        Record record = kept.get(1);
        Record copy = record.copy(Map.of("i", 5));
        record.setField("s", "changed");
        assertThat(record.getField("s")).isEqualTo("changed");
        assertThat(record.getField("id")).isEqualTo(1L);
        assertThat(copy.getField("s")).isEqualTo("s1");
        assertThat(copy.getField("i")).isEqualTo(5);
        assertThat(record).isNotEqualTo(kept.get(2)).isEqualTo(record).hasSameHashCodeAs(record);
        assertThat(record.getField("none")).isNull();
        assertThatThrownBy(() -> record.setField("none", 1)).isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Cannot set unknown field named: none");
        assertThatThrownBy(() -> record.get(0, String.class)).isInstanceOf(IllegalStateException.class)
                .hasMessage("Not an instance of java.lang.String: 1");
    }

    @Test
    void anAbandonedScanClosesItsFiles() throws IOException {
        StreamCounts streams = new StreamCounts(Long.MAX_VALUE);
        Table table = streams.count(allTypes(Tables.SMALL_ROW_GROUPS));

        try (CloseableIterable<Record> records = HardwoodGenerics.read(table).build()) {
            assertThat(records.iterator().next().get(0)).isEqualTo(0L);
        }

        assertThat(streams.opened()).isPositive();
        assertThat(streams.open()).isZero();
    }

    /// Fails the scan at its first read, then at its second and so on, until one reads the whole file.
    @Test
    void aFailedScanClosesItsFiles() throws IOException {
        Table table = allTypes(Tables.SMALL_ROW_GROUPS);
        int reads = 0;
        while (failsAfter(reads, table)) {
            reads++;
        }
        assertThat(reads).as("reads of a footer and of row groups").isGreaterThan(2);
    }

    private static boolean failsAfter(int reads, Table table) throws IOException {
        StreamCounts streams = new StreamCounts(reads);
        Throwable failure;
        try (CloseableIterable<Record> records = HardwoodGenerics.read(streams.count(table)).build()) {
            failure = catchThrowable(() -> Tables.values(records));
        }
        assertThat(streams.opened()).isPositive();
        assertThat(streams.open()).as("open streams after %s reads", reads).isZero();
        if (failure != null) {
            assertThat(failure).hasRootCauseInstanceOf(IOException.class).hasRootCauseMessage("Injected failure");
        }
        return failure != null;
    }
}
