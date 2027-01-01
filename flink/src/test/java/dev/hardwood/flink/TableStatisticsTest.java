/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.flink;

import java.io.IOException;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Date;
import java.sql.Time;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TimeZone;
import java.util.stream.Stream;

import org.apache.flink.formats.parquet.utils.ParquetFormatStatisticsReportUtil;
import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.plan.stats.ColumnStats;
import org.apache.flink.table.plan.stats.TableStats;
import org.apache.flink.table.types.DataType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.utils.TypeConversions;
import org.apache.hadoop.conf.Configuration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import dev.hardwood.InputFile;
import dev.hardwood.OutputFile;
import dev.hardwood.flink.internal.TableStatistics;
import dev.hardwood.internal.thrift.FileMetaDataWriter;
import dev.hardwood.internal.thrift.ThriftCompactWriter;
import dev.hardwood.metadata.ColumnChunk;
import dev.hardwood.metadata.ColumnMetaData;
import dev.hardwood.metadata.ColumnOrder;
import dev.hardwood.metadata.CompressionCodec;
import dev.hardwood.metadata.Encoding;
import dev.hardwood.metadata.FieldPath;
import dev.hardwood.metadata.FileMetaData;
import dev.hardwood.metadata.LogicalType;
import dev.hardwood.metadata.LogicalType.DecimalType;
import dev.hardwood.metadata.LogicalType.TimeType;
import dev.hardwood.metadata.LogicalType.TimeUnit;
import dev.hardwood.metadata.LogicalType.TimestampType;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.metadata.RowGroup;
import dev.hardwood.metadata.SchemaElement;
import dev.hardwood.metadata.Statistics;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.schema.FileSchema;
import dev.hardwood.schema.SchemaNode;
import dev.hardwood.schema.SchemaNode.PrimitiveNode;
import dev.hardwood.writer.ParquetFileWriter;
import dev.hardwood.writer.RowWriter;

import static dev.hardwood.metadata.PhysicalType.BYTE_ARRAY;
import static dev.hardwood.metadata.PhysicalType.DOUBLE;
import static dev.hardwood.metadata.PhysicalType.FLOAT;
import static dev.hardwood.metadata.PhysicalType.INT32;
import static dev.hardwood.metadata.PhysicalType.INT64;
import static org.assertj.core.api.Assertions.assertThat;

/// The statistics `hardwood-parquet` reports to Flink's planner, compared with those of Flink's
/// `parquet` over the fixtures of the core module, and over files written here.
class TableStatisticsTest {

    private static final Path FIXTURES = Path.of("../core/src/test/resources");
    private static final TimeZone UTC = TimeZone.getTimeZone("UTC");

    private static final FileSchema SCHEMA = FileSchema.builder("table")
            .primitive("id", PhysicalType.INT64, RepetitionType.REQUIRED)
            .primitive("name", LogicalType.string(), RepetitionType.OPTIONAL)
            .build();
    private static final RowType ROW_TYPE = (RowType) DataTypes.ROW(
            DataTypes.FIELD("id", DataTypes.BIGINT()), DataTypes.FIELD("name", DataTypes.STRING())).getLogicalType();

    @TempDir
    private Path dir;

    @Test
    void reportsLikeFlinkParquet() throws IOException {
        List<Path> files;
        try (Stream<Path> all = Files.list(FIXTURES)) {
            files = all.filter(file -> file.toString().endsWith(".parquet")).sorted().toList();
        }
        int compared = 0;
        for (Path file : files) {
            FileSchema schema;
            try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(file))) {
                schema = reader.getFileSchema();
            }
            catch (IOException | RuntimeException e) {
                continue;
            }
            RowType rowType = comparable(schema);
            if (rowType == null) {
                continue;
            }
            DataType dataType = TypeConversions.fromLogicalToDataType(rowType);
            TableStats flink = ParquetFormatStatisticsReportUtil.getTableStatistics(List.of(flinkPath(file)), dataType, new Configuration(), true, 1);
            if (flink.equals(TableStats.UNKNOWN)) {
                continue;
            }
            assertThat(of(rowType, UTC, flinkPath(file))).as(file.toString()).isEqualTo(corrected(flink, schema));
            compared++;
        }
        assertThat(compared).isGreaterThan(100);
    }

    /// The fields of `schema` before its first group: Flink's `parquet` takes the statistics of a
    /// later one from another column. An `INT64` `TIME` has none there, and a field name more than one
    /// field has is refused here.
    private static RowType comparable(FileSchema schema) {
        RowType all = FlinkColumns.of(schema);
        if (all == null) {
            return null;
        }
        List<RowType.RowField> fields = new ArrayList<>();
        for (SchemaNode node : schema.getRootNode().children()) {
            if (!(node instanceof PrimitiveNode primitive) || primitive.repetitionType() == RepetitionType.REPEATED) {
                break;
            }
            int field = all.getFieldIndex(node.name());
            if (fields.stream().anyMatch(f -> f.getName().equals(node.name()))) {
                return null;
            }
            if (field >= 0 && !(primitive.logicalType() instanceof TimeType && primitive.type() == PhysicalType.INT64)) {
                fields.add(all.getFields().get(field));
            }
        }
        return fields.isEmpty() ? null : new RowType(fields);
    }

    /// `flink` without the errors of Flink's `parquet`: a column without statistics has a null
    /// count of -1 and bounds of 0, a decimal stored as an integer lacks its scale, and the value
    /// of a timestamp of any unit is taken for milliseconds. `-0.0` is `+0.0`, as Flink compares them,
    /// and bounds the planner fails on are left out.
    private static TableStats corrected(TableStats flink, FileSchema schema) {
        Map<String, ColumnStats> columns = new HashMap<>();
        flink.getColumnStats().forEach((name, stats) -> {
            if (stats != null && stats.getNullCount() >= 0) {
                Comparable<?> min = corrected(stats.getMin(), schema.getColumn(name).logicalType());
                Comparable<?> max = corrected(stats.getMax(), schema.getColumn(name).logicalType());
                boolean plannable = isFinite(min) && isFinite(max) && (min instanceof String || !Objects.equals(min, max));
                columns.put(name, stats(stats.getNullCount(), plannable ? min : null, plannable ? max : null));
            }
        });
        return new TableStats(flink.getRowCount(), columns);
    }

    private static boolean isFinite(Comparable<?> bound) {
        return !(bound instanceof Float || bound instanceof Double) || Double.isFinite(((Number) bound).doubleValue());
    }

    private static Comparable<?> corrected(Comparable<?> bound, LogicalType type) {
        return switch (bound) {
            case BigDecimal decimal when decimal.scale() == 0 -> decimal.movePointLeft(((DecimalType) type).scale());
            case Timestamp timestamp when type instanceof TimestampType t -> new Timestamp(Math.floorDiv(timestamp.getTime(), switch (t.unit()) {
                case MILLIS -> 1L;
                case MICROS -> 1_000L;
                case NANOS -> 1_000_000L;
            }));
            case Date date -> new Date(date.toLocalDate().toEpochDay() * 86_400_000L);
            case Float value -> value + 0.0f;
            case Double value -> value + 0.0;
            case null, default -> bound;
        };
    }

    @Test
    void mergesTheFilesOfATable() throws IOException {
        TableStats stats = of(ROW_TYPE, UTC, write("a", 5, "m", null), write("b", 1, null, null), write("c", 9, "b", "z"));

        assertThat(stats).isEqualTo(new TableStats(6, Map.of(
                "id", stats(0L, 1L, 10L),
                "name", stats(3L, "b", "z"))));
    }

    @Test
    void readsThroughFlinksFileSystem() throws IOException {
        org.apache.flink.core.fs.Path file = StreamOnlyFileSystem.of(write("a", 5, "m", null));

        assertThat(of(ROW_TYPE, UTC, file)).isEqualTo(new TableStats(2, Map.of(
                "id", stats(0L, 5L, 6L),
                "name", stats(1L, "m", "m"))));
    }

    @Test
    void leavesOutWhatOneFileDoesNotKnow() throws IOException {
        org.apache.flink.core.fs.Path known = write("a", 5, "m", null);
        // the fixture has 'id' and 'name', without statistics
        org.apache.flink.core.fs.Path without = flinkPath(FIXTURES.resolve("column_kv_metadata_test.parquet"));
        assertThat(of(ROW_TYPE, UTC, known, without).getColumnStats()).isEmpty();

        // a partition key is a column no file has
        RowType partitioned = (RowType) DataTypes.ROW(
                DataTypes.FIELD("id", DataTypes.BIGINT()), DataTypes.FIELD("dt", DataTypes.STRING())).getLogicalType();
        assertThat(of(partitioned, UTC, known)).isEqualTo(new TableStats(2, Map.of("id", stats(0L, 5L, 6L))));
    }

    @Test
    void knowsNothingIfAFooterCannotBeRead() throws IOException {
        Path broken = Files.writeString(dir.resolve("broken.parquet"), "not a Parquet file");

        assertThat(of(ROW_TYPE, UTC, write("a", 5, "m", null), flinkPath(broken))).isSameAs(TableStats.UNKNOWN);
    }

    /// The planner takes the wall clock of a literal as UTC and compares its milliseconds.
    @Test
    void boundsTimestampsByTheWallClockOfTheZone() throws IOException {
        Path file = dir.resolve("timestamps.parquet");
        FileSchema schema = FileSchema.builder("table")
                .primitive("ts", LogicalType.timestamp(true, TimeUnit.MICROS), RepetitionType.REQUIRED)
                .build();
        try (ParquetFileWriter writer = ParquetFileWriter.create(OutputFile.of(file), schema)) {
            RowWriter rows = writer.rowWriter();
            rows.writeRow(row -> row.setTimestamp("ts", Instant.parse("2026-01-01T12:00:00Z")));
            rows.writeRow(row -> row.setTimestamp("ts", Instant.parse("2026-07-01T12:00:00Z")));
        }
        RowType rowType = (RowType) DataTypes.ROW(DataTypes.FIELD("ts", DataTypes.TIMESTAMP(6))).getLogicalType();

        ColumnStats stats = of(rowType, TimeZone.getTimeZone("Europe/Berlin"), flinkPath(file)).getColumnStats().get("ts");

        assertThat(((Timestamp) stats.getMin()).toInstant()).isEqualTo(Instant.parse("2026-01-01T13:00:00Z"));
        assertThat(((Timestamp) stats.getMax()).toInstant()).isEqualTo(Instant.parse("2026-07-01T14:00:00Z"));
    }

    @Test
    void leavesOutAColumnThatCannotBeReadAsItsType() throws IOException {
        RowType mismatched = (RowType) DataTypes.ROW(
                DataTypes.FIELD("id", DataTypes.BIGINT()), DataTypes.FIELD("name", DataTypes.INT())).getLogicalType();

        assertThat(of(mismatched, UTC, write("a", 5, "m", null)))
                .isEqualTo(new TableStats(2, Map.of("id", stats(0L, 5L, 6L))));
    }

    static List<Arguments> bounds() {
        LogicalType date = LogicalType.date();
        LogicalType nanosOfDay = LogicalType.time(false, TimeUnit.NANOS);
        return List.of(
                bounds("usable", INT32, null, DataTypes.INT(), ints(1, 2), 1, 2),
                bounds("minimum above maximum", INT32, null, DataTypes.INT(), ints(2, 1), null, null),
                bounds("one value", INT32, null, DataTypes.INT(), ints(1, 1), null, null),
                bounds("one day", INT32, date, DataTypes.DATE(), ints(1, 1), null, null),
                bounds("two days", INT32, date, DataTypes.DATE(), ints(1, 2), new Date(86_400_000L), new Date(172_800_000L)),
                bounds("unsigned", INT32, LogicalType.intType(32, false), DataTypes.INT(), ints(1, 2), null, null),
                bounds("one double", INT64, null, DataTypes.BIGINT(), longs(1L << 53, (1L << 53) + 1), null, null),
                bounds("nanosecond time", INT64, nanosOfDay, DataTypes.TIME(), longs(1_000_000_000L, 7_200_000_000_000L),
                        Time.valueOf("00:00:01"), Time.valueOf("02:00:00")),
                bounds("time outside the day", INT64, nanosOfDay, DataTypes.TIME(), longs(0, 86_400_000_000_000L), null, null),
                bounds("NaN", DOUBLE, null, DataTypes.DOUBLE(), doubles(1, Double.NaN), null, null),
                bounds("infinite double", DOUBLE, null, DataTypes.DOUBLE(), doubles(Double.NEGATIVE_INFINITY, 1), null, null),
                bounds("infinite float", FLOAT, null, DataTypes.FLOAT(),
                        ints(Float.floatToIntBits(1), Float.floatToIntBits(Float.POSITIVE_INFINITY)), null, null),
                bounds("string of one value", BYTE_ARRAY, LogicalType.string(), DataTypes.STRING(),
                        List.of(bytes('a'), bytes('a')), "a", "a"),
                bounds("string cut within a character", BYTE_ARRAY, LogicalType.string(), DataTypes.STRING(),
                        List.of(bytes('a'), bytes('b', 0xC3)), null, null),
                bounds("wrong width", INT32, null, DataTypes.INT(), longs(1, 2), null, null));
    }

    private static Arguments bounds(String name, PhysicalType type, LogicalType logicalType, DataType flinkType,
            List<byte[]> recorded, Comparable<?> min, Comparable<?> max) {
        return Arguments.argumentSet(name, type, logicalType, flinkType, recorded, min, max);
    }

    @ParameterizedTest
    @MethodSource("bounds")
    void reportsOnlyBoundsThePlannerCanUse(PhysicalType type, LogicalType logicalType, DataType flinkType,
            List<byte[]> recorded, Comparable<?> min, Comparable<?> max) throws IOException {
        RowType rowType = (RowType) DataTypes.ROW(DataTypes.FIELD("v", flinkType)).getLogicalType();

        assertThat(of(rowType, UTC, writeFooter(type, logicalType, 0L, recorded, ColumnOrder.TYPE_DEFINED_ORDER)))
                .isEqualTo(new TableStats(2, Map.of("v", stats(0L, min, max))));
    }

    @Test
    void reportsNoBoundsOfAnUnknownOrder() throws IOException {
        RowType rowType = (RowType) DataTypes.ROW(DataTypes.FIELD("v", DataTypes.INT())).getLogicalType();

        assertThat(of(rowType, UTC, writeFooter(INT32, null, 0L, ints(1, 2), ColumnOrder.INT96_TIMESTAMP_ORDER)))
                .isEqualTo(new TableStats(2, Map.of("v", stats(0L, null, null))));
    }

    @Test
    void reportsNoDeprecatedBounds() throws IOException {
        RowType rowType = (RowType) DataTypes.ROW(DataTypes.FIELD("v", DataTypes.INT())).getLogicalType();
        org.apache.flink.core.fs.Path path = writeFooter(INT32, null, null, ints(1, 2), ColumnOrder.TYPE_DEFINED_ORDER);
        // the writer writes no deprecated fields, but a field is numbered by its distance from the
        // one before: at 1 and not at 5, max_value is the deprecated max, and min_value after it min
        Path file = Path.of(path.toUri());
        String footer = Files.readString(file, StandardCharsets.ISO_8859_1);
        String bounds = "\4\2\0\0\0\u0018\4\1\0\0\0";
        assertThat(footer).containsOnlyOnce("\u0058" + bounds);
        Files.writeString(file, footer.replace("\u0058" + bounds, "\u0018" + bounds), StandardCharsets.ISO_8859_1);

        assertThat(of(rowType, UTC, path)).isEqualTo(new TableStats(2, Map.of()));
    }

    /// Writes a file of a footer alone, for two rows of a column `v` with the bounds `recorded`.
    private org.apache.flink.core.fs.Path writeFooter(PhysicalType type, LogicalType logicalType, Long nullCount,
            List<byte[]> recorded, ColumnOrder order) throws IOException {
        Statistics statistics = new Statistics(recorded.getFirst(), recorded.getLast(), nullCount, null, false, true, true, null);
        ColumnMetaData chunk = new ColumnMetaData(type, List.of(Encoding.PLAIN), FieldPath.of("v"), CompressionCodec.UNCOMPRESSED,
                2, 0, 0, Map.of(), 4, null, statistics, null, null, null, List.of(), null);
        RowGroup rowGroup = new RowGroup(List.of(new ColumnChunk(chunk, null, null, null, null, null)), 0, 2);
        List<SchemaElement> schema = List.of(
                new SchemaElement("table", null, null, null, 1, null, null, null, null, null),
                new SchemaElement("v", type, null, RepetitionType.REQUIRED, null, null, null, null, null, logicalType));
        ThriftCompactWriter footer = new ThriftCompactWriter();
        FileMetaDataWriter.write(footer, new FileMetaData(1, schema, 2, List.of(rowGroup), Map.of(), null, List.of(order)));
        byte[] serialized = footer.toByteArray();
        byte[] magic = "PAR1".getBytes(StandardCharsets.US_ASCII);
        ByteBuffer file = ByteBuffer.allocate(serialized.length + 12).order(ByteOrder.LITTLE_ENDIAN)
                .put(magic).put(serialized).putInt(serialized.length).put(magic);
        return flinkPath(Files.write(dir.resolve("footer.parquet"), file.array()));
    }

    private static List<byte[]> ints(int min, int max) {
        return List.of(littleEndian(4).putInt(min).array(), littleEndian(4).putInt(max).array());
    }

    private static List<byte[]> longs(long min, long max) {
        return List.of(littleEndian(8).putLong(min).array(), littleEndian(8).putLong(max).array());
    }

    private static List<byte[]> doubles(double min, double max) {
        return longs(Double.doubleToLongBits(min), Double.doubleToLongBits(max));
    }

    private static ByteBuffer littleEndian(int width) {
        return ByteBuffer.allocate(width).order(ByteOrder.LITTLE_ENDIAN);
    }

    private static byte[] bytes(int... values) {
        byte[] bytes = new byte[values.length];
        for (int i = 0; i < values.length; i++) {
            bytes[i] = (byte) values[i];
        }
        return bytes;
    }

    /// Writes one row per name, with ids from `firstId` on.
    private org.apache.flink.core.fs.Path write(String file, long firstId, String... names) throws IOException {
        Path path = dir.resolve(file + ".parquet");
        try (ParquetFileWriter writer = ParquetFileWriter.create(OutputFile.of(path), SCHEMA)) {
            RowWriter rows = writer.rowWriter();
            for (int i = 0; i < names.length; i++) {
                long id = firstId + i;
                String name = names[i];
                rows.writeRow(row -> {
                    row.setLong("id", id);
                    if (name != null) {
                        row.setString("name", name);
                    }
                });
            }
        }
        return flinkPath(path);
    }

    private static TableStats of(RowType rowType, TimeZone zone, org.apache.flink.core.fs.Path... files) {
        return TableStatistics.of(List.of(files), rowType, zone);
    }

    private static org.apache.flink.core.fs.Path flinkPath(Path file) {
        return new org.apache.flink.core.fs.Path(file.toUri());
    }

    private static ColumnStats stats(Long nullCount, Comparable<?> min, Comparable<?> max) {
        return new ColumnStats.Builder().setNullCount(nullCount).setMin(min).setMax(max).build();
    }
}
