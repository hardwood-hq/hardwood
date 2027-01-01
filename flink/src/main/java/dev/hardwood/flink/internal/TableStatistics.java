/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.flink.internal;

import java.io.IOException;
import java.lang.System.Logger.Level;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.sql.Date;
import java.sql.Time;
import java.sql.Timestamp;
import java.time.LocalTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TimeZone;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import org.apache.flink.core.fs.FileStatus;
import org.apache.flink.core.fs.Path;
import org.apache.flink.table.plan.stats.ColumnStats;
import org.apache.flink.table.plan.stats.TableStats;
import org.apache.flink.table.types.logical.LogicalType;
import org.apache.flink.table.types.logical.LogicalTypeRoot;
import org.apache.flink.table.types.logical.RowType;

import dev.hardwood.InputFile;
import dev.hardwood.internal.predicate.BoundsReadability;
import dev.hardwood.internal.predicate.StatisticsDecoder;
import dev.hardwood.internal.reader.footer.FileFooter;
import dev.hardwood.internal.reader.footer.ParquetMetadataReader;
import dev.hardwood.internal.util.Lazy;
import dev.hardwood.metadata.ColumnMetaData;
import dev.hardwood.metadata.LogicalType.DecimalType;
import dev.hardwood.metadata.RowGroup;
import dev.hardwood.metadata.Statistics;
import dev.hardwood.schema.ColumnSchema;
import dev.hardwood.schema.FileSchema;
import dev.hardwood.schema.SchemaNode.PrimitiveNode;

/// The statistics of a table's files for Flink's planner, from the files' footers: the row count,
/// and per column of a primitive type the null count and, for the types [ChunkReader#bound]
/// converts, the minimum and maximum.
///
/// A statistic covers every row of the table or is left out: a column has no null count if one
/// of its chunks has none, no bounds if a chunk that holds a value has no usable ones, and no
/// statistics at all if a file does not have the column, which may be a partition key, or has it
/// in a type that cannot be read as the table's.
///
/// A bound is the value the format produces, as an object the planner converts to the number it
/// compares a literal of the query with. Bounds the planner's arithmetic fails on are left out,
/// though they are right: infinite ones, which it cannot convert, and two that are one number to
/// it, by whose difference it divides.
public final class TableStatistics {

    private static final Lazy<System.Logger> LOG = Lazy.of(() -> System.getLogger(TableStatistics.class.getName()));

    /// The most footers read at a time. The planner waits for all of them, and a read mostly
    /// waits for the file system.
    private static final int MAX_CONCURRENT_FILES = 16;

    private static final long MILLIS_PER_DAY = 86_400_000L;
    private static final long NANOS_PER_MILLI = 1_000_000L;
    private static final long MICROS_PER_MILLI = 1_000L;
    private static final long NANOS_PER_MICRO = 1_000L;
    private static final long NANOS_PER_DAY = MILLIS_PER_DAY * NANOS_PER_MILLI;

    private TableStatistics() {
    }

    /// The statistics of `files` read as `rowType`, or [TableStats#UNKNOWN] if a footer cannot be
    /// read: planning goes on without statistics then, and reading the file reports the failure.
    /// Footers still being read at that point are not waited for.
    ///
    /// @param zone the time zone the format produces timestamps in: UTC with `utc-timezone`
    public static TableStats of(List<Path> files, RowType rowType, TimeZone zone) {
        int threads;
        try {
            threads = Math.clamp(files.size(), 1, maxConcurrentFiles(files));
        }
        catch (IOException e) {
            return unknown(e);
        }
        ExecutorService executor = Executors.newFixedThreadPool(threads,
                Thread.ofPlatform().daemon().name("hardwood-flink-statistics-", 0).factory());
        try {
            List<Future<FileStatistics>> pending = new ArrayList<>(files.size());
            for (Path file : files) {
                pending.add(executor.submit(() -> read(file, rowType, zone)));
            }
            FileStatistics table = new FileStatistics(0, emptyColumns(rowType));
            for (Future<FileStatistics> file : pending) {
                table.add(file.get());
            }
            return table.toTableStats(rowType);
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return TableStats.UNKNOWN;
        }
        catch (ExecutionException e) {
            return unknown(e.getCause());
        }
        finally {
            executor.shutdownNow();
        }
    }

    private static TableStats unknown(Throwable cause) {
        LOG.get().log(Level.WARNING, "Planning without table statistics, as they could not be read", cause);
        return TableStats.UNKNOWN;
    }

    /// No more files than their file system may have open streams: a reader that waits for one
    /// fails after the timeout Flink can be configured with.
    private static int maxConcurrentFiles(List<Path> files) throws IOException {
        int streams = files.isEmpty() ? 0 : FlinkInputFile.openStreamsLimit(files.getFirst());
        return streams == 0 ? MAX_CONCURRENT_FILES : Math.min(streams, MAX_CONCURRENT_FILES);
    }

    private static Column[] emptyColumns(RowType rowType) {
        Column[] columns = new Column[rowType.getFieldCount()];
        for (int i = 0; i < columns.length; i++) {
            columns[i] = isPrimitive(rowType.getTypeAt(i)) ? new Column() : null;
        }
        return columns;
    }

    private static boolean isPrimitive(LogicalType type) {
        return switch (type.getTypeRoot()) {
            case ARRAY, MAP, MULTISET, ROW -> false;
            default -> true;
        };
    }

    private static FileStatistics read(Path path, RowType rowType, TimeZone zone) throws IOException {
        FileFooter footer = footer(path);
        BoundsReadability readability = BoundsReadability.of(footer.schema(), footer.readFooter());
        Column[] columns = emptyColumns(rowType);
        for (int i = 0; i < columns.length; i++) {
            if (columns[i] == null) {
                continue;
            }
            ChunkReader reader = chunkReader(footer.schema(), rowType.getFields().get(i), readability, zone);
            if (reader == null) {
                columns[i] = null;
                continue;
            }
            for (RowGroup rowGroup : footer.metaData().rowGroups()) {
                columns[i].add(reader.read(rowGroup.columns().get(reader.column.columnIndex()).metaData()));
            }
        }
        long rows = 0;
        for (RowGroup rowGroup : footer.metaData().rowGroups()) {
            rows = Math.addExact(rows, rowGroup.numRows());
        }
        return new FileStatistics(rows, columns);
    }

    /// The reader of the chunks of `field`, or `null` if the file does not have the field or
    /// cannot be read as its type. A query may leave such a field out, and read the others.
    private static ChunkReader chunkReader(FileSchema schema, RowType.RowField field, BoundsReadability readability, TimeZone zone) {
        try {
            if (FieldReader.child(schema.getRootNode(), field.getName()) instanceof PrimitiveNode primitive) {
                ColumnSchema column = primitive.column();
                return new ChunkReader(field.getType(), column, readability.readable(column.columnIndex()), zone);
            }
            return null;
        }
        catch (IllegalArgumentException | UnsupportedOperationException e) {
            return null;
        }
    }

    private static FileFooter footer(Path path) throws IOException {
        InputFile file = FlinkInputFile.local(path);
        if (file == null) {
            FileStatus status = path.getFileSystem().getFileStatus(path);
            file = new FlinkInputFile(path, status.getLen(), status.getModificationTime());
        }
        try (InputFile opened = file) {
            ParquetMetadataReader.open(opened, ParquetMetadataReader.FROM_FILE);
            return ParquetMetadataReader.readFooter(opened, ParquetMetadataReader.FROM_FILE).parse();
        }
    }

    /// The statistics of some of a table's rows. A column is `null` if it has none.
    private static final class FileStatistics {

        private long rows;
        private final Column[] columns;

        private FileStatistics(long rows, Column[] columns) {
            this.rows = rows;
            this.columns = columns;
        }

        private void add(FileStatistics other) {
            rows = Math.addExact(rows, other.rows);
            for (int i = 0; i < columns.length; i++) {
                if (columns[i] != null && other.columns[i] != null) {
                    columns[i].add(other.columns[i]);
                }
                else {
                    columns[i] = null;
                }
            }
        }

        private TableStats toTableStats(RowType rowType) {
            Map<String, ColumnStats> stats = new HashMap<>();
            for (int i = 0; i < columns.length; i++) {
                Column column = columns[i];
                if (column == null) {
                    continue;
                }
                boolean bounded = column.min != null && !isOneNumber(column.min, column.max);
                if (column.nullCount != null || bounded) {
                    stats.put(rowType.getFieldNames().get(i), new ColumnStats.Builder()
                            .setNullCount(column.nullCount)
                            .setMin(bounded ? column.min : null)
                            .setMax(bounded ? column.max : null)
                            .build());
                }
            }
            return new TableStats(rows, stats);
        }
    }

    /// The statistics of some of a column's values: none at first.
    private static final class Column {

        /// `null` if unknown.
        private Long nullCount = 0L;
        /// The bounds, both `null` if there is no value or if [#unbounded].
        private Comparable<?> min;
        private Comparable<?> max;
        /// Whether there is a value no bounds are known for.
        private boolean unbounded;

        private void add(Column other) {
            nullCount = nullCount == null || other.nullCount == null ? null : Math.addExact(nullCount, other.nullCount);
            unbounded |= other.unbounded;
            if (unbounded) {
                min = null;
                max = null;
            }
            else if (other.min != null) {
                min = min == null || compare(other.min, min) < 0 ? other.min : min;
                max = max == null || compare(other.max, max) > 0 ? other.max : max;
            }
        }
    }

    /// Compares two bounds of one column, which are of one class.
    @SuppressWarnings("unchecked")
    private static int compare(Comparable<?> a, Comparable<?> b) {
        return ((Comparable<Object>) a).compareTo(b);
    }

    /// Whether the planner converts both bounds to the same `double`. It does not convert strings.
    private static boolean isOneNumber(Comparable<?> min, Comparable<?> max) {
        if (min instanceof Number low && max instanceof Number high) {
            return low.doubleValue() == high.doubleValue();
        }
        return !(min instanceof String) && compare(min, max) == 0;
    }

    /// Reads the statistics of one file's chunks of a column read as a Flink type.
    private static final class ChunkReader {

        private final ColumnSchema column;
        private final LogicalTypeRoot flinkType;
        private final Leaf.Kind kind;
        private final boolean bounded;
        private final TimeZone zone;

        /// @param orderReadable whether the file's bounds of `column` are in an order Hardwood reads
        private ChunkReader(LogicalType flinkType, ColumnSchema column, boolean orderReadable, TimeZone zone) {
            this.column = column;
            this.flinkType = flinkType.getTypeRoot();
            this.kind = Leaf.kindOf(flinkType, column);
            this.bounded = orderReadable && hasBounds(flinkType);
            this.zone = zone;
        }

        /// Whether [#bound] reads the column's bounds, and they order its values as Flink does.
        private boolean hasBounds(LogicalType type) {
            return switch (flinkType) {
                case TINYINT, SMALLINT, INTEGER, BIGINT -> FilterPredicates.isSigned(column);
                case VARCHAR -> FilterPredicates.isString(type, column);
                case FLOAT, DOUBLE, DECIMAL, DATE, TIME_WITHOUT_TIME_ZONE -> true;
                case TIMESTAMP_WITHOUT_TIME_ZONE, TIMESTAMP_WITH_LOCAL_TIME_ZONE -> kind != Leaf.Kind.TIMESTAMP_INT96;
                default -> false;
            };
        }

        private Column read(ColumnMetaData chunk) {
            Column values = new Column();
            Statistics statistics = chunk.statistics();
            values.nullCount = statistics == null ? null : statistics.nullCount();
            if (values.nullCount != null && values.nullCount == chunk.numValues()) {
                return values;
            }
            if (bounded && statistics != null && !statistics.isMinMaxDeprecated()) {
                values.min = bound(statistics.minValue());
                values.max = bound(statistics.maxValue());
            }
            if (values.min == null || values.max == null || compare(values.min, values.max) > 0) {
                values.min = null;
                values.max = null;
                values.unbounded = true;
            }
            return values;
        }

        /// The value `bytes` encodes, or `null` if there is none the planner can use.
        private Comparable<?> bound(byte[] bytes) {
            if (bytes == null || !isOfColumnWidth(bytes)) {
                return null;
            }
            return switch (kind) {
                case BYTE, SHORT -> StatisticsDecoder.decodeInt(bytes);
                case INT -> intBound(StatisticsDecoder.decodeInt(bytes));
                case LONG -> StatisticsDecoder.decodeLong(bytes);
                case FLOAT -> floatBound(StatisticsDecoder.decodeFloat(bytes));
                case DOUBLE -> doubleBound(StatisticsDecoder.decodeDouble(bytes));
                case BYTES -> stringBound(bytes);
                case TIME_MICROS -> time(StatisticsDecoder.decodeLong(bytes), NANOS_PER_MICRO);
                case TIME_NANOS -> time(StatisticsDecoder.decodeLong(bytes), 1);
                case TIMESTAMP_MILLIS -> timestamp(StatisticsDecoder.decodeLong(bytes));
                case TIMESTAMP_MICROS -> timestamp(Math.floorDiv(StatisticsDecoder.decodeLong(bytes), MICROS_PER_MILLI));
                case TIMESTAMP_NANOS -> timestamp(Math.floorDiv(StatisticsDecoder.decodeLong(bytes), NANOS_PER_MILLI));
                case DECIMAL_INT -> BigDecimal.valueOf(StatisticsDecoder.decodeInt(bytes), scale());
                case DECIMAL_LONG -> BigDecimal.valueOf(StatisticsDecoder.decodeLong(bytes), scale());
                case DECIMAL_BYTES -> new BigDecimal(new BigInteger(bytes), scale());
                case BOOLEAN, TIMESTAMP_INT96 -> null;
            };
        }

        private boolean isOfColumnWidth(byte[] bytes) {
            return switch (column.type()) {
                case INT32, FLOAT -> bytes.length == Integer.BYTES;
                case INT64, DOUBLE -> bytes.length == Long.BYTES;
                case BYTE_ARRAY, FIXED_LEN_BYTE_ARRAY -> kind != Leaf.Kind.DECIMAL_BYTES || bytes.length > 0;
                case BOOLEAN, INT96 -> false;
            };
        }

        /// The planner divides a date's milliseconds by those of a day, so the date is at
        /// midnight UTC, and not in the JVM's time zone.
        private Comparable<?> intBound(int value) {
            return switch (flinkType) {
                case DATE -> new Date(value * MILLIS_PER_DAY);
                case TIME_WITHOUT_TIME_ZONE -> time(value, NANOS_PER_MILLI);
                default -> value;
            };
        }

        /// `null` for `NaN`, which bounds nothing, and for an infinite bound, which the planner
        /// cannot convert. Adding zero turns `-0.0`, which Flink takes as equal to `+0.0`, into
        /// the latter.
        private static Float floatBound(float value) {
            return Float.isFinite(value) ? value + 0.0f : null;
        }

        private static Double doubleBound(double value) {
            return Double.isFinite(value) ? value + 0.0 : null;
        }

        /// `null` for bytes that are not UTF-8: a writer may cut a long bound within a character,
        /// and the replacement for the rest would sort elsewhere.
        private static String stringBound(byte[] bytes) {
            String value = new String(bytes, StandardCharsets.UTF_8);
            return Arrays.equals(value.getBytes(StandardCharsets.UTF_8), bytes) ? value : null;
        }

        /// `null` for a value outside the day, which is no time.
        private static Time time(long value, long nanosPerUnit) {
            if (value < 0 || value >= NANOS_PER_DAY / nanosPerUnit) {
                return null;
            }
            return Time.valueOf(LocalTime.ofNanoOfDay(value * nanosPerUnit));
        }

        /// The planner compares a timestamp's milliseconds with those of the literal's wall clock
        /// taken as UTC, so these are the milliseconds of the `TimestampData` the format produces.
        private Timestamp timestamp(long millis) {
            return new Timestamp(millis + zone.getOffset(millis));
        }

        private int scale() {
            return ((DecimalType) column.logicalType()).scale();
        }
    }
}
