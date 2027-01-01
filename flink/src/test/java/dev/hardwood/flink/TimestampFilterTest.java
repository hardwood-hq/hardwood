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
import java.nio.file.Path;
import java.time.Instant;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.TimeZone;

import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.runtime.typeutils.InternalTypeInfo;
import org.apache.flink.table.types.logical.RowType;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import dev.hardwood.OutputFile;
import dev.hardwood.flink.internal.Filter;
import dev.hardwood.metadata.LogicalType;
import dev.hardwood.metadata.LogicalType.TimeUnit;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.schema.FileSchema;
import dev.hardwood.writer.ParquetFileWriter;
import dev.hardwood.writer.RowWriter;

import static org.assertj.core.api.Assertions.assertThat;

/// Filters on a timestamp read in the JVM's time zone, in zones with and without clock changes:
/// a pushed filter keeps every row whose produced value matches, around clock changes and on
/// both sides of the Gregorian cutover, before which the produced value counts Julian days.
@Isolated("sets the default time zone")
class TimestampFilterTest {

    private static final RowType ROW = (RowType) DataTypes.ROW(DataTypes.FIELD("ts", DataTypes.TIMESTAMP(3))).getLogicalType();

    /// The instants around which the file has a value every 30 minutes for two days either way:
    /// a date of the Julian calendar, the Gregorian cutover, the clock changes of Berlin and Lord
    /// Howe in 2025, the day Apia skipped, and a date without clock changes nearby.
    private static final List<Instant> CENTERS = List.of(
            Instant.parse("1500-01-10T00:00:00Z"), Instant.parse("1582-10-15T00:00:00Z"),
            Instant.parse("2011-12-30T10:00:00Z"), Instant.parse("2025-01-15T00:00:00Z"),
            Instant.parse("2025-03-30T01:00:00Z"), Instant.parse("2025-04-05T15:00:00Z"),
            Instant.parse("2025-10-26T01:00:00Z"));

    private static final List<LocalDateTime> LITERALS = List.of(
            LocalDateTime.parse("1500-01-01T00:00"), LocalDateTime.parse("1582-10-04T12:00"),
            LocalDateTime.parse("1582-10-10T00:00"), LocalDateTime.parse("1582-10-15T00:00"),
            LocalDateTime.parse("2011-12-30T12:00"), LocalDateTime.parse("2025-01-15T00:00"),
            LocalDateTime.parse("2025-03-30T02:30"), LocalDateTime.parse("2025-03-30T03:00"),
            LocalDateTime.parse("2025-04-06T01:30"), LocalDateTime.parse("2025-10-26T02:00"),
            LocalDateTime.parse("2025-10-26T02:30"), LocalDateTime.parse("2025-10-26T03:00"));

    @TempDir
    static Path dir;

    private static File file;

    private final TimeZone original = TimeZone.getDefault();

    @BeforeAll
    static void writeFile() throws IOException {
        file = dir.resolve("ts.parquet").toFile();
        FileSchema schema = FileSchema.builder("t")
                .primitive("ts", LogicalType.timestamp(true, TimeUnit.MILLIS), RepetitionType.REQUIRED)
                .build();
        try (ParquetFileWriter writer = ParquetFileWriter.create(OutputFile.of(file.toPath()), schema)) {
            RowWriter rows = writer.rowWriter();
            for (Instant center : CENTERS) {
                for (int i = -96; i <= 96; i++) {
                    Instant value = center.plusSeconds(i * 1800L);
                    rows.writeRow(row -> row.setTimestamp("ts", value));
                }
            }
        }
    }

    @AfterEach
    void restoreZone() {
        TimeZone.setDefault(original);
    }

    @ParameterizedTest
    @ValueSource(strings = { "UTC", "GMT+05:30", "Europe/Berlin", "Australia/Lord_Howe", "Pacific/Apia" })
    void keepsEveryMatchingRow(String zoneId) throws Exception {
        TimeZone.setDefault(TimeZone.getTimeZone(zoneId));
        List<LocalDateTime> all = read(List.of());
        for (LocalDateTime literal : LITERALS) {
            for (Filter.Op op : Filter.Op.values()) {
                Filter comparison = new Filter.Comparison("ts", op, literal);
                assertThat(read(List.of(comparison)).stream().filter(ts -> matches(ts, op, literal)).toList())
                        .as("ts %s %s in %s", op, literal, zoneId)
                        .isEqualTo(all.stream().filter(ts -> matches(ts, op, literal)).toList());
                assertThat(read(List.of(new Filter.Not(comparison))).stream().filter(ts -> !matches(ts, op, literal)).toList())
                        .as("NOT (ts %s %s) in %s", op, literal, zoneId)
                        .isEqualTo(all.stream().filter(ts -> !matches(ts, op, literal)).toList());
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = { "UTC", "GMT+05:30", "Europe/Berlin", "Asia/Kolkata", "America/New_York" })
    void returnsOnlyMatchingRowsAwayFromClockChanges(String zoneId) throws Exception {
        TimeZone.setDefault(TimeZone.getTimeZone(zoneId));
        List<LocalDateTime> all = read(List.of());
        LocalDateTime literal = LocalDateTime.parse("2025-01-15T00:00");
        for (Filter.Op op : Filter.Op.values()) {
            assertThat(read(List.of(new Filter.Comparison("ts", op, literal))))
                    .as("ts %s %s in %s", op, literal, zoneId)
                    .isEqualTo(all.stream().filter(ts -> matches(ts, op, literal)).toList());
        }
    }

    private static boolean matches(LocalDateTime value, Filter.Op op, LocalDateTime literal) {
        int order = value.compareTo(literal);
        return switch (op) {
            case EQ -> order == 0;
            case NOT_EQ -> order != 0;
            case LT -> order < 0;
            case LT_EQ -> order <= 0;
            case GT -> order > 0;
            case GT_EQ -> order >= 0;
        };
    }

    private static List<LocalDateTime> read(List<Filter> filters) throws IOException {
        HardwoodParquetInputFormat format = HardwoodParquetInputFormat.builder(ROW, InternalTypeInfo.of(ROW))
                .filters(filters)
                .build();
        List<LocalDateTime> values = new ArrayList<>();
        for (String row : Rows.read(format, ROW, Rows.splits(file, 1))) {
            values.add(LocalDateTime.parse(row.substring(1, row.length() - 1)));
        }
        return values;
    }
}
