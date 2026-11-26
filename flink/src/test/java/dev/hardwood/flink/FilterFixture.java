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
import java.nio.file.Path;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.List;

import dev.hardwood.OutputFile;
import dev.hardwood.metadata.LogicalType;
import dev.hardwood.metadata.LogicalType.TimeUnit;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.schema.FileSchema;
import dev.hardwood.writer.ParquetFileWriter;
import dev.hardwood.writer.RowWriter;
import dev.hardwood.writer.WriterConfig;

/// A file for filter tests: [#ROWS] rows in row groups of [#ROW_GROUP_ROWS], each column's
/// values rising with `id` so that row-group statistics bound them, with nulls and the values on
/// which Flink's and Hardwood's comparisons differ: `-0.0`, `+0.0` and `NaN`, strings beyond
/// ASCII and beyond the Basic Multilingual Plane, and unsigned integers past `Integer.MAX_VALUE`.
final class FilterFixture {

    static final int ROWS = 1200;
    static final int ROW_GROUP_ROWS = 100;

    /// The Flink columns reading the file, for a `CREATE TABLE`.
    static final String COLUMNS = "id BIGINT, i INT, l BIGINT, f FLOAT, d DOUBLE, s STRING, amount DECIMAL(10, 2), "
            + "dt DATE, ts TIMESTAMP(6), tsu TIMESTAMP(3), b BOOLEAN, u INT";

    private static final List<String> STRINGS = List.of("", "a", "é", "z", "😀", "�");

    private FilterFixture() {
    }

    static void write(Path file) throws IOException {
        FileSchema schema = FileSchema.builder("filters")
                .primitive("id", PhysicalType.INT64, RepetitionType.REQUIRED)
                .primitive("i", PhysicalType.INT32, RepetitionType.OPTIONAL)
                .primitive("l", PhysicalType.INT64, RepetitionType.OPTIONAL)
                .primitive("f", PhysicalType.FLOAT, RepetitionType.OPTIONAL)
                .primitive("d", PhysicalType.DOUBLE, RepetitionType.OPTIONAL)
                .primitive("s", LogicalType.string(), RepetitionType.OPTIONAL)
                .primitive("amount", LogicalType.decimal(10, 2), RepetitionType.OPTIONAL)
                .primitive("dt", LogicalType.date(), RepetitionType.OPTIONAL)
                .primitive("ts", LogicalType.timestamp(false, TimeUnit.MICROS), RepetitionType.OPTIONAL)
                .primitive("tsu", LogicalType.timestamp(true, TimeUnit.MILLIS), RepetitionType.OPTIONAL)
                .primitive("b", PhysicalType.BOOLEAN, RepetitionType.OPTIONAL)
                .primitive("u", LogicalType.intType(32, false), RepetitionType.OPTIONAL)
                .build();
        WriterConfig config = WriterConfig.builder().rowGroupTargetRows(ROW_GROUP_ROWS).build();
        try (ParquetFileWriter writer = ParquetFileWriter.create(OutputFile.of(file), schema, config)) {
            RowWriter rows = writer.rowWriter();
            for (int id = 0; id < ROWS; id++) {
                int n = id;
                rows.writeRow(row -> {
                    row.setLong("id", n);
                    if (n % 17 == 0) {
                        row.setNull("i").setNull("d").setNull("f").setNull("s").setNull("ts").setNull("b");
                    }
                    else {
                        row.setInt("i", n / 10)
                                .setDouble("d", special(n, (n - 600) / 7.0))
                                .setFloat("f", (float) special(n, (n - 600) / 7.0))
                                .setString("s", n % 7 < STRINGS.size() ? STRINGS.get(n % 7) : "a" + n)
                                .setLocalTimestamp("ts", LocalDateTime.of(2025, 1, 1, 0, 0).plusMinutes(n).plusNanos(n * 1_000L))
                                .setBoolean("b", n % 3 == 0);
                    }
                    row.setLong("l", n * 1_000_000_000L)
                            .setDecimal("amount", BigDecimal.valueOf(n * 125L, 2))
                            .setDate("dt", LocalDate.of(2025, 1, 1).plusDays(n / 10))
                            .setTimestamp("tsu", Instant.parse("2025-01-01T00:00:00Z").plusSeconds(n * 60L))
                            .setInt("u", n * 4_000_000);
                });
            }
        }
    }

    /// `-0.0`, `+0.0` and `NaN` in turn every 50 rows, `value` otherwise.
    private static double special(int id, double value) {
        return switch (id % 50) {
            case 0 -> -0.0;
            case 1 -> 0.0;
            case 2 -> Double.NaN;
            default -> value;
        };
    }
}
