/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood;

import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalTime;
import java.util.function.Function;
import java.util.function.Supplier;

import org.assertj.core.api.SoftAssertions;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import com.sun.management.ThreadMXBean;

import dev.hardwood.metadata.LogicalType;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.reader.RowReader;
import dev.hardwood.row.FieldAccessor;
import dev.hardwood.schema.FileSchema;
import dev.hardwood.writer.ParquetFileWriter;
import dev.hardwood.writer.StructBuilder;

import static org.assertj.core.api.Assertions.assertThat;

/// The generic accessor on a logical type held in an `int[]` or a `long[]`: `getValue` returns what
/// the typed accessor returns, in a flat and in a nested read, and decodes from the batch's array
/// without first boxing the stored value.
class GenericPrimitiveValueTest {

    // outside the Integer and Long caches, so a box of the stored value allocates
    private static final LocalDate DATE = LocalDate.of(2026, 12, 12);
    private static final LocalTime TIME_MILLIS = LocalTime.of(13, 14, 15, 16_000_000);
    private static final LocalTime TIME_MICROS = LocalTime.of(13, 14, 15, 16_017_000);
    private static final Instant TIMESTAMP = Instant.parse("2026-12-12T13:14:15.123456Z");
    private static final BigDecimal DECIMAL_INT = new BigDecimal("12345.67");
    private static final BigDecimal DECIMAL_LONG = new BigDecimal("1234567890123.45");

    private static final LogicalType TIME_MILLIS_TYPE = LogicalType.time(true, LogicalType.TimeUnit.MILLIS);
    private static final LogicalType TIME_MICROS_TYPE = LogicalType.time(true, LogicalType.TimeUnit.MICROS);
    private static final LogicalType TIMESTAMP_TYPE = LogicalType.timestamp(true, LogicalType.TimeUnit.MICROS);
    private static final LogicalType DECIMAL_INT_TYPE = LogicalType.decimal(9, 2);
    private static final LogicalType DECIMAL_LONG_TYPE = LogicalType.decimal(18, 2);

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void getValueMatchesTheTypedAccessor(boolean nested) throws IOException {
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(write(nested).buffer()));
             RowReader rows = reader.rowReader()) {
            assertThat(rows.hasNext()).isTrue();
            rows.next();
            FieldAccessor fields = nested ? rows.getStruct("s") : rows;

            assertThat(fields.getValue("date")).isEqualTo(fields.getDate("date")).isEqualTo(DATE);
            assertThat(fields.getValue("time_millis")).isEqualTo(fields.getTime("time_millis"))
                    .isEqualTo(TIME_MILLIS);
            assertThat(fields.getValue("time_micros")).isEqualTo(fields.getTime("time_micros"))
                    .isEqualTo(TIME_MICROS);
            assertThat(fields.getValue("timestamp")).isEqualTo(fields.getTimestamp("timestamp"))
                    .isEqualTo(TIMESTAMP);
            assertThat(fields.getValue("decimal_int")).isEqualTo(fields.getDecimal("decimal_int"))
                    .isEqualTo(DECIMAL_INT);
            assertThat(fields.getValue("decimal_long")).isEqualTo(fields.getDecimal("decimal_long"))
                    .isEqualTo(DECIMAL_LONG);
        }
    }

    /// Each call of `getValue` allocates what the typed accessor allocates, and no box of the
    /// stored value besides, in a flat and in a nested read.
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void getValueBoxesNoStoredValue(boolean nested) throws IOException {
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(write(nested).buffer()));
             RowReader rows = reader.rowReader()) {
            assertThat(rows.hasNext()).isTrue();
            rows.next();
            FieldAccessor fields = nested ? rows.getStruct("s") : rows;

            SoftAssertions.assertSoftly(softly -> {
                assertAllocatesAsTyped(softly, fields, "date", f -> f.getDate("date"));
                assertAllocatesAsTyped(softly, fields, "time_millis", f -> f.getTime("time_millis"));
                assertAllocatesAsTyped(softly, fields, "time_micros", f -> f.getTime("time_micros"));
                assertAllocatesAsTyped(softly, fields, "timestamp", f -> f.getTimestamp("timestamp"));
                assertAllocatesAsTyped(softly, fields, "decimal_int", f -> f.getDecimal("decimal_int"));
                assertAllocatesAsTyped(softly, fields, "decimal_long", f -> f.getDecimal("decimal_long"));
            });
        }
    }

    private static void assertAllocatesAsTyped(SoftAssertions softly, FieldAccessor fields, String name,
                                               Function<FieldAccessor, Object> typed) {
        long typedBytes = bytesPerCall(() -> typed.apply(fields));
        // a box of the stored int or long is 16 bytes
        softly.assertThat(bytesPerCall(() -> fields.getValue(name))).as(name).isLessThan(typedBytes + 16);
    }

    /// Holds each call's result, so that escape analysis removes the allocation of neither accessor.
    private static Object sink;

    private static InMemoryOutputFile write(boolean nested) throws IOException {
        FileSchema schema = nested
                ? FileSchema.builder("schema").struct("s", RepetitionType.REQUIRED,
                        GenericPrimitiveValueTest::leaves).build()
                : leaves(FileSchema.builder("schema")).build();
        InMemoryOutputFile out = OutputFile.inMemory();
        try (ParquetFileWriter writer = ParquetFileWriter.create(out, schema)) {
            writer.rowWriter().writeRow(r -> {
                if (nested) {
                    r.setStruct("s", GenericPrimitiveValueTest::setLeaves);
                }
                else {
                    setLeaves(r);
                }
            });
        }
        return out;
    }

    private static FileSchema.Builder leaves(FileSchema.Builder schema) {
        return schema
                .primitive("date", LogicalType.date(), RepetitionType.REQUIRED)
                .primitive("time_millis", TIME_MILLIS_TYPE, RepetitionType.REQUIRED)
                .primitive("time_micros", TIME_MICROS_TYPE, RepetitionType.REQUIRED)
                .primitive("timestamp", TIMESTAMP_TYPE, RepetitionType.REQUIRED)
                .primitive("decimal_int", DECIMAL_INT_TYPE, RepetitionType.REQUIRED,
                        col -> col.physicalType(PhysicalType.INT32))
                .primitive("decimal_long", DECIMAL_LONG_TYPE, RepetitionType.REQUIRED,
                        col -> col.physicalType(PhysicalType.INT64));
    }

    private static void leaves(FileSchema.StructBuilder struct) {
        struct.primitive("date", LogicalType.date(), RepetitionType.REQUIRED)
                .primitive("time_millis", TIME_MILLIS_TYPE, RepetitionType.REQUIRED)
                .primitive("time_micros", TIME_MICROS_TYPE, RepetitionType.REQUIRED)
                .primitive("timestamp", TIMESTAMP_TYPE, RepetitionType.REQUIRED)
                .primitive("decimal_int", DECIMAL_INT_TYPE, RepetitionType.REQUIRED,
                        col -> col.physicalType(PhysicalType.INT32))
                .primitive("decimal_long", DECIMAL_LONG_TYPE, RepetitionType.REQUIRED,
                        col -> col.physicalType(PhysicalType.INT64));
    }

    private static void setLeaves(StructBuilder row) {
        row.setDate("date", DATE)
                .setTime("time_millis", TIME_MILLIS)
                .setTime("time_micros", TIME_MICROS)
                .setTimestamp("timestamp", TIMESTAMP)
                .setDecimal("decimal_int", DECIMAL_INT)
                .setDecimal("decimal_long", DECIMAL_LONG);
    }

    /// The bytes the current thread allocates per call of `call`, once it is compiled.
    private static long bytesPerCall(Supplier<Object> call) {
        ThreadMXBean threads = (ThreadMXBean) ManagementFactory.getThreadMXBean();
        int calls = 200_000;
        for (int i = 0; i < calls; i++) {
            sink = call.get();
        }
        long before = threads.getCurrentThreadAllocatedBytes();
        for (int i = 0; i < calls; i++) {
            sink = call.get();
        }
        return (threads.getCurrentThreadAllocatedBytes() - before) / calls;
    }
}
