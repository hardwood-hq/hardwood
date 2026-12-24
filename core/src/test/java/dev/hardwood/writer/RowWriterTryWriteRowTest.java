/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.writer;

import java.io.IOException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.stream.Stream;

import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import dev.hardwood.InMemoryOutputFile;
import dev.hardwood.InputFile;
import dev.hardwood.OutputFile;
import dev.hardwood.internal.compression.Compressor;
import dev.hardwood.internal.writer.RowGroupBuffer;
import dev.hardwood.metadata.LogicalType;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.reader.RowReader;
import dev.hardwood.row.PqInterval;
import dev.hardwood.row.PqMap;
import dev.hardwood.schema.FileSchema;

import static dev.hardwood.writer.WriterTestSupport.oneColumn;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/// `tryWriteRow` returns a data-dependent rejection without failing the writer. Builder
/// misuse, a filler throw, and a flush failure still fail it, as `writeRow` does for every
/// exception.
class RowWriterTryWriteRowTest {

    private static final String FAILED = "A previous write failed; the writer accepts no more data";

    @TempDir
    Path dir;

    @Test
    void rangeRejectionIsReturnedAndTheWriterStaysWritable() throws Exception {
        Path file = dir.resolve("out.parquet");
        FileSchema schema = FileSchema.builder("schema")
                .primitive("v", LogicalType.intType(8, true), RepetitionType.REQUIRED)
                .build();

        try (ParquetFileWriter writer = ParquetFileWriter.create(OutputFile.of(file), schema)) {
            RowWriter rows = writer.rowWriter();
            assertThat(rows.tryWriteRow(row -> row.setInt("v", 1)) == RowWriteResult.Staged.INSTANCE).isTrue();
            assertThat(rows.tryWriteRow(row -> row.setInt("v", 200)))
                    .isInstanceOfSatisfying(RowWriteResult.Rejected.class, rejected -> {
                        assertThat(rejected.fieldPath()).isEqualTo("v");
                        assertThat(rejected.message()).isEqualTo(
                                "Field v: 200 is out of range for a INT_8 column");
                    });
            assertThat(rows.tryWriteRow(row -> row.setInt("v", 2)) == RowWriteResult.Staged.INSTANCE).isTrue();
        }

        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(file))) {
            assertThat(reader.getFileMetaData().numRows()).isEqualTo(2);
            assertThat(WriterTestSupport.readInts(reader, 0)).containsExactly(1, 2);
        }
    }

    @Test
    void requiredFieldRejectionIsReturnedAndTheWriterStaysWritable() throws Exception {
        Path file = dir.resolve("out.parquet");

        try (ParquetFileWriter writer = ParquetFileWriter.create(OutputFile.of(file), oneColumn())) {
            RowWriter rows = writer.rowWriter();
            rows.writeRow(row -> row.setInt("id", 1));
            assertThat(rows.tryWriteRow(row -> { }))
                    .isInstanceOfSatisfying(RowWriteResult.Rejected.class, rejected -> {
                        assertThat(rejected.fieldPath()).isEqualTo("id");
                        assertThat(rejected.message()).isEqualTo(
                                "Field id is REQUIRED; it must be set to a non-null value in every record");
                    });
            rows.writeRow(row -> row.setInt("id", 2));
        }

        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(file))) {
            assertThat(reader.getFileMetaData().numRows()).isEqualTo(2);
            assertThat(WriterTestSupport.readInts(reader, 0)).containsExactly(1, 2);
        }
    }

    @Test
    void fixedLengthRejectionIsReturnedAndTheWriterStaysWritable() throws Exception {
        Path file = dir.resolve("out.parquet");
        FileSchema schema = FileSchema.builder("schema")
                .primitive("v", PhysicalType.FIXED_LEN_BYTE_ARRAY, RepetitionType.REQUIRED, col -> col.typeLength(4))
                .build();

        try (ParquetFileWriter writer = ParquetFileWriter.create(OutputFile.of(file), schema)) {
            RowWriter rows = writer.rowWriter();
            rows.writeRow(row -> row.setBinary("v", new byte[] { 1, 2, 3, 4 }));
            assertThat(rows.tryWriteRow(row -> row.setBinary("v", new byte[] { 1, 2, 3 })))
                    .isInstanceOfSatisfying(RowWriteResult.Rejected.class, rejected -> {
                        assertThat(rejected.fieldPath()).isEqualTo("v");
                        assertThat(rejected.message()).isEqualTo(
                                "Field v: value is 3 bytes but the column is FIXED_LEN_BYTE_ARRAY(4)");
                    });
            rows.writeRow(row -> row.setBinary("v", new byte[] { 5, 6, 7, 8 }));
        }

        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(file))) {
            assertThat(reader.getFileMetaData().numRows()).isEqualTo(2);
        }
    }

    @Test
    void dateRangeRejectionIsReturnedAndTheWriterStaysWritable() throws Exception {
        Path file = dir.resolve("out.parquet");
        FileSchema schema = FileSchema.builder("schema")
                .primitive("v", LogicalType.date(), RepetitionType.REQUIRED)
                .build();
        LocalDate tooFar = LocalDate.ofEpochDay((long) Integer.MAX_VALUE + 1);

        try (ParquetFileWriter writer = ParquetFileWriter.create(OutputFile.of(file), schema)) {
            RowWriter rows = writer.rowWriter();
            rows.writeRow(row -> row.setDate("v", LocalDate.of(2020, 1, 1)));
            assertThat(rows.tryWriteRow(row -> row.setDate("v", tooFar)))
                    .isInstanceOfSatisfying(RowWriteResult.Rejected.class, rejected -> {
                        assertThat(rejected.fieldPath()).isEqualTo("v");
                        assertThat(rejected.message()).isEqualTo(
                                "Field v: " + tooFar + " is out of range for a DATE column");
                    });
            rows.writeRow(row -> row.setDate("v", LocalDate.of(2021, 1, 1)));
        }

        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(file))) {
            assertThat(reader.getFileMetaData().numRows()).isEqualTo(2);
        }
    }

    @Test
    void timestampOverflowRejectionIsReturnedAndTheWriterStaysWritable() throws Exception {
        Path file = dir.resolve("out.parquet");
        FileSchema schema = FileSchema.builder("schema")
                .primitive("v", LogicalType.timestamp(true, LogicalType.TimeUnit.NANOS), RepetitionType.REQUIRED)
                .build();
        Instant beyondNanos = LocalDateTime.of(2263, 1, 1, 0, 0).toInstant(ZoneOffset.UTC);

        try (ParquetFileWriter writer = ParquetFileWriter.create(OutputFile.of(file), schema)) {
            RowWriter rows = writer.rowWriter();
            rows.writeRow(row -> row.setTimestamp("v", Instant.EPOCH));
            assertThat(rows.tryWriteRow(row -> row.setTimestamp("v", beyondNanos)))
                    .isInstanceOfSatisfying(RowWriteResult.Rejected.class, rejected -> {
                        assertThat(rejected.fieldPath()).isEqualTo("v");
                        assertThat(rejected.message()).isEqualTo(
                                "Field v: 2263-01-01T00:00:00Z is outside the range an INT64 TIMESTAMP(NANOS) "
                                        + "column can represent; a FIXED_LEN_BYTE_ARRAY(12) column holds it");
                    });
            rows.writeRow(row -> row.setTimestamp("v", Instant.ofEpochSecond(1)));
        }

        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(file))) {
            assertThat(reader.getFileMetaData().numRows()).isEqualTo(2);
        }
    }

    @Test
    void precisionLossRejectionIsReturnedAndTheWriterStaysWritable() throws Exception {
        Path file = dir.resolve("out.parquet");
        FileSchema schema = FileSchema.builder("schema")
                .primitive("v", LogicalType.timestamp(true, LogicalType.TimeUnit.MILLIS), RepetitionType.REQUIRED)
                .build();

        try (ParquetFileWriter writer = ParquetFileWriter.create(OutputFile.of(file), schema)) {
            RowWriter rows = writer.rowWriter();
            rows.writeRow(row -> row.setTimestamp("v", Instant.ofEpochSecond(1)));
            assertThat(rows.tryWriteRow(row -> row.setTimestamp("v", Instant.ofEpochSecond(1, 500_000))))
                    .isInstanceOfSatisfying(RowWriteResult.Rejected.class, rejected -> {
                        assertThat(rejected.fieldPath()).isEqualTo("v");
                        assertThat(rejected.message()).isEqualTo(
                                "Field v: value has finer precision than the column's TIMESTAMP(MILLIS) unit. "
                                        + "Truncate it at the call site (for example "
                                        + "Instant.truncatedTo(ChronoUnit.MILLIS)), declare the column at a finer unit, "
                                        + "or configure WriterConfig.precisionLossPolicy(ROUND or TRUNCATE)");
                    });
            rows.writeRow(row -> row.setTimestamp("v", Instant.ofEpochSecond(2)));
        }

        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(file))) {
            assertThat(reader.getFileMetaData().numRows()).isEqualTo(2);
        }
    }

    @Test
    void decimalPrecisionRejectionIsReturnedAndTheWriterStaysWritable() throws Exception {
        Path file = dir.resolve("out.parquet");
        FileSchema schema = FileSchema.builder("schema")
                .primitive("v", LogicalType.decimal(5, 2), RepetitionType.REQUIRED,
                        col -> col.physicalType(PhysicalType.INT64))
                .build();

        try (ParquetFileWriter writer = ParquetFileWriter.create(OutputFile.of(file), schema)) {
            RowWriter rows = writer.rowWriter();
            rows.writeRow(row -> row.setDecimal("v", new BigDecimal("1.00")));
            assertThat(rows.tryWriteRow(row -> row.setDecimal("v", new BigDecimal("12345.67"))))
                    .isInstanceOfSatisfying(RowWriteResult.Rejected.class, rejected -> {
                        assertThat(rejected.fieldPath()).isEqualTo("v");
                        assertThat(rejected.message()).isEqualTo(
                                "Field v: 12345.67 has precision 7, exceeding the column's DECIMAL(5, 2)");
                    });
            rows.writeRow(row -> row.setDecimal("v", new BigDecimal("2.00")));
        }

        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(file))) {
            assertThat(reader.getFileMetaData().numRows()).isEqualTo(2);
        }
    }

    @Test
    void intervalRangeRejectionIsReturnedAndTheWriterStaysWritable() throws Exception {
        Path file = dir.resolve("out.parquet");
        FileSchema schema = FileSchema.builder("schema")
                .primitive("v", LogicalType.interval(), RepetitionType.REQUIRED,
                        col -> col.typeLength(12))
                .build();

        try (ParquetFileWriter writer = ParquetFileWriter.create(OutputFile.of(file), schema)) {
            RowWriter rows = writer.rowWriter();
            rows.writeRow(row -> row.setInterval("v", new PqInterval(0, 0, 0)));
            assertThat(rows.tryWriteRow(row -> row.setInterval("v", new PqInterval(-1, 0, 0))))
                    .isInstanceOfSatisfying(RowWriteResult.Rejected.class, rejected -> {
                        assertThat(rejected.fieldPath()).isEqualTo("v");
                        assertThat(rejected.message()).isEqualTo(
                                "Field v: INTERVAL months is -1, outside the unsigned 32-bit range the format "
                                        + "stores");
                    });
            rows.writeRow(row -> row.setInterval("v", new PqInterval(1, 0, 0)));
        }

        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(file))) {
            assertThat(reader.getFileMetaData().numRows()).isEqualTo(2);
        }
    }

    /// A rejection raised inside a list scope, after an element of the record was staged,
    /// leaves the list writable for the next record.
    @Test
    void rejectionInsideAListLeavesTheListWritable() throws Exception {
        Path file = dir.resolve("out.parquet");
        FileSchema schema = FileSchema.builder("schema")
                .primitive("id", PhysicalType.INT32, RepetitionType.REQUIRED)
                .list("scores", RepetitionType.OPTIONAL, element -> element.primitive(
                        LogicalType.intType(8, true), RepetitionType.REQUIRED))
                .build();

        try (ParquetFileWriter writer = ParquetFileWriter.create(OutputFile.of(file), schema)) {
            RowWriter rows = writer.rowWriter();
            rows.writeRow(row -> row.setInt("id", 1).setList("scores", scores -> scores.addInt(1).addInt(2)));
            assertThat(rows.tryWriteRow(row -> row.setInt("id", 2)
                    .setList("scores", scores -> scores.addInt(3).addInt(200))))
                    .isInstanceOfSatisfying(RowWriteResult.Rejected.class, rejected -> {
                        assertThat(rejected.fieldPath()).isEqualTo("scores.list.element");
                        assertThat(rejected.message()).isEqualTo(
                                "Field scores.list.element: 200 is out of range for a INT_8 column");
                    });
            rows.writeRow(row -> row.setInt("id", 3).setList("scores", scores -> scores.addInt(4)));
        }

        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(file))) {
            assertThat(WriterTestSupport.readInts(reader, 0)).containsExactly(1, 3);
            assertThat(WriterTestSupport.readListOfInts(reader, 1)).containsExactly(List.of(1, 2), List.of(4));
        }
    }

    /// A null map key, rejected after an entry of the record was staged, leaves the map
    /// writable for the next record.
    @Test
    void nullMapKeyLeavesTheMapWritable() throws Exception {
        Path file = dir.resolve("out.parquet");
        FileSchema schema = FileSchema.builder("schema")
                .primitive("id", PhysicalType.INT32, RepetitionType.REQUIRED)
                .map("props", RepetitionType.OPTIONAL, k -> k.primitive(PhysicalType.INT32),
                        value -> value.primitive(PhysicalType.INT32, RepetitionType.OPTIONAL))
                .build();

        try (ParquetFileWriter writer = ParquetFileWriter.create(OutputFile.of(file), schema)) {
            RowWriter rows = writer.rowWriter();
            rows.writeRow(row -> row.setInt("id", 1)
                    .setMap("props", props -> props.addIntKey(1).setIntValue(10)));
            assertThat(rows.tryWriteRow(row -> row.setInt("id", 2).setMap("props", props -> props
                    .addIntKey(2).setIntValue(20)
                    .addKey(null).setIntValue(30))))
                    .isInstanceOfSatisfying(RowWriteResult.Rejected.class, rejected -> {
                        assertThat(rejected.fieldPath()).isEqualTo("props.key_value.key");
                        assertThat(rejected.message()).isEqualTo("Field props.key_value.key is REQUIRED; it must "
                                + "be set to a non-null value in every record");
                    });
            rows.writeRow(row -> row.setInt("id", 3)
                    .setMap("props", props -> props.addIntKey(3).setIntValue(40)));
        }

        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(file));
                RowReader rows = reader.rowReader()) {
            rows.next();
            assertThat(rows.getInt("id")).isEqualTo(1);
            assertMapEntry(rows.getMap("props"), 1, 10);
            rows.next();
            assertThat(rows.getInt("id")).isEqualTo(3);
            assertMapEntry(rows.getMap("props"), 3, 40);
            assertThat(rows.hasNext()).isFalse();
        }
    }

    @Test
    void explicitNullOnARequiredFieldIsReturned() throws Exception {
        Path file = dir.resolve("out.parquet");

        try (ParquetFileWriter writer = ParquetFileWriter.create(OutputFile.of(file), oneColumn())) {
            RowWriter rows = writer.rowWriter();
            assertThat(rows.tryWriteRow(row -> row.setNull("id")))
                    .isInstanceOfSatisfying(RowWriteResult.Rejected.class, rejected -> {
                        assertThat(rejected.fieldPath()).isEqualTo("id");
                        assertThat(rejected.message()).isEqualTo(
                                "Field id is REQUIRED; it must be set to a non-null value in every record");
                    });
            rows.writeRow(row -> row.setInt("id", 1));
        }

        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(file))) {
            assertThat(WriterTestSupport.readInts(reader, 0)).containsExactly(1);
        }
    }

    @Test
    void binaryDecimalOutsideItsPrecisionIsReturned() throws Exception {
        Path file = dir.resolve("out.parquet");
        FileSchema schema = FileSchema.builder("schema")
                .primitive("v", LogicalType.decimal(5, 2), RepetitionType.REQUIRED,
                        col -> col.physicalType(PhysicalType.BYTE_ARRAY))
                .build();

        try (ParquetFileWriter writer = ParquetFileWriter.create(OutputFile.of(file), schema)) {
            RowWriter rows = writer.rowWriter();
            assertThat(rows.tryWriteRow(row -> row.setBinary("v", BigInteger.valueOf(1_000_000).toByteArray())))
                    .isInstanceOfSatisfying(RowWriteResult.Rejected.class, rejected -> {
                        assertThat(rejected.fieldPath()).isEqualTo("v");
                        assertThat(rejected.message()).isEqualTo(
                                "Field v: the value is not an unscaled value the column's DECIMAL(5, 2) can hold");
                    });
            rows.writeRow(row -> row.setBinary("v", BigInteger.valueOf(100).toByteArray()));
        }

        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(file))) {
            assertThat(reader.getFileMetaData().numRows()).isEqualTo(1);
        }
    }

    @Test
    void decimalRescaleThatDropsDigitsIsReturned() throws Exception {
        Path file = dir.resolve("out.parquet");
        FileSchema schema = FileSchema.builder("schema")
                .primitive("v", LogicalType.decimal(5, 2), RepetitionType.REQUIRED,
                        col -> col.physicalType(PhysicalType.INT64))
                .build();

        try (ParquetFileWriter writer = ParquetFileWriter.create(OutputFile.of(file), schema)) {
            RowWriter rows = writer.rowWriter();
            assertThat(rows.tryWriteRow(row -> row.setDecimal("v", new BigDecimal("1.234"))))
                    .isInstanceOfSatisfying(RowWriteResult.Rejected.class, rejected -> {
                        assertThat(rejected.fieldPath()).isEqualTo("v");
                        assertThat(rejected.message()).isEqualTo("Field v: 1.234 cannot be rescaled to the column's "
                                + "DECIMAL(5, 2) without dropping digits. Rescale it at the call site (for example "
                                + "BigDecimal.setScale(2, RoundingMode.HALF_UP)), declare a finer scale, or configure "
                                + "WriterConfig.precisionLossPolicy(ROUND or TRUNCATE)");
                    });
            rows.writeRow(row -> row.setDecimal("v", new BigDecimal("1.23")));
        }

        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(file))) {
            assertThat(reader.getFileMetaData().numRows()).isEqualTo(1);
        }
    }

    /// A value on an `UNKNOWN` column is refused whatever the value, so it is a setter that
    /// does not fit the field, not a rejected record.
    @Test
    void valueOnAnUnknownColumnFailsTheWriter() throws Exception {
        Path file = dir.resolve("out.parquet");
        FileSchema schema = FileSchema.builder("schema")
                .primitive("v", LogicalType.unknown(), RepetitionType.OPTIONAL,
                        col -> col.physicalType(PhysicalType.INT32))
                .build();

        try (ParquetFileWriter writer = ParquetFileWriter.create(OutputFile.of(file), schema)) {
            RowWriter rows = writer.rowWriter();
            assertThatThrownBy(() -> rows.tryWriteRow(row -> row.setInt("v", 7)))
                    .isExactlyInstanceOf(IllegalArgumentException.class)
                    .hasMessage("Field v is annotated UNKNOWN, which holds only nulls; setInt cannot set a "
                            + "value on it");
            assertThatThrownBy(() -> rows.tryWriteRow(row -> row.setNull("v")))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessage(FAILED);
        }

        assertNothingAt(file);
    }

    @Test
    void writeRowStillFailsTheWriterOnADataRejection() throws Exception {
        Path file = dir.resolve("out.parquet");
        FileSchema schema = FileSchema.builder("schema")
                .primitive("v", LogicalType.intType(8, true), RepetitionType.REQUIRED)
                .build();

        try (ParquetFileWriter writer = ParquetFileWriter.create(OutputFile.of(file), schema)) {
            RowWriter rows = writer.rowWriter();
            rows.writeRow(row -> row.setInt("v", 1));
            assertThatThrownBy(() -> rows.writeRow(row -> row.setInt("v", 200)))
                    .isExactlyInstanceOf(IllegalArgumentException.class)
                    .hasMessage("Field v: 200 is out of range for a INT_8 column");
            assertThatThrownBy(() -> rows.writeRow(row -> row.setInt("v", 2)))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessage(FAILED);
        }

        assertNothingAt(file);
    }

    @Test
    void unknownFieldFailsTheWriter() throws Exception {
        Path file = dir.resolve("out.parquet");

        try (ParquetFileWriter writer = ParquetFileWriter.create(OutputFile.of(file), oneColumn())) {
            RowWriter rows = writer.rowWriter();
            rows.writeRow(row -> row.setInt("id", 1));
            assertThatThrownBy(() -> rows.tryWriteRow(row -> row.setInt("nope", 2)))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage("No field named 'nope' in the record; it has id");
            assertThatThrownBy(() -> rows.writeRow(row -> row.setInt("id", 3)))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessage(FAILED);
        }

        assertNothingAt(file);
    }

    @Test
    void fieldSetTwiceFailsTheWriter() throws Exception {
        Path file = dir.resolve("out.parquet");

        try (ParquetFileWriter writer = ParquetFileWriter.create(OutputFile.of(file), oneColumn())) {
            RowWriter rows = writer.rowWriter();
            rows.writeRow(row -> row.setInt("id", 1));
            assertThatThrownBy(() -> rows.tryWriteRow(row -> row.setInt("id", 2).setInt("id", 3)))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage("Field id is already set in this record");
            assertThatThrownBy(() -> rows.writeRow(row -> row.setInt("id", 4)))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessage(FAILED);
        }

        assertNothingAt(file);
    }

    @Test
    void wrongSetterFailsTheWriter() throws Exception {
        Path file = dir.resolve("out.parquet");

        try (ParquetFileWriter writer = ParquetFileWriter.create(OutputFile.of(file), oneColumn())) {
            RowWriter rows = writer.rowWriter();
            rows.writeRow(row -> row.setInt("id", 1));
            assertThatThrownBy(() -> rows.tryWriteRow(row -> row.setLong("id", 2)))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage("Field id is INT32; setLong requires an INT64 column");
            assertThatThrownBy(() -> rows.writeRow(row -> row.setInt("id", 3)))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessage(FAILED);
        }

        assertNothingAt(file);
    }

    @Test
    void fillerThrownIllegalArgumentExceptionFailsTheWriter() throws Exception {
        Path file = dir.resolve("out.parquet");

        try (ParquetFileWriter writer = ParquetFileWriter.create(OutputFile.of(file), oneColumn())) {
            RowWriter rows = writer.rowWriter();
            rows.writeRow(row -> row.setInt("id", 1));
            assertThatThrownBy(() -> rows.tryWriteRow(row -> {
                throw new IllegalArgumentException("bad age");
            }))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage("bad age");
            assertThatThrownBy(() -> rows.writeRow(row -> row.setInt("id", 3)))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessage(FAILED);
        }

        assertNothingAt(file);
    }

    @Test
    void flushFailureOnAStagedBatchFailsTheWriter() throws Exception {
        Path file = dir.resolve("out.parquet");
        ParquetFileWriter writer = ParquetFileWriter.create(OutputFile.of(file), oneColumn(),
                flushPerRecord(), FAILING_CODEC);
        RowWriter rows = writer.rowWriter();

        assertThatThrownBy(() -> {
            for (int i = 0; i < RowGroupBuffer.recordsPerSlice(1); i++) {
                int value = i;
                rows.tryWriteRow(row -> row.setInt(0, value));
            }
        }).isInstanceOf(ParquetWriteException.class)
          .hasMessage("codec unavailable");
        assertThatThrownBy(() -> rows.writeRow(row -> row.setInt(0, -1)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage(FAILED);

        writer.close();
        assertNothingAt(file);
    }

    /// A rejected record leaves every staging array as it was: the null mask of an `OPTIONAL`
    /// struct and the offsets and null mask of an `OPTIONAL` list, which hold an entry per
    /// record, and the leaves, struct masks and inner list offsets beneath the list, which hold
    /// an entry per element. One record is rejected deep inside the list, another after the list
    /// has been closed. The file is the one written without the rejected records.
    @Test
    void rejectionDeepInANestedRecordLeavesTheFileAsIfItWereNeverWritten() throws Exception {
        FileSchema schema = FileSchema.builder("schema")
                .primitive("id", PhysicalType.INT32, RepetitionType.REQUIRED)
                .struct("info", RepetitionType.OPTIONAL, info -> info
                        .primitive("name", LogicalType.string(), RepetitionType.OPTIONAL)
                        .primitive("rank", LogicalType.intType(8, true), RepetitionType.OPTIONAL))
                .list("chapters", RepetitionType.OPTIONAL, chapter -> chapter.struct(RepetitionType.OPTIONAL,
                        element -> element
                                .primitive("title", LogicalType.string(), RepetitionType.OPTIONAL)
                                .list("pages", RepetitionType.OPTIONAL, page -> page.primitive(
                                        LogicalType.intType(8, true), RepetitionType.REQUIRED))))
                .build();

        InMemoryOutputFile withRejection = OutputFile.inMemory();
        try (ParquetFileWriter writer = ParquetFileWriter.create(withRejection, schema)) {
            RowWriter rows = writer.rowWriter();
            writeFirst(rows);
            assertThat(rows.tryWriteRow(row -> row.setInt("id", 2)
                    .setStruct("info", info -> info.setString("name", "rejected"))
                    .setList("chapters", chapters -> chapters
                            .addStruct(chapter -> chapter.setString("title", "a").setList("pages",
                                    pages -> pages.addInt(1).addInt(2)))
                            .addNull()
                            .addStruct(chapter -> chapter.setString("title", "b").setList("pages",
                                    pages -> pages.addInt(3).addInt(300))))))
                    .isInstanceOfSatisfying(RowWriteResult.Rejected.class, rejected ->
                            assertThat(rejected.fieldPath()).isEqualTo("chapters.list.element.pages.list.element"));
            assertThat(rows.tryWriteRow(row -> row.setInt("id", 2)
                    .setList("chapters", chapters -> chapters
                            .addStruct(chapter -> chapter.setString("title", "c").setList("pages",
                                    pages -> pages.addInt(4))))
                    .setStruct("info", info -> info.setString("name", "rejected").setInt("rank", 400))))
                    .isInstanceOfSatisfying(RowWriteResult.Rejected.class, rejected ->
                            assertThat(rejected.fieldPath()).isEqualTo("info.rank"));
            writeLast(rows);
        }

        InMemoryOutputFile withoutRejection = OutputFile.inMemory();
        try (ParquetFileWriter writer = ParquetFileWriter.create(withoutRejection, schema)) {
            RowWriter rows = writer.rowWriter();
            writeFirst(rows);
            writeLast(rows);
        }

        assertThat(withRejection.buffer()).isEqualTo(withoutRejection.buffer());
    }

    /// A null that a rejected record staged is cleared with it: the next record's value in the
    /// same slot reads back as that value.
    @Test
    void aNullOfARejectedRecordDoesNotOutliveIt() throws Exception {
        Path file = dir.resolve("out.parquet");
        FileSchema schema = FileSchema.builder("schema")
                .primitive("v", PhysicalType.INT32, RepetitionType.OPTIONAL)
                .primitive("w", LogicalType.intType(8, true), RepetitionType.REQUIRED)
                .build();

        try (ParquetFileWriter writer = ParquetFileWriter.create(OutputFile.of(file), schema)) {
            RowWriter rows = writer.rowWriter();
            rows.writeRow(row -> row.setInt("v", 1).setInt("w", 1));
            assertThat(rows.tryWriteRow(row -> row.setNull("v").setInt("w", 200)))
                    .isInstanceOf(RowWriteResult.Rejected.class);
            rows.writeRow(row -> row.setInt("v", 3).setInt("w", 3));
        }

        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(file));
                RowReader rows = reader.rowReader()) {
            rows.next();
            assertThat(rows.getInt("v")).isEqualTo(1);
            rows.next();
            assertThat(rows.isNull("v")).isFalse();
            assertThat(rows.getInt("v")).isEqualTo(3);
            assertThat(rows.hasNext()).isFalse();
        }
    }

    /// A field whose value was rejected counts as not set: a filler that catches the rejection
    /// can set another value, and otherwise the field is written as null.
    @Test
    void aRejectedValueLeavesItsFieldUnset() throws Exception {
        InMemoryOutputFile file = OutputFile.inMemory();
        FileSchema schema = FileSchema.builder("schema")
                .primitive("v", LogicalType.intType(8, true), RepetitionType.OPTIONAL)
                .build();

        try (ParquetFileWriter writer = ParquetFileWriter.create(file, schema)) {
            RowWriter rows = writer.rowWriter();
            rows.writeRow(row -> row.setInt("v", 10));
            rows.writeRow(row -> assertRejected(() -> row.setInt("v", 300)));
            rows.writeRow(row -> {
                assertRejected(() -> row.setInt("v", 300));
                row.setInt("v", 30);
            });
        }

        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(file.buffer()));
                RowReader rows = reader.rowReader()) {
            rows.next();
            assertThat(rows.getInt("v")).isEqualTo(10);
            rows.next();
            assertThat(rows.isNull("v")).isTrue();
            rows.next();
            assertThat(rows.getInt("v")).isEqualTo(30);
            assertThat(rows.hasNext()).isFalse();
        }
    }

    /// A call that is rejected after part of its value was staged takes that part back, so the
    /// file is the one written without the rejected calls: a struct, a list, a bulk append, a
    /// list's element, and a map's key and value.
    @Test
    void aRejectedNestedCallLeavesNothingStaged() throws Exception {
        FileSchema schema = FileSchema.builder("schema")
                .struct("p", RepetitionType.OPTIONAL, RowWriterTryWriteRowTest::xAndY)
                .list("bytes", RepetitionType.OPTIONAL,
                        element -> element.primitive(LogicalType.intType(8, true), RepetitionType.REQUIRED))
                .list("points", RepetitionType.OPTIONAL,
                        element -> element.struct(RepetitionType.OPTIONAL, RowWriterTryWriteRowTest::xAndY))
                .map("m", RepetitionType.OPTIONAL,
                        key -> key.struct(RowWriterTryWriteRowTest::xAndY),
                        value -> value.struct(RepetitionType.OPTIONAL, RowWriterTryWriteRowTest::xAndY))
                .build();

        InMemoryOutputFile withRejections = OutputFile.inMemory();
        try (ParquetFileWriter writer = ParquetFileWriter.create(withRejections, schema)) {
            RowWriter rows = writer.rowWriter();
            writeNested(rows);
            rows.writeRow(row -> {
                assertRejected(() -> row.setStruct("p", RowWriterTryWriteRowTest::rejectedPoint));
                row.setNull("p");
                assertRejected(() -> row.setList("bytes", bytes -> bytes.addInt(1).addInt(300)));
                row.setList("bytes", bytes -> {
                    bytes.addInt(2);
                    assertRejected(() -> bytes.addInts(3, 300));
                    bytes.addInts(4, 5);
                });
                row.setList("points", points -> {
                    points.addStruct(RowWriterTryWriteRowTest::point);
                    assertRejected(() -> points.addStruct(RowWriterTryWriteRowTest::rejectedPoint));
                    points.addNull();
                });
                row.setMap("m", map -> {
                    assertRejected(() -> map.addStructKey(RowWriterTryWriteRowTest::rejectedPoint));
                    MapBuilder.ValueStage value = map.addStructKey(RowWriterTryWriteRowTest::point);
                    assertRejected(() -> value.setStructValue(RowWriterTryWriteRowTest::rejectedPoint));
                    value.setNullValue();
                });
            });
            // Rejected in the last call of the record, and set to nothing else.
            rows.writeRow(row -> assertRejected(() -> row.setStruct("p", RowWriterTryWriteRowTest::rejectedPoint)));
            writeNested(rows);
        }

        InMemoryOutputFile withoutRejections = OutputFile.inMemory();
        try (ParquetFileWriter writer = ParquetFileWriter.create(withoutRejections, schema)) {
            RowWriter rows = writer.rowWriter();
            writeNested(rows);
            rows.writeRow(row -> row
                    .setList("bytes", bytes -> bytes.addInts(2, 4, 5))
                    .setList("points", points -> points.addStruct(RowWriterTryWriteRowTest::point).addNull())
                    .setMap("m", map -> map.addStructKey(RowWriterTryWriteRowTest::point).setNullValue()));
            rows.writeRow(row -> { });
            writeNested(rows);
        }

        assertThat(withRejections.buffer()).isEqualTo(withoutRejections.buffer());
    }

    private static void xAndY(FileSchema.StructBuilder struct) {
        struct.primitive("x", PhysicalType.INT32, RepetitionType.OPTIONAL)
                .primitive("y", LogicalType.intType(8, true), RepetitionType.OPTIONAL);
    }

    private static void point(StructBuilder point) {
        point.setInt("x", 1).setInt("y", 2);
    }

    private static void rejectedPoint(StructBuilder point) {
        point.setInt("x", 3).setInt("y", 300);
    }

    private static void writeNested(RowWriter rows) throws IOException {
        rows.writeRow(row -> row
                .setStruct("p", RowWriterTryWriteRowTest::point)
                .setList("bytes", bytes -> bytes.addInt(1))
                .setList("points", points -> points.addStruct(RowWriterTryWriteRowTest::point))
                .setMap("m", map -> map.addStructKey(RowWriterTryWriteRowTest::point)
                        .setStructValue(RowWriterTryWriteRowTest::point)));
    }

    /// Runs a builder call within a filler, which catches its rejection.
    private static void assertRejected(ThrowingCallable call) {
        assertThatThrownBy(call).isInstanceOf(IllegalArgumentException.class);
    }

    private static void writeFirst(RowWriter rows) throws IOException {
        rows.writeRow(row -> row.setInt("id", 1)
                .setStruct("info", info -> info.setString("name", "first"))
                .setList("chapters", chapters -> chapters
                        .addStruct(chapter -> chapter.setString("title", "intro").setList("pages",
                                pages -> pages.addInt(7)))));
    }

    private static void writeLast(RowWriter rows) throws IOException {
        rows.writeRow(row -> row.setInt("id", 3)
                .setNull("info")
                .setList("chapters", chapters -> chapters
                        .addNull()
                        .addStruct(chapter -> chapter.setList("pages", pages -> pages.addInt(9).addInt(10)))));
    }

    @Test
    void everyRecordRejectedPublishesAZeroRowFile() throws Exception {
        Path file = dir.resolve("out.parquet");
        FileSchema schema = FileSchema.builder("schema")
                .primitive("v", LogicalType.intType(8, true), RepetitionType.REQUIRED)
                .build();

        try (ParquetFileWriter writer = ParquetFileWriter.create(OutputFile.of(file), schema)) {
            RowWriter rows = writer.rowWriter();
            assertThat(rows.tryWriteRow(row -> row.setInt("v", 200))).isInstanceOf(RowWriteResult.Rejected.class);
            assertThat(rows.tryWriteRow(row -> row.setInt("v", 300))).isInstanceOf(RowWriteResult.Rejected.class);
        }

        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(file))) {
            assertThat(reader.getFileMetaData().numRows()).isEqualTo(0);
        }
    }

    private static void assertMapEntry(PqMap map, int key, int value) {
        assertThat(map.size()).isEqualTo(1);
        assertThat(map.getEntries().get(0).getIntKey()).isEqualTo(key);
        assertThat(map.getEntries().get(0).getIntValue()).isEqualTo(value);
    }

    private static void assertNothingAt(Path file) throws IOException {
        try (Stream<Path> entries = Files.list(file.getParent())) {
            assertThat(entries).isEmpty();
        }
    }

    private static WriterConfig flushPerRecord() {
        return WriterConfig.builder()
                .compression(Compression.gzip())
                .rowGroupTargetRows(1)
                .build();
    }

    private static final Compressor FAILING_CODEC = new Compressor() {
        @Override
        public byte[] compress(byte[] data, int offset, int length) {
            throw new ParquetWriteException("codec unavailable");
        }

        @Override
        public String getName() {
            return "FAILING";
        }
    };
}
