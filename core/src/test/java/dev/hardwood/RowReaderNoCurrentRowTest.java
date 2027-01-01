/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood;

import java.io.IOException;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import dev.hardwood.metadata.LogicalType;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.reader.FilterPredicate;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.reader.RowReader;
import dev.hardwood.row.PqFile;
import dev.hardwood.row.PqInterval;
import dev.hardwood.schema.FileSchema;
import dev.hardwood.writer.ParquetFileWriter;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/// Every accessor of a `RowReader` fails while the reader has no current row: before the first
/// `next()`, between batches, and once `hasNext()` has returned `false`. The primitive, list,
/// map, Variant and `FILE` accessors name the file and the field; `isNull` and the accessors that
/// go through it fail on the out-of-bounds row index.
class RowReaderNoCurrentRowTest {

    private static final FileSchema SCHEMA = FileSchema.builder("schema")
            .primitive("i", PhysicalType.INT32, RepetitionType.REQUIRED)
            .primitive("l", PhysicalType.INT64, RepetitionType.OPTIONAL)
            .primitive("f", PhysicalType.FLOAT, RepetitionType.REQUIRED)
            .primitive("d", PhysicalType.DOUBLE, RepetitionType.REQUIRED)
            .primitive("b", PhysicalType.BOOLEAN, RepetitionType.REQUIRED)
            .primitive("s", LogicalType.string(), RepetitionType.OPTIONAL)
            .primitive("bin", PhysicalType.BYTE_ARRAY, RepetitionType.OPTIONAL)
            .primitive("dt", LogicalType.date(), RepetitionType.OPTIONAL)
            .primitive("tm", LogicalType.time(true, LogicalType.TimeUnit.MICROS), RepetitionType.OPTIONAL)
            .primitive("ts", LogicalType.timestamp(true, LogicalType.TimeUnit.MICROS), RepetitionType.OPTIONAL)
            .primitive("lts", LogicalType.timestamp(false, LogicalType.TimeUnit.MICROS), RepetitionType.OPTIONAL)
            .primitive("dec", LogicalType.decimal(9, 2), RepetitionType.OPTIONAL)
            .primitive("uuid", LogicalType.uuid(), RepetitionType.OPTIONAL)
            .primitive("iv", LogicalType.interval(), RepetitionType.OPTIONAL)
            .file("fl", RepetitionType.OPTIONAL)
            .struct("st", RepetitionType.OPTIONAL, s -> s
                    .primitive("v", PhysicalType.INT64, RepetitionType.REQUIRED))
            .list("li", RepetitionType.OPTIONAL, e -> e.primitive(PhysicalType.INT64, RepetitionType.REQUIRED))
            .map("m", RepetitionType.OPTIONAL,
                    k -> k.primitive(LogicalType.string()),
                    v -> v.primitive(PhysicalType.INT64, RepetitionType.OPTIONAL))
            .build();

    private static final String FILE = "[<memory>] ";
    /// the files [#written] returned, by their number of rows
    private static final Map<Integer, ByteBuffer> FILES = new HashMap<>();
    private static final Path VARIANT_FILE = Paths.get("src/test/resources/variant_test.parquet");

    static Stream<Arguments> accessors() {
        return Stream.of(
                outOfBounds("isNull", "i", rows -> rows.isNull("i")),
                accessor("getInt", "i", rows -> rows.getInt("i")),
                accessor("getLong", "l", rows -> rows.getLong("l")),
                accessor("getFloat", "f", rows -> rows.getFloat("f")),
                accessor("getDouble", "d", rows -> rows.getDouble("d")),
                accessor("getBoolean", "b", rows -> rows.getBoolean("b")),
                outOfBounds("getString", "s", rows -> rows.getString("s")),
                outOfBounds("getBinary", "bin", rows -> rows.getBinary("bin")),
                outOfBounds("getDate", "dt", rows -> rows.getDate("dt")),
                outOfBounds("getTime", "tm", rows -> rows.getTime("tm")),
                outOfBounds("getTimestamp", "ts", rows -> rows.getTimestamp("ts")),
                outOfBounds("getLocalTimestamp", "lts", rows -> rows.getLocalTimestamp("lts")),
                outOfBounds("getDecimal", "dec", rows -> rows.getDecimal("dec")),
                outOfBounds("getUuid", "uuid", rows -> rows.getUuid("uuid")),
                outOfBounds("getInterval", "iv", rows -> rows.getInterval("iv")),
                accessor("getFile", "fl", rows -> rows.getFile("fl")),
                outOfBounds("getValue", "l", rows -> rows.getValue("l")),
                outOfBounds("getRawValue", "s", rows -> rows.getRawValue("s")),
                outOfBounds("isNull of a struct", "st", rows -> rows.isNull("st")),
                outOfBounds("getStruct", "st", rows -> rows.getStruct("st")),
                outOfBounds("getValue of a struct", "st", rows -> rows.getValue("st")),
                accessor("getList", "li", rows -> rows.getList("li")),
                accessor("getMap", "m", rows -> rows.getMap("m")));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("accessors")
    void anAccessorBeforeTheFirstNextFails(String accessor, String field, boolean named, Call call) throws IOException {
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(written(3)));
             RowReader rows = reader.rowReader()) {
            assertNoCurrentRow(rows, field, named, call);
            assertThat(rows.hasNext()).isTrue();
            assertNoCurrentRow(rows, field, named, call);
        }
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("accessors")
    void anAccessorPastTheEndFails(String accessor, String field, boolean named, Call call) throws IOException {
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(written(3)));
             RowReader rows = reader.rowReader()) {
            while (rows.hasNext()) {
                rows.next();
            }
            assertNoCurrentRow(rows, field, named, call);
        }
    }

    /// A skip leaves rows of the first batch ahead of the first row returned, which the reader
    /// does not serve.
    @ParameterizedTest(name = "{0}")
    @MethodSource("accessors")
    void anAccessorBeforeTheFirstNextOfASkippingReadFails(String accessor, String field, boolean named, Call call)
            throws IOException {
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(written(3)));
             RowReader rows = reader.buildRowReader().skip(2).build()) {
            assertNoCurrentRow(rows, field, named, call);
            rows.next();
            assertThat(rows.getInt("i")).isEqualTo(2);
        }
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("accessors")
    void anAccessorBeforeTheFirstNextOfAFilteredReadFails(String accessor, String field, boolean named, Call call)
            throws IOException {
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(written(6)));
             RowReader rows = reader.buildRowReader().filter(FilterPredicate.gt("i", 3)).build()) {
            assertNoCurrentRow(rows, field, named, call);
            assertThat(rows.hasNext()).isTrue();
            rows.next();
            assertThat(rows.getInt("i")).isEqualTo(4);
            rows.next();
            assertThat(rows.getInt("i")).isEqualTo(5);
            assertThat(rows.hasNext()).isFalse();
            assertNoCurrentRow(rows, field, named, call);
        }
    }

    /// The rows of every batch are served once and in order, unfiltered and through a filter's runs.
    @Test
    void everyRowIsServedOnce() throws IOException {
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(written(5)));
             RowReader rows = reader.rowReader()) {
            for (int i = 0; i < 5; i++) {
                assertThat(rows.hasNext()).isTrue();
                rows.next();
                assertThat(rows.getInt("i")).isEqualTo(i);
            }
            assertThat(rows.hasNext()).isFalse();
        }
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(written(6)));
             RowReader rows = reader.buildRowReader().filter(FilterPredicate.notEq("i", 2)).build()) {
            for (int i : new int[]{ 0, 1, 3, 4, 5 }) {
                assertThat(rows.hasNext()).isTrue();
                rows.next();
                assertThat(rows.getInt("i")).isEqualTo(i);
            }
            assertThat(rows.hasNext()).isFalse();
        }
    }

    /// A Variant is read through its own layers, which need not fail with no current row.
    @Test
    void getVariantBeforeTheFirstNextAndPastTheEndFails() throws IOException {
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(VARIANT_FILE));
             RowReader rows = reader.rowReader()) {
            String message = "[" + VARIANT_FILE.getFileName() + "] No current row; call next() before reading field 'var'";
            assertThatThrownBy(() -> rows.getVariant("var"))
                    .isExactlyInstanceOf(IllegalStateException.class)
                    .hasMessage(message);
            while (rows.hasNext()) {
                rows.next();
                assertThat(rows.getVariant("var")).isNotNull();
            }
            assertThatThrownBy(() -> rows.getVariant("var"))
                    .isExactlyInstanceOf(IllegalStateException.class)
                    .hasMessage(message);
        }
    }

    /// A multi-file read's batches end at each file: the first row of the second file is served
    /// once `hasNext()` has loaded its batch and `next()` committed it, and until then there is no
    /// current row.
    @ParameterizedTest(name = "{0}")
    @MethodSource("accessors")
    void anAccessorBetweenBatchesFails(String accessor, String field, boolean named, Call call, @TempDir Path tempDir)
            throws IOException {
        Path first = Files.write(tempDir.resolve("part-0.parquet"), bytes(written(2)));
        Path second = Files.write(tempDir.resolve("part-1.parquet"), bytes(written(3)));
        try (Hardwood hardwood = Hardwood.create();
             ParquetFileReader reader = hardwood.openAll(InputFile.ofPaths(List.of(first, second)));
             RowReader rows = reader.rowReader()) {
            for (int i : new int[]{ 0, 1 }) {
                assertThat(rows.hasNext()).isTrue();
                rows.next();
                assertThat(rows.getInt("i")).isEqualTo(i);
            }
            assertThat(rows.hasNext()).isTrue();
            assertNoCurrentRow(rows, "[part-1.parquet] ", field, named, call);
            for (int i : new int[]{ 0, 1, 2 }) {
                if (i > 0) {
                    assertThat(rows.hasNext()).isTrue();
                }
                rows.next();
                assertThat(rows.getInt("i")).isEqualTo(i);
            }
            assertThat(rows.hasNext()).isFalse();
            assertNoCurrentRow(rows, "[part-1.parquet] ", field, named, call);
        }
    }

    @Test
    void headAndTailServeTheirRows() throws IOException {
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(written(5)));
             RowReader rows = reader.buildRowReader().head(2).build()) {
            assertNoCurrentRow(rows, "i", true, r -> r.getInt("i"));
            for (int i : new int[]{ 0, 1 }) {
                assertThat(rows.hasNext()).isTrue();
                rows.next();
                assertThat(rows.getInt("i")).isEqualTo(i);
            }
            assertThat(rows.hasNext()).isFalse();
            assertNoCurrentRow(rows, "i", true, r -> r.getInt("i"));
        }
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(written(5)));
             RowReader rows = reader.buildRowReader().tail(2).build()) {
            assertNoCurrentRow(rows, "i", true, r -> r.getInt("i"));
            for (int i : new int[]{ 3, 4 }) {
                assertThat(rows.hasNext()).isTrue();
                rows.next();
                assertThat(rows.getInt("i")).isEqualTo(i);
            }
            assertThat(rows.hasNext()).isFalse();
            assertNoCurrentRow(rows, "i", true, r -> r.getInt("i"));
        }
    }

    /// A wrong-type call with no current row fails as a wrong type: every accessor tests the type
    /// ahead of the row.
    @Test
    void aWrongTypeIsReportedAheadOfTheMissingRow() throws IOException {
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(written(1)));
             RowReader rows = reader.rowReader()) {
            assertWrongTypes(rows);
            rows.next();
            assertThat(rows.hasNext()).isFalse();
            assertWrongTypes(rows);
        }
    }

    /// A reader that never received a batch tells a wrong type from a missing row as well.
    @Test
    void aWrongTypeOnAnEmptyReadIsReportedAheadOfTheMissingRow() throws IOException {
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(written(0)));
             RowReader rows = reader.rowReader()) {
            assertThat(rows.hasNext()).isFalse();
            assertWrongTypes(rows);
            assertNoCurrentRow(rows, "i", true, r -> r.getInt("i"));
            assertNoCurrentRow(rows, "f", true, r -> r.getFloat("f"));
            assertNoCurrentRow(rows, "i", false, r -> r.isNull("i"));
            assertNoCurrentRow(rows, "s", false, r -> r.getString("s"));
            assertNoCurrentRow(rows, "st", false, r -> r.getStruct("st"));
        }
    }

    private static void assertWrongTypes(RowReader rows) {
        assertThatThrownBy(() -> rows.getInt("s"))
                .isExactlyInstanceOf(IllegalArgumentException.class)
                .hasMessage(FILE + "Column 's' is BYTE_ARRAY annotated STRING, which cannot be read as an int;"
                        + " read it with getString");
        assertThatThrownBy(() -> rows.getString("i"))
                .isExactlyInstanceOf(IllegalArgumentException.class)
                .hasMessage(FILE + "Column 'i' is INT32, which cannot be read as a string; read it with getInt");
        assertThatThrownBy(() -> rows.getList("i"))
                .isExactlyInstanceOf(IllegalArgumentException.class)
                .hasMessage(FILE + "Column 'i' is INT32, which cannot be read as a list; read it with getInt");
        assertThatThrownBy(() -> rows.getMap("st"))
                .isExactlyInstanceOf(IllegalArgumentException.class)
                .hasMessage(FILE + "Field 'st' is a struct, which cannot be read as a map; read it with getStruct");
    }

    private static void assertNoCurrentRow(RowReader rows, String field, boolean named, Call call) {
        assertNoCurrentRow(rows, FILE, field, named, call);
    }

    /// `named`: the accessor tests the row itself and names the file and the field; otherwise it
    /// fails on the row index through `isNull`'s validity read, with the JDK's message.
    private static void assertNoCurrentRow(RowReader rows, String file, String field, boolean named, Call call) {
        if (named) {
            assertThatThrownBy(() -> call.on(rows))
                    .isExactlyInstanceOf(IllegalStateException.class)
                    .hasMessage(file + "No current row; call next() before reading field '" + field + "'");
        }
        else {
            assertThatThrownBy(() -> call.on(rows))
                    .isExactlyInstanceOf(ArrayIndexOutOfBoundsException.class);
        }
    }

    private static byte[] bytes(ByteBuffer buffer) {
        byte[] bytes = new byte[buffer.remaining()];
        buffer.duplicate().get(bytes);
        return bytes;
    }

    private static Arguments accessor(String accessor, String field, Call call) {
        return Arguments.of(accessor, field, true, call);
    }

    private static Arguments outOfBounds(String accessor, String field, Call call) {
        return Arguments.of(accessor, field, false, call);
    }

    /// A file of `rowCount` rows, written once for the tests that read it.
    private static synchronized ByteBuffer written(int rowCount) throws IOException {
        ByteBuffer file = FILES.get(rowCount);
        if (file == null) {
            file = write(rowCount);
            FILES.put(rowCount, file);
        }
        return file.duplicate();
    }

    private static ByteBuffer write(int rowCount) throws IOException {
        InMemoryOutputFile out = OutputFile.inMemory();
        try (ParquetFileWriter writer = ParquetFileWriter.create(out, SCHEMA)) {
            for (int i = 0; i < rowCount; i++) {
                int value = i;
                writer.rowWriter().writeRow(row -> row
                        .setInt("i", value)
                        .setLong("l", value)
                        .setFloat("f", value)
                        .setDouble("d", value)
                        .setBoolean("b", true)
                        .setString("s", "s")
                        .setBinary("bin", new byte[]{ 1 })
                        .setNull("dt")
                        .setTime("tm", LocalTime.of(1, 2))
                        .setTimestamp("ts", Instant.EPOCH)
                        .setLocalTimestamp("lts", LocalDateTime.of(2026, 1, 1, 0, 0))
                        .setDecimal("dec", new BigDecimal("1.25"))
                        .setUuid("uuid", new UUID(1L, 2L))
                        .setInterval("iv", PqInterval.of(1, 2, 3))
                        .setFile("fl", PqFile.inline(new byte[]{ 7 }))
                        .setStruct("st", s -> s.setLong("v", value))
                        .setList("li", l -> l.addLong(value))
                        .setMap("m", m -> m.addStringKey("k").setLongValue(value)));
            }
        }
        return out.buffer();
    }

    @FunctionalInterface
    private interface Call {
        Object on(RowReader rows) throws Exception;
    }
}
