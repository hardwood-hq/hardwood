/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import dev.hardwood.metadata.LogicalType;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.reader.ColumnReaders;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.reader.RowReader;
import dev.hardwood.row.PqList;
import dev.hardwood.row.PqMap;
import dev.hardwood.row.PqStruct;
import dev.hardwood.schema.ColumnProjection;
import dev.hardwood.schema.FileSchema;
import dev.hardwood.writer.ParquetFileWriter;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/// One caller mistake at a time on every row surface: the reader, a struct, a list and its views,
/// a map's entries, and the column readers. Each mistake fails with one exception type on every
/// surface and in one wording, which names the file and the field's path from the schema root, so
/// that the surfaces cannot drift apart again.
class CallerMistakeConsistencyTest {

    private static final FileSchema SCHEMA = FileSchema.builder("schema")
            .primitive("n", PhysicalType.INT64, RepetitionType.OPTIONAL)
            .primitive("v", PhysicalType.INT64, RepetitionType.REQUIRED)
            .primitive("lts", LogicalType.timestamp(false, LogicalType.TimeUnit.MICROS), RepetitionType.OPTIONAL)
            .struct("s", RepetitionType.OPTIONAL, s -> s
                    .primitive("n", PhysicalType.INT64, RepetitionType.OPTIONAL)
                    .primitive("v", PhysicalType.INT64, RepetitionType.REQUIRED)
                    .primitive("lts", LogicalType.timestamp(false, LogicalType.TimeUnit.MICROS),
                            RepetitionType.OPTIONAL)
                    .struct("g", RepetitionType.OPTIONAL, g -> g
                            .primitive("a", PhysicalType.INT32, RepetitionType.OPTIONAL))
                    .struct("gn", RepetitionType.OPTIONAL, g -> g
                            .primitive("a", PhysicalType.INT32, RepetitionType.OPTIONAL)))
            .list("l", RepetitionType.OPTIONAL, e -> e.primitive(PhysicalType.INT64, RepetitionType.OPTIONAL))
            .list("ls", RepetitionType.OPTIONAL, e -> e.struct(RepetitionType.OPTIONAL,
                    s -> s.primitive("n", PhysicalType.INT64, RepetitionType.OPTIONAL)))
            .map("m", RepetitionType.OPTIONAL, k -> k.primitive(LogicalType.string()),
                    v -> v.primitive(PhysicalType.INT64, RepetitionType.OPTIONAL))
            .map("ms", RepetitionType.OPTIONAL, k -> k.primitive(LogicalType.string()),
                    v -> v.struct(RepetitionType.OPTIONAL,
                            s -> s.primitive("n", PhysicalType.INT64, RepetitionType.OPTIONAL)))
            .map("tm", RepetitionType.OPTIONAL, k -> k.primitive(LogicalType.string()),
                    v -> v.primitive(LogicalType.timestamp(false, LogicalType.TimeUnit.MICROS),
                            RepetitionType.OPTIONAL))
            .struct("sn", RepetitionType.OPTIONAL, s -> s
                    .primitive("a", PhysicalType.INT32, RepetitionType.OPTIONAL))
            .map("mn", RepetitionType.OPTIONAL, k -> k.primitive(LogicalType.string()),
                    v -> v.struct(RepetitionType.OPTIONAL,
                            s -> s.primitive("a", PhysicalType.INT32, RepetitionType.OPTIONAL)))
            .build();

    private static final String FILE = "[<memory>] ";
    private static final Path TOP_LEVEL_COLUMNS = Paths.get("src/test/resources/duplicate_top_level_columns.parquet");
    private static final Path STRUCT_FIELDS = Paths.get("src/test/resources/duplicate_struct_field_names.parquet");

    /// A call on the single row of the fixture.
    @FunctionalInterface
    interface Call {
        void on(RowReader rows) throws Exception;
    }

    static Stream<Arguments> mistakes() {
        return Stream.of(
                // a name outside the projection
                mistake("row: unknown name", rows -> rows.getLong("x"),
                        IllegalArgumentException.class, FILE + "Field 'x' not in projection"),
                mistake("row: unknown name, isNull", rows -> rows.isNull("x"),
                        IllegalArgumentException.class, FILE + "Field 'x' not in projection"),
                mistake("struct: unknown name", rows -> struct(rows).getLong("x"),
                        IllegalArgumentException.class, FILE + "Field 's.x' not in projection"),
                mistake("struct: unknown name, isNull", rows -> struct(rows).isNull("x"),
                        IllegalArgumentException.class, FILE + "Field 's.x' not in projection"),
                mistake("nested struct: unknown name", rows -> struct(rows).getStruct("g").getInt("x"),
                        IllegalArgumentException.class, FILE + "Field 's.g.x' not in projection"),
                mistake("list element struct: unknown name", rows -> listStruct(rows).getLong("x"),
                        IllegalArgumentException.class, FILE + "Field 'ls.list.element.x' not in projection"),
                mistake("map value struct: unknown name", rows -> mapStruct(rows).getLong("x"),
                        IllegalArgumentException.class, FILE + "Field 'ms.key_value.value.x' not in projection"),
                // an index outside the fields, the elements or the entries
                mistake("row: field index", rows -> rows.getFieldName(20),
                        IndexOutOfBoundsException.class,
                        FILE + "Field index 20 is out of bounds for a projection of 11 fields"),
                mistake("struct: field index", rows -> struct(rows).getLong(9),
                        IndexOutOfBoundsException.class,
                        FILE + "Field index 9 is out of bounds for struct 's' of 5 fields"),
                mistake("struct: field index, isNull", rows -> struct(rows).isNull(9),
                        IndexOutOfBoundsException.class,
                        FILE + "Field index 9 is out of bounds for struct 's' of 5 fields"),
                mistake("list: index", rows -> list(rows).get(5),
                        IndexOutOfBoundsException.class, FILE + "Index 5 out of range [0, 2) of 'l'"),
                mistake("list: index, isNull", rows -> list(rows).isNull(5),
                        IndexOutOfBoundsException.class, FILE + "Index 5 out of range [0, 2) of 'l'"),
                mistake("list view: index", rows -> list(rows).longs().get(5),
                        IndexOutOfBoundsException.class, FILE + "Index 5 out of range [0, 2) of 'l'"),
                mistake("list values: index", rows -> list(rows).values().get(5),
                        IndexOutOfBoundsException.class, FILE + "Index 5 out of range [0, 2) of 'l'"),
                mistake("map: entry index", rows -> map(rows).getEntries().get(3),
                        IndexOutOfBoundsException.class, FILE + "Index 3 out of range [0, 1) of 'm'"),
                // a primitive accessor on a null value
                mistake("row: null by name", rows -> rows.getLong("n"),
                        NullPointerException.class, FILE + "Field 'n' is null"),
                mistake("row: null by index", rows -> rows.getLong(0),
                        NullPointerException.class, FILE + "Field 'n' is null"),
                mistake("struct: null by name", rows -> struct(rows).getLong("n"),
                        NullPointerException.class, FILE + "Field 's.n' is null"),
                mistake("struct: null by index", rows -> struct(rows).getLong(0),
                        NullPointerException.class, FILE + "Field 's.n' is null"),
                mistake("list element struct: null", rows -> listStruct(rows).getLong("n"),
                        NullPointerException.class, FILE + "Field 'ls.list.element.n' is null"),
                mistake("map value struct: null", rows -> mapStruct(rows).getLong(0),
                        NullPointerException.class, FILE + "Field 'ms.key_value.value.n' is null"),
                mistake("list view: null element", rows -> list(rows).longs().get(1),
                        NullPointerException.class, FILE + "Element 1 of 'l' is null"),
                mistake("list view: null element, toArray", rows -> list(rows).longs().toArray(),
                        NullPointerException.class, FILE + "Element 1 of 'l' is null"),
                mistake("map: null value", rows -> map(rows).getEntries().get(0).getLongValue(),
                        NullPointerException.class, FILE + "Value of 'm' is null"),
                // an accessor of another type
                mistake("row: wrong type", rows -> rows.getInt("v"),
                        IllegalArgumentException.class,
                        FILE + "Column 'v' is INT64, which cannot be read as an int; read it with getLong"),
                mistake("struct: wrong type by index", rows -> struct(rows).getInt(1),
                        IllegalArgumentException.class,
                        FILE + "Column 's.v' is INT64, which cannot be read as an int; read it with getLong"),
                mistake("struct: primitive of another type by name", rows -> struct(rows).getInt("v"),
                        IllegalArgumentException.class,
                        FILE + "Column 's.v' is INT64, which cannot be read as an int; read it with getLong"),
                mistake("struct: wrong type by name", rows -> struct(rows).getString("v"),
                        IllegalArgumentException.class,
                        FILE + "Column 's.v' is INT64, which cannot be read as a string; read it with getLong"),
                mistake("map value struct: wrong type", rows -> mapStruct(rows).getInt(0),
                        IllegalArgumentException.class,
                        FILE + "Column 'ms.key_value.value.n' is INT64, which cannot be read as an int;"
                                + " read it with getLong"),
                mistake("list view: wrong type", rows -> list(rows).ints(),
                        IllegalArgumentException.class,
                        FILE + "The element of list 'l' is INT64, which cannot be read as an int;"
                                + " read it with longs()"),
                mistake("map: wrong value type", rows -> map(rows).getEntries().get(0).getIntValue(),
                        IllegalArgumentException.class,
                        FILE + "The value of map 'm' is INT64, which cannot be read as an int;"
                                + " read it with getLongValue"),
                mistake("map: wrong key type", rows -> map(rows).getEntries().get(0).getIntKey(),
                        IllegalArgumentException.class,
                        FILE + "The key of map 'm' is BYTE_ARRAY annotated STRING, which cannot be read as an int;"
                                + " read it with getStringKey"),
                // an object accessor of another type on a null value: the type is tested first
                mistake("row: wrong type on null", rows -> rows.getDate("n"),
                        IllegalArgumentException.class,
                        FILE + "Column 'n' is INT64, which cannot be read as a date; read it with getLong"),
                mistake("struct: wrong type on null by name", rows -> struct(rows).getDate("n"),
                        IllegalArgumentException.class,
                        FILE + "Column 's.n' is INT64, which cannot be read as a date; read it with getLong"),
                mistake("struct: wrong type on null by index", rows -> struct(rows).getString(0),
                        IllegalArgumentException.class,
                        FILE + "Column 's.n' is INT64, which cannot be read as a string; read it with getLong"),
                mistake("list element struct: wrong type on null", rows -> listStruct(rows).getDecimal("n"),
                        IllegalArgumentException.class,
                        FILE + "Column 'ls.list.element.n' is INT64, which cannot be read as a decimal;"
                                + " read it with getLong"),
                mistake("map value struct: wrong type on null", rows -> mapStruct(rows).getTime(0),
                        IllegalArgumentException.class,
                        FILE + "Column 'ms.key_value.value.n' is INT64, which cannot be read as a time;"
                                + " read it with getLong"),
                mistake("map: wrong value type on null", rows -> map(rows).getEntries().get(0).getDateValue(),
                        IllegalArgumentException.class,
                        FILE + "The value of map 'm' is INT64, which cannot be read as a date;"
                                + " read it with getLongValue"),
                mistake("struct: bytes of another type on null", rows -> struct(rows).getBinary("n"),
                        IllegalArgumentException.class,
                        FILE + "Column 's.n' is INT64, which cannot be read as bytes; read it with getLong"),
                mistake("map: bytes of another type on null", rows -> map(rows).getEntries().get(0).getBinaryValue(),
                        IllegalArgumentException.class,
                        FILE + "The value of map 'm' is INT64, which cannot be read as bytes;"
                                + " read it with getLongValue"),
                mistake("list view: wrong type on a list with a null", rows -> list(rows).timestamps(),
                        IllegalArgumentException.class,
                        FILE + "The element of list 'l' is INT64, which cannot be read as a timestamp;"
                                + " read it with longs()"),
                // an object accessor on a null group: the group is refused by its kind first
                mistake("row: null group field", rows -> rows.getString("sn"),
                        IllegalArgumentException.class,
                        FILE + "Field 'sn' is a struct, which cannot be read as a string; read it with getStruct"),
                mistake("struct: null group child", rows -> struct(rows).getString("gn"),
                        IllegalArgumentException.class,
                        FILE + "Field 's.gn' is a struct, which cannot be read as a string; read it with getStruct"),
                mistake("map: null group value", rows -> rows.getMap("mn").getEntries().get(0).getStringValue(),
                        IllegalArgumentException.class,
                        FILE + "The value of map 'mn' is a struct, which cannot be read as a string;"
                                + " read it with getStructValue"),
                // a primitive accessor on a group
                mistake("row: group field", rows -> rows.getLong("s"),
                        IllegalArgumentException.class,
                        FILE + "Field 's' is a struct, which cannot be read as a long; read it with getStruct"),
                mistake("struct: group child", rows -> struct(rows).getLong("g"),
                        IllegalArgumentException.class,
                        FILE + "Field 's.g' is a struct, which cannot be read as a long; read it with getStruct"),
                mistake("struct: group child by index", rows -> struct(rows).getLong(3),
                        IllegalArgumentException.class,
                        FILE + "Field 's.g' is a struct, which cannot be read as a long; read it with getStruct"));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("mistakes")
    void aMistakeFailsAlikeOnEverySurface(String surface, Call call, Class<? extends Throwable> type, String message)
            throws IOException {
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(written()));
             RowReader rows = reader.rowReader()) {
            rows.next();
            assertThatThrownBy(() -> call.on(rows))
                    .isExactlyInstanceOf(type)
                    .hasMessage(message);
        }
    }

    @Test
    void anUnknownColumnFailsAsOnTheRow() throws IOException {
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(written()));
             ColumnReaders columns = reader.columnReaders(ColumnProjection.columns("v"))) {
            assertThatThrownBy(() -> columns.getColumnReader("x"))
                    .isExactlyInstanceOf(IllegalArgumentException.class)
                    .hasMessage(FILE + "Field 'x' not in projection");
            assertThatThrownBy(() -> columns.getColumnReader(1))
                    .isExactlyInstanceOf(IndexOutOfBoundsException.class)
                    .hasMessage(FILE + "Column index 1 is out of bounds for a projection of 1 column");
            assertThatThrownBy(() -> columns.getColumnReader(-1))
                    .isExactlyInstanceOf(IndexOutOfBoundsException.class)
                    .hasMessage(FILE + "Column index -1 is out of bounds for a projection of 1 column");
        }
    }

    @Test
    void anAmbiguousNameFailsAlikeOnTheRowAndOnAStruct() throws IOException {
        String ambiguous = "' is ambiguous: more than one field has it; access the field by index";
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(TOP_LEVEL_COLUMNS));
             RowReader rows = reader.rowReader()) {
            rows.next();
            String name = rows.getFieldName(0);
            assertThatThrownBy(() -> rows.isNull(name))
                    .isExactlyInstanceOf(IllegalArgumentException.class)
                    .hasMessage("[duplicate_top_level_columns.parquet] Field name '" + name + ambiguous);
        }
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(STRUCT_FIELDS));
             RowReader rows = reader.rowReader()) {
            rows.next();
            PqStruct s = rows.getStruct("s");
            assertThatThrownBy(() -> s.isNull("v"))
                    .isExactlyInstanceOf(IllegalArgumentException.class)
                    .hasMessage("[duplicate_struct_field_names.parquet] Field name 's.v" + ambiguous);
        }
    }

    /// A timestamp accessor of the other `isAdjustedToUTC` kind is refused on a null value on every
    /// surface, as every accessor of another type is: the type is tested ahead of the null.
    @Test
    void aNullTimestampOfTheOtherKindIsRefusedOnEverySurface() throws IOException {
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(written()));
             RowReader rows = reader.rowReader()) {
            rows.next();
            String kind = " is INT64 annotated TIMESTAMP(MICROS, local), which cannot be read as a timestamp;"
                    + " read it with getLocalTimestamp";
            assertThat(rows.isNull("lts")).isTrue();
            assertThatThrownBy(() -> rows.getTimestamp("lts"))
                    .isExactlyInstanceOf(IllegalArgumentException.class)
                    .hasMessage(FILE + "Column 'lts'" + kind);
            assertThat(struct(rows).isNull("lts")).isTrue();
            assertThatThrownBy(() -> struct(rows).getTimestamp("lts"))
                    .isExactlyInstanceOf(IllegalArgumentException.class)
                    .hasMessage(FILE + "Column 's.lts'" + kind);
            assertThatThrownBy(() -> struct(rows).getTimestamp(2))
                    .isExactlyInstanceOf(IllegalArgumentException.class)
                    .hasMessage(FILE + "Column 's.lts'" + kind);
            PqMap.Entry entry = rows.getMap("tm").getEntries().get(0);
            assertThat(entry.isValueNull()).isTrue();
            assertThatThrownBy(entry::getTimestampValue)
                    .isExactlyInstanceOf(IllegalArgumentException.class)
                    .hasMessage(FILE + "The value of map 'tm'" + kind + "Value");
        }
    }

    private static Arguments mistake(String surface, Call call, Class<? extends Throwable> type, String message) {
        return Arguments.of(surface, call, type, message);
    }

    private static PqStruct struct(RowReader rows) {
        return rows.getStruct("s");
    }

    private static PqList list(RowReader rows) {
        return rows.getList("l");
    }

    private static PqStruct listStruct(RowReader rows) {
        return rows.getList("ls").structs().get(0);
    }

    private static PqStruct mapStruct(RowReader rows) {
        return rows.getMap("ms").getEntries().get(0).getStructValue();
    }

    private static PqMap map(RowReader rows) {
        return rows.getMap("m");
    }

    private static ByteBuffer written() throws IOException {
        InMemoryOutputFile out = OutputFile.inMemory();
        try (ParquetFileWriter writer = ParquetFileWriter.create(out, SCHEMA)) {
            writer.rowWriter().writeRow(row -> row
                    .setNull("n")
                    .setLong("v", 1L)
                    .setNull("lts")
                    .setStruct("s", s -> s
                            .setNull("n")
                            .setLong("v", 1L)
                            .setNull("lts")
                            .setStruct("g", g -> g.setInt("a", 1))
                            .setNull("gn"))
                    .setList("l", l -> l.addLong(1L).addNull())
                    .setList("ls", l -> l.addStruct(s -> s.setNull("n")))
                    .setMap("m", m -> m.addStringKey("k").setNullValue())
                    .setMap("ms", m -> m.addStringKey("k").setStructValue(s -> s.setNull("n")))
                    .setMap("tm", m -> m.addStringKey("k").setNullValue())
                    .setNull("sn")
                    .setMap("mn", m -> m.addStringKey("k").setNullValue()));
        }
        return out.buffer();
    }
}
