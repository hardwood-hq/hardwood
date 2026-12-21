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
import java.time.Instant;
import java.time.LocalDate;
import java.util.PrimitiveIterator;
import java.util.function.Consumer;

import org.junit.jupiter.api.Test;

import dev.hardwood.metadata.LogicalType;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.reader.RowReader;
import dev.hardwood.row.PqBooleanList;
import dev.hardwood.row.PqFloatList;
import dev.hardwood.row.PqIntList;
import dev.hardwood.row.PqList;
import dev.hardwood.schema.FileSchema;
import dev.hardwood.writer.ParquetFileWriter;
import dev.hardwood.writer.StructBuilder;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/// The unboxed views of a list of primitives: [PqList#floats()] over `FLOAT` and `FLOAT16`
/// elements, [PqList#booleans()], annotated elements read as stored, a null element in each,
/// and the refusal of an element a view does not read.
class PrimitiveListViewsTest {

    private static final FileSchema SCHEMA = FileSchema.builder("schema")
            .list("floats", RepetitionType.OPTIONAL, e -> e.primitive(PhysicalType.FLOAT, RepetitionType.OPTIONAL))
            .list("halfs", RepetitionType.OPTIONAL, e -> e.primitive(LogicalType.float16(),
                    RepetitionType.OPTIONAL, col -> col.typeLength(2)))
            .list("bools", RepetitionType.OPTIONAL, e -> e.primitive(PhysicalType.BOOLEAN, RepetitionType.OPTIONAL))
            .list("ints", RepetitionType.OPTIONAL, e -> e.primitive(PhysicalType.INT32, RepetitionType.OPTIONAL))
            .list("names", RepetitionType.OPTIONAL, e -> e.primitive(LogicalType.string(),
                    RepetitionType.OPTIONAL))
            .list("fixed2", RepetitionType.OPTIONAL, e -> e.primitive(PhysicalType.FIXED_LEN_BYTE_ARRAY,
                    RepetitionType.OPTIONAL, col -> col.typeLength(2)))
            .list("dates", RepetitionType.OPTIONAL, e -> e.primitive(LogicalType.date(), RepetitionType.OPTIONAL))
            .list("decimals", RepetitionType.OPTIONAL, e -> e.primitive(LogicalType.decimal(12, 2),
                    RepetitionType.OPTIONAL))
            .list("stamps", RepetitionType.OPTIONAL, e -> e.primitive(LogicalType.timestamp(true, LogicalType.TimeUnit.MICROS), RepetitionType.OPTIONAL))
            .list("matrix", RepetitionType.OPTIONAL, e -> e.list(RepetitionType.OPTIONAL,
                    inner -> inner.primitive(PhysicalType.INT32, RepetitionType.OPTIONAL)))
            .list("items", RepetitionType.OPTIONAL, e -> e.struct(RepetitionType.OPTIONAL,
                    s -> s.primitive("a", PhysicalType.INT32, RepetitionType.OPTIONAL)))
            .list("maps", RepetitionType.OPTIONAL, e -> e.map(RepetitionType.OPTIONAL,
                    k -> k.primitive(LogicalType.string()),
                    v -> v.primitive(PhysicalType.INT32, RepetitionType.OPTIONAL)))
            .list("vectors", RepetitionType.OPTIONAL, e -> e.finiteVector(RepetitionType.OPTIONAL, 2,
                    v -> v.primitive(PhysicalType.FLOAT)))
            .list("files", RepetitionType.OPTIONAL, e -> e.file(RepetitionType.OPTIONAL))
            .list("localStamps", RepetitionType.OPTIONAL, e -> e.primitive(
                    LogicalType.timestamp(false, LogicalType.TimeUnit.MICROS), RepetitionType.OPTIONAL))
            .list("times", RepetitionType.OPTIONAL, e -> e.primitive(
                    LogicalType.time(false, LogicalType.TimeUnit.MICROS), RepetitionType.OPTIONAL))
            .build();

    @Test
    void floatsReadsFloatElements() throws IOException {
        read(row -> row.setList("floats", l -> l.addFloat(1.5f).addFloat(-2.0f).addFloat(0.25f)), rows -> {
            PqFloatList floats = rows.getList("floats").floats();
            assertThat(floats.size()).isEqualTo(3);
            assertThat(floats.isEmpty()).isFalse();
            assertThat(floats.get(1)).isEqualTo(-2.0f);
            assertThat(floats.toArray()).containsExactly(1.5f, -2.0f, 0.25f);
            assertThat(floats).hasToString("[1.5, -2.0, 0.25]");
        });
    }

    @Test
    void floatsWidensFloat16Elements() throws IOException {
        read(row -> row.setList("halfs", l -> l.addBinary(half(1.5f)).addNull().addBinary(half(-2.0f))), rows -> {
            PqFloatList halfs = rows.getList("halfs").floats();
            assertThat(halfs.size()).isEqualTo(3);
            assertThat(Float.floatToRawIntBits(halfs.get(0))).isEqualTo(Float.floatToRawIntBits(1.5f));
            assertThat(halfs.isNull(1)).isTrue();
            assertThat(Float.floatToRawIntBits(halfs.get(2))).isEqualTo(Float.floatToRawIntBits(-2.0f));
            assertThat(halfs).hasToString("[1.5, null, -2.0]");
        });
    }

    @Test
    void booleansReadsBooleanElements() throws IOException {
        read(row -> row.setList("bools", l -> l.addBoolean(true).addBoolean(false).addBoolean(true)), rows -> {
            PqBooleanList bools = rows.getList("bools").booleans();
            assertThat(bools.size()).isEqualTo(3);
            assertThat(bools.get(1)).isFalse();
            assertThat(bools.toArray()).containsExactly(true, false, true);
            assertThat(bools).hasToString("[true, false, true]");
        });
    }

    @Test
    void anAnnotatedElementReadsAsItsStoredValue() throws IOException {
        read(row -> row
                .setList("dates", l -> l.addDate(LocalDate.ofEpochDay(19_000)).addDate(LocalDate.ofEpochDay(-3)))
                .setList("decimals", l -> l.addDecimal(new BigDecimal("1234.56")))
                .setList("stamps", l -> l.addTimestamp(Instant.ofEpochSecond(2, 500_000))), rows -> {
            assertThat(rows.getList("dates").ints().toArray()).containsExactly(19_000, -3);
            assertThat(rows.getList("decimals").longs().toArray()).containsExactly(123_456L);
            assertThat(rows.getList("stamps").longs().toArray()).containsExactly(2_000_500L);
        });
    }

    @Test
    void anEmptyListHasEmptyViews() throws IOException {
        read(row -> row.setList("floats", l -> { }).setList("bools", l -> { }), rows -> {
            assertThat(rows.getList("floats").floats().isEmpty()).isTrue();
            assertThat(rows.getList("floats").floats().toArray()).isEmpty();
            assertThat(rows.getList("bools").booleans().isEmpty()).isTrue();
            assertThat(rows.getList("bools").booleans().toArray()).isEmpty();
        });
    }

    @Test
    void aNullElementHasNoPrimitiveValue() throws IOException {
        read(row -> row
                .setList("floats", l -> l.addFloat(1.5f).addNull())
                .setList("bools", l -> l.addBoolean(true).addNull())
                .setList("ints", l -> l.addInt(7).addNull()), rows -> {
            PqFloatList floats = rows.getList("floats").floats();
            assertThat(floats.isNull(0)).isFalse();
            assertThat(floats.isNull(1)).isTrue();
            assertThat(floats).hasToString("[1.5, null]");
            assertThatThrownBy(() -> floats.get(1))
                    .isInstanceOf(NullPointerException.class)
                    .hasMessage("[<memory>] Element 1 of 'floats' is null");
            assertThatThrownBy(floats::toArray)
                    .isInstanceOf(NullPointerException.class)
                    .hasMessage("[<memory>] Element 1 of 'floats' is null");

            PqBooleanList bools = rows.getList("bools").booleans();
            assertThat(bools.isNull(1)).isTrue();
            assertThatThrownBy(() -> bools.get(1))
                    .isInstanceOf(NullPointerException.class)
                    .hasMessage("[<memory>] Element 1 of 'bools' is null");
            assertThatThrownBy(bools::toArray)
                    .isInstanceOf(NullPointerException.class)
                    .hasMessage("[<memory>] Element 1 of 'bools' is null");

            PrimitiveIterator.OfInt ints = rows.getList("ints").ints().iterator();
            assertThat(ints.nextInt()).isEqualTo(7);
            assertThatThrownBy(ints::nextInt)
                    .isInstanceOf(NullPointerException.class)
                    .hasMessage("[<memory>] Element 1 of 'ints' is null");
        });
    }

    @Test
    void anIndexOutOfRangeIsRefused() throws IOException {
        read(row -> row.setList("floats", l -> l.addFloat(1.5f)), rows -> {
            PqFloatList floats = rows.getList("floats").floats();
            assertThatThrownBy(() -> floats.get(1))
                    .isInstanceOf(IndexOutOfBoundsException.class)
                    .hasMessage("[<memory>] Index 1 out of range [0, 1) of 'floats'");
            assertThatThrownBy(() -> floats.isNull(-1))
                    .isInstanceOf(IndexOutOfBoundsException.class)
                    .hasMessage("[<memory>] Index -1 out of range [0, 1) of 'floats'");
        });
    }

    @Test
    void aLeafOfAnotherPhysicalTypeIsRefused() throws IOException {
        read(row -> row.setList("ints", l -> l.addInt(1)).setList("names", l -> l.addString("a"))
                .setList("fixed2", l -> l.addBinary(half(1f))), rows -> {
            PqList ints = rows.getList("ints");
            assertThatThrownBy(ints::longs)
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage("[<memory>] The element of list 'ints' is INT32, which cannot be read as a long"
                            + "; read it with ints()");
            assertThatThrownBy(ints::floats)
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage("[<memory>] The element of list 'ints' is INT32, which cannot be read as a float"
                            + "; read it with ints()");
            assertThatThrownBy(ints::doubles)
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage("[<memory>] The element of list 'ints' is INT32, which cannot be read as a double"
                            + "; read it with ints()");
            assertThatThrownBy(ints::booleans)
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage("[<memory>] The element of list 'ints' is INT32, which cannot be read as a boolean"
                            + "; read it with ints()");
            assertThatThrownBy(rows.getList("fixed2")::floats)
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage("[<memory>] The element of list 'fixed2' is FIXED_LEN_BYTE_ARRAY, "
                            + "which cannot be read as a float; read it with binaries()");
            assertThatThrownBy(rows.getList("names")::floats)
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage("[<memory>] The element of list 'names' is BYTE_ARRAY annotated STRING, "
                            + "which cannot be read as a float; read it with strings()");
        });
    }

    /// A view indexes the element column by its own positions, which for a group element count
    /// inner lists or structs rather than values: read anyway, `[[1, 2], [3, 4, 5], [6]]` would
    /// give `[1, 2, 3]`.
    @Test
    void aGroupElementIsRefused() throws IOException {
        read(row -> row
                .setList("matrix", l -> l
                        .addList(inner -> inner.addInt(1).addInt(2))
                        .addList(inner -> inner.addInt(3).addInt(4).addInt(5))
                        .addList(inner -> inner.addInt(6)))
                .setList("items", l -> l.addStruct(s -> s.setInt("a", 1)).addStruct(s -> s.setInt("a", 2))), rows -> {
            PqList matrix = rows.getList("matrix");
            assertThatThrownBy(matrix::ints)
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage("[<memory>] The element of list 'matrix' is a list, which cannot be read as an int; read"
                            + " it with lists()");
            assertThatThrownBy(rows.getList("items")::ints)
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage("[<memory>] The element of list 'items' is a struct, which cannot be read as an int; read"
                            + " it with structs()");
            assertThatThrownBy(rows.getList("items")::booleans)
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage("[<memory>] The element of list 'items' is a struct, which cannot be read as a boolean;"
                            + " read it with structs()");
            assertThatThrownBy(matrix::binaries)
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage("[<memory>] The element of list 'matrix' is a list, which cannot be read as bytes; read"
                            + " it with lists()");
            assertThatThrownBy(rows.getList("items")::strings)
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage("[<memory>] The element of list 'items' is a struct, which cannot be read as a string;"
                            + " read it with structs()");
            assertThatThrownBy(rows.getList("items")::dates)
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage("[<memory>] The element of list 'items' is a struct, which cannot be read as a date; read"
                            + " it with structs()");
            PqIntList inner = matrix.lists().get(1).ints();
            assertThat(inner.toArray()).containsExactly(3, 4, 5);
        });
    }

    private static byte[] half(float value) {
        short bits = Float.floatToFloat16(value);
        return new byte[] { (byte) bits, (byte) (bits >>> 8) };
    }

    private interface RowCheck {
        void check(RowReader rows) throws IOException;
    }

    /// Writes one row through `filler` and runs `check` on it.
    /// The view a refusal names for a group element follows the group's kind: a `FINITE_VECTOR`
    /// is a list, and a `FILE` group is a file rather than the struct its children make it.
    @Test
    void aGroupElementRefusalNamesTheViewOfItsKind() throws IOException {
        read(row -> row.setList("maps", l -> { }).setList("vectors", l -> { }).setList("files", l -> { }), rows -> {
            assertThatThrownBy(rows.getList("maps")::ints)
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage("[<memory>] The element of list 'maps' is a map, which cannot be read as an int; read it"
                            + " with maps()");
            assertThatThrownBy(rows.getList("vectors")::ints)
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage("[<memory>] The element of list 'vectors' is a list, which cannot be read as an int; read"
                            + " it with lists()");
            assertThatThrownBy(rows.getList("files")::ints)
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage("[<memory>] The element of list 'files' is a file, which cannot be read as an int; read"
                            + " it with files()");
        });
    }

    /// A refusal names the view of an element's annotation, a two-word one included.
    @Test
    void aRefusalNamesTheViewOfTheElementsAnnotation() throws IOException {
        read(row -> row.setList("stamps", l -> { }).setList("localStamps", l -> { }).setList("times", l -> { }),
                rows -> {
            assertThatThrownBy(rows.getList("stamps")::ints)
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage("[<memory>] The element of list 'stamps' is INT64 annotated TIMESTAMP(MICROS, UTC),"
                            + " which cannot be read as an int; read it with timestamps()");
            assertThatThrownBy(rows.getList("localStamps")::ints)
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage("[<memory>] The element of list 'localStamps' is INT64 annotated"
                            + " TIMESTAMP(MICROS, local), which cannot be read as an int"
                            + "; read it with localTimestamps()");
            assertThatThrownBy(rows.getList("times")::ints)
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage("[<memory>] The element of list 'times' is INT64 annotated TIME(MICROS, local),"
                            + " which cannot be read as an int; read it with times()");
        });
    }

    private static void read(Consumer<StructBuilder> filler, RowCheck check) throws IOException {
        InMemoryOutputFile out = OutputFile.inMemory();
        try (ParquetFileWriter writer = ParquetFileWriter.create(out, SCHEMA)) {
            writer.rowWriter().writeRow(filler);
        }
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(out.buffer()));
             RowReader rows = reader.rowReader()) {
            rows.next();
            check.check(rows);
        }
    }
}
