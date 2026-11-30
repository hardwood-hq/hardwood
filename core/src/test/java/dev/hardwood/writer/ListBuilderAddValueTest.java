/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.writer;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.util.UUID;
import java.util.function.Consumer;

import org.junit.jupiter.api.Test;

import dev.hardwood.InMemoryOutputFile;
import dev.hardwood.InputFile;
import dev.hardwood.OutputFile;
import dev.hardwood.metadata.LogicalType;
import dev.hardwood.metadata.LogicalType.TimeUnit;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.reader.RowReader;
import dev.hardwood.row.PqFile;
import dev.hardwood.row.PqInterval;
import dev.hardwood.row.PqList;
import dev.hardwood.schema.FileSchema;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/// [ListBuilder#addValue]: an element in the form [PqList#get] returns is appended as the typed
/// `addX` for the element's type appends it, and a value in any other form is rejected.
class ListBuilderAddValueTest {

    /// A list of each element kind, leaves of several value forms and every group element among them.
    private static final FileSchema SCHEMA = FileSchema.builder("schema")
            .list("tags", RepetitionType.OPTIONAL,
                    e -> e.primitive(LogicalType.string(), RepetitionType.OPTIONAL))
            .list("bytes", RepetitionType.OPTIONAL,
                    e -> e.primitive(LogicalType.intType(8, true), RepetitionType.REQUIRED))
            .list("days", RepetitionType.OPTIONAL, e -> e.primitive(LogicalType.date(), RepetitionType.OPTIONAL))
            .list("moments", RepetitionType.OPTIONAL,
                    e -> e.primitive(LogicalType.timestamp(true, TimeUnit.MICROS), RepetitionType.OPTIONAL))
            .list("amounts", RepetitionType.OPTIONAL,
                    e -> e.primitive(LogicalType.decimal(18, 2), RepetitionType.OPTIONAL))
            .list("ids", RepetitionType.OPTIONAL, e -> e.primitive(LogicalType.uuid(), RepetitionType.OPTIONAL,
                    col -> col.typeLength(16)))
            .list("spans", RepetitionType.OPTIONAL, e -> e.primitive(LogicalType.interval(), RepetitionType.OPTIONAL,
                    col -> col.typeLength(12)))
            .list("matrix", RepetitionType.OPTIONAL, e -> e.list(RepetitionType.OPTIONAL,
                    inner -> inner.primitive(PhysicalType.INT32, RepetitionType.REQUIRED)))
            .list("points", RepetitionType.OPTIONAL, e -> e.struct(RepetitionType.OPTIONAL, point -> point
                    .primitive("x", PhysicalType.DOUBLE, RepetitionType.REQUIRED)
                    .primitive("label", LogicalType.string(), RepetitionType.OPTIONAL)))
            .list("props", RepetitionType.OPTIONAL, e -> e.map(RepetitionType.OPTIONAL,
                    k -> k.primitive(LogicalType.string()),
                    value -> value.primitive(PhysicalType.INT64, RepetitionType.OPTIONAL)))
            .list("files", RepetitionType.OPTIONAL, e -> e.file(RepetitionType.OPTIONAL))
            .list("nothing", RepetitionType.OPTIONAL, e -> e.primitive(LogicalType.unknown(), RepetitionType.OPTIONAL,
                    col -> col.physicalType(PhysicalType.INT32)))
            .build();

    @Test
    void copyingEveryElementThroughAddValueWritesTheSameFile() throws IOException {
        InMemoryOutputFile original = write(row -> row
                .setList("tags", l -> l.addString("a").addNull().addString("b"))
                .setList("bytes", l -> l.addInt(-3).addInt(127))
                .setList("days", l -> l.addDate(LocalDate.of(2026, 11, 30)).addNull())
                .setList("moments", l -> l.addTimestamp(Instant.parse("2026-11-30T12:00:00.000001Z")))
                .setList("amounts", l -> l.addDecimal(new BigDecimal("12.34")))
                .setList("ids", l -> l.addUuid(new UUID(1, 2)))
                .setList("spans", l -> l.addInterval(new PqInterval(1, 2, 3)))
                .setList("matrix", l -> l
                        .addList(inner -> inner.addInt(1).addInt(2))
                        .addNull()
                        .addList(inner -> { }))
                .setList("points", l -> l
                        .addStruct(point -> point.setDouble("x", 1.5).setString("label", "p"))
                        .addNull()
                        .addStruct(point -> point.setDouble("x", -2.0)))
                .setList("props", l -> l
                        .addMap(m -> m
                                .addEntry(entry -> entry.setString("key", "a").setLong("value", 1L))
                                .addEntry(entry -> entry.setString("key", "b").setNull("value")))
                        .addNull())
                .setList("files", l -> l.addFile(PqFile.external("s3://bucket/doc.pdf", 9)).addNull())
                .setList("nothing", l -> l.addNull()));

        // A generic copier: every list rebuilt element by element, each as the reader returns it.
        InMemoryOutputFile copy;
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(original.buffer()));
                RowReader in = reader.rowReader()) {
            in.next();
            copy = write(out -> {
                for (int i = 0; i < in.getFieldCount(); i++) {
                    PqList source = in.getList(i);
                    out.setList(i, list -> {
                        for (Object element : source.values()) {
                            list.addValue(element);
                        }
                    });
                }
            });
        }

        assertThat(copy.buffer()).isEqualTo(original.buffer());
    }

    @Test
    void interleavesWithTheTypedAppends() throws IOException {
        InMemoryOutputFile out = write(row -> row
                .setList("tags", l -> l.addString("a").addValue("b").addValue(null).addString("c")));

        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(out.buffer()));
                RowReader rows = reader.rowReader()) {
            rows.next();
            assertThat(rows.getList("tags").values()).containsExactly("a", "b", null, "c");
        }
    }

    @Test
    void rejectsAValueNotInTheElementsForm() {
        assertThatThrownBy(() -> write(row -> row.setList("bytes", l -> l.addValue(1))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Field bytes.list.element is INT32 annotated " + LogicalType.intType(8, true)
                        + " and takes a Byte; it was given a Integer");
        assertThatThrownBy(() -> write(row -> row.setList("points", l -> l.addValue("p"))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Field points.list.element is a struct group and takes a PqStruct; it was given a String");
    }

    @Test
    void rejectsWhatTheTypedAppendsReject() {
        assertThatThrownBy(() -> write(row -> row.setList("bytes", l -> l.addValue((byte) 1).addValue(null))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Field bytes.list.element is REQUIRED; it must be set to a non-null value in every record");
        assertThatThrownBy(() -> write(row -> row.setList("nothing", l -> l.addValue(7))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Field nothing.list.element is annotated UNKNOWN, which holds only nulls; addValue "
                        + "cannot set a value on it");
    }

    private static InMemoryOutputFile write(Consumer<StructBuilder> filler) {
        InMemoryOutputFile out = OutputFile.inMemory();
        try (ParquetFileWriter writer = ParquetFileWriter.create(out, SCHEMA)) {
            writer.rowWriter().writeRow(filler);
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return out;
    }
}
