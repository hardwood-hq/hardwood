/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.writer;

import java.nio.ByteBuffer;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import org.junit.jupiter.api.Test;

import dev.hardwood.InMemoryFiles;
import dev.hardwood.InMemoryOutputFile;
import dev.hardwood.InputFile;
import dev.hardwood.OutputFile;
import dev.hardwood.internal.metadata.SchemaElements;
import dev.hardwood.internal.writer.RowPlan;
import dev.hardwood.metadata.LogicalType;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.reader.RowReader;
import dev.hardwood.schema.FileSchema;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/// The rules the row-oriented layer enforces: what a record must cover, which verb fits which
/// field, how long a builder is valid, and which of the two write APIs a file is bound to.
///
/// The schema rules this layer adds are about *addressing* a shape: the by-name setters need
/// sibling names to be unique, and the builders reach a list's values through an element node
/// below the entry, which the legacy two-level lists do not have. The columnar API addresses by
/// index and dotted path and writes both. Whether a shape can be produced at all is settled by
/// [ParquetFileWriter#create] before either view exists, and is asserted in
/// `WriterSchemaShapeTest`.
class RowWriterRulesTest {

    private static FileSchema schema() {
        return FileSchema.builder("schema")
                .primitive("id", PhysicalType.INT32, RepetitionType.REQUIRED)
                .primitive("name", LogicalType.string(), RepetitionType.OPTIONAL)
                .list("tags", RepetitionType.OPTIONAL,
                        element -> element.primitive(PhysicalType.BYTE_ARRAY, RepetitionType.REQUIRED))
                .struct("address", RepetitionType.OPTIONAL, address -> address
                        .primitive("city", PhysicalType.BYTE_ARRAY, RepetitionType.REQUIRED))
                .build();
    }

    @Test
    void unsetRequiredFieldFailsTheRecord() throws Exception {
        withRowWriter(rows -> assertThatThrownBy(() -> rows.writeRow(row -> row.setString("name", "x")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Field id is REQUIRED; it must be set to a non-null value in every record")
                );
    }

    @Test
    void unsetRequiredFieldInsideAPresentStructFailsTheRecord() throws Exception {
        withRowWriter(rows -> assertThatThrownBy(() -> rows.writeRow(row -> row
                .setInt("id", 1)
                .setStruct("address", address -> { })))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Field address.city is REQUIRED; it must be set to a non-null value in every "
                         + "record"));
    }

    /// The rule covers group fields too: a `REQUIRED` struct or list has no null to fall back
    /// on, so leaving it unset fails the record rather than writing an empty one.
    @Test
    void unsetRequiredGroupFailsTheRecord() throws Exception {
        FileSchema schema = FileSchema.builder("schema")
                .struct("address", RepetitionType.REQUIRED, address -> address
                        .primitive("city", PhysicalType.BYTE_ARRAY, RepetitionType.OPTIONAL))
                .list("tags", RepetitionType.REQUIRED,
                        element -> element.primitive(PhysicalType.INT32, RepetitionType.REQUIRED))
                .build();

        withRowWriter(schema, rows -> assertThatThrownBy(() -> rows.writeRow(row -> row.setList("tags", tags -> { })))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Field address is REQUIRED; it must be set to a non-null value in every "
                         + "record"));
        withRowWriter(schema, rows -> assertThatThrownBy(() -> rows.writeRow(row -> row.setStruct("address", address -> { })))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Field tags is REQUIRED; it must be set to a non-null value in every "
                         + "record"));

        InMemoryOutputFile out = OutputFile.inMemory();
        try (ParquetFileWriter writer = ParquetFileWriter.create(out, schema)) {
            writer.rowWriter().writeRow(row -> row.setStruct("address", address -> { }).setList("tags", tags -> { }));
        }

        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(out.buffer()))) {
            assertThat(reader.getFileMetaData().numRows()).isEqualTo(1);
        }
    }

    @Test
    void settingTheSameFieldTwiceIsRejected() throws Exception {
        withRowWriter(rows -> assertThatThrownBy(() -> rows.writeRow(row -> row
                .setInt("id", 1)
                .setString("name", "a")
                .setString("name", "b")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Field name is already set in this record"));
    }

    @Test
    void unknownFieldNameIsRejected() throws Exception {
        withRowWriter(rows -> assertThatThrownBy(() -> rows.writeRow(row -> row.setInt("nope", 1)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("No field named 'nope' in the record; it has id, name, tags, address"));
    }

    /// A null name is a null argument, rejected naming the struct it was looked up in rather than
    /// as a bare `NullPointerException` from inside the map the name resolves through.
    @Test
    void nullFieldNameIsRejectedNamingTheStruct() throws Exception {
        withRowWriter(rows -> assertThatThrownBy(() -> rows.writeRow(row -> row.setInt(null, 1)))
                .isInstanceOf(NullPointerException.class)
                .hasMessage("Field name must not be null in the record")
                );
    }

    @Test
    void setterThatDoesNotFitTheFieldIsRejected() throws Exception {
        withRowWriter(rows -> assertThatThrownBy(() -> rows.writeRow(row -> row.setLong("id", 1)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Field id is INT32; setLong requires an INT64 column"));
    }

    /// Other readers read an unannotated `BYTE_ARRAY` as binary, so a string written to one is
    /// refused rather than encoded; the caller annotates the column or writes the bytes.
    @Test
    void setStringOnAnUnannotatedColumnIsRejected() throws Exception {
        withRowWriter(rows -> assertThatThrownBy(() -> rows.writeRow(row -> row
                .setInt("id", 1)
                .setStruct("address", address -> address.setString("city", "Berlin"))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Field address.city is BYTE_ARRAY; setString requires a BYTE_ARRAY column annotated "
                        + "STRING, ENUM or JSON; an unannotated column takes setBinary"));
    }

    @Test
    void verbThatDoesNotFitTheFieldShapeIsRejected() throws Exception {
        withRowWriter(rows -> assertThatThrownBy(() -> rows.writeRow(row -> row.setStruct("tags", tags -> { })))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Field tags is a LIST group; setStruct applies to a struct group"));
        withRowWriter(rows -> assertThatThrownBy(() -> rows.writeRow(row -> row.setInt("id", 1)
                .setList("tags", tags -> tags.addStruct(entry -> { }))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("The element of list tags is a BYTE_ARRAY leaf field; addStruct applies to "
                         + "a struct element"));
    }

    @Test
    void nullEntryInAListOfRequiredElementsIsRejected() throws Exception {
        withRowWriter(rows -> assertThatThrownBy(() -> rows.writeRow(row -> row
                .setInt("id", 1)
                .setList("tags", tags -> tags.addNull())))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Field tags.list.element is REQUIRED; it must be set to a non-null value in "
                         + "every record"));
    }

    @Test
    void builderRetainedBeyondItsScopeIsRejected() throws Exception {
        AtomicReference<StructBuilder> escaped = new AtomicReference<>();
        withRowWriter(rows -> {
            rows.writeRow(row -> {
                row.setInt("id", 1);
                escaped.set(row);
            });
            assertThatThrownBy(() -> escaped.get().setInt("id", 2))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessage("This builder's scope has ended; a builder is only valid inside the lambda "
                             + "it was passed to");
        });
    }

    @Test
    void listBuilderRetainedBeyondItsScopeIsRejected() throws Exception {
        AtomicReference<ListBuilder> escaped = new AtomicReference<>();
        withRowWriter(rows -> {
            rows.writeRow(row -> row.setInt("id", 1).setList("tags", escaped::set));
            assertThatThrownBy(() -> escaped.get().addBinary(new byte[] { 1 }))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessage("This builder's scope has ended; a builder is only valid inside the lambda "
                             + "it was passed to");
        });
    }

    /// A record that fails is staged in full or not at all: the staged batch holds exactly the
    /// records that succeeded. `tryWriteRow` returns the rejection without failing the writer,
    /// so the next record can still be written and `close()` publishes the two that staged.
    @Test
    void failedRecordLeavesTheStagedBatchUntouched() throws Exception {
        InMemoryOutputFile out = OutputFile.inMemory();
        try (ParquetFileWriter writer = ParquetFileWriter.create(out, schema())) {
            RowWriter rows = writer.rowWriter();
            rows.writeRow(row -> row.setInt("id", 1).setString("name", "first")
                    .setList("tags", tags -> tags.addBinary(new byte[] { 1 })));
            assertThat(rows.tryWriteRow(row -> row
                    .setInt("id", 2)
                    .setString("name", "doomed")
                    .setList("tags", tags -> tags.addBinary(new byte[] { 2 }))
                    .setStruct("address", address -> { })))
                    .isInstanceOfSatisfying(RowWriteResult.Rejected.class, rejected -> {
                        assertThat(rejected.fieldPath()).isEqualTo("address.city");
                        assertThat(rejected.message()).isEqualTo(
                                "Field address.city is REQUIRED; it must be set to a non-null value in every "
                                        + "record");
                    });
            rows.writeRow(row -> row.setInt("id", 3).setString("name", "third")
                    .setList("tags", tags -> tags.addBinary(new byte[] { 3 })));
        }

        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(out.buffer()))) {
            assertThat(reader.getFileMetaData().numRows()).isEqualTo(2);
            try (RowReader rows = reader.rowReader()) {
                rows.next();
                assertThat(rows.getInt("id")).isEqualTo(1);
                assertThat(rows.getList("tags").size()).isEqualTo(1);
                rows.next();
                assertThat(rows.getInt("id")).isEqualTo(3);
                assertThat(rows.getString("name")).isEqualTo("third");
                assertThat(rows.getList("tags").size()).isEqualTo(1);
                assertThat(rows.hasNext()).isFalse();
            }
        }
    }

    @Test
    void aFileIsWrittenThroughOneApiOrTheOther() throws Exception {
        InMemoryOutputFile out = OutputFile.inMemory();
        try (ParquetFileWriter writer = ParquetFileWriter.create(out, schema())) {
            writer.rowWriter().writeRow(row -> row.setInt("id", 1));
            assertThatThrownBy(() -> writer.columnWriter().writeBatch(batch -> batch.ints(0, new int[] { 1 })))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessage("This file is already being written through rowWriter(); a file is written "
                             + "through one of the two, not both");
        }

        InMemoryOutputFile other = OutputFile.inMemory();
        try (ParquetFileWriter writer = ParquetFileWriter.create(other, schema())) {
            writer.columnWriter().writeBatch(batch -> batch
                    .ints(0, new int[] { 1 })
                    .bytes(1, new byte[][] { { 1 } })
                    .list("tags", new int[] { 0, 0 })
                    .bytes("tags.list.element", new byte[0][])
                    .bytes("address.city", new byte[][] { { 1 } }));
            assertThatThrownBy(writer::rowWriter)
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessage("This file is already being written through columnWriter(); a file is "
                             + "written through one of the two, not both");
        }
    }

    @Test
    void theSameRowWriterIsReturnedEveryTime() throws Exception {
        InMemoryOutputFile out = OutputFile.inMemory();
        try (ParquetFileWriter writer = ParquetFileWriter.create(out, schema())) {
            assertThat(writer.rowWriter()).isSameAs(writer.rowWriter());
            writer.rowWriter().writeRow(row -> row.setInt("id", 1));
        }
    }

    @Test
    void theSameColumnWriterIsReturnedEveryTime() throws Exception {
        InMemoryOutputFile out = OutputFile.inMemory();
        try (ParquetFileWriter writer = ParquetFileWriter.create(out, schema())) {
            assertThat(writer.columnWriter()).isSameAs(writer.columnWriter());
            writer.columnWriter().writeBatch(batch -> batch
                    .ints(0, new int[] { 1 })
                    .bytes(1, new byte[][] { { 1 } })
                    .list("tags", new int[] { 0, 0 })
                    .bytes("tags.list.element", new byte[0][])
                    .bytes("address.city", new byte[][] { { 1 } }));
        }
    }

    @Test
    void writingAfterCloseIsRejected() throws Exception {
        InMemoryOutputFile out = OutputFile.inMemory();
        ParquetFileWriter writer = ParquetFileWriter.create(out, schema());
        RowWriter rows = writer.rowWriter();
        rows.writeRow(row -> row.setInt("id", 1));
        writer.close();

        assertThatThrownBy(() -> rows.writeRow(row -> row.setInt("id", 2)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Writer is closed");
        assertThatThrownBy(writer::rowWriter)
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Writer is closed");
    }

    /// A filler must not re-enter the scope it is inside. Without this the staging silently
    /// restarts the scope and the columnar layer reports the mismatch at flush time, naming
    /// neither the record nor the call that caused it.
    @Test
    void reenteringAnOpenScopeIsRejectedAtTheCallSite() throws Exception {
        withRowWriter(rows -> assertThatThrownBy(() -> rows.writeRow(row -> {
            row.setInt("id", 1);
            uncheckedWriteRow(rows);
        }))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Cannot start a record while it is already being written; a filler must "
                         + "not re-enter the scope it is inside"));
    }

    /// The re-entry is rejected before the inner record stages anything, so the outer record
    /// still rolls back to its own and leaves nothing staged.
    @Test
    void reenteredRecordRollsBackTheOuterRecord() throws Exception {
        RowPlan plan = RowPlan.build(schema(), PrecisionLossPolicy.REJECT);
        assertThatThrownBy(() -> plan.writeRecord(row -> {
            row.setInt("id", 1);
            plan.writeRecord(inner -> inner.setInt("id", 9));
        }))
                .isInstanceOf(IllegalStateException.class);
        plan.writeRecord(row -> row.setInt("id", 2));

        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(ByteBuffer.wrap(writeStaged(plan))))) {
            assertThat(reader.getFileMetaData().numRows()).isEqualTo(1);
        }
    }

    @Test
    void reenteringAnOpenListScopeIsRejectedAtTheCallSite() throws Exception {
        FileSchema schema = FileSchema.builder("schema")
                .list("people", RepetitionType.REQUIRED, element -> element.struct(RepetitionType.REQUIRED,
                        person -> person.primitive("name", PhysicalType.BYTE_ARRAY, RepetitionType.REQUIRED)))
                .build();

        InMemoryOutputFile out = OutputFile.inMemory();
        try (ParquetFileWriter writer = ParquetFileWriter.create(out, schema)) {
            RowWriter rows = writer.rowWriter();
            assertThatThrownBy(() -> rows.writeRow(row -> row.setList("people", people -> people
                    .addStruct(person -> {
                        person.setBinary("name", new byte[] { 1 });
                        people.addStruct(nested -> nested.setBinary("name", new byte[] { 2 }));
                    }))))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessage("Cannot start struct group people.list.element while it is already being "
                             + "written; a filler must not re-enter the scope it is inside");
        }
    }

    /// A null added to a list from within the filler of its element would end up in the middle of
    /// that element.
    @Test
    void addingANullEntryFromWithinAnElementIsRejectedAtTheCallSite() throws Exception {
        FileSchema schema = FileSchema.builder("schema")
                .list("points", RepetitionType.REQUIRED, element -> element.struct(RepetitionType.OPTIONAL, point -> point
                        .primitive("x", PhysicalType.INT32, RepetitionType.OPTIONAL)
                        .primitive("y", PhysicalType.INT32, RepetitionType.OPTIONAL)))
                .build();

        withRowWriter(schema, rows -> assertThatThrownBy(() -> rows.writeRow(row -> row.setList("points", points -> points
                .addStruct(point -> {
                    point.setInt("x", 2);
                    points.addNull();
                    point.setInt("y", 3);
                }))))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Cannot start struct group points.list.element while it is already being "
                         + "written; a filler must not re-enter the scope it is inside"));

        FileSchema grid = FileSchema.builder("schema")
                .list("grid", RepetitionType.REQUIRED, element -> element.list(RepetitionType.OPTIONAL,
                        inner -> inner.primitive(PhysicalType.INT32, RepetitionType.REQUIRED)))
                .build();
        withRowWriter(grid, rows -> assertThatThrownBy(() -> rows.writeRow(row -> row.setList("grid", outer -> outer
                .addList(inner -> {
                    inner.addInt(1);
                    outer.addNull();
                    inner.addInt(2);
                }))))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Cannot start LIST group grid.list.element while it is already being written; a "
                         + "filler must not re-enter the scope it is inside"));
    }

    /// Calls `writeRow` from inside a filler, where the checked `IOException` cannot be
    /// declared.
    private static void uncheckedWriteRow(RowWriter rows) {
        try {
            rows.writeRow(nested -> nested.setInt("id", 99));
        }
        catch (java.io.IOException e) {
            throw new java.io.UncheckedIOException(e);
        }
    }

    /// A legacy two-level list is producible — `create` accepts it and the columnar API writes
    /// it — but its entry *is* the element, so there is no element node below the entry for the
    /// builders to navigate to. That divergence is the only one between the two views, so it is
    /// pinned on both sides of the same schema.
    @Test
    void aLegacyTwoLevelListIsWritableColumnarAndRejectedByTheRowView() throws Exception {
        FileSchema schema = FileSchema.fromSchemaElements(List.of(
                SchemaElements.root("schema", 1),
                SchemaElements.group("items", RepetitionType.OPTIONAL, 1, LogicalType.list()),
                SchemaElements.primitive("element", PhysicalType.INT32, RepetitionType.REPEATED)));

        try (ParquetFileWriter writer = ParquetFileWriter.create(OutputFile.inMemory(), schema)) {
            assertThatThrownBy(writer::rowWriter)
                    .isInstanceOf(UnsupportedOperationException.class)
                    .hasMessage("Group items is annotated LIST or MAP and its entry element is a leaf (a "
                             + "legacy two-level list); the row API reaches a list's values through an "
                             + "element node below the entry, so it writes three-level LIST groups only. "
                             + "The columnar API writes this schema")
                    
                    ;
        }
        try (ParquetFileWriter writer = ParquetFileWriter.create(OutputFile.inMemory(), schema)) {
            writer.columnWriter().writeBatch(batch -> batch
                    .list("items", new int[] { 0, 2 })
                    .ints("items.element", new int[] { 1, 2 }));
        }
    }

    /// The same divergence for the other legacy two-level form, where the entry is a group of
    /// several fields and is therefore itself the element.
    @Test
    void aLegacyTwoLevelListOfStructsIsRejectedByTheRowView() throws Exception {
        FileSchema schema = FileSchema.fromSchemaElements(List.of(
                SchemaElements.root("schema", 1),
                SchemaElements.group("items", RepetitionType.OPTIONAL, 1, LogicalType.list()),
                SchemaElements.group("element", RepetitionType.REPEATED, 2),
                SchemaElements.primitive("a", PhysicalType.INT32, RepetitionType.REQUIRED),
                SchemaElements.primitive("b", PhysicalType.INT32, RepetitionType.REQUIRED)));

        try (ParquetFileWriter writer = ParquetFileWriter.create(OutputFile.inMemory(), schema)) {
            assertThatThrownBy(writer::rowWriter)
                    .isInstanceOf(UnsupportedOperationException.class)
                    .hasMessage("Group items.element holds 2 fields and is therefore the list's element "
                             + "itself (a legacy two-level list of structs); the row API reaches a list's "
                             + "values through a single element node below the entry, so it writes "
                             + "three-level LIST groups only. The columnar API writes this schema")
                    
                    ;
        }
    }

    /// Two sibling fields of one name would leave the by-name setters ambiguous and the second
    /// field's index unreachable through them, so the row layer refuses the schema when the
    /// view is opened. `FileSchema.Builder` refuses the shape, but a file carrying it can be
    /// read and its schema handed to the writer, so the rejection has to live here too.
    @Test
    void twoFieldsOfOneNameAreRejectedUpFront() throws Exception {
        FileSchema schema = FileSchema.fromSchemaElements(List.of(
                SchemaElements.root("schema", 2),
                SchemaElements.primitive("id", PhysicalType.INT32, RepetitionType.REQUIRED),
                SchemaElements.primitive("id", PhysicalType.INT64, RepetitionType.OPTIONAL)));

        try (ParquetFileWriter writer = ParquetFileWriter.create(OutputFile.inMemory(), schema)) {
            assertThatThrownBy(writer::rowWriter)
                    .isInstanceOf(UnsupportedOperationException.class)
                    .hasMessage("Schema has two fields named 'id' under the record")
                    ;
        }
    }

    @Test
    void twoFieldsOfOneNameInsideANestedStructAreRejectedUpFront() throws Exception {
        FileSchema schema = FileSchema.fromSchemaElements(List.of(
                SchemaElements.root("schema", 1),
                SchemaElements.group("address", RepetitionType.OPTIONAL, 2),
                SchemaElements.primitive("city", PhysicalType.BYTE_ARRAY, RepetitionType.REQUIRED),
                SchemaElements.primitive("city", PhysicalType.BYTE_ARRAY, RepetitionType.OPTIONAL)));

        try (ParquetFileWriter writer = ParquetFileWriter.create(OutputFile.inMemory(), schema)) {
            assertThatThrownBy(writer::rowWriter)
                    .isInstanceOf(UnsupportedOperationException.class)
                    .hasMessage("Schema has two fields named 'city' under struct address")
                    ;
        }
    }

    /// The row layer hands a group's nulls and offsets to the batch by dotted path, which here
    /// names the flat field as well.
    @Test
    void aGroupSharingItsPathWithAnotherFieldIsRejectedUpFront() throws Exception {
        assertPathClashRejected("LIST group", a -> a.list("b", RepetitionType.OPTIONAL,
                element -> element.primitive(PhysicalType.INT32, RepetitionType.REQUIRED)));
        assertPathClashRejected("struct group", a -> a.struct("b", RepetitionType.OPTIONAL,
                b -> b.primitive("x", PhysicalType.INT32, RepetitionType.REQUIRED)));
    }

    /// A `REQUIRED` struct has no nulls to hand over, so its path may be another field's too.
    @Test
    void aRequiredStructMayShareItsPathWithAnotherField() throws Exception {
        withRowWriter(pathClash(a -> a.struct("b", RepetitionType.REQUIRED,
                b -> b.primitive("x", PhysicalType.INT32, RepetitionType.REQUIRED))),
                rows -> rows.writeRow(row -> row.setInt("a.b", 1).setStruct("a", a -> a.setStruct("b", b -> b.setInt("x", 2)))));
    }

    private static void assertPathClashRejected(String kind, Consumer<FileSchema.StructBuilder> b) throws Exception {
        try (ParquetFileWriter writer = ParquetFileWriter.create(OutputFile.inMemory(), pathClash(b))) {
            assertThatThrownBy(writer::rowWriter)
                    .isInstanceOf(UnsupportedOperationException.class)
                    .hasMessage("Schema has more than one field with the path a.b; the row API cannot write the "
                            + kind + " there");
        }
    }

    private static FileSchema pathClash(Consumer<FileSchema.StructBuilder> b) {
        return FileSchema.builder("schema")
                .primitive("a.b", PhysicalType.INT32, RepetitionType.REQUIRED)
                .struct("a", RepetitionType.REQUIRED, b)
                .build();
    }

    /// Runs a body against an open row writer over the standard schema. A rejection fails the
    /// writer, so each body asserts one rejection on a writer of its own.
    private static void withRowWriter(RowWriterBody body) throws Exception {
        withRowWriter(schema(), body);
    }

    private static void withRowWriter(FileSchema schema, RowWriterBody body) throws Exception {
        try (ParquetFileWriter writer = ParquetFileWriter.create(OutputFile.inMemory(), schema)) {
            body.accept(writer.rowWriter());
        }
    }

    /// Writes the records staged in `plan` as one batch, the way [RowWriter] submits them.
    private static byte[] writeStaged(RowPlan plan) throws Exception {
        InMemoryOutputFile out = OutputFile.inMemory();
        try (ParquetFileWriter writer = ParquetFileWriter.create(out, schema())) {
            writer.writeStagedBatch(plan::fill);
        }
        return InMemoryFiles.toByteArray(out);
    }

    private interface RowWriterBody {
        void accept(RowWriter rows) throws Exception;
    }
}
