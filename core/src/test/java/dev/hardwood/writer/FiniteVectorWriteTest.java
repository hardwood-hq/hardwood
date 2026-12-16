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
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.function.Consumer;

import org.junit.jupiter.api.Test;

import dev.hardwood.InMemoryOutputFile;
import dev.hardwood.InputFile;
import dev.hardwood.OutputFile;
import dev.hardwood.Validity;
import dev.hardwood.internal.metadata.SchemaElements;
import dev.hardwood.metadata.ConvertedType;
import dev.hardwood.metadata.LogicalType;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.metadata.SchemaElement;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.reader.RowReader;
import dev.hardwood.row.PqList;
import dev.hardwood.row.PqMap;
import dev.hardwood.schema.FileSchema;
import dev.hardwood.schema.SchemaNode;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/// Writing the `FINITE_VECTOR` logical type: the schema builder's `finiteVector` verbs, and the
/// row and columnar writers' checks of each vector's length and of its elements' finiteness.
class FiniteVectorWriteTest {

    private static final FileSchema EMBEDDINGS = FileSchema.builder("schema")
            .primitive("id", PhysicalType.INT32, RepetitionType.REQUIRED)
            .finiteVector("embedding", RepetitionType.OPTIONAL, 3, element -> element.primitive(PhysicalType.FLOAT))
            .build();

    @Test
    void theBuilderDeclaresTheCanonicalStructure() {
        FileSchema schema = FileSchema.builder("schema")
                .finiteVector("embedding", RepetitionType.OPTIONAL, 768,
                        element -> element.primitive(PhysicalType.FLOAT))
                .finiteVector("halves", RepetitionType.REQUIRED, 4, group -> group.fieldId(7),
                        element -> element.primitive(LogicalType.float16()))
                .struct("s", RepetitionType.OPTIONAL, s -> s
                        .finiteVector("ids", RepetitionType.REQUIRED, 2,
                                element -> element.primitive(LogicalType.intType(64, false))))
                .list("pairs", RepetitionType.OPTIONAL,
                        element -> element.finiteVector(RepetitionType.OPTIONAL, 2,
                                vectorElement -> vectorElement.primitive(PhysicalType.DOUBLE)))
                .build();

        assertThat(SchemaElements.fromSchema(schema)).containsExactly(
                new SchemaElement("schema", null, null, RepetitionType.REQUIRED, 4, null, null, null, null, null),
                vectorGroup("embedding", RepetitionType.OPTIONAL, 768, null),
                repeatedList(),
                new SchemaElement("element", PhysicalType.FLOAT, null, RepetitionType.REQUIRED, null, null, null,
                        null, null, null),
                vectorGroup("halves", RepetitionType.REQUIRED, 4, 7),
                repeatedList(),
                new SchemaElement("element", PhysicalType.FIXED_LEN_BYTE_ARRAY, 2, RepetitionType.REQUIRED, null,
                        null, null, null, null, LogicalType.float16()),
                new SchemaElement("s", null, null, RepetitionType.OPTIONAL, 1, null, null, null, null, null),
                vectorGroup("ids", RepetitionType.REQUIRED, 2, null),
                repeatedList(),
                new SchemaElement("element", PhysicalType.INT64, null, RepetitionType.REQUIRED, null,
                        ConvertedType.UINT_64, null, null, null, LogicalType.intType(64, false)),
                new SchemaElement("pairs", null, null, RepetitionType.OPTIONAL, 1, ConvertedType.LIST, null, null,
                        null, LogicalType.list()),
                repeatedList(),
                vectorGroup("element", RepetitionType.OPTIONAL, 2, null),
                repeatedList(),
                new SchemaElement("element", PhysicalType.DOUBLE, null, RepetitionType.REQUIRED, null, null, null,
                        null, null, null));
    }

    @Test
    void theBuilderRefusesALengthThatIsNotPositive() {
        assertThatThrownBy(() -> FileSchema.builder("schema")
                .finiteVector("embedding", RepetitionType.OPTIONAL, 0,
                        element -> element.primitive(PhysicalType.FLOAT)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("The length of FINITE_VECTOR embedding must be positive, not 0");
    }

    @Test
    void theBuilderRequiresExactlyOneElement() {
        assertThatThrownBy(() -> FileSchema.builder("schema")
                .finiteVector("embedding", RepetitionType.OPTIONAL, 3, element -> { }))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("The element lambda of FINITE_VECTOR embedding declares nothing; call primitive(...) on the builder it receives");
        assertThatThrownBy(() -> FileSchema.builder("schema")
                .finiteVector("embedding", RepetitionType.OPTIONAL, 3, element -> {
                    element.primitive(PhysicalType.FLOAT);
                    element.primitive(PhysicalType.DOUBLE);
                }))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("The element of embedding is already declared");
        assertThatThrownBy(() -> FileSchema.builder("schema")
                .finiteVector("embedding", RepetitionType.OPTIONAL, 3, null))
                .isInstanceOf(NullPointerException.class)
                .hasMessage("The element lambda of embedding must not be null");
    }

    @Test
    void theBuilderRefusesAnElementTypeTheAnnotationDoesNotAdmit() {
        assertThatThrownBy(() -> FileSchema.builder("schema")
                .finiteVector("names", RepetitionType.OPTIONAL, 2,
                        element -> element.primitive(LogicalType.string())))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("FINITE_VECTOR names cannot hold an element of BYTE_ARRAY annotated STRING; its element "
                        + "must be BOOLEAN, FLOAT or DOUBLE, INT32 or INT64 unannotated or annotated INT or DECIMAL, "
                        + "or FIXED_LEN_BYTE_ARRAY annotated FLOAT16 or DECIMAL");
        assertThatThrownBy(() -> FileSchema.builder("schema")
                .finiteVector("days", RepetitionType.OPTIONAL, 2,
                        element -> element.primitive(LogicalType.date())))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("FINITE_VECTOR days cannot hold an element of INT32 annotated DATE; its element "
                        + "must be BOOLEAN, FLOAT or DOUBLE, INT32 or INT64 unannotated or annotated INT or DECIMAL, "
                        + "or FIXED_LEN_BYTE_ARRAY annotated FLOAT16 or DECIMAL");
    }

    @Test
    void rowsRoundTrip() throws IOException {
        PqList copied = vectorOf(4f, 5f, 6f);
        float[] embedding = {7f, 8f, 9f};
        InMemoryOutputFile out = OutputFile.inMemory();
        try (ParquetFileWriter writer = ParquetFileWriter.create(out, EMBEDDINGS)) {
            writer.rowWriter().writeRow(row -> row.setInt("id", 0)
                    .setList("embedding", v -> v.addFloat(1f).addFloat(2f).addFloat(3f)));
            writer.rowWriter().writeRow(row -> row.setInt("id", 1));
            writer.rowWriter().writeRow(row -> row.setInt("id", 2)
                    .setValue("embedding", copied));
            writer.rowWriter().writeRow(row -> row.setInt("id", 3)
                    .setList("embedding", v -> v.addFloats(embedding)));
            writer.rowWriter().writeRow(row -> row.setInt("id", 4)
                    .setList("embedding", v -> {
                        for (Object element : copied.values()) {
                            v.addValue(element);
                        }
                    }));
        }
        assertEmbeddings(out, new float[] {1f, 2f, 3f}, null, new float[] {4f, 5f, 6f}, embedding,
                new float[] {4f, 5f, 6f});
    }

    /// The element types besides the floating-point and integer ones the format admits:
    /// `BOOLEAN`, and `DECIMAL` on each of its three physical types.
    @Test
    void booleanAndDecimalVectorsRoundTrip() throws IOException {
        FileSchema schema = FileSchema.builder("schema")
                .finiteVector("flags", RepetitionType.REQUIRED, 2, e -> e.primitive(PhysicalType.BOOLEAN))
                .finiteVector("d32", RepetitionType.REQUIRED, 2, e -> e.primitive(LogicalType.decimal(5, 2),
                        c -> c.physicalType(PhysicalType.INT32)))
                .finiteVector("d64", RepetitionType.REQUIRED, 2, e -> e.primitive(LogicalType.decimal(5, 2),
                        c -> c.physicalType(PhysicalType.INT64)))
                .finiteVector("dfixed", RepetitionType.REQUIRED, 2, e -> e.primitive(LogicalType.decimal(5, 2),
                        c -> c.physicalType(PhysicalType.FIXED_LEN_BYTE_ARRAY).typeLength(4)))
                .build();
        BigDecimal one = new BigDecimal("1.25");
        BigDecimal two = new BigDecimal("-3.50");
        InMemoryOutputFile out = OutputFile.inMemory();
        try (ParquetFileWriter writer = ParquetFileWriter.create(out, schema)) {
            writer.rowWriter().writeRow(row -> row
                    .setList("flags", v -> v.addBoolean(true).addBoolean(false))
                    .setList("d32", v -> v.addDecimal(one).addDecimal(two))
                    .setList("d64", v -> v.addDecimal(one).addDecimal(two))
                    .setList("dfixed", v -> v.addDecimal(one).addDecimal(two)));
        }
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(out.buffer()));
             RowReader rows = reader.rowReader()) {
            rows.next();
            assertThat(rows.getList("flags").values()).containsExactly(true, false);
            assertThat(rows.getList("d32").values()).containsExactly(one, two);
            assertThat(rows.getList("d64").values()).containsExactly(one, two);
            assertThat(rows.getList("dfixed").values()).containsExactly(one, two);
            assertThat(rows.hasNext()).isFalse();
        }
    }

    @Test
    void theRowWriterRejectsAVectorOfAnotherLength() throws IOException {
        PqList fourElements = vectorOf(1f, 2f, 3f, 4f);
        try (ParquetFileWriter writer = ParquetFileWriter.create(OutputFile.inMemory(), EMBEDDINGS)) {
            String message = "FINITE_VECTOR group embedding holds 2 elements; every non-null vector holds exactly 3";
            assertThat(writer.rowWriter().tryWriteRow(row -> row.setInt("id", 0)
                    .setList("embedding", v -> v.addFloat(1f).addFloat(2f))))
                    .isEqualTo(new RowWriteResult.Rejected("embedding", message));
            assertThat(writer.rowWriter().tryWriteRow(row -> row.setInt("id", 0)
                    .setList("embedding", v -> v.addFloats(1f, 2f))))
                    .isEqualTo(new RowWriteResult.Rejected("embedding", message));
            assertThat(writer.rowWriter().tryWriteRow(row -> row.setInt("id", 0)
                    .setList("embedding", v -> v.addValue(1f).addValue(2f))))
                    .isEqualTo(new RowWriteResult.Rejected("embedding", message));
            assertThat(writer.rowWriter().tryWriteRow(row -> row.setInt("id", 0)
                    .setList("embedding", v -> v.addFloat(1f).addFloats(2f, 3f, 4f))))
                    .isEqualTo(new RowWriteResult.Rejected("embedding",
                            "FINITE_VECTOR group embedding holds 4 elements; every non-null vector holds exactly 3"));
            assertThat(writer.rowWriter().tryWriteRow(row -> row.setInt("id", 0)
                    .setList("embedding", v -> { })))
                    .isEqualTo(new RowWriteResult.Rejected("embedding",
                            "FINITE_VECTOR group embedding holds 0 elements; every non-null vector holds exactly 3"));
            assertThat(writer.rowWriter().tryWriteRow(row -> row.setInt("id", 0)
                    .setValue("embedding", fourElements)))
                    .isEqualTo(new RowWriteResult.Rejected("embedding",
                            "FINITE_VECTOR group embedding holds 4 elements; every non-null vector holds exactly 3"));
        }
    }

    /// A rejected vector leaves nothing staged: its null bit and its elements are rolled back with
    /// the record, so the rows written around it read back as written.
    @Test
    void aRejectedVectorLeavesTheRowsAroundItIntact() throws IOException {
        InMemoryOutputFile out = OutputFile.inMemory();
        try (ParquetFileWriter writer = ParquetFileWriter.create(out, EMBEDDINGS)) {
            writer.rowWriter().writeRow(row -> row.setInt("id", 0)
                    .setList("embedding", v -> v.addFloat(1f).addFloat(2f).addFloat(3f)));
            assertThat(writer.rowWriter().tryWriteRow(row -> row.setInt("id", 1)
                    .setList("embedding", v -> v.addFloat(9f).addFloat(9f))))
                    .isInstanceOf(RowWriteResult.Rejected.class);
            writer.rowWriter().writeRow(row -> row.setInt("id", 2));
            writer.rowWriter().writeRow(row -> row.setInt("id", 3)
                    .setList("embedding", v -> v.addFloat(4f).addFloat(5f).addFloat(6f)));
        }
        assertEmbeddings(out, new float[] {1f, 2f, 3f}, null, new float[] {4f, 5f, 6f});
    }

    private static final FileSchema VECTOR_LISTS = FileSchema.builder("schema")
            .list("pairs", RepetitionType.OPTIONAL,
                    element -> element.finiteVector(RepetitionType.OPTIONAL, 2,
                            vectorElement -> vectorElement.primitive(PhysicalType.INT32)))
            .build();

    /// A vector as a list element is checked on closing its own scope, inside the record's.
    @Test
    void theRowWriterChecksVectorsInAList() throws IOException {
        InMemoryOutputFile out = OutputFile.inMemory();
        try (ParquetFileWriter writer = ParquetFileWriter.create(out, VECTOR_LISTS)) {
            writer.rowWriter().writeRow(row -> row.setList("pairs", pairs -> pairs
                    .addList(v -> v.addInt(1).addInt(2))
                    .addNull()
                    .addList(v -> v.addInt(3).addInt(4))));
            assertThat(writer.rowWriter().tryWriteRow(row -> row.setList("pairs", pairs -> pairs
                    .addList(v -> v.addInt(5).addInt(6))
                    .addList(v -> v.addInt(7)))))
                    .isEqualTo(new RowWriteResult.Rejected("pairs.list.element",
                            "FINITE_VECTOR group pairs.list.element holds 1 elements; every non-null vector holds "
                                    + "exactly 2"));
            writer.rowWriter().writeRow(row -> row.setList("pairs", pairs -> { }));
        }
        assertThat(readPairs(out)).containsExactly(
                Arrays.asList(List.of(1, 2), null, List.of(3, 4)), List.of());
    }

    /// The instances of a vector in a list index the list's entries: a null vector spans none, a
    /// present one exactly its length, and a null or empty list has no vector to check.
    @Test
    void theColumnarWriterChecksVectorsInAList() throws IOException {
        InMemoryOutputFile out = OutputFile.inMemory();
        try (ParquetFileWriter writer = ParquetFileWriter.create(out, VECTOR_LISTS)) {
            writer.columnWriter().writeBatch(batch -> batch
                    .list("pairs", new int[] { 0, 3, 3, 3 }, Validity.ofNulls(new boolean[] { false, true, false }))
                    .list("pairs.list.element", new int[] { 0, 2, 2, 4 },
                            Validity.ofNulls(new boolean[] { false, true, false }))
                    .ints("pairs.list.element.list.element", new int[] { 1, 2, 3, 4 }));
        }
        assertThat(readPairs(out)).containsExactly(
                Arrays.asList(List.of(1, 2), null, List.of(3, 4)), null, List.of());
        try (ParquetFileWriter writer = ParquetFileWriter.create(OutputFile.inMemory(), VECTOR_LISTS)) {
            assertThatThrownBy(() -> writer.columnWriter().writeBatch(batch -> batch
                    .list("pairs", new int[] { 0, 2 })
                    .list("pairs.list.element", new int[] { 0, 2, 2 })
                    .ints("pairs.list.element.list.element", new int[] { 1, 2 })))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage("FINITE_VECTOR group pairs.list.element holds 0 elements at index 1; every non-null "
                            + "vector holds exactly 2");
        }
    }

    private static final FileSchema VECTOR_MAPS = FileSchema.builder("schema")
            .map("vectors", RepetitionType.OPTIONAL,
                    key -> key.primitive(LogicalType.string()),
                    value -> value.finiteVector(RepetitionType.OPTIONAL, 2,
                            vectorElement -> vectorElement.primitive(PhysicalType.INT32)))
            .build();

    /// A vector as a map value is checked like one in a list, per entry.
    @Test
    void theRowWriterChecksVectorsInAMap() throws IOException {
        InMemoryOutputFile out = OutputFile.inMemory();
        try (ParquetFileWriter writer = ParquetFileWriter.create(out, VECTOR_MAPS)) {
            writer.rowWriter().writeRow(row -> row.setMap("vectors", vectors -> vectors
                    .addStringKey("x").setListValue(v -> v.addInt(1).addInt(2))
                    .addStringKey("y").setNullValue()));
            assertThat(writer.rowWriter().tryWriteRow(row -> row.setMap("vectors", vectors -> vectors
                    .addStringKey("z").setListValue(v -> v.addInt(3)))))
                    .isEqualTo(new RowWriteResult.Rejected("vectors.key_value.value",
                            "FINITE_VECTOR group vectors.key_value.value holds 1 elements; every non-null vector "
                                    + "holds exactly 2"));
        }
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(out.buffer()));
             RowReader rows = reader.rowReader()) {
            assertThat(rows.hasNext()).isTrue();
            rows.next();
            List<PqMap.Entry> entries = rows.getMap("vectors").getEntries();
            assertThat(entries).hasSize(2);
            assertThat(entries.get(0).getStringKey()).isEqualTo("x");
            assertThat(entries.get(0).getListValue().ints().toArray()).containsExactly(1, 2);
            assertThat(entries.get(1).getStringKey()).isEqualTo("y");
            assertThat(entries.get(1).isValueNull()).isTrue();
            assertThat(rows.hasNext()).isFalse();
        }
    }

    private static List<List<List<Integer>>> readPairs(InMemoryOutputFile out) throws IOException {
        List<List<List<Integer>>> rows = new ArrayList<>();
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(out.buffer()));
             RowReader rowReader = reader.rowReader()) {
            while (rowReader.hasNext()) {
                rowReader.next();
                if (rowReader.isNull("pairs")) {
                    rows.add(null);
                    continue;
                }
                List<List<Integer>> pairs = new ArrayList<>();
                for (PqList pair : rowReader.getList("pairs").lists()) {
                    pairs.add(pair == null ? null : Arrays.stream(pair.ints().toArray()).boxed().toList());
                }
                rows.add(pairs);
            }
        }
        return rows;
    }

    @Test
    void theRowWriterRejectsAnElementThatIsNotFinite() throws IOException {
        FileSchema schema = FileSchema.builder("schema")
                .finiteVector("d", RepetitionType.OPTIONAL, 2, element -> element.primitive(PhysicalType.DOUBLE))
                .finiteVector("h", RepetitionType.OPTIONAL, 2,
                        element -> element.primitive(LogicalType.float16()))
                .build();
        try (ParquetFileWriter writer = ParquetFileWriter.create(OutputFile.inMemory(), EMBEDDINGS)) {
            assertThat(writer.rowWriter().tryWriteRow(row -> row.setInt("id", 0)
                    .setList("embedding", v -> v.addFloat(1f).addFloat(Float.NaN).addFloat(3f))))
                    .isEqualTo(new RowWriteResult.Rejected("embedding.list.element",
                            "Field embedding.list.element: NaN is not finite, which the element of a FINITE_VECTOR "
                                    + "must be"));
            assertThat(writer.rowWriter().tryWriteRow(row -> row.setInt("id", 0)
                    .setList("embedding", v -> v.addFloats(1f, Float.POSITIVE_INFINITY, 3f))))
                    .isEqualTo(new RowWriteResult.Rejected("embedding.list.element",
                            "Field embedding.list.element: Infinity is not finite, which the element of a "
                                    + "FINITE_VECTOR must be"));
            assertThat(writer.rowWriter().tryWriteRow(row -> row.setInt("id", 0)
                    .setList("embedding", v -> v.addValue(1f).addValue(Float.NaN).addValue(3f))))
                    .isEqualTo(new RowWriteResult.Rejected("embedding.list.element",
                            "Field embedding.list.element: NaN is not finite, which the element of a FINITE_VECTOR "
                                    + "must be"));
        }
        try (ParquetFileWriter writer = ParquetFileWriter.create(OutputFile.inMemory(), schema)) {
            assertThat(writer.rowWriter().tryWriteRow(row -> row
                    .setList("d", v -> v.addDouble(Double.NEGATIVE_INFINITY).addDouble(0))))
                    .isEqualTo(new RowWriteResult.Rejected("d.list.element",
                            "Field d.list.element: -Infinity is not finite, which the element of a FINITE_VECTOR "
                                    + "must be"));
            assertThat(writer.rowWriter().tryWriteRow(row -> row
                    .setList("d", v -> v.addDoubles(0, Double.NaN))))
                    .isEqualTo(new RowWriteResult.Rejected("d.list.element",
                            "Field d.list.element: NaN is not finite, which the element of a FINITE_VECTOR "
                                    + "must be"));
            // 0x7C00, the half-precision positive infinity
            assertThat(writer.rowWriter().tryWriteRow(row -> row
                    .setList("h", v -> v.addBinary(new byte[] { 0x00, 0x3C }).addBinary(new byte[] { 0x00, 0x7C }))))
                    .isEqualTo(new RowWriteResult.Rejected("h.list.element",
                            "Field h.list.element: Infinity is not finite, which the element of a FINITE_VECTOR "
                                    + "must be"));
            // a Float, the form the reader decodes a FLOAT16 to, is encoded and checked the same way
            assertThat(writer.rowWriter().tryWriteRow(row -> row
                    .setList("h", v -> v.addValue(1f).addValue(Float.POSITIVE_INFINITY))))
                    .isEqualTo(new RowWriteResult.Rejected("h.list.element",
                            "Field h.list.element: Infinity is not finite, which the element of a FINITE_VECTOR "
                                    + "must be"));
            // 1.0 and the largest finite half are written
            writer.rowWriter().writeRow(row -> row
                    .setList("d", v -> v.addDouble(Double.MAX_VALUE).addDouble(-0.0))
                    .setList("h", v -> v.addBinary(new byte[] { 0x00, 0x3C })
                            .addBinary(new byte[] { (byte) 0xFF, 0x7B })));
        }
    }

    @Test
    void columnsRoundTrip() throws IOException {
        InMemoryOutputFile out = OutputFile.inMemory();
        try (ParquetFileWriter writer = ParquetFileWriter.create(out, EMBEDDINGS)) {
            writer.columnWriter().writeBatch(batch -> batch
                    .ints("id", new int[] { 0, 1, 2 })
                    .list("embedding", new int[] { 0, 3, 3, 6 }, Validity.ofNulls(new boolean[] { false, true, false }))
                    .floats("embedding.list.element", new float[] { 1f, 2f, 3f, 4f, 5f, 6f }));
        }
        assertEmbeddings(out, new float[] {1f, 2f, 3f}, null, new float[] {4f, 5f, 6f});
    }

    /// Set through `vector`, every vector takes its length in element values, a null one
    /// included; those of a null vector are not written.
    @Test
    void columnsRoundTripLaidOutDensely() throws IOException {
        InMemoryOutputFile out = OutputFile.inMemory();
        try (ParquetFileWriter writer = ParquetFileWriter.create(out, EMBEDDINGS)) {
            writer.columnWriter().writeBatch(batch -> batch
                    .ints("id", new int[] { 0, 1, 2 })
                    .vector("embedding", Validity.ofNulls(new boolean[] { false, true, false }))
                    .floats("embedding.list.element", new float[] { 1f, 2f, 3f, 0f, 0f, 0f, 4f, 5f, 6f }));
            writer.columnWriter().writeBatch(batch -> batch
                    .ints("id", new int[] { 3 })
                    .vector("embedding")
                    .floats("embedding.list.element", new float[] { 7f, 8f, 9f }));
        }
        assertEmbeddings(out, new float[] {1f, 2f, 3f}, null, new float[] {4f, 5f, 6f}, new float[] {7f, 8f, 9f});
    }

    /// A vector in a list takes the list's offsets for the list and none for itself.
    @Test
    void vectorsInAListRoundTripLaidOutDensely() throws IOException {
        InMemoryOutputFile out = OutputFile.inMemory();
        try (ParquetFileWriter writer = ParquetFileWriter.create(out, VECTOR_LISTS)) {
            writer.columnWriter().writeBatch(batch -> batch
                    .list("pairs", new int[] { 0, 3, 3, 3 }, Validity.ofNulls(new boolean[] { false, false, true }))
                    .vector("pairs.list.element", Validity.ofNulls(new boolean[] { false, true, false }))
                    .ints("pairs.list.element.list.element", new int[] { 1, 2, 0, 0, 3, 4 }));
        }
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(out.buffer()));
             RowReader rows = reader.rowReader()) {
            List<String> values = new ArrayList<>();
            while (rows.hasNext()) {
                rows.next();
                values.add(String.valueOf(rows.getList("pairs")));
            }
            assertThat(values).containsExactly("[[1, 2], null, [3, 4]]", "[]", "null");
        }
    }

    /// The values beneath a null struct are not written, a dense vector's included.
    @Test
    void aDenseVectorUnderANullStructIsNotWritten() throws IOException {
        FileSchema schema = FileSchema.builder("schema")
                .struct("s", RepetitionType.OPTIONAL, s -> s
                        .finiteVector("v", RepetitionType.REQUIRED, 2,
                                element -> element.primitive(PhysicalType.INT32)))
                .build();
        InMemoryOutputFile out = OutputFile.inMemory();
        try (ParquetFileWriter writer = ParquetFileWriter.create(out, schema)) {
            writer.columnWriter().writeBatch(batch -> batch
                    .struct("s", Validity.ofNulls(new boolean[] { false, true, false }))
                    .vector("s.v")
                    .ints("s.v.list.element", new int[] { 1, 2, 9, 9, 3, 4 }));
        }
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(out.buffer()));
             RowReader rows = reader.rowReader()) {
            List<String> values = new ArrayList<>();
            while (rows.hasNext()) {
                rows.next();
                values.add(rows.isNull("s") ? null : Arrays.toString(rows.getStruct("s").getList("v").ints().toArray()));
            }
            assertThat(values).containsExactly("[1, 2]", null, "[3, 4]");
        }
    }

    @Test
    void theColumnarWriterRejectsAMisusedDenseVector() throws IOException {
        assertBatchFails(batch -> batch
                        .ints("id", new int[] { 0, 1 })
                        .vector("embedding")
                        .floats("embedding.list.element", new float[] { 1f, 2f, 3f, 4f, 5f }),
                "FINITE_VECTOR group embedding has 5 element values, not a multiple of its length 3");
        assertBatchFails(batch -> batch
                        .ints("id", new int[] { 0, 1, 2 })
                        .vector("embedding")
                        .floats("embedding.list.element", new float[] { 1f, 2f, 3f, 4f, 5f, 6f }),
                "Column embedding.list.element implies 2 records but the batch has 3");
        assertBatchFails(batch -> batch.vector("id"), "Path id does not name a FINITE_VECTOR group");
        assertBatchFails(batch -> batch.vector("embedding.list.element"),
                "Path embedding.list.element does not name a FINITE_VECTOR group");
        assertBatchFails(batch -> batch.vector("missing"), "No vector at path missing");
        assertBatchFails(batch -> batch.vector("embedding").vector("embedding"),
                "Vector embedding is already set in this batch");
        assertBatchFails(batch -> batch.list("embedding", new int[] { 0 }).vector("embedding"),
                "Vector embedding is already set in this batch");
        assertBatchFails(batch -> batch.vector("embedding").list("embedding", new int[] { 0 }),
                "List embedding is already set in this batch");
        try (ParquetFileWriter writer = ParquetFileWriter.create(OutputFile.inMemory(), EMBEDDINGS)) {
            assertThatThrownBy(() -> writer.columnWriter().writeBatch(batch -> batch.vector("embedding", null)))
                    .isInstanceOf(NullPointerException.class)
                    .hasMessage("nulls must not be null for vector embedding; use the one-argument vector(...) "
                            + "for an all-present vector");
        }
        FileSchema required = FileSchema.builder("schema")
                .finiteVector("v", RepetitionType.REQUIRED, 2, element -> element.primitive(PhysicalType.INT32))
                .build();
        try (ParquetFileWriter writer = ParquetFileWriter.create(OutputFile.inMemory(), required)) {
            assertThatThrownBy(() -> writer.columnWriter().writeBatch(batch -> batch
                    .vector("v", Validity.ofNulls(new boolean[] { true }))))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage("Vector v is REQUIRED; nulls are only valid for an OPTIONAL vector");
        }
    }

    /// The values a null vector takes are not written but checked like the others.
    @Test
    void aNullDenseVectorsValuesAreChecked() throws IOException {
        assertBatchFails(batch -> batch
                        .ints("id", new int[] { 0, 1 })
                        .vector("embedding", Validity.ofNulls(new boolean[] { false, true }))
                        .floats("embedding.list.element", new float[] { 1f, 2f, 3f, Float.NaN, 0f, 0f }),
                "Column 1 (element) has value NaN at row 3, which is not finite as the element "
                        + "of a FINITE_VECTOR must be");
    }

    @Test
    void theColumnarWriterRejectsAVectorOfAnotherLength() throws IOException {
        assertBatchFails(batch -> batch
                        .ints("id", new int[] { 0, 1, 2 })
                        .list("embedding", new int[] { 0, 3, 5, 8 })
                        .floats("embedding.list.element", new float[] { 1f, 2f, 3f, 4f, 5f, 6f, 7f, 8f }),
                "FINITE_VECTOR group embedding holds 2 elements at index 1; every non-null vector holds exactly 3");
        // A present vector without entries is empty, not null
        assertBatchFails(batch -> batch
                        .ints("id", new int[] { 0, 1 })
                        .list("embedding", new int[] { 0, 3, 3 })
                        .floats("embedding.list.element", new float[] { 1f, 2f, 3f }),
                "FINITE_VECTOR group embedding holds 0 elements at index 1; every non-null vector holds exactly 3");
    }

    /// An instance with no entries under a null struct is no vector at all, so it is not checked.
    @Test
    void anInstanceUnderANullStructIsNotAVector() throws IOException {
        FileSchema schema = FileSchema.builder("schema")
                .struct("s", RepetitionType.OPTIONAL, s -> s
                        .finiteVector("v", RepetitionType.REQUIRED, 2,
                                element -> element.primitive(PhysicalType.INT32)))
                .build();
        InMemoryOutputFile out = OutputFile.inMemory();
        try (ParquetFileWriter writer = ParquetFileWriter.create(out, schema)) {
            writer.columnWriter().writeBatch(batch -> batch
                    .struct("s", Validity.ofNulls(new boolean[] { false, true, false }))
                    .list("s.v", new int[] { 0, 2, 2, 4 })
                    .ints("s.v.list.element", new int[] { 1, 2, 3, 4 }));
        }
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(out.buffer()));
             RowReader rows = reader.rowReader()) {
            List<Object> values = new ArrayList<>();
            while (rows.hasNext()) {
                rows.next();
                values.add(rows.isNull("s") ? null : rows.getStruct("s").getList("v").ints().toArray().length);
            }
            assertThat(values).containsExactly(2, null, 2);
        }
    }

    @Test
    void theColumnarWriterRejectsAnElementThatIsNotFinite() throws IOException {
        assertBatchFails(batch -> batch
                        .ints("id", new int[] { 0 })
                        .list("embedding", new int[] { 0, 3 })
                        .floats("embedding.list.element", new float[] { 1f, Float.POSITIVE_INFINITY, 3f }),
                "Column 1 (element) has value Infinity at row 1, which is not finite as the element "
                        + "of a FINITE_VECTOR must be");
    }

    @Test
    void theColumnarWriterRejectsDoubleAndFloat16ElementsThatAreNotFinite() throws IOException {
        FileSchema schema = FileSchema.builder("schema")
                .finiteVector("d", RepetitionType.REQUIRED, 2, element -> element.primitive(PhysicalType.DOUBLE))
                .finiteVector("h", RepetitionType.REQUIRED, 2,
                        element -> element.primitive(LogicalType.float16()))
                .build();
        try (ParquetFileWriter writer = ParquetFileWriter.create(OutputFile.inMemory(), schema)) {
            assertThatThrownBy(() -> writer.columnWriter().writeBatch(batch -> batch
                    .list("d", new int[] { 0, 2 })
                    .doubles("d.list.element", new double[] { 0, Double.NaN })))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage("Column 0 (element) has value NaN at row 1, which is not finite as the element "
                            + "of a FINITE_VECTOR must be");
        }
        try (ParquetFileWriter writer = ParquetFileWriter.create(OutputFile.inMemory(), schema)) {
            // 0xFC00, the half-precision negative infinity
            assertThatThrownBy(() -> writer.columnWriter().writeBatch(batch -> batch
                    .list("h", new int[] { 0, 2 })
                    .fixed("h.list.element", new byte[][] { { 0x00, 0x3C }, { 0x00, (byte) 0xFC } })))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage("Column 1 (element) has value -Infinity at row 1, which is not finite as the element "
                            + "of a FINITE_VECTOR must be");
        }
    }

    @Test
    void aSchemaReadFromAFileIsWrittenBack() throws IOException {
        InMemoryOutputFile first = OutputFile.inMemory();
        try (ParquetFileWriter writer = ParquetFileWriter.create(first, EMBEDDINGS)) {
            writer.rowWriter().writeRow(row -> row.setInt("id", 0)
                    .setList("embedding", v -> v.addFloat(1f).addFloat(2f).addFloat(3f)));
        }
        FileSchema read;
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(first.buffer()))) {
            read = reader.getFileSchema();
        }
        assertThat(((SchemaNode.GroupNode) read.getField("embedding")).logicalType())
                .isEqualTo(LogicalType.finiteVector(3));
        assertThat(SchemaElements.fromSchema(read)).isEqualTo(SchemaElements.fromSchema(EMBEDDINGS));
    }

    private static SchemaElement vectorGroup(String name, RepetitionType repetition, int length, Integer fieldId) {
        return new SchemaElement(name, null, null, repetition, 1, ConvertedType.LIST, null, null, fieldId,
                LogicalType.finiteVector(length));
    }

    private static SchemaElement repeatedList() {
        return new SchemaElement("list", null, null, RepetitionType.REPEATED, 1, null, null, null, null, null);
    }

    private static PqList vectorOf(float... values) throws IOException {
        InMemoryOutputFile out = OutputFile.inMemory();
        FileSchema schema = FileSchema.builder("schema")
                .list("v", RepetitionType.REQUIRED, element -> element.primitive(PhysicalType.FLOAT,
                        RepetitionType.REQUIRED))
                .build();
        try (ParquetFileWriter writer = ParquetFileWriter.create(out, schema)) {
            writer.rowWriter().writeRow(row -> row.setList("v", v -> {
                for (float value : values) {
                    v.addFloat(value);
                }
            }));
        }
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(out.buffer()));
             RowReader rows = reader.rowReader()) {
            rows.next();
            return rows.getList("v");
        }
    }

    private static void assertEmbeddings(InMemoryOutputFile out, float[]... expected) throws IOException {
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(out.buffer()));
             RowReader rows = reader.rowReader()) {
            List<float[]> actual = new ArrayList<>();
            while (rows.hasNext()) {
                rows.next();
                actual.add(rows.isNull("embedding") ? null : rows.getList("embedding").floats().toArray());
            }
            assertThat(actual).containsExactly(expected);
        }
    }

    private static void assertBatchFails(Consumer<ColumnBatch> filler, String message) throws IOException {
        try (ParquetFileWriter writer = ParquetFileWriter.create(OutputFile.inMemory(), EMBEDDINGS)) {
            assertThatThrownBy(() -> writer.columnWriter().writeBatch(filler))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage(message);
        }
    }
}
