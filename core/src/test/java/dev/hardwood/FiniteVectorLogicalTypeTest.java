/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import dev.hardwood.internal.schema.UnreadableAnnotations;
import dev.hardwood.metadata.ConvertedType;
import dev.hardwood.metadata.LogicalType;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.metadata.SchemaElement;
import dev.hardwood.reader.ColumnReader;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.reader.ParquetReadException;
import dev.hardwood.reader.ReaderConfig;
import dev.hardwood.reader.RowReader;
import dev.hardwood.reader.SchemaIncompatibleException;
import dev.hardwood.row.PqList;
import dev.hardwood.row.PqMap;
import dev.hardwood.schema.ColumnProjection;
import dev.hardwood.schema.FileSchema;
import dev.hardwood.schema.SchemaNode;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/// Reading the `FINITE_VECTOR` logical type (parquet-format GH-430): a `LIST` group of a declared
/// length, whose every non-null vector the reader checks against that length.
class FiniteVectorLogicalTypeTest {

    private static final Path RESOURCES = Path.of("src/test/resources");

    @Test
    void theSchemaCarriesTheDeclaredLength() throws IOException {
        try (ParquetFileReader reader = open("finite_vector.parquet")) {
            FileSchema schema = reader.getFileSchema();
            SchemaNode.GroupNode embedding = (SchemaNode.GroupNode) schema.getField("embedding");
            assertThat(embedding.logicalType()).isEqualTo(LogicalType.finiteVector(3));
            assertThat(embedding.isList()).isTrue();
            assertThat(embedding.getListElement().name()).isEqualTo("element");

            SchemaNode.GroupNode pairs = (SchemaNode.GroupNode) schema.getField("pairs");
            SchemaNode.GroupNode pair = (SchemaNode.GroupNode) pairs.getListElement();
            assertThat(pair.logicalType()).isEqualTo(LogicalType.finiteVector(2));

            assertThat(schema.toString()).contains("optional group embedding (FINITE_VECTOR(3)) {");
        }
    }

    @Test
    void vectorsReadAsLists() throws IOException {
        try (ParquetFileReader reader = open("finite_vector.parquet");
             RowReader rows = reader.buildRowReader().build()) {
            int row = 0;
            while (rows.hasNext()) {
                rows.next();
                if (row % 5 == 3) {
                    assertThat(rows.isNull("embedding")).isTrue();
                }
                else {
                    assertThat(rows.getList("embedding").floats().toArray())
                            .containsExactly((float) row, row + 0.5f, row + 0.25f);
                }
                assertThat(rows.getList("counts").longs().toArray()).containsExactly(row, -row);
                assertPairs(rows, row);
                row++;
            }
            assertThat(row).isEqualTo(20);
        }
    }

    private static void assertPairs(RowReader rows, int row) {
        if (row % 7 == 2) {
            assertThat(rows.isNull("pairs")).isTrue();
            return;
        }
        List<List<Double>> actual = new ArrayList<>();
        for (PqList pair : rows.getList("pairs").lists()) {
            actual.add(pair == null ? null : Arrays.stream(pair.doubles().toArray()).boxed().toList());
        }
        List<List<Double>> expected = switch (row % 7) {
            case 4 -> List.of();
            case 5 -> Arrays.asList(null, List.of(1.0, 2.0));
            default -> List.of(List.of((double) row, 1.0), List.of(2.0, (double) row));
        };
        assertThat(actual).isEqualTo(expected);
    }

    @Test
    void vectorsAsMapValuesRead() throws IOException {
        try (ParquetFileReader reader = open("finite_vector_map_value.parquet");
             RowReader rows = reader.buildRowReader().build()) {
            SchemaNode.GroupNode vectors = (SchemaNode.GroupNode) reader.getFileSchema().getField("vectors");
            assertThat(((SchemaNode.GroupNode) vectors.getMapValue()).logicalType())
                    .isEqualTo(LogicalType.finiteVector(2));
            List<Map<String, float[]>> actual = new ArrayList<>();
            while (rows.hasNext()) {
                rows.next();
                if (rows.isNull("vectors")) {
                    actual.add(null);
                    continue;
                }
                Map<String, float[]> entries = new LinkedHashMap<>();
                for (PqMap.Entry entry : rows.getMap("vectors").getEntries()) {
                    entries.put(entry.getStringKey(), entry.isValueNull() ? null : entry.getListValue().floats().toArray());
                }
                actual.add(entries);
            }
            assertThat(actual).hasSize(3);
            assertThat(actual.get(0)).containsOnlyKeys("x", "y");
            assertThat(actual.get(0).get("x")).containsExactly(1.0f, 2.0f);
            assertThat(actual.get(0).get("y")).isNull();
            assertThat(actual.get(1)).isEmpty();
            assertThat(actual.get(2)).isNull();
        }
    }

    @Test
    void vectorsReadThroughTheColumnReader() throws IOException {
        try (ParquetFileReader reader = open("finite_vector.parquet");
             ColumnReader column = reader.columnReader("counts.list.element")) {
            assertThat(column.nextBatch()).isTrue();
            assertThat(column.getRecordCount()).isEqualTo(20);
            int[] offsets = column.getLayerOffsets(0);
            for (int r = 0; r < 20; r++) {
                assertThat(offsets[r + 1] - offsets[r]).isEqualTo(2);
            }
        }
    }

    @Test
    void vectorsSpanningPagesRead() throws IOException {
        try (ParquetFileReader reader = open("finite_vector_spanning_pages.parquet");
             RowReader rows = reader.buildRowReader().build()) {
            int row = 0;
            while (rows.hasNext()) {
                rows.next();
                if (row % 6 == 1) {
                    assertThat(rows.isNull("vector")).isTrue();
                }
                else {
                    float first = row * 5;
                    assertThat(rows.getList("vector").floats().toArray())
                            .containsExactly(first, first + 1, first + 2, first + 3, first + 4);
                }
                row++;
            }
            assertThat(row).isEqualTo(24);
        }
    }

    @Test
    void aVectorOfAnotherLengthIsAReadFailure() {
        assertReadFails("finite_vector_wrong_length.parquet", ReaderConfig.defaults(),
                "[finite_vector_wrong_length.parquet: row group 0, column 'vector.list.element', page 0] "
                        + "A FINITE_VECTOR(3) value holds 2 elements; every non-null vector holds exactly 3");
    }

    @Test
    void anEmptyVectorIsAReadFailure() {
        assertReadFails("finite_vector_empty.parquet", ReaderConfig.defaults(),
                "[finite_vector_empty.parquet: row group 0, column 'vector.list.element', page 0] "
                        + "A FINITE_VECTOR(2) value holds 0 elements; every non-null vector holds exactly 2");
    }

    @Test
    void aVectorSpanningPagesOfAnotherLengthIsAReadFailure() {
        // The vector of row 3 starts at level position 15, on the sixth page of three positions
        assertReadFails("finite_vector_spanning_pages_wrong_length.parquet", ReaderConfig.defaults(),
                "[finite_vector_spanning_pages_wrong_length.parquet: row group 0, column 'vector.list.element', "
                        + "page 5] A FINITE_VECTOR(5) value holds 6 elements; every non-null vector holds exactly 5");
    }

    /// A vector as a list element starts at repetition level 1, inside its record.
    @Test
    void aVectorInAListOfAnotherLengthIsAReadFailure() {
        assertReadFails("finite_vector_nested_wrong_length.parquet", ReaderConfig.defaults(),
                "[finite_vector_nested_wrong_length.parquet: row group 0, column 'pairs.list.element.list.element', "
                        + "page 0] A FINITE_VECTOR(2) value holds 3 elements; every non-null vector holds exactly 2");
    }

    /// An empty vector as a list element is one level below the element, under a present entry.
    @Test
    void anEmptyVectorInAListIsAReadFailure() {
        assertReadFails("finite_vector_nested_empty.parquet", ReaderConfig.defaults(),
                "[finite_vector_nested_empty.parquet: row group 0, column 'pairs.list.element.list.element', "
                        + "page 0] A FINITE_VECTOR(2) value holds 0 elements; every non-null vector holds exactly 2");
    }

    /// The null struct of the second row is no vector; the vector of the third is one element short.
    @Test
    void aVectorInAStructOfAnotherLengthIsAReadFailure() {
        assertReadFails("finite_vector_in_struct_wrong_length.parquet", ReaderConfig.defaults(),
                "[finite_vector_in_struct_wrong_length.parquet: row group 0, column 's.v.list.element', page 0] "
                        + "A FINITE_VECTOR(2) value holds 1 elements; every non-null vector holds exactly 2");
    }

    /// The `ColumnReader` builds a batch's levels in scratch, without definition levels where
    /// every value is present, as every value of this fixture is.
    @Test
    void theColumnReaderChecksTheLength() {
        ReaderConfig config = ReaderConfig.builder().option("hardwood.fixed-list-fast-path", "false").build();
        assertThatThrownBy(() -> {
            try (HardwoodContext context = HardwoodContext.create();
                 ParquetFileReader reader = ParquetFileReader.open(
                         InputFile.of(RESOURCES.resolve("finite_vector_uniform_wrong_length.parquet")), context, config);
                 ColumnReader column = reader.columnReader("vector.list.element")) {
                while (column.nextBatch()) {
                    column.getRecordCount();
                }
            }
        })
                .isInstanceOf(ParquetReadException.class)
                .hasMessage("[finite_vector_uniform_wrong_length.parquet: row group 0, column 'vector.list.element', "
                        + "page 0] A FINITE_VECTOR(3) value holds 2 elements; every non-null vector holds exactly 3");
    }

    /// Every vector of the fixture holds two elements, the shape the fixed-size-list fast path
    /// reads without decoding its levels; the length is checked on that path as on the other.
    @ParameterizedTest
    @ValueSource(booleans = { true, false })
    void uniformVectorsOfAnotherLengthAreAReadFailure(boolean fastPath) {
        ReaderConfig config = ReaderConfig.builder()
                .option("hardwood.fixed-list-fast-path", Boolean.toString(fastPath))
                .build();
        assertReadFails("finite_vector_uniform_wrong_length.parquet", config,
                "[finite_vector_uniform_wrong_length.parquet: row group 0, column 'vector.list.element', page 0] "
                        + "A FINITE_VECTOR(3) value holds 2 elements; every non-null vector holds exactly 3");
    }

    /// The read checks every file's vectors against the length the first file declares, so a
    /// file declaring none, the same data as plain lists, is refused rather than checked against
    /// a length it does not declare.
    @Test
    void filesDeclaringDifferentLengthsAreIncompatible() {
        assertThatThrownBy(() -> {
            try (ParquetFileReader reader = ParquetFileReader.openAll(List.of(
                    InputFile.of(RESOURCES.resolve("finite_vector.parquet")),
                    InputFile.of(RESOURCES.resolve("finite_vector_as_list.parquet"))));
                 RowReader rows = reader.buildRowReader().projection(ColumnProjection.columns("embedding")).build()) {
                while (rows.hasNext()) {
                    rows.next();
                }
            }
        })
                .isInstanceOf(SchemaIncompatibleException.class)
                .hasMessage("[finite_vector_as_list.parquet] Column 'embedding.list.element' has incompatible "
                        + "FINITE_VECTOR length: expected 3 but found none");
    }

    @Test
    void theSchemaOfAValidVectorBuilds() {
        FileSchema schema = FileSchema.fromSchemaElements(vector(RepetitionType.OPTIONAL, "list",
                RepetitionType.REQUIRED, PhysicalType.FIXED_LEN_BYTE_ARRAY, 2, LogicalType.float16()));
        assertThat(((SchemaNode.GroupNode) schema.getField("v")).logicalType()).isEqualTo(LogicalType.finiteVector(4));
    }

    /// A `FINITE_VECTOR` always has the three-level structure, so a repeated group named as a
    /// legacy two-level list's is still the wrapper of the element.
    @Test
    void theElementIsBelowARepeatedGroupOfAnyName() {
        FileSchema schema = FileSchema.fromSchemaElements(vector(RepetitionType.OPTIONAL, "array",
                RepetitionType.REQUIRED, PhysicalType.FLOAT, null, null));
        assertThat(((SchemaNode.GroupNode) schema.getField("v")).getListElement().name()).isEqualTo("element");
    }

    /// A footer's `FINITE_VECTOR` group of a structure or element type the format does not define
    /// reads without its annotation, as the list it is in structure; the file's other columns,
    /// a valid vector among them, read as declared.
    @Test
    void aVectorTheFormatDoesNotDefineReadsAsAList() throws IOException {
        try (ParquetFileReader reader = open("finite_vector_malformed.parquet");
             RowReader rows = reader.buildRowReader().build()) {
            FileSchema schema = reader.getFileSchema();
            // The footer gives `unlisted` no LIST converted type, which the dropped annotation adds
            for (String name : List.of("optional_element", "strings", "structs", "halves", "wide_ints", "unlisted")) {
                SchemaNode.GroupNode group = (SchemaNode.GroupNode) schema.getField(name);
                assertThat(group.logicalType()).as(name).isNull();
                assertThat(group.convertedType()).as(name).isEqualTo(ConvertedType.LIST);
                assertThat(group.isList()).as(name).isTrue();
            }
            // A group whose only child is not repeated reads as the struct it is
            SchemaNode.GroupNode pair = (SchemaNode.GroupNode) schema.getField("pair");
            assertThat(pair.logicalType()).isNull();
            assertThat(pair.convertedType()).isNull();
            assertThat(pair.isStruct()).isTrue();
            // The element of `halves` reads as the three bytes it is, its FLOAT16 dropped with the vector
            assertThat(schema.getColumn("halves.list.element").logicalType()).isNull();
            // So does `wide_ints`: the vector is judged with its element's INT(64) still on, and is
            // dropped although the INT32 left once that is dropped is an element the format admits
            assertThat(schema.getColumn("wide_ints.list.element").logicalType()).isNull();
            assertThat(((SchemaNode.GroupNode) schema.getField("embedding")).logicalType())
                    .isEqualTo(LogicalType.finiteVector(2));

            List<List<Object>> optionalElements = new ArrayList<>();
            List<List<String>> strings = new ArrayList<>();
            List<List<Float>> structs = new ArrayList<>();
            List<List<String>> halves = new ArrayList<>();
            List<List<Integer>> wideInts = new ArrayList<>();
            List<List<Object>> unlisted = new ArrayList<>();
            List<List<Float>> pairs = new ArrayList<>();
            List<float[]> embeddings = new ArrayList<>();
            while (rows.hasNext()) {
                rows.next();
                optionalElements.add(rows.isNull("optional_element") ? null : rows.getList("optional_element").values());
                strings.add(rows.isNull("strings") ? null : rows.getList("strings").strings());
                structs.add(rows.isNull("structs") ? null
                        : rows.getList("structs").structs().stream().map(x -> x.getFloat("x")).toList());
                halves.add(rows.isNull("halves") ? null
                        : rows.getList("halves").binaries().stream().map(String::new).toList());
                wideInts.add(Arrays.stream(rows.getList("wide_ints").ints().toArray()).boxed().toList());
                unlisted.add(rows.isNull("unlisted") ? null : rows.getList("unlisted").values());
                pairs.add(rows.isNull("pair") ? null
                        : List.of(rows.getStruct("pair").getFloat("a"), rows.getStruct("pair").getFloat("b")));
                embeddings.add(rows.getList("embedding").floats().toArray());
            }
            assertThat(optionalElements).isEqualTo(Arrays.asList(Arrays.asList(1.0f, null), null, List.of(2.0f, 3.0f)));
            assertThat(strings).isEqualTo(Arrays.asList(List.of("a", "b"), List.of("c", "d"), null));
            assertThat(structs).isEqualTo(Arrays.asList(List.of(1f, 2f), null, List.of(3f, 4f)));
            assertThat(halves).isEqualTo(Arrays.asList(List.of("abc", "def"), List.of("ghi", "jkl"), null));
            assertThat(wideInts).isEqualTo(List.of(List.of(1, 2), List.of(3, 4), List.of(5, 6)));
            assertThat(unlisted).isEqualTo(Arrays.asList(Arrays.asList(1f, null), null, List.of(3f, 4f)));
            assertThat(pairs).isEqualTo(Arrays.asList(List.of(1f, 2f), null, List.of(3f, 4f)));
            assertThat(embeddings).containsExactly(new float[] {1f, 2f}, new float[] {3f, 4f}, new float[] {5f, 6f});
        }
    }

    @Test
    void aRepeatedVectorGroupIsRefused() {
        assertSchemaRefused(vector(RepetitionType.REPEATED, "list", RepetitionType.REQUIRED, PhysicalType.FLOAT,
                null, null), "FINITE_VECTOR(4) annotates a repeated group, not a required or optional one");
    }

    @Test
    void anOptionalElementIsRefused() {
        assertSchemaRefused(vector(RepetitionType.OPTIONAL, "list", RepetitionType.OPTIONAL, PhysicalType.FLOAT,
                null, null), "FINITE_VECTOR(4) annotates a group whose element is OPTIONAL, not REQUIRED");
    }

    @Test
    void anElementOfAnotherTypeIsRefused() {
        String allowed = ", not BOOLEAN, FLOAT or DOUBLE, INT32 or INT64 unannotated or annotated INT or DECIMAL, "
                + "or FIXED_LEN_BYTE_ARRAY annotated FLOAT16 or DECIMAL";
        assertSchemaRefused(vector(RepetitionType.OPTIONAL, "list", RepetitionType.REQUIRED, PhysicalType.BYTE_ARRAY,
                null, LogicalType.string()), "FINITE_VECTOR(4) annotates a group whose element is BYTE_ARRAY (STRING)"
                + allowed);
        assertSchemaRefused(vector(RepetitionType.OPTIONAL, "list", RepetitionType.REQUIRED, PhysicalType.INT32,
                null, LogicalType.date()), "FINITE_VECTOR(4) annotates a group whose element is INT32 (DATE)" + allowed);
        assertSchemaRefused(vector(RepetitionType.OPTIONAL, "list", RepetitionType.REQUIRED,
                PhysicalType.FIXED_LEN_BYTE_ARRAY, 16, null),
                "FINITE_VECTOR(4) annotates a group whose element is FIXED_LEN_BYTE_ARRAY" + allowed);
    }

    /// A footer drops the element's annotation, which leaves an element the format does not
    /// admit, so the group is refused with it.
    @Test
    void anElementThatCannotCarryItsAnnotationIsRefused() {
        assertThat(UnreadableAnnotations.fault(vector(RepetitionType.OPTIONAL, "list", RepetitionType.REQUIRED,
                PhysicalType.FIXED_LEN_BYTE_ARRAY, 3, LogicalType.float16()), 1))
                .isEqualTo("FINITE_VECTOR(4) annotates a group whose element cannot carry its annotation ("
                        + UnreadableAnnotations.fault(List.of(new SchemaElement("element",
                                PhysicalType.FIXED_LEN_BYTE_ARRAY, 3, RepetitionType.REQUIRED, null, null, null, null,
                                null, LogicalType.float16())), 0)
                        + ")");
    }

    @Test
    void anotherStructureIsRefused() {
        LogicalType annotation = LogicalType.finiteVector(4);
        String message = "FINITE_VECTOR(4) annotates a group that does not hold one repeated group of one primitive "
                + "element";
        // A two-level list: the repeated field is the element
        assertSchemaRefused(List.of(
                root(),
                new SchemaElement("v", null, null, RepetitionType.OPTIONAL, 1, ConvertedType.LIST, null, null,
                        null, annotation),
                new SchemaElement("element", PhysicalType.FLOAT, null, RepetitionType.REPEATED, null, null, null,
                        null, null, null)), message);
        // A list of structs
        assertSchemaRefused(List.of(
                root(),
                new SchemaElement("v", null, null, RepetitionType.OPTIONAL, 1, ConvertedType.LIST, null, null,
                        null, annotation),
                new SchemaElement("list", null, null, RepetitionType.REPEATED, 1, null, null, null, null, null),
                new SchemaElement("element", null, null, RepetitionType.REQUIRED, 1, null, null, null, null, null),
                new SchemaElement("x", PhysicalType.FLOAT, null, RepetitionType.REQUIRED, null, null, null,
                        null, null, null)), message);
    }

    private static List<SchemaElement> vector(RepetitionType vectorRepetition, String repeatedName,
                                              RepetitionType elementRepetition, PhysicalType elementType,
                                              Integer typeLength, LogicalType elementAnnotation) {
        return List.of(
                root(),
                new SchemaElement("v", null, null, vectorRepetition, 1, ConvertedType.LIST, null, null, null,
                        LogicalType.finiteVector(4)),
                new SchemaElement(repeatedName, null, null, RepetitionType.REPEATED, 1, null, null, null, null, null),
                new SchemaElement("element", elementType, typeLength, elementRepetition, null, null, null, null, null,
                        elementAnnotation));
    }

    private static SchemaElement root() {
        return new SchemaElement("schema", null, null, null, 1, null, null, null, null, null);
    }

    private static void assertSchemaRefused(List<SchemaElement> elements, String fault) {
        assertThatThrownBy(() -> FileSchema.fromSchemaElements(elements))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Schema element 'v': " + fault + "; a schema carries no annotation its field cannot carry");
    }

    private static void assertReadFails(String file, ReaderConfig config, String message) {
        assertThatThrownBy(() -> readAll(file, config))
                .isInstanceOf(ParquetReadException.class)
                .hasMessage(message);
    }

    private static void readAll(String file, ReaderConfig config) throws IOException {
        try (HardwoodContext context = HardwoodContext.create();
             ParquetFileReader reader = ParquetFileReader.open(InputFile.of(RESOURCES.resolve(file)), context, config);
             RowReader rows = reader.buildRowReader().build()) {
            while (rows.hasNext()) {
                rows.next();
            }
        }
    }

    private static ParquetFileReader open(String file) throws IOException {
        return ParquetFileReader.open(InputFile.of(RESOURCES.resolve(file)));
    }
}
