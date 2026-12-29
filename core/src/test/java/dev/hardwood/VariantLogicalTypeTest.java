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
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import dev.hardwood.internal.thrift.FooterRewriter;
import dev.hardwood.metadata.FileMetaData;
import dev.hardwood.metadata.LogicalType;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.metadata.SchemaElement;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.reader.ParquetReadException;
import dev.hardwood.reader.RowReader;
import dev.hardwood.row.PqVariant;
import dev.hardwood.row.PqVariantArray;
import dev.hardwood.row.PqVariantObject;
import dev.hardwood.row.VariantType;
import dev.hardwood.schema.FileSchema;
import dev.hardwood.schema.SchemaNode;
import dev.hardwood.writer.ParquetFileWriter;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/// End-to-end recognition of the Parquet `VARIANT` logical-type annotation.
/// Reads the generated `variant_test.parquet` fixture and asserts that:
///
/// - the schema reports the `var` group as a Variant (not a plain struct);
/// - [PqVariant] surfaces the canonical `metadata` / `value` bytes for each
///   row and decodes them to the expected payload.
///
/// The fixture is produced by `tools/simple-datagen.py` + `tools/parquet_annotators.py`
/// (PyArrow writes the `{metadata, value}` struct; the post-processor stamps
/// the `VARIANT(1)` annotation on the footer).
class VariantLogicalTypeTest {

    private static final Path FILE = Paths.get("src/test/resources/variant_test.parquet");
    private static final Path FILE_OFFSET_SIZE2 =
            Paths.get("src/test/resources/variant_metadata_offset_size2.parquet");
    private static final Path FILE_BAD_METADATA =
            Paths.get("src/test/resources/variant_negative_dict_size.parquet");
    private static final Path FILE_BAD_METADATA_NESTED =
            Paths.get("src/test/resources/variant_negative_dict_size_nested.parquet");
    private static final Path FILE_NULL_VARIANT = Paths.get("src/test/resources/convert_variant_null_test.parquet");
    private static final Path FILE_SHREDDED_IN_STRUCT =
            Paths.get("src/test/resources/variant_shredded_in_struct_test.parquet");

    @Test
    void schemaReportsVariantLogicalType() throws IOException {
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(FILE))) {
            FileSchema schema = reader.getFileSchema();
            SchemaNode varNode = schema.getField("var");
            assertThat(varNode).isInstanceOf(SchemaNode.GroupNode.class);
            SchemaNode.GroupNode group = (SchemaNode.GroupNode) varNode;
            assertThat(group.isVariant()).isTrue();
            assertThat(group.logicalType()).isInstanceOf(LogicalType.VariantType.class);
            assertThat(((LogicalType.VariantType) group.logicalType()).specVersion()).isEqualTo(1);
        }
    }

    @Test
    void rowReaderSurfacesVariantBytes() throws IOException {
        try (ParquetFileReader fileReader = ParquetFileReader.open(InputFile.of(FILE));
                RowReader rowReader = fileReader.rowReader()) {
            // Row 0: BOOLEAN_TRUE
            rowReader.next();
            PqVariant v0 = rowReader.getVariant("var");
            assertThat(v0).isNotNull();
            assertThat(v0.type()).isEqualTo(VariantType.BOOLEAN_TRUE);
            assertThat(v0.asBoolean()).isTrue();

            // Row 1: BOOLEAN_FALSE
            rowReader.next();
            PqVariant v1 = rowReader.getVariant("var");
            assertThat(v1.type()).isEqualTo(VariantType.BOOLEAN_FALSE);
            assertThat(v1.asBoolean()).isFalse();

            // Row 2: INT32(42)
            rowReader.next();
            PqVariant v2 = rowReader.getVariant("var");
            assertThat(v2.type()).isEqualTo(VariantType.INT32);
            assertThat(v2.asInt()).isEqualTo(42);

            // Row 3: short string "hi"
            rowReader.next();
            PqVariant v3 = rowReader.getVariant("var");
            assertThat(v3.type()).isEqualTo(VariantType.STRING);
            assertThat(v3.asString()).isEqualTo("hi");

            assertThat(rowReader.hasNext()).isFalse();
        }
    }

    @Test
    void emptyOuterShreddedArraysNeitherGainNorTakeElements() throws IOException {
        Path file = Paths.get("src/test/resources/variant_nested_array_test.parquet");
        try (ParquetFileReader fileReader = ParquetFileReader.open(InputFile.of(file));
                RowReader rowReader = fileReader.rowReader()) {
            rowReader.next();
            PqVariantArray first = rowReader.getVariant("var").asArray();
            assertThat(first.size()).isEqualTo(1);
            assertThat(first.get(0).asArray().size()).isEqualTo(2);

            rowReader.next();
            assertThat(rowReader.getVariant("var").asArray().size()).isZero();

            rowReader.next();
            PqVariantArray third = rowReader.getVariant("var").asArray();
            assertThat(third.size()).isEqualTo(1);
            assertThat(third.get(0).asArray().size()).isEqualTo(1);
            assertThat(third.get(0).asArray().get(0).asBoolean()).isTrue();

            rowReader.next();
            assertThat(rowReader.getVariant("var").asArray().size()).isZero();

            rowReader.next();
            PqVariantArray fifth = rowReader.getVariant("var").asArray();
            assertThat(fifth.size()).isEqualTo(1);
            assertThat(fifth.get(0).isNull()).isTrue();
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"deep", "inner", "outer"})
    void nestedArrayDepthAndFraming(String column) throws IOException {
        Path file = Paths.get("src/test/resources/variant_nested_array_boundaries.parquet");
        // Each column gets a fresh reassembler: growth for one case must not
        // hide a missing reservation in another.
        try (ParquetFileReader fileReader = ParquetFileReader.open(InputFile.of(file));
                RowReader rowReader = fileReader.rowReader()) {
            List<?> first = column.equals("deep")
                    ? List.of(List.of(List.of(true), List.of(true))) : List.of(List.of(true, true));
            List<?> last = switch (column) {
                case "deep" -> List.of(List.of(List.of(true), List.of(false), List.of(true), List.of(false), List.of(true)));
                case "inner" -> List.of(Collections.nCopies(200, true));
                default -> Collections.nCopies(64, List.of());
            };
            for (List<?> expected : List.of(first, List.of(), last)) {
                rowReader.next();
                assertThat(arrayContents(rowReader.getVariant(column))).isEqualTo(expected);
            }
            assertThat(rowReader.hasNext()).isFalse();
        }
    }

    @Test
    void nestedArrayObjectPresenceUsesItsOwnLeaf() throws IOException {
        Path file = Paths.get("src/test/resources/variant_nested_array_boundaries.parquet");
        try (ParquetFileReader fileReader = ParquetFileReader.open(InputFile.of(file));
                RowReader rowReader = fileReader.rowReader()) {
            rowReader.next();
            PqVariantObject first = rowReader.getVariant("objects").asArray().get(0).asObject();
            assertThat(first.getArray("a").size()).isEqualTo(2);
            rowReader.next();
            assertThat(rowReader.getVariant("objects").asArray().size()).isZero();
            rowReader.next();
            PqVariantArray last = rowReader.getVariant("objects").asArray();
            assertThat(last.size()).isEqualTo(3);
            assertThat(last.get(0).asObject().getFieldCount()).isZero();
            assertThat(last.get(1).asObject().getArray("a").size()).isZero();
            assertThat(last.get(2).isNull()).isTrue();
        }
    }

    private static Object arrayContents(PqVariant value) {
        if (value.isNull()) {
            return null;
        }
        if (value.type() != VariantType.ARRAY) {
            return value.asBoolean();
        }
        List<Object> result = new ArrayList<>();
        for (PqVariant item : value.asArray()) {
            result.add(arrayContents(item));
        }
        return result;
    }

    /// Reads a real fixture whose Variant metadata dictionary is large enough to
    /// require `offset_size = 2`, then resolves the object's two fields through
    /// the VARIANT row API.
    @Test
    void readsVariantWhoseMetadataUsesOffsetSizeTwo() throws IOException {
        String k0 = "a".repeat(160);
        String k1 = "b".repeat(160);
        try (ParquetFileReader fileReader = ParquetFileReader.open(InputFile.of(FILE_OFFSET_SIZE2));
                RowReader rowReader = fileReader.rowReader()) {
            rowReader.next();
            PqVariant v = rowReader.getVariant("var");
            assertThat(v).isNotNull();
            assertThat(v.type()).isEqualTo(VariantType.OBJECT);

            PqVariantObject obj = v.asObject();
            assertThat(obj.getFieldCount()).isEqualTo(2);
            assertThat(obj.getInt(k0)).isEqualTo(5);
            assertThat(obj.getBoolean(k1)).isTrue();

            assertThat(rowReader.hasNext()).isFalse();
        }
    }

    /// A malformed Variant is the file's fault, so the decode error raised while reading
    /// names the file and the Variant column, like other read-path errors.
    @Test
    void malformedVariantMetadataErrorCarriesFileAndColumn() throws IOException {
        try (ParquetFileReader fileReader = ParquetFileReader.open(InputFile.of(FILE_BAD_METADATA));
                RowReader rowReader = fileReader.rowReader()) {
            rowReader.next();
            assertThatThrownBy(() -> rowReader.getVariant("var"))
                    .isInstanceOf(ParquetReadException.class)
                    .hasMessage("[variant_negative_dict_size.parquet: column 'var'] "
                            + "Variant metadata dictionary_size is not a valid unsigned int: -1");
        }
    }

    /// The same holds for a Variant nested in a struct, a list or a map, which the error
    /// names by its path.
    @Test
    void malformedNestedVariantMetadataErrorCarriesFileAndPath() throws IOException {
        try (ParquetFileReader fileReader = ParquetFileReader.open(InputFile.of(FILE_BAD_METADATA_NESTED));
                RowReader rowReader = fileReader.rowReader()) {
            rowReader.next();
            assertThatThrownBy(() -> rowReader.getStruct("s").getVariant("v"))
                    .isInstanceOf(ParquetReadException.class)
                    .hasMessage("[variant_negative_dict_size_nested.parquet: column 's.v'] "
                            + "Variant metadata dictionary_size is not a valid unsigned int: -1");
            assertThatThrownBy(() -> rowReader.getList("l").variants().get(0))
                    .isInstanceOf(ParquetReadException.class)
                    .hasMessage("[variant_negative_dict_size_nested.parquet: column 'l.list.element'] "
                            + "Variant metadata dictionary_size is not a valid unsigned int: -1");
            assertThatThrownBy(() -> rowReader.getMap("m").getEntries().get(0).getVariantValue())
                    .isInstanceOf(ParquetReadException.class)
                    .hasMessage("[variant_negative_dict_size_nested.parquet: column 'm.key_value.value'] "
                            + "Variant metadata dictionary_size is not a valid unsigned int: -1");
        }
    }

    /// A shredded Variant nested in a struct reassembles like a top-level one: a present
    /// Variant group whose `value` and `typed_value` are both null reads as Variant NULL,
    /// and only a null Variant group reads as SQL NULL.
    @Test
    void shreddedVariantNestedInStructReassembles() throws IOException {
        try (ParquetFileReader fileReader = ParquetFileReader.open(InputFile.of(FILE_SHREDDED_IN_STRUCT));
                RowReader rowReader = fileReader.rowReader()) {
            rowReader.next();
            PqVariant v1 = rowReader.getStruct("s").getVariant("v");
            assertThat(v1.type()).isEqualTo(VariantType.INT32);
            assertThat(v1.asInt()).isEqualTo(7);

            rowReader.next();
            PqVariant v2 = rowReader.getStruct("s").getVariant("v");
            assertThat(v2.type()).isEqualTo(VariantType.BOOLEAN_TRUE);

            rowReader.next();
            PqVariant v3 = rowReader.getStruct("s").getVariant("v");
            assertThat(v3).isNotNull();
            assertThat(v3.type()).isEqualTo(VariantType.NULL);
            assertThat(v3.isNull()).isTrue();

            rowReader.next();
            assertThat(rowReader.getStruct("s").getVariant("v")).isNull();

            assertThat(rowReader.hasNext()).isFalse();
        }
    }

    /// The values of a Variant object may be stored in any order, so its field offsets need not
    /// ascend. A partially shredded object holding such a `value` reads all of its fields.
    @Test
    void partiallyShreddedObjectReadsFieldsStoredOutOfNameOrder() throws IOException {
        // The dictionary ["a", "b", "c"]
        byte[] metadata = { 0x01, 0x03, 0x00, 0x01, 0x02, 0x03, 'a', 'b', 'c' };
        // {"b": 10, "c": 20}, the value of "c" stored first: ids [1, 2], offsets [2, 0, 4]
        byte[] value = { 0x02, 0x02, 0x01, 0x02, 0x02, 0x00, 0x04, 0x0C, 20, 0x0C, 10 };
        FileSchema schema = FileSchema.builder("schema")
                .struct("var", RepetitionType.REQUIRED, var -> var
                        .primitive("metadata", PhysicalType.BYTE_ARRAY, RepetitionType.REQUIRED)
                        .primitive("value", PhysicalType.BYTE_ARRAY, RepetitionType.OPTIONAL)
                        .struct("typed_value", RepetitionType.OPTIONAL, typed -> typed
                                .struct("a", RepetitionType.REQUIRED, a -> a
                                        .primitive("typed_value", PhysicalType.INT64, RepetitionType.OPTIONAL))))
                .build();
        InMemoryOutputFile out = OutputFile.inMemory();
        try (ParquetFileWriter writer = ParquetFileWriter.create(out, schema)) {
            writer.rowWriter().writeRow(row -> row.setStruct("var", var -> var
                    .setBinary("metadata", metadata)
                    .setBinary("value", value)
                    .setStruct("typed_value", typed -> typed
                            .setStruct("a", a -> a.setLong("typed_value", 42L)))));
        }
        ByteBuffer written = out.buffer();
        byte[] file = new byte[written.remaining()];
        written.get(file);

        try (ParquetFileReader reader = ParquetFileReader.open(
                InputFile.of(ByteBuffer.wrap(FooterRewriter.rewrite(file, VariantLogicalTypeTest::annotateVar))));
                RowReader rows = reader.rowReader()) {
            rows.next();
            PqVariantObject object = rows.getVariant("var").asObject();
            assertThat(object.getFieldCount()).isEqualTo(3);
            assertThat(object.getLong("a")).isEqualTo(42L);
            assertThat(object.getInt("b")).isEqualTo(10);
            assertThat(object.getInt("c")).isEqualTo(20);
        }
    }

    /// Annotates the group `var`, which the writer's builder cannot declare a Variant, as one.
    private static FileMetaData annotateVar(FileMetaData metaData) {
        List<SchemaElement> schema = new ArrayList<>();
        for (SchemaElement element : metaData.schema()) {
            schema.add(element.name().equals("var")
                    ? new SchemaElement(element.name(), element.type(), element.typeLength(),
                            element.repetitionType(), element.numChildren(), element.convertedType(),
                            element.scale(), element.precision(), element.fieldId(), LogicalType.variant(1))
                    : element);
        }
        return new FileMetaData(metaData.version(), schema, metaData.numRows(), metaData.rowGroups(),
                metaData.keyValueMetadata(), metaData.createdBy(), metaData.columnOrders());
    }

    /// A top-level Variant no column of which repeats reads its nullness from its layer's
    /// validity, as a struct does, the same for `isNull`, `getVariant`, `getValue` and
    /// `getRawValue`.
    @Test
    void aTopLevelVariantReadsItsNullnessFromItsLayer() throws IOException {
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(FILE_NULL_VARIANT));
                RowReader rows = reader.rowReader()) {
            List<Boolean> nulls = new ArrayList<>();
            List<Object> values = new ArrayList<>();
            List<Object> raw = new ArrayList<>();
            List<PqVariant> variants = new ArrayList<>();
            while (rows.hasNext()) {
                rows.next();
                nulls.add(rows.isNull("var"));
                values.add(rows.getValue("var"));
                raw.add(rows.getRawValue("var"));
                variants.add(rows.getVariant("var"));
            }
            assertThat(nulls).containsExactly(false, true, false);
            assertThat(values.get(1)).isNull();
            assertThat(raw.get(1)).isNull();
            assertThat(variants.get(1)).isNull();
            assertThat(variants.get(0).asInt()).isEqualTo(42);
            assertThat(variants.get(2).isNull()).isTrue();
            assertThat(values.get(0)).isInstanceOf(PqVariant.class);
        }
    }
}
