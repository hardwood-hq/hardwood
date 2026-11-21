/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.schema;

import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import org.junit.jupiter.api.Test;

import dev.hardwood.InMemoryOutputFile;
import dev.hardwood.InputFile;
import dev.hardwood.OutputFile;
import dev.hardwood.internal.metadata.SchemaElements;
import dev.hardwood.internal.schema.BareRepeatedGroups;
import dev.hardwood.metadata.LogicalType;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.metadata.SchemaElement;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.writer.ParquetFileWriter;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/// `SchemaElement.field_id` on the schema model: read from a footer, written back by
/// [SchemaElements#fromSchema(FileSchema)], and declared through [FileSchema.Builder].
class FileSchemaFieldIdTest {

    /// PyArrow writes field ids 1-10 on every declared field of the fixture; the root and the
    /// synthetic `list` and `key_value` groups have none.
    private static final Path FIXTURE = Paths.get("src/test/resources/field_ids_test.parquet");

    /// The fixture's field ids in schema-element order: root, `id`, `name`, `location`, `lat`,
    /// `lon`, `tags`, `list`, `element`, `props`, `key_value`, `key`, `value`.
    private static final List<Integer> FIXTURE_FIELD_IDS =
            Arrays.asList(null, 1, 2, 3, 4, 5, 6, null, 7, 8, null, 9, 10);

    @Test
    void fieldIdsSurviveTheRoundTripThroughTheSchemaModel() throws Exception {
        List<SchemaElement> elements = footerSchema(InputFile.of(FIXTURE));
        assertThat(fieldIds(elements)).isEqualTo(FIXTURE_FIELD_IDS);

        List<SchemaElement> flattened = SchemaElements.fromSchema(FileSchema.fromSchemaElements(elements));

        assertThat(fieldIds(flattened)).isEqualTo(FIXTURE_FIELD_IDS);
    }

    @Test
    void schemaModelExposesTheFieldIds() throws Exception {
        FileSchema schema;
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(FIXTURE))) {
            schema = reader.getFileSchema();
        }

        assertThat(schema.getRootNode().fieldId()).isNull();
        assertThat(schema.getField("id").fieldId()).isEqualTo(1);
        assertThat(schema.getField("location").fieldId()).isEqualTo(3);
        SchemaNode.GroupNode tags = (SchemaNode.GroupNode) schema.getField("tags");
        assertThat(tags.fieldId()).isEqualTo(6);
        assertThat(tags.children().get(0).fieldId()).isNull();
        assertThat(tags.getListElement().fieldId()).isEqualTo(7);
        SchemaNode.GroupNode props = (SchemaNode.GroupNode) schema.getField("props");
        assertThat(props.fieldId()).isEqualTo(8);
        assertThat(props.getMapKey().fieldId()).isEqualTo(9);
        assertThat(props.getMapValue().fieldId()).isEqualTo(10);

        assertThat(schema.getColumns()).extracting(ColumnSchema::fieldId)
                .containsExactly(1, 2, 4, 5, 7, 9, 10);
    }

    /// A schema read from a file and passed to the writer writes the same field ids.
    @Test
    void readThenRewriteKeepsTheFieldIds() throws Exception {
        FileSchema schema;
        try (ParquetFileReader reader = ParquetFileReader.open(InputFile.of(FIXTURE))) {
            schema = reader.getFileSchema();
        }

        assertThat(fieldIds(footerSchema(write(schema)))).isEqualTo(FIXTURE_FIELD_IDS);
    }

    /// Each declaration scope sets the field id of the field it declares; the builder gives
    /// the same field ids PyArrow wrote to the fixture.
    @Test
    void builderDeclaresAFieldIdInEveryScope() throws Exception {
        FileSchema schema = FileSchema.builder("schema")
                .primitive("id", PhysicalType.INT64, RepetitionType.REQUIRED, col -> col.fieldId(1))
                .primitive("name", LogicalType.string(), RepetitionType.OPTIONAL,
                        col -> col.fieldId(2))
                .struct("location", RepetitionType.OPTIONAL, location -> location
                        .fieldId(3)
                        .primitive("lat", PhysicalType.DOUBLE, RepetitionType.REQUIRED, col -> col.fieldId(4))
                        .primitive("lon", PhysicalType.DOUBLE, RepetitionType.REQUIRED, col -> col.fieldId(5)))
                .list("tags", RepetitionType.OPTIONAL, group -> group.fieldId(6),
                        element -> element.primitive(LogicalType.string(), RepetitionType.REQUIRED,
                                col -> col.fieldId(7)))
                .map("props", RepetitionType.OPTIONAL, group -> group.fieldId(8),
                        k -> k.primitive(LogicalType.string(), key -> key.fieldId(9)),
                        value -> value.primitive(PhysicalType.INT64, RepetitionType.OPTIONAL, col -> col.fieldId(10)))
                .build();

        assertThat(fieldIds(SchemaElements.fromSchema(schema))).isEqualTo(FIXTURE_FIELD_IDS);
        assertThat(fieldIds(footerSchema(write(schema)))).isEqualTo(FIXTURE_FIELD_IDS);
    }

    /// The field id of a nested group is set in the scope of the group itself.
    @Test
    void builderDeclaresFieldIdsOfNestedGroups() {
        FileSchema schema = FileSchema.builder("schema")
                .list("matrix", RepetitionType.OPTIONAL, group -> group.fieldId(1), outer -> outer
                        .list(RepetitionType.OPTIONAL, group -> group.fieldId(2), inner -> inner
                                .struct(RepetitionType.OPTIONAL, cell -> cell
                                        .fieldId(3)
                                        .primitive("v", PhysicalType.INT32, RepetitionType.REQUIRED,
                                                col -> col.fieldId(4)))))
                .build();

        // matrix, list, element (inner list), list, element (struct), v
        assertThat(fieldIds(SchemaElements.fromSchema(schema))).isEqualTo(Arrays.asList(null, 1, null, 2, null, 3, 4));
    }

    @Test
    void schemaWithoutFieldIdsHasNone() {
        FileSchema schema = FileSchema.builder("schema")
                .primitive("id", PhysicalType.INT64, RepetitionType.REQUIRED)
                .build();

        assertThat(schema.getColumn("id").fieldId()).isNull();
        assertThat(schema.getField("id").fieldId()).isNull();
        assertThat(fieldIds(SchemaElements.fromSchema(schema))).isEqualTo(Arrays.asList(null, null));
    }

    @Test
    void toStringShowsTheFieldIds() {
        FileSchema schema = FileSchema.builder("schema")
                .primitive("id", PhysicalType.INT64, RepetitionType.REQUIRED, col -> col.fieldId(1))
                .struct("s", RepetitionType.OPTIONAL, s -> s
                        .fieldId(2)
                        .primitive("x", LogicalType.string(), RepetitionType.OPTIONAL,
                                col -> col.fieldId(3)))
                .build();

        assertThat(schema.toString()).isEqualTo("""
                message schema {
                  required int64 id = 1;
                  optional group s = 2 {
                    optional byte_array x (STRING) = 3;
                  }
                }""");
        assertThat(schema.getColumn("s.x").toString()).isEqualTo("optional byte_array x (STRING) = 3;");
    }

    @Test
    void columnAttributeCannotBeSetTwice() {
        assertThatThrownBy(() -> FileSchema.builder("schema")
                .primitive("id", PhysicalType.INT64, RepetitionType.REQUIRED, col -> col.fieldId(1).fieldId(2)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("The field id of 'id' is already set to 1");
        assertThatThrownBy(() -> FileSchema.builder("schema")
                .primitive("name", LogicalType.string(), RepetitionType.REQUIRED,
                        col -> col.physicalType(PhysicalType.BYTE_ARRAY).physicalType(PhysicalType.BYTE_ARRAY)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("The physical type of 'name' is already set to BYTE_ARRAY");
        assertThatThrownBy(() -> FileSchema.builder("schema")
                .primitive("id", LogicalType.uuid(), RepetitionType.REQUIRED, col -> col.typeLength(16).typeLength(16)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("The type length of 'id' is already set to 16");
        assertThatThrownBy(() -> FileSchema.builder("schema")
                .primitive("id", LogicalType.uuid(), RepetitionType.REQUIRED, col -> col.fieldId(1).fieldId(2)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("The field id of 'id' is already set to 1");
        assertThatThrownBy(() -> FileSchema.builder("schema")
                .primitive("md5", PhysicalType.FIXED_LEN_BYTE_ARRAY, RepetitionType.REQUIRED,
                        col -> col.typeLength(16).typeLength(8)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("The type length of 'md5' is already set to 16");
    }

    @Test
    void groupFieldIdCannotBeSetTwice() {
        assertThatThrownBy(() -> FileSchema.builder("schema")
                .struct("s", RepetitionType.OPTIONAL, s -> s
                        .fieldId(1)
                        .fieldId(2)
                        .primitive("x", PhysicalType.INT32, RepetitionType.REQUIRED)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("The field id of 's' is already set to 1");
        assertThatThrownBy(() -> FileSchema.builder("schema")
                .list("tags", RepetitionType.OPTIONAL, group -> group.fieldId(1).fieldId(2),
                        element -> element.primitive(PhysicalType.INT32, RepetitionType.REQUIRED)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("The field id of 'tags' is already set to 1");
        assertThatThrownBy(() -> FileSchema.builder("schema")
                .map("props", RepetitionType.OPTIONAL, group -> group.fieldId(1).fieldId(2),
                        k -> k.primitive(PhysicalType.INT32),
                        value -> value.primitive(PhysicalType.INT32, RepetitionType.REQUIRED)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("The field id of 'props' is already set to 1");
        assertThatThrownBy(() -> FileSchema.builder("schema")
                .file("photo", RepetitionType.OPTIONAL, group -> group.fieldId(1).fieldId(2)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("The field id of 'photo' is already set to 1");
    }

    /// The nested `map` and `list` verbs of [FileSchema.StructBuilder] and
    /// [FileSchema.ElementBuilder] set the field ids of the group, the key and the value.
    @Test
    void builderDeclaresFieldIdsOfNestedMapsAndLists() {
        FileSchema schema = FileSchema.builder("schema")
                .struct("s", RepetitionType.OPTIONAL, s -> s
                        .fieldId(1)
                        .map("m", RepetitionType.OPTIONAL, group -> group.fieldId(2),
                                k -> k.primitive(LogicalType.string(), key -> key.fieldId(3)),
                                value -> value.primitive(PhysicalType.INT32, RepetitionType.OPTIONAL,
                                        col -> col.fieldId(4)))
                        .list("l", RepetitionType.OPTIONAL, group -> group.fieldId(5), element -> element
                                .map(RepetitionType.OPTIONAL, group -> group.fieldId(6),
                                        k -> k.primitive(PhysicalType.INT64, key -> key.fieldId(7)),
                                        value -> value.primitive(PhysicalType.INT32, RepetitionType.OPTIONAL,
                                                col -> col.fieldId(8)))))
                .build();

        // root, s, m, key_value, key, value, l, list, element (map), key_value, key, value
        assertThat(fieldIds(SchemaElements.fromSchema(schema)))
                .isEqualTo(Arrays.asList(null, 1, 2, null, 3, 4, 5, null, 6, null, 7, 8));
    }

    /// A `FILE` group takes a field id; its children have none.
    @Test
    void builderDeclaresTheFieldIdOfAFileGroup() throws Exception {
        FileSchema schema = FileSchema.builder("schema")
                .file("top", RepetitionType.OPTIONAL, group -> group.fieldId(1))
                .struct("s", RepetitionType.OPTIONAL, s -> s
                        .file("nested", RepetitionType.OPTIONAL, group -> group.fieldId(2)))
                .list("files", RepetitionType.OPTIONAL, element -> element
                        .file(RepetitionType.OPTIONAL, group -> group.fieldId(3)))
                .build();

        // root; top and its children; s, nested and its children; files, list, element and its children
        List<Integer> expected = Arrays.asList(null,
                1, null, null, null, null, null, null,
                null, 2, null, null, null, null, null, null,
                null, null, 3, null, null, null, null, null, null);

        assertThat(fieldIds(SchemaElements.fromSchema(schema))).isEqualTo(expected);
        assertThat(fieldIds(footerSchema(write(schema)))).isEqualTo(expected);
        assertThat(schema.getField("top").fieldId()).isEqualTo(1);
    }

    private static InputFile write(FileSchema schema) throws Exception {
        InMemoryOutputFile out = OutputFile.inMemory();
        try (ParquetFileWriter writer = ParquetFileWriter.create(out, schema)) {
            writer.rowWriter();
        }
        return InputFile.of(out.buffer());
    }

    private static List<SchemaElement> footerSchema(InputFile file) throws Exception {
        try (ParquetFileReader reader = ParquetFileReader.open(file)) {
            return reader.getFileMetaData().schema();
        }
    }

    /// The reader drops the annotation of a repeated group outside a `LIST` or `MAP` by rebuilding
    /// its element; the rebuilt element keeps the group's field id.
    @Test
    void droppedAnnotationKeepsTheFieldIdOfABareRepeatedGroup() {
        List<SchemaElement> elements = List.of(
                SchemaElements.root("schema", 1),
                new SchemaElement("r", null, null, RepetitionType.REPEATED, 1, null, null, null, 5,
                        LogicalType.list()),
                new SchemaElement("x", PhysicalType.INT32, null, RepetitionType.REQUIRED, null, null, null, null, 6,
                        null));

        FileSchema schema = FileSchema.fromSchemaElements(BareRepeatedGroups.dropAnnotations(elements));

        assertThat(schema.getField("r").fieldId()).isEqualTo(5);
        assertThat(fieldIds(SchemaElements.fromSchema(schema))).isEqualTo(Arrays.asList(null, 5, 6));
    }

    private static List<Integer> fieldIds(List<SchemaElement> elements) {
        List<Integer> ids = new ArrayList<>(elements.size());
        for (SchemaElement element : elements) {
            ids.add(element.fieldId());
        }
        return ids;
    }

    /// A `VARIANT` group takes a field id; its children have none.
    @Test
    void builderDeclaresTheFieldIdOfAVariantGroup() throws Exception {
        FileSchema schema = FileSchema.builder("schema")
                .variant("top", RepetitionType.OPTIONAL, group -> group.fieldId(1))
                .struct("s", RepetitionType.OPTIONAL, s -> s
                        .variant("nested", RepetitionType.OPTIONAL, group -> group.fieldId(2)))
                .list("events", RepetitionType.OPTIONAL, element -> element
                        .variant(RepetitionType.OPTIONAL, group -> group.fieldId(3)))
                .build();

        // root; top and its children; s, nested and its children; events, list, element and its children
        List<Integer> expected = Arrays.asList(null,
                1, null, null,
                null, 2, null, null,
                null, null, 3, null, null);

        assertThat(fieldIds(schema.toSchemaElements())).isEqualTo(expected);
        assertThat(fieldIds(footerSchema(write(schema)))).isEqualTo(expected);
        assertThat(schema.getField("top").fieldId()).isEqualTo(1);
        SchemaNode.GroupNode s = (SchemaNode.GroupNode) schema.getField("s");
        assertThat(s.children().get(0).fieldId()).isEqualTo(2);
        SchemaNode.GroupNode events = (SchemaNode.GroupNode) schema.getField("events");
        SchemaNode.GroupNode repeated = (SchemaNode.GroupNode) events.children().get(0);
        assertThat(repeated.children().get(0).fieldId()).isEqualTo(3);
    }
}
