/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.schema;

import java.util.stream.Stream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import dev.hardwood.internal.metadata.SchemaElements;
import dev.hardwood.metadata.LogicalType;
import dev.hardwood.metadata.LogicalType.EdgeInterpolationAlgorithm;
import dev.hardwood.metadata.LogicalType.TimeUnit;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.RepetitionType;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/// A primitive declared by its annotation: the physical type and length the annotation implies,
/// the backings [FileSchema.AnnotatedPrimitiveBuilder#physicalType] picks instead, and the
/// annotations the type position refuses. Also the map key's `REQUIRED` rule.
class FileSchemaAnnotatedPrimitiveTest {

    static Stream<Arguments> impliedTypes() {
        return Stream.of(
                Arguments.of(LogicalType.string(), PhysicalType.BYTE_ARRAY, null),
                Arguments.of(LogicalType.enumType(), PhysicalType.BYTE_ARRAY, null),
                Arguments.of(LogicalType.json(), PhysicalType.BYTE_ARRAY, null),
                Arguments.of(LogicalType.bson(), PhysicalType.BYTE_ARRAY, null),
                Arguments.of(LogicalType.geometry(null), PhysicalType.BYTE_ARRAY, null),
                Arguments.of(LogicalType.geography(null, EdgeInterpolationAlgorithm.SPHERICAL),
                        PhysicalType.BYTE_ARRAY, null),
                Arguments.of(LogicalType.date(), PhysicalType.INT32, null),
                Arguments.of(LogicalType.time(true, TimeUnit.MILLIS), PhysicalType.INT32, null),
                Arguments.of(LogicalType.time(true, TimeUnit.MICROS), PhysicalType.INT64, null),
                Arguments.of(LogicalType.time(false, TimeUnit.NANOS), PhysicalType.INT64, null),
                Arguments.of(LogicalType.intType(8, true), PhysicalType.INT32, null),
                Arguments.of(LogicalType.intType(16, false), PhysicalType.INT32, null),
                Arguments.of(LogicalType.intType(32, true), PhysicalType.INT32, null),
                Arguments.of(LogicalType.intType(64, false), PhysicalType.INT64, null),
                Arguments.of(LogicalType.timestamp(true, TimeUnit.MILLIS), PhysicalType.INT64, null),
                Arguments.of(LogicalType.timestamp(false, TimeUnit.NANOS), PhysicalType.INT64, null),
                Arguments.of(LogicalType.uuid(), PhysicalType.FIXED_LEN_BYTE_ARRAY, 16),
                Arguments.of(LogicalType.float16(), PhysicalType.FIXED_LEN_BYTE_ARRAY, 2),
                Arguments.of(LogicalType.interval(), PhysicalType.FIXED_LEN_BYTE_ARRAY, 12),
                Arguments.of(LogicalType.decimal(1, 0), PhysicalType.INT32, null),
                Arguments.of(LogicalType.decimal(9, 2), PhysicalType.INT32, null),
                Arguments.of(LogicalType.decimal(10, 2), PhysicalType.INT64, null),
                Arguments.of(LogicalType.decimal(18, 2), PhysicalType.INT64, null),
                Arguments.of(LogicalType.decimal(19, 2), PhysicalType.FIXED_LEN_BYTE_ARRAY, 9),
                Arguments.of(LogicalType.decimal(38, 10), PhysicalType.FIXED_LEN_BYTE_ARRAY, 16));
    }

    @ParameterizedTest(name = "{0} -> {1}")
    @MethodSource("impliedTypes")
    void theAnnotationImpliesThePhysicalType(LogicalType annotation, PhysicalType type, Integer typeLength) {
        ColumnSchema column = column(FileSchema.builder("schema")
                .primitive("c", annotation, RepetitionType.OPTIONAL));

        assertThat(column.type()).isEqualTo(type);
        assertThat(column.typeLength()).isEqualTo(typeLength);
        assertThat(column.logicalType()).isEqualTo(annotation);
    }

    @Test
    void aDecimalOverridesToAFixedLenByteArrayOfTheImpliedLength() {
        ColumnSchema column = column(FileSchema.builder("schema")
                .primitive("fee", LogicalType.decimal(18, 2), RepetitionType.OPTIONAL,
                        c -> c.physicalType(PhysicalType.FIXED_LEN_BYTE_ARRAY)));

        assertThat(column.type()).isEqualTo(PhysicalType.FIXED_LEN_BYTE_ARRAY);
        assertThat(column.typeLength()).isEqualTo(8);
    }

    @Test
    void aDecimalOverridesToAFixedLenByteArrayOfAnExplicitLength() {
        ColumnSchema column = column(FileSchema.builder("schema")
                .primitive("legacy_amount", LogicalType.decimal(18, 2), RepetitionType.OPTIONAL,
                        c -> c.physicalType(PhysicalType.FIXED_LEN_BYTE_ARRAY).typeLength(16)));

        assertThat(column.type()).isEqualTo(PhysicalType.FIXED_LEN_BYTE_ARRAY);
        assertThat(column.typeLength()).isEqualTo(16);
    }

    @Test
    void aDecimalOverridesToAByteArray() {
        ColumnSchema column = column(FileSchema.builder("schema")
                .primitive("big", LogicalType.decimal(60, 0), RepetitionType.OPTIONAL,
                        c -> c.physicalType(PhysicalType.BYTE_ARRAY)));

        assertThat(column.type()).isEqualTo(PhysicalType.BYTE_ARRAY);
        assertThat(column.typeLength()).isNull();
    }

    @Test
    void aTimestampOverridesToATwelveByteFixedLenByteArray() {
        ColumnSchema column = column(FileSchema.builder("schema")
                .primitive("ts_wide", LogicalType.timestamp(true, TimeUnit.NANOS), RepetitionType.REQUIRED,
                        c -> c.physicalType(PhysicalType.FIXED_LEN_BYTE_ARRAY)));

        assertThat(column.type()).isEqualTo(PhysicalType.FIXED_LEN_BYTE_ARRAY);
        assertThat(column.typeLength()).isEqualTo(12);
    }

    @Test
    void unknownTakesThePhysicalTypeItIsGiven() {
        ColumnSchema column = column(FileSchema.builder("schema")
                .primitive("always_null", LogicalType.unknown(), RepetitionType.OPTIONAL,
                        c -> c.physicalType(PhysicalType.INT32)));

        assertThat(column.type()).isEqualTo(PhysicalType.INT32);
        assertThat(column.logicalType()).isEqualTo(LogicalType.unknown());
    }

    @Test
    void unknownWithoutAPhysicalTypeIsRefused() {
        assertThatThrownBy(() -> FileSchema.builder("schema")
                .primitive("always_null", LogicalType.unknown(), RepetitionType.OPTIONAL))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("UNKNOWN implies no physical type; set one with physicalType(...) (column always_null)");
        assertThatThrownBy(() -> FileSchema.builder("schema")
                .primitive("always_null", LogicalType.unknown(), RepetitionType.OPTIONAL, c -> c.fieldId(1)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("UNKNOWN implies no physical type; set one with physicalType(...) (column always_null)");
    }

    /// A `FIXED_LEN_BYTE_ARRAY` needs a length its annotation cannot supply when the annotation
    /// implies none.
    @Test
    void aFixedLenByteArrayWhoseAnnotationImpliesNoLengthNeedsOne() {
        assertThatThrownBy(() -> FileSchema.builder("schema")
                .primitive("always_null", LogicalType.unknown(), RepetitionType.OPTIONAL,
                        c -> c.physicalType(PhysicalType.FIXED_LEN_BYTE_ARRAY)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("FIXED_LEN_BYTE_ARRAY column always_null requires a positive type length");
        ColumnSchema column = column(FileSchema.builder("schema")
                .primitive("always_null", LogicalType.unknown(), RepetitionType.OPTIONAL,
                        c -> c.physicalType(PhysicalType.FIXED_LEN_BYTE_ARRAY).typeLength(4)));
        assertThat(column.typeLength()).isEqualTo(4);
    }

    /// A schema converter passes both types unconditionally; restating the implied one is the
    /// same declaration as leaving it out.
    @Test
    void aRestatedDefaultIsTheSameDeclaration() {
        FileSchema restated = FileSchema.builder("schema")
                .primitive("user", LogicalType.string(), RepetitionType.OPTIONAL,
                        c -> c.physicalType(PhysicalType.BYTE_ARRAY))
                .primitive("id", LogicalType.uuid(), RepetitionType.REQUIRED,
                        c -> c.physicalType(PhysicalType.FIXED_LEN_BYTE_ARRAY).typeLength(16))
                .build();
        FileSchema implied = FileSchema.builder("schema")
                .primitive("user", LogicalType.string(), RepetitionType.OPTIONAL)
                .primitive("id", LogicalType.uuid(), RepetitionType.REQUIRED)
                .build();

        assertThat(SchemaElements.fromSchema(restated)).isEqualTo(SchemaElements.fromSchema(implied));
    }

    @Test
    void anIllegalOverrideIsRefused() {
        assertThatThrownBy(() -> FileSchema.builder("schema")
                .primitive("user", LogicalType.string(), RepetitionType.OPTIONAL,
                        c -> c.physicalType(PhysicalType.INT32)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("STRING annotates a BYTE_ARRAY column, not INT32 (column user)");
        assertThatThrownBy(() -> FileSchema.builder("schema")
                .primitive("id", LogicalType.uuid(), RepetitionType.REQUIRED, c -> c.typeLength(8)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("UUID annotates a FIXED_LEN_BYTE_ARRAY of length 16, not 8 (column id)");
        assertThatThrownBy(() -> FileSchema.builder("schema")
                .primitive("n", LogicalType.date(), RepetitionType.REQUIRED, c -> c.typeLength(4)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("A type length is only valid for a FIXED_LEN_BYTE_ARRAY column, not INT32 (n)");
    }

    @Test
    void aGroupAnnotationInTheTypePositionIsRefused() {
        assertThatThrownBy(() -> FileSchema.builder("schema")
                .primitive("tags", LogicalType.list(), RepetitionType.OPTIONAL))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("LIST annotates a group, not a primitive column: tags; declare it with the list "
                        + "builder verb instead");
        assertThatThrownBy(() -> FileSchema.builder("schema")
                .primitive("attributes", LogicalType.map(), RepetitionType.OPTIONAL))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("MAP annotates a group, not a primitive column: attributes; declare it with the map "
                        + "builder verb instead");
        assertThatThrownBy(() -> FileSchema.builder("schema")
                .primitive("attachment", LogicalType.file(), RepetitionType.OPTIONAL))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("FILE annotates a group, not a primitive column: attachment; declare it with the file "
                        + "builder verb instead");
        assertThatThrownBy(() -> FileSchema.builder("schema")
                .primitive("embedding", LogicalType.finiteVector(3), RepetitionType.OPTIONAL))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("FINITE_VECTOR(3) annotates a group, not a primitive column: embedding; declare it "
                        + "with the finiteVector builder verb instead");
        assertThatThrownBy(() -> FileSchema.builder("schema")
                .primitive("payload", LogicalType.variant(1), RepetitionType.OPTIONAL))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("VARIANT annotates a group of metadata and value children, which the writer does "
                        + "not yet build: payload");
    }

    /// Each builder has its own hand-written overload, so each one is declared once here.
    @Test
    void everyBuilderDeclaresAnAnnotatedPrimitive() {
        FileSchema schema = FileSchema.builder("schema")
                .primitive("top", LogicalType.date(), RepetitionType.REQUIRED, c -> c.fieldId(1))
                .struct("s", RepetitionType.OPTIONAL, s -> s
                        .primitive("nested", LogicalType.string(), RepetitionType.OPTIONAL)
                        .primitive("wide", LogicalType.decimal(5, 2), RepetitionType.OPTIONAL,
                                c -> c.physicalType(PhysicalType.INT64)))
                .list("tags", RepetitionType.OPTIONAL,
                        e -> e.primitive(LogicalType.string(), RepetitionType.REQUIRED, c -> c.fieldId(6)))
                .list("ids", RepetitionType.OPTIONAL, e -> e.primitive(LogicalType.uuid(), RepetitionType.REQUIRED))
                .finiteVector("halves", RepetitionType.OPTIONAL, 4,
                        e -> e.primitive(LogicalType.float16(), c -> c.fieldId(8)))
                .build();

        assertThat(schema.getColumn("top").type()).isEqualTo(PhysicalType.INT32);
        assertThat(schema.getColumn("top").fieldId()).isEqualTo(1);
        assertThat(schema.getColumn("s.nested").type()).isEqualTo(PhysicalType.BYTE_ARRAY);
        assertThat(schema.getColumn("s.wide").type()).isEqualTo(PhysicalType.INT64);
        assertThat(schema.getColumn("tags.list.element").type()).isEqualTo(PhysicalType.BYTE_ARRAY);
        assertThat(schema.getColumn("tags.list.element").fieldId()).isEqualTo(6);
        assertThat(schema.getColumn("ids.list.element").typeLength()).isEqualTo(16);
        assertThat(schema.getColumn("halves.list.element").typeLength()).isEqualTo(2);
        assertThat(schema.getColumn("halves.list.element").fieldId()).isEqualTo(8);
    }

    @Test
    void groupKeysAreDeclared() {
        FileSchema schema = FileSchema.builder("schema")
                .map("by_point", RepetitionType.OPTIONAL,
                        k -> k.struct(p -> p
                                .primitive("x", PhysicalType.INT32, RepetitionType.REQUIRED)
                                .primitive("y", PhysicalType.INT32, RepetitionType.REQUIRED)),
                        v -> v.primitive(PhysicalType.DOUBLE, RepetitionType.OPTIONAL))
                .build();

        assertThat(schema.getColumn("by_point.key_value.key.x").type()).isEqualTo(PhysicalType.INT32);
        assertThat(schema.getColumn("by_point.key_value.key.y").type()).isEqualTo(PhysicalType.INT32);
        assertThat(schema.getColumn("by_point.key_value.value").type()).isEqualTo(PhysicalType.DOUBLE);
    }

    /// The format requires a map key to be `REQUIRED`, and every `KeyBuilder` verb declares it so.
    @Test
    void everyKeyIsRequired() {
        FileSchema schema = FileSchema.builder("schema")
                .map("by_name", RepetitionType.OPTIONAL,
                        k -> k.primitive(LogicalType.string()),
                        v -> v.primitive(PhysicalType.INT32, RepetitionType.OPTIONAL))
                .map("by_id", RepetitionType.OPTIONAL,
                        k -> k.primitive(PhysicalType.INT64, c -> c.fieldId(3)),
                        v -> v.primitive(PhysicalType.INT32, RepetitionType.OPTIONAL))
                .map("by_point", RepetitionType.OPTIONAL,
                        k -> k.struct(p -> p.primitive("x", PhysicalType.INT32, RepetitionType.OPTIONAL)),
                        v -> v.primitive(PhysicalType.INT32, RepetitionType.OPTIONAL))
                .map("by_path", RepetitionType.OPTIONAL,
                        k -> k.list(e -> e.primitive(PhysicalType.INT64, RepetitionType.OPTIONAL)),
                        v -> v.primitive(PhysicalType.INT32, RepetitionType.OPTIONAL))
                .map("by_map", RepetitionType.OPTIONAL,
                        k -> k.map(kk -> kk.primitive(PhysicalType.INT32),
                                kv -> kv.primitive(PhysicalType.INT32, RepetitionType.OPTIONAL)),
                        v -> v.primitive(PhysicalType.INT32, RepetitionType.OPTIONAL))
                .map("by_file", RepetitionType.OPTIONAL, k -> k.file(),
                        v -> v.primitive(PhysicalType.INT32, RepetitionType.OPTIONAL))
                .map("by_file_id", RepetitionType.OPTIONAL, k -> k.file(g -> g.fieldId(5)),
                        v -> v.primitive(PhysicalType.INT32, RepetitionType.OPTIONAL))
                .build();

        assertThat(keyRepetition(schema, "by_name")).isEqualTo(RepetitionType.REQUIRED);
        assertThat(keyRepetition(schema, "by_id")).isEqualTo(RepetitionType.REQUIRED);
        assertThat(schema.getColumn("by_id.key_value.key").fieldId()).isEqualTo(3);
        assertThat(keyRepetition(schema, "by_point")).isEqualTo(RepetitionType.REQUIRED);
        assertThat(schema.getColumn("by_point.key_value.key.x").maxDefinitionLevel()).isEqualTo(3);
        assertThat(keyRepetition(schema, "by_path")).isEqualTo(RepetitionType.REQUIRED);
        assertThat(keyRepetition(schema, "by_map")).isEqualTo(RepetitionType.REQUIRED);
        assertThat(keyRepetition(schema, "by_file")).isEqualTo(RepetitionType.REQUIRED);
        assertThat(keyRepetition(schema, "by_file_id")).isEqualTo(RepetitionType.REQUIRED);
        assertThat(keyNode(schema, "by_file_id").fieldId()).isEqualTo(5);
    }

    @Test
    void aMapNeedsItsKeyDeclaredOnce() {
        assertThatThrownBy(() -> FileSchema.builder("schema")
                .map("m", RepetitionType.OPTIONAL, k -> { },
                        v -> v.primitive(PhysicalType.INT32, RepetitionType.OPTIONAL)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("The key lambda of MAP m declares nothing; call a verb such as primitive(...) on the builder it receives");
        assertThatThrownBy(() -> FileSchema.builder("schema")
                .map("m", RepetitionType.OPTIONAL, k -> {
                    k.primitive(PhysicalType.INT32);
                    k.struct(p -> p.primitive("x", PhysicalType.INT64, RepetitionType.REQUIRED));
                }, v -> v.primitive(PhysicalType.INT32, RepetitionType.OPTIONAL)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("The key of m is already declared");
    }

    private static RepetitionType keyRepetition(FileSchema schema, String map) {
        return keyNode(schema, map).repetitionType();
    }

    private static SchemaNode keyNode(FileSchema schema, String map) {
        SchemaNode.GroupNode entries = (SchemaNode.GroupNode) ((SchemaNode.GroupNode) schema.getField(map))
                .children().getFirst();
        return entries.children().getFirst();
    }

    private static ColumnSchema column(FileSchema.Builder builder) {
        return builder.build().getColumn(0);
    }
}
