/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.schema;

import java.util.List;

import org.junit.jupiter.api.Test;

import dev.hardwood.internal.metadata.SchemaElements;
import dev.hardwood.metadata.LogicalType;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.schema.FileSchema;
import dev.hardwood.schema.SchemaNode;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class SchemaPathResolverTest {

    private static final FileSchema SCHEMA = FileSchema.builder("root")
            .primitive("id", PhysicalType.INT32, RepetitionType.REQUIRED)
            .struct("address", RepetitionType.OPTIONAL, address -> address
                    .primitive("city", PhysicalType.BYTE_ARRAY, RepetitionType.OPTIONAL))
            .list("scores", RepetitionType.OPTIONAL,
                    element -> element.primitive(PhysicalType.INT32, RepetitionType.OPTIONAL))
            .build();

    @Test
    void resolvesTopLevelLeaf() {
        SchemaPathResolver.Resolution resolution = SchemaPathResolver.of(SCHEMA).resolve("id");

        assertThat(resolution.node()).isInstanceOf(SchemaNode.PrimitiveNode.class);
        assertThat(resolution.node().name()).isEqualTo("id");
        assertThat(resolution.topLevelChildIndex()).isZero();
        assertThat(resolution.blockedByPrimitive()).isFalse();
    }

    @Test
    void resolvesGroup() {
        SchemaPathResolver.Resolution resolution = SchemaPathResolver.of(SCHEMA).resolve("address");

        assertThat(resolution.node()).isInstanceOf(SchemaNode.GroupNode.class);
        assertThat(resolution.topLevelChildIndex()).isEqualTo(1);
    }

    @Test
    void resolvesNestedLeaf() {
        SchemaPathResolver.Resolution resolution = SchemaPathResolver.of(SCHEMA).resolve("address.city");

        assertThat(resolution.node()).isInstanceOf(SchemaNode.PrimitiveNode.class);
        assertThat(resolution.node().name()).isEqualTo("city");
        assertThat(resolution.topLevelChildIndex()).isEqualTo(1);
    }

    @Test
    void resolvesThroughTheSyntheticListLevels() {
        SchemaPathResolver.Resolution resolution = SchemaPathResolver.of(SCHEMA).resolve("scores.list.element");

        assertThat(resolution.node()).isInstanceOf(SchemaNode.PrimitiveNode.class);
        assertThat(resolution.topLevelChildIndex()).isEqualTo(2);
    }

    @Test
    void unknownTopLevelNameResolvesToNothing() {
        SchemaPathResolver.Resolution resolution = SchemaPathResolver.of(SCHEMA).resolve("nope");

        assertThat(resolution.node()).isNull();
        assertThat(resolution.topLevelChildIndex()).isEqualTo(-1);
        assertThat(resolution.blockedByPrimitive()).isFalse();
    }

    @Test
    void unknownNestedNameResolvesToNothing() {
        SchemaPathResolver.Resolution resolution = SchemaPathResolver.of(SCHEMA).resolve("address.nope");

        assertThat(resolution.node()).isNull();
        assertThat(resolution.topLevelChildIndex()).isEqualTo(-1);
        assertThat(resolution.blockedByPrimitive()).isFalse();
    }

    @Test
    void descendingIntoALeafIsReportedSeparately() {
        SchemaPathResolver.Resolution resolution = SchemaPathResolver.of(SCHEMA).resolve("id.city");

        assertThat(resolution.node()).isNull();
        assertThat(resolution.topLevelChildIndex()).isEqualTo(-1);
        assertThat(resolution.blockedByPrimitive()).isTrue();
    }

    @Test
    void emptyAndTrailingDotPathsResolveToNothing() {
        assertThat(SchemaPathResolver.of(SCHEMA).resolve("").node()).isNull();
        assertThat(SchemaPathResolver.of(SCHEMA).resolve("address.").node()).isNull();
    }

    @Test
    void aPathThroughNoVariantGroupNamesNoVariantAncestor() {
        assertThat(SchemaPathResolver.of(SCHEMA).resolve("id").variantAncestor()).isNull();
        assertThat(SchemaPathResolver.of(SCHEMA).resolve("address.city").variantAncestor()).isNull();
    }

    /// A node below a `VARIANT` group holds the encoded variant rather than a value of its own,
    /// so the walk names the group it descended into, however far above the node it sits. The
    /// group itself is not below one.
    @Test
    void aNodeBelowAVariantGroupNamesTheGroupItDescendedInto() {
        assertThat(SchemaPathResolver.of(VARIANT_SCHEMA).resolve("v").variantAncestor()).isNull();
        assertThat(SchemaPathResolver.of(VARIANT_SCHEMA).resolve("v.value").variantAncestor())
                .isEqualTo("v");
        assertThat(SchemaPathResolver.of(VARIANT_SCHEMA).resolve("v.typed_value").variantAncestor())
                .isEqualTo("v");
        assertThat(SchemaPathResolver.of(VARIANT_SCHEMA).resolve("v.typed_value.age").variantAncestor())
                .isEqualTo("v");
    }

    @Test
    void aNameTwoFieldPathsJoinToIsAmbiguous() {
        SchemaPathResolver paths = SchemaPathResolver.of(DOTTED_SCHEMA);

        assertThatThrownBy(() -> paths.resolve("a.b"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Column name 'a.b' is ambiguous: it is the dot-separated path of more than one "
                        + "field in the schema");
        assertThatThrownBy(() -> paths.resolveAll("a.b"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Column name 'a.b' is ambiguous: it is the dot-separated path of more than one "
                        + "field in the schema");
    }

    @Test
    void siblingsOfOneNameResolveTogetherInSchemaOrder() {
        SchemaPathResolver paths = SchemaPathResolver.of(DOTTED_SCHEMA);

        List<SchemaPathResolver.Resolution> resolutions = paths.resolveAll("s");

        assertThat(resolutions).extracting(SchemaPathResolver.Resolution::topLevelChildIndex)
                .containsExactly(2, 3);
        assertThatThrownBy(() -> paths.resolve("s"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Column name 's' is ambiguous: it is the dot-separated path of more than one "
                        + "field in the schema");
    }

    @Test
    void aDottedNameStopsOnTheLeafItSpells() {
        SchemaPathResolver.Resolution resolution = SchemaPathResolver.of(DOTTED_SCHEMA).resolve("x.y");

        assertThat(resolution.node()).isInstanceOf(SchemaNode.PrimitiveNode.class);
        assertThat(resolution.topLevelChildIndex()).isEqualTo(4);
    }

    @Test
    void aPathBelowADottedLeafIsBlockedByIt() {
        SchemaPathResolver.Resolution resolution = SchemaPathResolver.of(DOTTED_SCHEMA).resolve("x.y.z");

        assertThat(resolution.node()).isNull();
        assertThat(resolution.topLevelChildIndex()).isEqualTo(-1);
        assertThat(resolution.blockedByPrimitive()).isTrue();
    }

    /// Two siblings named `s` each hold a leaf named `v`: the nodes on a column's path are those
    /// above that column, not above its namesake.
    @Test
    void theNodesOnAColumnsPathFollowItsIndex() {
        SchemaPathResolver paths = SchemaPathResolver.of(DOTTED_SCHEMA);
        SchemaNode first = DOTTED_SCHEMA.getRootNode().children().get(2);
        SchemaNode second = DOTTED_SCHEMA.getRootNode().children().get(3);

        assertThat(paths.nodesOnPath(2)).containsExactly(first, ((SchemaNode.GroupNode) first).children().get(0));
        assertThat(paths.nodesOnPath(3)).containsExactly(second, ((SchemaNode.GroupNode) second).children().get(0));
        assertThat(paths.topLevelField(2)).isEqualTo(2);
        assertThat(paths.topLevelField(3)).isEqualTo(3);
        assertThat(paths.topLevelField(4)).isEqualTo(4);
    }

    @Test
    void aColumnOutsideTheSchemaHasNoPath() {
        SchemaPathResolver paths = SchemaPathResolver.of(SCHEMA);

        assertThatThrownBy(() -> paths.nodesOnPath(3))
                .isInstanceOf(IndexOutOfBoundsException.class)
                .hasMessage("Index 3 out of bounds for length 3");
    }

    /// `required int32 a.b; optional group a { required int32 b; } optional group s { optional
    /// int32 v; } optional group s { optional int32 v; } optional int32 x.y`
    private static final FileSchema DOTTED_SCHEMA = FileSchema.fromSchemaElements(List.of(
            SchemaElements.root("root", 5),
            SchemaElements.primitive("a.b", PhysicalType.INT32, RepetitionType.REQUIRED),
            SchemaElements.group("a", RepetitionType.OPTIONAL, 1),
            SchemaElements.primitive("b", PhysicalType.INT32, RepetitionType.REQUIRED),
            SchemaElements.group("s", RepetitionType.OPTIONAL, 1),
            SchemaElements.primitive("v", PhysicalType.INT32, RepetitionType.OPTIONAL),
            SchemaElements.group("s", RepetitionType.OPTIONAL, 1),
            SchemaElements.primitive("v", PhysicalType.INT32, RepetitionType.OPTIONAL),
            SchemaElements.primitive("x.y", PhysicalType.INT32, RepetitionType.OPTIONAL)));

    /// `optional group v (VARIANT) { required binary metadata; optional binary value;
    /// optional group typed_value { optional int32 age; } }`
    private static final FileSchema VARIANT_SCHEMA = FileSchema.fromSchemaElements(List.of(
            SchemaElements.root("root", 1),
            SchemaElements.group("v", RepetitionType.OPTIONAL, 3, LogicalType.variant(1)),
            SchemaElements.primitive("metadata", PhysicalType.BYTE_ARRAY, RepetitionType.REQUIRED),
            SchemaElements.primitive("value", PhysicalType.BYTE_ARRAY, RepetitionType.OPTIONAL),
            SchemaElements.group("typed_value", RepetitionType.OPTIONAL, 1),
            SchemaElements.primitive("age", PhysicalType.INT32, RepetitionType.OPTIONAL)));
}
