/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.schema;

import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.Test;

import dev.hardwood.metadata.LogicalType;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.schema.ColumnProjection;
import dev.hardwood.schema.FileSchema;

import static org.assertj.core.api.Assertions.assertThat;

/// A row read's projection pulls in the leaves a MAP, VARIANT or FILE group cannot be read without,
/// including those of a map nested in another's value, and places them with the request that
/// first selects anything in the group.
class ContainerGroupsTest {

    /// Leaves in file order: `id`, `m.key_value.key`, `m.key_value.value.key_value.key`,
    /// `m.key_value.value.key_value.value.a`, `m.key_value.value.key_value.value.b`, the leaves of
    /// the FILE group `f`, then `tail`.
    private static final FileSchema SCHEMA = FileSchema.builder("schema")
            .primitive("id", PhysicalType.INT64, RepetitionType.REQUIRED)
            .map("m", RepetitionType.OPTIONAL,
                    key -> key.primitive(LogicalType.string()),
                    value -> value.map(RepetitionType.OPTIONAL,
                            innerKey -> innerKey.primitive(PhysicalType.INT32),
                            innerValue -> innerValue.struct(RepetitionType.OPTIONAL, struct -> struct
                                    .primitive("a", PhysicalType.INT32, RepetitionType.OPTIONAL)
                                    .primitive("b", PhysicalType.INT32, RepetitionType.OPTIONAL))))
            .file("f", RepetitionType.OPTIONAL)
            .primitive("tail", PhysicalType.INT32, RepetitionType.REQUIRED)
            .build();

    @Test
    void aNestedMapValuePullsInTheKeysOfBothMaps() {
        ProjectedSchema projected = ProjectedSchema.create(SCHEMA,
                ColumnProjection.columns("m.key_value.value.key_value.value.b"), true);

        assertThat(paths(projected)).containsExactly(
                "m.key_value.key", "m.key_value.value.key_value.key", "m.key_value.value.key_value.value.b");
    }

    @Test
    void pulledInLeavesSitWithTheRequestSelectingTheirGroup() {
        ProjectedSchema projected = ProjectedSchema.create(SCHEMA,
                ColumnProjection.columns("tail", "m.key_value.value.key_value.value.b", "id"), true);

        assertThat(exposedPaths(projected)).containsExactly("tail",
                "m.key_value.key", "m.key_value.value.key_value.key", "m.key_value.value.key_value.value.b",
                "id");
    }

    @Test
    void aFileGroupSubFieldPullsInTheWholeGroup() {
        ProjectedSchema projected = ProjectedSchema.create(SCHEMA, ColumnProjection.columns("f.uri"), true);

        assertThat(paths(projected)).containsExactlyElementsOf(fileGroupPaths());
    }

    @Test
    void aColumnarProjectionStaysLiteral() {
        ProjectedSchema projected = ProjectedSchema.create(SCHEMA,
                ColumnProjection.columns("m.key_value.value.key_value.value.b", "f.uri"), false);

        assertThat(paths(projected)).containsExactly("m.key_value.value.key_value.value.b", "f.uri");
    }

    private static List<String> fileGroupPaths() {
        List<String> paths = new ArrayList<>();
        for (int i = 0; i < SCHEMA.getColumnCount(); i++) {
            String path = SCHEMA.getColumn(i).fieldPath().toString();
            if (path.startsWith("f.")) {
                paths.add(path);
            }
        }
        assertThat(paths).hasSizeGreaterThan(1);
        return paths;
    }

    private static List<String> paths(ProjectedSchema projected) {
        return projected.getProjectedColumns().stream().map(column -> column.fieldPath().toString()).toList();
    }

    private static List<String> exposedPaths(ProjectedSchema projected) {
        List<String> paths = new ArrayList<>();
        for (int position = 0; position < projected.getProjectedColumnCount(); position++) {
            paths.add(projected.getProjectedColumn(projected.exposedColumn(position)).fieldPath().toString());
        }
        return paths;
    }
}
