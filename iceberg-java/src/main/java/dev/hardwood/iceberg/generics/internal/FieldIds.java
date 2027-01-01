/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.iceberg.generics.internal;

import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;

import org.apache.iceberg.Schema;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.mapping.MappedFields;
import org.apache.iceberg.mapping.NameMapping;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;

import dev.hardwood.internal.ExceptionContext;
import dev.hardwood.schema.FileSchema;
import dev.hardwood.schema.SchemaNode;

/// The field ids of a file's columns and groups. A file that stores none gets those the table's name
/// mapping has for its names or, if the table has no mapping, its top-level columns are numbered from 1,
/// as Iceberg does.
final class FieldIds {

    /// The ids of a file that stores none, by node, `null` for a file that does.
    private final Map<SchemaNode, Integer> assigned;

    private FieldIds(Map<SchemaNode, Integer> assigned) {
        this.assigned = assigned;
    }

    /// @param mapping the name mapping of the table, `null` if it has none
    /// @param readSchema the fields to read
    /// @param constants the values of the fields that are not read from the file, by field id
    /// @throws UnsupportedOperationException if the fields of a struct to read cannot be told apart
    static FieldIds of(FileSchema file, NameMapping mapping, Schema readSchema, Map<Integer, ?> constants,
            String fileName) {
        SchemaNode.GroupNode root = file.getRootNode();
        if (hasId(root)) {
            return new FieldIds(null);
        }
        Map<SchemaNode, Integer> assigned = new IdentityHashMap<>();
        if (mapping != null) {
            for (SchemaNode column : root.children()) {
                assign(column, column.name(), mapping.asMappedFields(), assigned);
            }
            return new FieldIds(assigned);
        }
        List<SchemaNode> columns = root.children();
        for (int i = 0; i < columns.size(); i++) {
            Types.NestedField field = readSchema.asStruct().field(i + 1);
            if (field != null && !constants.containsKey(field.fieldId()) && hasStruct(field.type())) {
                throw new UnsupportedOperationException(ExceptionContext.filePrefix(fileName) + "Column '"
                        + field.name() + "' has a struct, whose fields cannot be identified: the file has no field "
                        + "ids and the table no property " + TableProperties.DEFAULT_NAME_MAPPING);
            }
            assigned.put(columns.get(i), i + 1);
        }
        return new FieldIds(assigned);
    }

    /// The field id of `node`, `null` if it has none.
    Integer of(SchemaNode node) {
        return assigned == null ? node.fieldId() : assigned.get(node);
    }

    private static boolean hasId(SchemaNode node) {
        return node.fieldId() != null
                || node instanceof SchemaNode.GroupNode group && group.children().stream().anyMatch(FieldIds::hasId);
    }

    private static boolean hasStruct(Type type) {
        return type.isStructType()
                || type.isNestedType() && type.asNestedType().fields().stream().anyMatch(field -> hasStruct(field.type()));
    }

    /// Assigns the ids `mapping` has for `node`, which it knows as `name`, and for the nodes in it.
    private static void assign(SchemaNode node, String name, MappedFields mapping, Map<SchemaNode, Integer> assigned) {
        Integer id = mapping.id(name);
        if (id == null) {
            return;
        }
        assigned.put(node, id);
        MappedFields nested = mapping.field(id).nestedMapping();
        if (nested == null || !(node instanceof SchemaNode.GroupNode group)) {
            return;
        }
        if (group.isList()) {
            SchemaNode element = group.getListElement();
            if (element != null) {
                assign(element, "element", nested, assigned);
            }
        }
        else if (group.isMap()) {
            if (group.children().get(0) instanceof SchemaNode.GroupNode entry && entry.children().size() == 2) {
                assign(entry.children().get(0), "key", nested, assigned);
                assign(entry.children().get(1), "value", nested, assigned);
            }
        }
        else {
            for (SchemaNode child : group.children()) {
                assign(child, child.name(), nested, assigned);
            }
        }
    }
}
