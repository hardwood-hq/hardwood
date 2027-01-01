/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.iceberg.generics.internal;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.apache.iceberg.MetadataColumns;
import org.apache.iceberg.Schema;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.TypeUtil;
import org.apache.iceberg.types.Types;

import dev.hardwood.metadata.RepetitionType;
import dev.hardwood.reader.ColumnReaders;
import dev.hardwood.schema.ColumnSchema;
import dev.hardwood.schema.FileSchema;
import dev.hardwood.schema.SchemaNode;

/// Where the value of each field of a read's records comes from in one file: the field's columns, which
/// its id and those of the fields in it identify, a value that is the same for the whole file, or the
/// index of the row.
///
/// The walk down the two schemas counts the layers [dev.hardwood.reader.ColumnReader] has above a
/// column: one for every list, map and optional struct.
final class FileProjection {

    private final FileSchema file;
    private final Map<Integer, ?> constants;
    private final StructValues.Layout layout;
    private final List<FieldValues> fields;
    private final List<String> columnPaths = new ArrayList<>();
    private final Map<Integer, ColumnSchema> columnsById = new HashMap<>();
    private final Set<Integer> absentIds = new HashSet<>();
    private boolean rowIndex;

    private FileProjection(Schema readSchema, Map<Integer, ?> constants, FileSchema file)
            throws UnsupportedFileException {
        this.file = file;
        this.constants = constants;
        this.layout = StructValues.Layout.of(readSchema.asStruct(), false);
        this.fields = fields(readSchema.columns(), file.getRootNode(), 0);
    }

    static FileProjection of(Schema readSchema, Map<Integer, ?> constants, FileSchema file)
            throws UnsupportedFileException {
        return new FileProjection(readSchema, constants, file);
    }

    /// The values of `expected`, the fields of `group`, which has `layer` layers above its fields.
    private List<FieldValues> fields(List<Types.NestedField> expected, SchemaNode.GroupNode group, int layer)
            throws UnsupportedFileException {
        Map<Integer, SchemaNode> nodes = new HashMap<>();
        for (SchemaNode node : group.children()) {
            if (node.fieldId() != null && nodes.put(node.fieldId(), node) != null) {
                throw new UnsupportedFileException("two columns have the field id " + node.fieldId());
            }
        }
        List<FieldValues> values = new ArrayList<>(expected.size());
        for (Types.NestedField field : expected) {
            values.add(field(field, group, nodes.get(field.fieldId()), layer));
        }
        return values;
    }

    private FieldValues field(Types.NestedField field, SchemaNode.GroupNode group, SchemaNode node, int layer)
            throws UnsupportedFileException {
        int id = field.fieldId();
        // Iceberg's constants hold the values these two are derived from, not their values.
        if (id == MetadataColumns.ROW_ID.fieldId() || id == MetadataColumns.LAST_UPDATED_SEQUENCE_NUMBER.fieldId()) {
            throw new UnsupportedFileException("row lineage column '" + field.name() + "' is read");
        }
        if (constants.containsKey(id)) {
            return FieldValues.constant(constants.get(id));
        }
        if (id == MetadataColumns.ROW_POSITION.fieldId()) {
            rowIndex = true;
            return FileBatch::rowIndexes;
        }
        if (MetadataColumns.isMetadataColumn(id)) {
            throw new UnsupportedFileException("metadata column '" + field.name() + "' is read");
        }
        return node == null ? absent(field, group) : values(field, node, layer);
    }

    private FieldValues absent(Types.NestedField field, SchemaNode.GroupNode group) throws UnsupportedFileException {
        for (SchemaNode node : group.children()) {
            if (node.fieldId() == null) {
                throw new UnsupportedFileException("its column '" + node.name() + "' has no field id");
            }
        }
        if (field.initialDefault() != null) {
            throw new UnsupportedFileException("column '" + field.name() + "' takes its default value");
        }
        if (field.isRequired()) {
            throw new UnsupportedFileException("it lacks the required column '" + field.name() + "'");
        }
        absentIds.addAll(TypeUtil.indexById(Types.StructType.of(field)).keySet());
        return FieldValues.constant(null);
    }

    /// The values of `field`, which the file holds as `node`.
    private FieldValues values(Types.NestedField field, SchemaNode node, int layer) throws UnsupportedFileException {
        if (node.repetitionType() == RepetitionType.REPEATED) {
            throw storedOtherwise(field, node);
        }
        Type type = field.type();
        if (type.isPrimitiveType() && node instanceof SchemaNode.PrimitiveNode leaf) {
            return column(field, leaf.column());
        }
        if (node instanceof SchemaNode.GroupNode group) {
            if (type.isStructType() && group.isStruct()) {
                return struct(type.asStructType(), group, layer);
            }
            if (type.isListType() && group.isList()) {
                return list(field, type.asListType(), group, layer);
            }
            if (type.isMapType() && group.isMap()) {
                return map(field, type.asMapType(), group, layer);
            }
        }
        throw storedOtherwise(field, node);
    }

    private FieldValues column(Types.NestedField field, ColumnSchema column) throws UnsupportedFileException {
        ColumnValues values = ColumnValues.of(field.type(), column);
        if (values == null) {
            throw new UnsupportedFileException("column '" + field.name() + "' of type " + field.type()
                    + " is stored as " + column);
        }
        columnsById.put(field.fieldId(), column);
        return FieldValues.column(read(column), values);
    }

    private FieldValues struct(Types.StructType type, SchemaNode.GroupNode group, int layer)
            throws UnsupportedFileException {
        StructValues.Layout structs = StructValues.Layout.of(type, true);
        if (group.repetitionType() == RepetitionType.REQUIRED) {
            return FieldValues.struct(structs, fields(type.fields(), group, layer));
        }
        int column = columnPaths.size();
        List<FieldValues> values = fields(type.fields(), group, layer + 1);
        readAnyOf(group, column);
        return FieldValues.struct(structs, values, column, layer);
    }

    private FieldValues list(Types.NestedField field, Types.ListType type, SchemaNode.GroupNode group, int layer)
            throws UnsupportedFileException {
        List<SchemaNode> entry = entry(field, group, 1);
        SchemaNode element = entry.get(0);
        if (element != group.getListElement()) {
            throw storedOtherwise(field, group);
        }
        int column = columnPaths.size();
        FieldValues elements = entryValues(type.fields().get(0), element, layer + 1);
        readAnyOf(group, column);
        return FieldValues.list(elements, column, layer);
    }

    private FieldValues map(Types.NestedField field, Types.MapType type, SchemaNode.GroupNode group, int layer)
            throws UnsupportedFileException {
        List<SchemaNode> entry = entry(field, group, 2);
        int column = columnPaths.size();
        FieldValues keys = entryValues(type.fields().get(0), entry.get(0), layer + 1);
        FieldValues values = entryValues(type.fields().get(1), entry.get(1), layer + 1);
        readAnyOf(group, column);
        return FieldValues.map(keys, values, column, layer);
    }

    /// The `size` nodes of the repeated group in `group`, a list or map in the form Iceberg writes.
    private static List<SchemaNode> entry(Types.NestedField field, SchemaNode.GroupNode group, int size)
            throws UnsupportedFileException {
        if (group.children().size() == 1 && group.children().get(0) instanceof SchemaNode.GroupNode repeated
                && repeated.repetitionType() == RepetitionType.REPEATED && !repeated.isList() && !repeated.isMap()
                && repeated.children().size() == size) {
            return repeated.children();
        }
        throw storedOtherwise(field, group);
    }

    /// The values of `field`, the element of a list or the key or value of a map.
    private FieldValues entryValues(Types.NestedField field, SchemaNode node, int layer)
            throws UnsupportedFileException {
        if (node.fieldId() == null || node.fieldId() != field.fieldId()) {
            throw new UnsupportedFileException("its column '" + node.name() + "' has the field id " + node.fieldId()
                    + " in place of " + field.fieldId());
        }
        return values(field, node, layer);
    }

    private static UnsupportedFileException storedOtherwise(Types.NestedField field, SchemaNode node) {
        return new UnsupportedFileException("column '" + field.name() + "' of type " + field.type()
                + " is stored as " + node);
    }

    /// Reads `column`, and returns its index among the columns of the read.
    private int read(ColumnSchema column) throws UnsupportedFileException {
        String path = column.fieldPath().toString();
        if (isAmbiguous(path)) {
            throw new UnsupportedFileException("several columns have the path '" + path + "'");
        }
        columnPaths.add(path);
        return columnPaths.size() - 1;
    }

    /// Reads a column of `group`, if none has been added since the read had `count`: which of its
    /// values are null, or how many it has, is known from its columns only.
    private void readAnyOf(SchemaNode.GroupNode group, int count) throws UnsupportedFileException {
        if (columnPaths.size() > count) {
            return;
        }
        List<ColumnSchema> columns = new ArrayList<>();
        addColumns(group, columns);
        read(columns.stream().min(Comparator.comparingInt(ColumnSchema::maxRepetitionLevel))
                .orElseThrow(() -> new UnsupportedFileException("its group '" + group.name() + "' has no columns")));
    }

    private static void addColumns(SchemaNode node, List<ColumnSchema> columns) {
        switch (node) {
            case SchemaNode.PrimitiveNode leaf -> columns.add(leaf.column());
            case SchemaNode.GroupNode group -> group.children().forEach(child -> addColumns(child, columns));
        }
    }

    /// Whether `path`, by which Hardwood is asked for a column, also names another: a dot is both a
    /// character of names and the separator of paths.
    private boolean isAmbiguous(String path) {
        int matches = 0;
        for (ColumnSchema column : file.getColumns()) {
            String other = column.fieldPath().toString();
            if (other.equals(path) || other.startsWith(path + ".")) {
                matches++;
            }
        }
        return matches > 1;
    }

    /// The columns to read from the file, by path.
    List<String> columnPaths() {
        return columnPaths;
    }

    boolean hasRowIndex() {
        return rowIndex;
    }

    /// The column read for the field `id`, or `null` if its values do not come from one.
    ColumnSchema column(int id) {
        return columnsById.get(id);
    }

    /// Whether the file has no column for the field `id`, which is null in each of its rows.
    boolean isAbsent(int id) {
        return absentIds.contains(id);
    }

    /// The current batch of `readers`, which read [#columnPaths()].
    RecordBatch batch(ColumnReaders readers) {
        long[] indexes = rowIndex ? readers.getRowIndexes() : null;
        return batch(new FileBatch(readers, rowIndex ? row -> indexes[row] : null), readers.getRecordCount());
    }

    /// `count` rows of a read without columns, the first of which has the index `firstRow` in the file.
    RecordBatch batch(long firstRow, int count) {
        return batch(new FileBatch(null, row -> firstRow + row), count);
    }

    private RecordBatch batch(FileBatch batch, int count) {
        return new RecordBatch(StructValues.of(layout, fields, batch), count);
    }
}
