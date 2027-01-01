/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.iceberg.generics.internal;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.IntFunction;

import org.apache.iceberg.MetadataColumns;
import org.apache.iceberg.Schema;
import org.apache.iceberg.types.Types;

import dev.hardwood.reader.ColumnReaders;
import dev.hardwood.schema.ColumnSchema;
import dev.hardwood.schema.FileSchema;

/// Where the value of each field of a read's records comes from in one file: a column with the
/// field's id, a value that is the same for the whole file, or the index of the row.
final class FileProjection {

    /// One of the three: `values` of a column, which is `columnNames.get(column)`, the row index, or
    /// else `constant`.
    private record Source(ColumnValues values, int column, boolean rowIndex, Object constant) {

        static Source ofColumn(ColumnValues values, int column) {
            return new Source(values, column, false, null);
        }

        static Source ofRowIndex() {
            return new Source(null, -1, true, null);
        }

        static Source ofConstant(Object constant) {
            return new Source(null, -1, false, constant);
        }
    }

    private final RecordBatch.Layout layout;
    private final List<Source> sources = new ArrayList<>();
    private final List<String> columnNames = new ArrayList<>();
    private final Map<Integer, ColumnSchema> columnsById = new HashMap<>();
    private final Set<Integer> absentIds = new HashSet<>();

    private FileProjection(RecordBatch.Layout layout) {
        this.layout = layout;
    }

    static FileProjection of(Schema readSchema, Map<Integer, ?> constants, FileSchema file)
            throws UnsupportedFileException {
        List<Types.NestedField> fields = readSchema.columns();
        Map<String, Integer> positions = new HashMap<>();
        for (int i = 0; i < fields.size(); i++) {
            positions.put(fields.get(i).name(), i);
        }
        FileProjection projection = new FileProjection(new RecordBatch.Layout(readSchema.asStruct(), positions));
        Map<Integer, ColumnSchema> topLevel = topLevelColumns(file);
        for (Types.NestedField field : fields) {
            projection.sources.add(projection.source(field, constants, topLevel, file));
        }
        return projection;
    }

    /// The columns outside any group, by field id.
    private static Map<Integer, ColumnSchema> topLevelColumns(FileSchema file) throws UnsupportedFileException {
        Map<Integer, ColumnSchema> columns = new HashMap<>();
        boolean hasIds = false;
        for (ColumnSchema column : file.getColumns()) {
            hasIds |= column.fieldId() != null;
            if (column.fieldId() != null && column.fieldPath().elements().size() == 1
                    && columns.put(column.fieldId(), column) != null) {
                throw new UnsupportedFileException("two columns have the field id " + column.fieldId());
            }
        }
        if (!hasIds) {
            throw new UnsupportedFileException("its columns have no field ids");
        }
        return columns;
    }

    private Source source(Types.NestedField field, Map<Integer, ?> constants, Map<Integer, ColumnSchema> topLevel,
            FileSchema file) throws UnsupportedFileException {
        int id = field.fieldId();
        // Iceberg's constants hold the values these two are derived from, not their values.
        if (id == MetadataColumns.ROW_ID.fieldId() || id == MetadataColumns.LAST_UPDATED_SEQUENCE_NUMBER.fieldId()) {
            throw new UnsupportedFileException("row lineage column '" + field.name() + "' is read");
        }
        if (constants.containsKey(id)) {
            return Source.ofConstant(constants.get(id));
        }
        if (id == MetadataColumns.ROW_POSITION.fieldId()) {
            return Source.ofRowIndex();
        }
        if (MetadataColumns.isMetadataColumn(id)) {
            throw new UnsupportedFileException("metadata column '" + field.name() + "' is read");
        }
        if (!field.type().isPrimitiveType()) {
            throw new UnsupportedFileException("column '" + field.name() + "' of type " + field.type() + " is nested");
        }
        ColumnSchema column = topLevel.get(id);
        return column == null ? absent(field) : column(field, column, file);
    }

    private Source absent(Types.NestedField field) throws UnsupportedFileException {
        if (field.initialDefault() != null) {
            throw new UnsupportedFileException("column '" + field.name() + "' takes its default value");
        }
        if (field.isRequired()) {
            throw new UnsupportedFileException("it lacks the required column '" + field.name() + "'");
        }
        absentIds.add(field.fieldId());
        return Source.ofConstant(null);
    }

    private Source column(Types.NestedField field, ColumnSchema column, FileSchema file)
            throws UnsupportedFileException {
        ColumnValues values = column.maxRepetitionLevel() > 0 ? null : ColumnValues.of(field.type(), column);
        if (values == null) {
            throw new UnsupportedFileException("column '" + field.name() + "' of type " + field.type()
                    + " is stored as " + column);
        }
        if (isAmbiguous(column.name(), file)) {
            throw new UnsupportedFileException("several columns have the path '" + column.name() + "'");
        }
        columnsById.put(field.fieldId(), column);
        columnNames.add(column.name());
        return Source.ofColumn(values, columnNames.size() - 1);
    }

    /// Whether `name`, by which Hardwood is asked for a top-level column, also names another: a dot is
    /// both a character of names and the separator of paths.
    private static boolean isAmbiguous(String name, FileSchema file) {
        int matches = 0;
        for (ColumnSchema column : file.getColumns()) {
            String path = column.fieldPath().toString();
            if (path.equals(name) || path.startsWith(name + ".")) {
                matches++;
            }
        }
        return matches > 1;
    }

    /// The columns to read from the file, by name.
    List<String> columnNames() {
        return columnNames;
    }

    boolean hasRowIndex() {
        return sources.stream().anyMatch(Source::rowIndex);
    }

    /// The column read for the field `id`, or `null` if its values do not come from one.
    ColumnSchema column(int id) {
        return columnsById.get(id);
    }

    /// Whether the file has no column for the field `id`, which is null in each of its rows.
    boolean isAbsent(int id) {
        return absentIds.contains(id);
    }

    /// The current batch of `readers`, which read [#columnNames()].
    RecordBatch batch(ColumnReaders readers) {
        IntFunction<Object>[] values = newValues();
        for (int i = 0; i < values.length; i++) {
            Source source = sources.get(i);
            values[i] = source.values() != null ? source.values().ofBatch(readers.getColumnReader(source.column()))
                    : source.rowIndex() ? rowIndexes(readers.getRowIndexes())
                    : constant(source.constant());
        }
        return new RecordBatch(layout, values, readers.getRecordCount());
    }

    /// `count` rows of a read without columns, the first of which has the index `firstRow` in the file.
    RecordBatch batch(long firstRow, int count) {
        IntFunction<Object>[] values = newValues();
        for (int i = 0; i < values.length; i++) {
            Source source = sources.get(i);
            values[i] = source.rowIndex() ? row -> firstRow + row : constant(source.constant());
        }
        return new RecordBatch(layout, values, count);
    }

    @SuppressWarnings("unchecked")
    private IntFunction<Object>[] newValues() {
        return new IntFunction[sources.size()];
    }

    private static IntFunction<Object> rowIndexes(long[] indexes) {
        return row -> indexes[row];
    }

    private static IntFunction<Object> constant(Object value) {
        return row -> value;
    }
}
