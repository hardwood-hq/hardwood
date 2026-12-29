/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.scan;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

import dev.hardwood.internal.HardwoodContextImpl;
import dev.hardwood.internal.predicate.FilterPredicateResolver;
import dev.hardwood.internal.predicate.ResolvedPredicate;
import dev.hardwood.internal.reader.footer.FileColumnOrdinals;
import dev.hardwood.internal.reader.plan.FileMetadataCache;
import dev.hardwood.internal.reader.plan.RowGroupPruning;
import dev.hardwood.internal.schema.SchemaPathResolver;
import dev.hardwood.reader.FilterPredicate;
import dev.hardwood.schema.ColumnSchema;
import dev.hardwood.schema.FileSchema;

/// Plans a scan for a decoder outside the reader: resolves its projection against the first
/// file's schema, checks that every file has the projected columns with the same type and
/// levels, and keeps the row groups that pruning by the filter's statistics does not drop, as a
/// read prunes them ([RowGroupPruning#filterRowGroups]). The rows of a kept row group are not
/// filtered: a scan with a filter evaluates it on the values it decodes.
public final class ScanPlanner {

    private ScanPlanner() {
    }

    /// Plans a scan of `columnNames` over every file of `files`.
    ///
    /// @param filter the scan's filter, `null` for none
    /// @throws IllegalArgumentException if a column is not in the schema, is nested, or is named
    ///         twice, or if a file's column differs from the first file's
    public static ScanPlan plan(HardwoodContextImpl context, FileMetadataCache files, List<String> columnNames,
                                FilterPredicate filter) throws IOException {
        Objects.requireNonNull(context, "context");
        Objects.requireNonNull(files, "files");
        if (columnNames.isEmpty()) {
            throw new IllegalArgumentException("A scan projects at least one column");
        }
        FileSchema schema = files.getFile(0).schema();
        List<ColumnSchema> columns = projected(schema, columnNames);
        ResolvedPredicate resolved = resolve(filter, schema);
        RowGroupPruning pruning = new RowGroupPruning(context, resolved, true);
        List<ScanPlan.Unit> units = new ArrayList<>();
        for (int fileIndex = 0; fileIndex < files.inputFiles().size(); fileIndex++) {
            FileMetadataCache.PreparedFile file = files.getFile(fileIndex);
            int[] ordinals = ordinals(file, columns);
            if (fileIndex > 0 && resolved != null) {
                requireSameColumns(file, schema);
            }
            FileColumnOrdinals filterOrdinals = FileColumnOrdinals.identity(file.schema().getColumnCount(), resolved,
                    file.boundsReadability());
            RowGroupPruning.FilteredRowGroups kept = pruning.filterRowGroups(file.rowGroups(), file.inputFile(),
                    filterOrdinals);
            for (RowGroupPruning.FilteredRowGroup rowGroup : kept.rowGroups()) {
                units.add(new ScanPlan.Unit(fileIndex, file.inputFile(), rowGroup.fileRowGroupIndex(),
                        rowGroup.rowGroup(), rowGroup.alwaysMatches(), ordinals));
            }
        }
        return new ScanPlan(schema, columns, units);
    }

    private static ResolvedPredicate resolve(FilterPredicate filter, FileSchema schema) {
        if (filter == null) {
            return null;
        }
        SchemaPathResolver paths = SchemaPathResolver.of(schema);
        ResolvedPredicate resolved = FilterPredicateResolver.resolve(filter, paths);
        FilterPredicateResolver.requireDistinctlyNamedPaths(resolved, paths);
        return resolved;
    }

    private static List<ColumnSchema> projected(FileSchema schema, List<String> columnNames) {
        List<ColumnSchema> columns = new ArrayList<>(columnNames.size());
        for (String name : columnNames) {
            ColumnSchema column = schema.getColumn(name);
            if (column.maxRepetitionLevel() > 0) {
                throw new IllegalArgumentException("Column '" + name + "' is nested: a scan reads flat columns only");
            }
            if (columns.contains(column)) {
                throw new IllegalArgumentException("Column '" + name + "' is projected twice");
            }
            columns.add(column);
        }
        return columns;
    }

    /// The index of each projected column in `file`'s row groups, checked to have the first
    /// file's type and levels.
    private static int[] ordinals(FileMetadataCache.PreparedFile file, List<ColumnSchema> columns) {
        int[] ordinals = new int[columns.size()];
        for (int i = 0; i < columns.size(); i++) {
            ColumnSchema expected = columns.get(i);
            ColumnSchema actual = file.schema().getColumn(expected.fieldPath());
            if (actual.type() != expected.type() || actual.maxDefinitionLevel() != expected.maxDefinitionLevel()
                    || actual.maxRepetitionLevel() != expected.maxRepetitionLevel()
                    || !Objects.equals(actual.typeLength(), expected.typeLength())) {
                throw new IllegalArgumentException("Column '" + expected.fieldPath() + "' of file '"
                        + file.inputFile().name() + "' is " + describe(actual) + ", not " + describe(expected));
            }
            ordinals[i] = actual.columnIndex();
        }
        return ordinals;
    }

    /// A filter's statistics are looked up by the first file's leaf ordinals, so a filtered scan
    /// takes files whose leaves are the first file's.
    private static void requireSameColumns(FileMetadataCache.PreparedFile file, FileSchema first) {
        if (!file.schema().getColumns().equals(first.getColumns())) {
            throw new IllegalArgumentException("File '" + file.inputFile().name()
                    + "' has other columns than the first file: a filtered scan reads files of one schema");
        }
    }

    private static String describe(ColumnSchema column) {
        return column.type() + " (max definition level " + column.maxDefinitionLevel() + ", max repetition level "
                + column.maxRepetitionLevel() + ")";
    }
}
