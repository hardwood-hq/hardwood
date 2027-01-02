/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.iceberg.generics.internal;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.System.Logger.Level;
import java.util.List;
import java.util.Map;
import java.util.function.Predicate;

import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.MetadataColumns;
import org.apache.iceberg.Schema;
import org.apache.iceberg.data.GenericDeleteFilter;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.deletes.PositionDeleteIndex;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.formats.FormatModelRegistry;
import org.apache.iceberg.formats.ReadBuilder;
import org.apache.iceberg.io.CloseableGroup;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.CloseableIterator;
import org.apache.iceberg.io.FilterIterator;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.mapping.NameMapping;

import dev.hardwood.HardwoodContext;
import dev.hardwood.internal.ExceptionContext;
import dev.hardwood.internal.reader.engine.PreparedRead;
import dev.hardwood.internal.schema.ProjectedSchema;
import dev.hardwood.internal.util.Lazy;
import dev.hardwood.reader.ColumnReaders;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.reader.RowGroupPredicate;
import dev.hardwood.reader.RowIndexSet;
import dev.hardwood.schema.ColumnProjection;

/// The rows of one scan task's part of a data file, without the deleted ones. May leave out rows the
/// residual filter does not match. A file this module does not support is read by Iceberg.
final class FileRecords extends CloseableGroup implements CloseableIterable<Record> {

    private static final Lazy<System.Logger> LOG = Lazy.of(() -> System.getLogger(FileRecords.class.getName()));

    private final InputFile file;
    private final FileScanTask task;
    private final Expression residual;
    private final GenericDeleteFilter deletes;
    private final Map<Integer, ?> constants;
    private final NameMapping mapping;
    private final boolean caseSensitive;
    private final HardwoodContext context;

    /// @param residual the part of the filter the file's partition does not decide
    /// @param deletes the deletes of the file
    /// @param constants the values of the fields that have one value in the whole file, by field id
    /// @param mapping the field ids of files that store none, by name, `null` if the table has no mapping
    FileRecords(InputFile file, FileScanTask task, Expression residual, GenericDeleteFilter deletes,
            Map<Integer, ?> constants, NameMapping mapping, boolean caseSensitive, HardwoodContext context) {
        this.file = file;
        this.task = task;
        this.residual = residual;
        this.deletes = deletes;
        this.constants = constants;
        this.mapping = mapping;
        this.caseSensitive = caseSensitive;
        this.context = context;
    }

    @Override
    public CloseableIterator<Record> iterator() {
        CloseableIterator<Record> records;
        try {
            records = open();
        }
        catch (UnsupportedFileException e) {
            LOG.get().log(Level.INFO, () -> ExceptionContext.filePrefix(file.location())
                    + "Read by Iceberg's reader: " + e.getMessage());
            CloseableIterable<Record> iceberg = deletes.filter(readByIceberg());
            addCloseable(iceberg);
            records = iceberg.iterator();
        }
        catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        addCloseable(records);
        return records;
    }

    private CloseableIterable<Record> readByIceberg() {
        ReadBuilder<Record, Object> builder = FormatModelRegistry.readBuilder(task.file().format(), Record.class, file);
        if (mapping != null) {
            builder.withNameMapping(mapping);
        }
        return builder.project(deletes.requiredSchema())
                .idToConstant(constants)
                .split(task.start(), task.length())
                .caseSensitive(caseSensitive)
                // the task's, by which Iceberg's reader skips no row group that holds a match
                .filter(task.residual())
                .build();
    }

    private CloseableIterator<Record> open() throws IOException, UnsupportedFileException {
        if (task.file().format() != FileFormat.PARQUET) {
            throw new UnsupportedFileException("it is not a Parquet file");
        }
        if (task.file().keyMetadata() != null) {
            throw new UnsupportedFileException("it is encrypted");
        }
        ParquetFileReader reader = ParquetFileReader.open(new IcebergInputFile(file), context);
        try {
            CloseableIterator<Record> records = new BatchIterator(batches(reader), reader);
            return deletes.hasEqDeletes() ? withoutEqualityDeletes(records) : records;
        }
        catch (IOException | RuntimeException | UnsupportedFileException e) {
            try (reader) {
                throw e;
            }
        }
    }

    private CloseableIterator<Record> withoutEqualityDeletes(CloseableIterator<Record> records) {
        Predicate<Record> kept = deletes.eqDeletedRowFilter();
        return new FilterIterator<>(records) {
            @Override
            protected boolean shouldKeep(Record record) {
                return kept.test(record);
            }
        };
    }

    /// The fields to read: those the deletes ask for, less the row index where it is among them only
    /// for Iceberg to leave out deleted rows, and then comes last.
    private Schema readSchema() {
        Schema required = deletes.requiredSchema();
        int last = required.columns().size() - 1;
        boolean added = last >= 0 && required.columns().get(last).fieldId() == MetadataColumns.ROW_POSITION.fieldId()
                && deletes.expectedSchema().findField(MetadataColumns.ROW_POSITION.fieldId()) == null;
        return added ? new Schema(required.columns().subList(0, last)) : required;
    }

    private Batches batches(ParquetFileReader reader) throws IOException, UnsupportedFileException {
        Schema readSchema = readSchema();
        PositionDeleteIndex positions = deletes.deletedRowPositions();
        RowIndexSet deleted = positions == null ? null : positions::forEachInRange;
        FieldIds ids = FieldIds.of(reader.getFileSchema(), mapping, readSchema, constants, file.location());
        FileProjection fields = FileProjection.of(readSchema, constants, reader.getFileSchema(), ids);
        RowFilter filter = RowFilter.of(residual, readSchema, fields, caseSensitive);
        if (filter.matchesNothing()) {
            return () -> null;
        }
        RowGroupPredicate split = RowGroupPredicate.byteRange(task.start(), task.start() + task.length());
        List<String> columns = fields.columnPaths();
        if (columns.isEmpty()) {
            return new RowCountBatches(fields, reader.getFileMetaData().rowGroups(), split, file.location(), deleted);
        }
        ColumnProjection projection = ColumnProjection.columns(columns.toArray(String[]::new));
        if (deleted != null && !PreparedRead.takesMasks(reader.getFileSchema(),
                ProjectedSchema.create(reader.getFileSchema(), projection), reader.getFileMetaData().rowGroups())) {
            throw new UnsupportedFileException("it has deleted rows and a repeated column without an offset index");
        }
        ParquetFileReader.ColumnReadersBuilder builder = reader.buildColumnReaders(projection).filter(split);
        if (filter.predicate() != null) {
            builder.filter(filter.predicate());
        }
        if (fields.hasRowIndex()) {
            builder.rowIndexes();
        }
        if (deleted != null) {
            builder.excludeRows(deleted);
        }
        ColumnReaders readers = builder.build();
        return () -> readers.nextBatch() ? fields.batch(readers) : null;
    }
}
