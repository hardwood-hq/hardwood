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

import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Schema;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.formats.FormatModelRegistry;
import org.apache.iceberg.formats.ReadBuilder;
import org.apache.iceberg.io.CloseableGroup;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.CloseableIterator;
import org.apache.iceberg.io.InputFile;

import dev.hardwood.HardwoodContext;
import dev.hardwood.internal.ExceptionContext;
import dev.hardwood.internal.util.Lazy;
import dev.hardwood.reader.ColumnReaders;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.reader.RowGroupPredicate;
import dev.hardwood.schema.ColumnProjection;

/// The rows of one scan task's part of a data file, deleted rows included. May leave out rows the
/// residual filter does not match. A file this module does not support is read by Iceberg.
final class FileRecords extends CloseableGroup implements CloseableIterable<Record> {

    private static final Lazy<System.Logger> LOG = Lazy.of(() -> System.getLogger(FileRecords.class.getName()));

    private final InputFile file;
    private final FileScanTask task;
    private final Expression residual;
    private final Schema readSchema;
    private final Map<Integer, ?> constants;
    private final boolean caseSensitive;
    private final HardwoodContext context;

    /// @param residual the part of the filter the file's partition does not decide
    /// @param readSchema the fields of the records
    /// @param constants the values of the fields that have one value in the whole file, by field id
    FileRecords(InputFile file, FileScanTask task, Expression residual, Schema readSchema,
            Map<Integer, ?> constants, boolean caseSensitive, HardwoodContext context) {
        this.file = file;
        this.task = task;
        this.residual = residual;
        this.readSchema = readSchema;
        this.constants = constants;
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
            CloseableIterable<Record> iceberg = readByIceberg();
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
        return builder.project(readSchema)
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
            return new BatchIterator(batches(reader), reader);
        }
        catch (IOException | RuntimeException | UnsupportedFileException e) {
            try (reader) {
                throw e;
            }
        }
    }

    private Batches batches(ParquetFileReader reader) throws IOException, UnsupportedFileException {
        FileProjection fields = FileProjection.of(readSchema, constants, reader.getFileSchema());
        RowFilter filter = RowFilter.of(residual, readSchema, fields, caseSensitive);
        if (filter.matchesNothing()) {
            return () -> null;
        }
        RowGroupPredicate split = RowGroupPredicate.byteRange(task.start(), task.start() + task.length());
        List<String> columns = fields.columnPaths();
        if (columns.isEmpty()) {
            return new RowCountBatches(fields, reader.getFileMetaData().rowGroups(), split, file.location());
        }
        ParquetFileReader.ColumnReadersBuilder builder = reader
                .buildColumnReaders(ColumnProjection.columns(columns.toArray(String[]::new)))
                .filter(split);
        if (filter.predicate() != null) {
            builder.filter(filter.predicate());
        }
        if (fields.hasRowIndex()) {
            builder.rowIndexes();
        }
        ColumnReaders readers = builder.build();
        return () -> readers.nextBatch() ? fields.batch(readers) : null;
    }
}
