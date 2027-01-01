/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.reader;

import java.io.Closeable;
import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import dev.hardwood.Experimental;
import dev.hardwood.internal.ExceptionContext;
import dev.hardwood.internal.reader.batch.NestedLevelComputer;
import dev.hardwood.internal.reader.row.BatchCursor;
import dev.hardwood.internal.reader.row.ColumnBatches;
import dev.hardwood.internal.reader.row.RowMistakes;
import dev.hardwood.internal.schema.ProjectedSchema;
import dev.hardwood.internal.util.InternedNameMap;
import dev.hardwood.schema.ColumnProjection;
import dev.hardwood.schema.ColumnSchema;
import dev.hardwood.schema.FileSchema;

/// Holds multiple [ColumnReader] instances backed by one shared decode
/// pipeline for batch-oriented projection reads. Works for both
/// single- and multi-file [ParquetFileReader] inputs; the pipeline
/// transparently handles cross-file prefetching when more than one file is
/// involved.
///
/// [#nextBatch()] advances every underlying reader in lockstep: a single call drives
/// every reader, returns false when the readers are exhausted, and validates that the
/// readers report matching record counts. The readers show the current batch;
/// they do not advance or close on their own.
///
/// ```java
/// try (ParquetFileReader parquet = ParquetFileReader.openAll(files);
///      ColumnReaders columns = parquet.buildColumnReaders(
///              ColumnProjection.columns("passenger_count", "trip_distance", "fare_amount"))
///              .build()) {
///
///     while (columns.nextBatch()) {
///         int count = columns.getRecordCount();
///         long[] v0 = columns.getColumnReader(0).getLongs();
///         double[] v1 = columns.getColumnReader(1).getDoubles();
///         double[] v2 = columns.getColumnReader(2).getDoubles();
///         // ...
///     }
/// }
/// ```
///
/// **This API is [Experimental]:** the shape may change in future releases.
@Experimental
public class ColumnReaders implements Closeable {

    /// The pipeline every reader of this group is a view of.
    private final BatchCursor cursor;
    /// One reader per column, in the order the projection first requests them.
    private final List<ColumnReader> readers;
    /// One reader per column, by dot-separated field path. A path that the fields of several
    /// columns join to maps to `null`.
    private final Map<String, ColumnReader> readersByName;
    /// One entry per position, in the order the projection requests the columns. A column
    /// requested more than once has the same reader at each of its positions.
    private final ColumnReader[] readersByIndex;

    /// A group of views over the payload columns of `cursor`, the columns of `payload`.
    /// `layers` holds the layers of every column of `schema`, indexed by column index.
    ColumnReaders(BatchCursor cursor, FileSchema schema, ProjectedSchema payload, NestedLevelComputer.Layers[] layers) {
        int positionCount = payload.requestedColumnCount();
        this.cursor = cursor;
        this.readers = new ArrayList<>(positionCount);
        this.readersByName = new HashMap<>(positionCount);
        this.readersByIndex = new ColumnReader[positionCount];
        ColumnReader[] readersByProjected = new ColumnReader[payload.getProjectedColumnCount()];
        for (int position = 0; position < positionCount; position++) {
            int projectedIndex = payload.requestedColumn(position);
            ColumnReader reader = readersByProjected[projectedIndex];
            if (reader == null) {
                ColumnSchema columnSchema = schema.getColumn(payload.toOriginalIndex(projectedIndex));
                reader = new ColumnReader(cursor, projectedIndex, layers[columnSchema.columnIndex()], columnSchema,
                        true);
                readersByProjected[projectedIndex] = reader;
                readers.add(reader);
                String path = columnSchema.fieldPath().toString();
                readersByName.put(path, readersByName.containsKey(path) ? null : reader);
            }
            readersByIndex[position] = reader;
        }
    }

    /// Get the number of requested columns, counting a column once for every name in the
    /// projection that selects it.
    public int getColumnCount() {
        return readersByIndex.length;
    }

    /// Get the ColumnReader for a named column.
    /// For nested columns, use the dot-separated field path (e.g. `"address.zip"`).
    ///
    /// @param columnName the column name or dot-separated field path (must have been requested in the projection)
    /// @return the ColumnReader for the column
    /// @throws IllegalArgumentException if the column was not requested, or the name is the
    ///         dot-separated path of more than one requested column
    /// @throws NullPointerException if `columnName` is `null`
    public ColumnReader getColumnReader(String columnName) {
        Objects.requireNonNull(columnName, "columnName must not be null");
        ColumnReader reader = readersByName.get(columnName);
        if (reader == null) {
            if (readersByName.containsKey(columnName)) {
                throw new IllegalArgumentException(prefix() + "Column name '" + columnName
                        + "' is ambiguous: it is the dot-separated path of more than one requested column");
            }
            throw RowMistakes.unknownName(cursor.fileName(), columnName, InternedNameMap.NOT_FOUND);
        }
        return reader;
    }

    /// Get the ColumnReader by index within the requested columns.
    ///
    /// Indices follow the order the projection names its columns in, one index for every leaf
    /// column a name selects. A name that selects several columns, such as a group or
    /// [ColumnProjection#all()], contributes them in schema order, so a column listed after a
    /// group in `columns(...)` sits after all of that group's leaf columns and moves when the
    /// group gains or loses a field. A column that several names select appears at each of
    /// their positions, with the same reader at each.
    ///
    /// @param index index among the requested leaf columns (0-based)
    /// @return the ColumnReader at the given index
    /// @throws IndexOutOfBoundsException if `index` is outside `[0, getColumnCount())`
    public ColumnReader getColumnReader(int index) {
        if (index < 0 || index >= readersByIndex.length) {
            throw RowMistakes.columnIndex(cursor.fileName(), index, readersByIndex.length);
        }
        return readersByIndex[index];
    }

    /// Advance every underlying [ColumnReader] to its next batch in lockstep. This is the only
    /// way to advance the group: [ColumnReader#nextBatch()] on one of its readers throws
    /// [IllegalStateException].
    ///
    /// All readers share one pipeline, so they always publish batches at the same row
    /// boundaries. This method advances that pipeline to its next batch and returns:
    ///
    /// - `true` when a new batch is available — callers can then read values via the
    ///   per-column accessors. The aligned record count is exposed through
    ///   [#getRecordCount()], and is at least one: under a filter, the batches the filter
    ///   keeps no record of are passed over.
    /// - `false` when the readers are exhausted — partial advancement is impossible
    ///   because all readers consume from the shared pipeline, so once one is done they
    ///   all are.
    ///
    /// As a defensive guard, a mismatch between the columns' decoded record counts
    /// throws [IllegalStateException]. Under correct internal behavior this can't
    /// happen — the guard exists to detect future regressions in the decode pipeline,
    /// not to be triggered in production.
    ///
    /// Once a call has thrown, the group cannot go on: no batch is available, and every later call
    /// throws the same exception again, or an [IllegalStateException] after an
    /// [java.io.InterruptedIOException].
    ///
    /// @return true if a new aligned batch is available across all readers, false if exhausted
    /// @throws IOException if the bytes could not be read
    /// @throws java.io.InterruptedIOException if the calling thread is interrupted while it waits
    ///         for the next batch; its interrupt status stays set
    /// @throws dev.hardwood.reader.ParquetReadException if the file's bytes are not what a
    ///         Parquet file can say: a footer or a page index that will not parse, a
    ///         dictionary page the metadata places outside its column chunk, a page whose
    ///         checksum fails, values that do not decode under the encoding declared for
    ///         them. In a multi-file read this covers a later file that is not Parquet at
    ///         all, or whose schema cannot be reconciled with the first file's
    /// @throws IllegalStateException if the readers report mismatched record counts, the
    ///         group was closed, on this thread or on another while it read, or an earlier call
    ///         was interrupted
    public boolean nextBatch() throws IOException {
        for (ColumnReader reader : readers) {
            reader.dropBatch();
        }
        if (!cursor.advance()) {
            return false;
        }
        for (ColumnReader reader : readers) {
            reader.takeUpBatch();
        }
        return true;
    }

    /// Number of records in the current batch.
    ///
    /// Equal to every underlying reader's [ColumnReader#getRecordCount()] — alignment is
    /// validated when the group advances.
    ///
    /// @throws IllegalStateException if no batch is currently available — call
    ///         [#nextBatch()] first
    public int getRecordCount() {
        return requireBatch().selectedCount();
    }

    /// The index in its file of each record of the current batch: the rows of the file before it,
    /// counted from zero in file order, whether or not the read returns them. Ascending,
    /// with [#getRecordCount()] entries. The array belongs to the batch, also with `reuseArrays()`:
    /// the caller may keep it.
    ///
    /// The count starts from zero in each file, so over several files a row is identified by its
    /// index and [#getFileIndex()].
    ///
    /// @throws IllegalStateException if the readers were built without
    ///         [ParquetFileReader.ColumnReadersBuilder#rowIndexes()], or no batch is available
    public long[] getRowIndexes() {
        requireBatch();
        return cursor.rowIndexes();
    }

    /// The index of the file the current batch is in, in the order the files were supplied to
    /// [ParquetFileReader#openAll(java.util.List)], as [ParquetFileReader#getFileMetaData(int)]
    /// numbers them; `0` on a reader over one file. A batch never spans files.
    ///
    /// @throws IllegalStateException if no batch is available
    public int getFileIndex() {
        requireBatch();
        return cursor.fileIndex();
    }

    /// The current batch.
    ///
    /// @throws IllegalStateException if no batch is available
    private ColumnBatches requireBatch() {
        ColumnBatches batch = cursor.batch();
        if (batch == null) {
            throw new IllegalStateException(prefix() + "No batch available. Call nextBatch() first.");
        }
        return batch;
    }

    private String prefix() {
        return ExceptionContext.filePrefix(cursor.fileName());
    }

    /// Releases the resources held by every reader of this group, after which [#nextBatch()]
    /// throws [IllegalStateException], as does one running on another thread when the group
    /// closes. Idempotent: a call on another thread while a close runs, such as the
    /// [ParquetFileReader]'s, returns once that close has completed.
    @Override
    public void close() throws IOException {
        cursor.close();
    }

}
