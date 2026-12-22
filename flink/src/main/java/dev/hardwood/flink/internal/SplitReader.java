/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.flink.internal;

import java.io.IOException;
import java.io.InterruptedIOException;
import java.net.URI;
import java.nio.file.Path;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.List;

import org.apache.flink.connector.file.src.FileSourceSplit;
import org.apache.flink.connector.file.src.reader.BulkFormat;
import org.apache.flink.connector.file.src.util.Pool;
import org.apache.flink.connector.file.table.ColumnarRowIterator;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.columnar.ColumnarRowData;
import org.apache.flink.table.data.columnar.vector.VectorizedColumnBatch;
import org.apache.flink.table.data.columnar.vector.writable.WritableColumnVector;
import org.apache.flink.table.types.logical.RowType;

import dev.hardwood.HardwoodContext;
import dev.hardwood.InputFile;
import dev.hardwood.reader.ColumnReaders;
import dev.hardwood.reader.FilterPredicate;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.reader.ParquetFileReader.ColumnReadersBuilder;
import dev.hardwood.reader.RowGroupPredicate;
import dev.hardwood.schema.ColumnProjection;
import dev.hardwood.schema.FileSchema;
import dev.hardwood.schema.SchemaNode;

/// Reads one [FileSourceSplit] into batches of [RowData].
///
/// A local file is read as Hardwood maps it, a file of any other scheme through Flink's file
/// system ([FlinkInputFile]). The split reads the row groups whose midpoint lies in its byte
/// range, so the splits of a file read each row group exactly once. Each Hardwood batch of at most `batchSize` records
/// fills one Flink batch. The read decodes on the thread calling [#readBatch()]: Flink runs
/// one reader per source subtask, and the job's parallelism spreads the decoding.
public final class SplitReader implements BulkFormat.Reader<RowData> {

    private final HardwoodContext context;
    private final ParquetFileReader fileReader;
    private final ColumnReaders columnReaders;
    private final FieldReader[] fieldReaders;
    private final int batchSize;
    private final Pool<Batch> pool;
    /// Rows of the split read past, returned or skipped.
    private long position;
    private long rowsToSkip;

    private SplitReader(HardwoodContext context, ParquetFileReader fileReader, ColumnReaders columnReaders,
                        FieldReader[] fieldReaders, int batchSize, int poolSize, long rowsToSkip) {
        this.context = context;
        this.fileReader = fileReader;
        this.columnReaders = columnReaders;
        this.fieldReaders = fieldReaders;
        this.batchSize = batchSize;
        this.rowsToSkip = rowsToSkip;
        this.pool = new Pool<>(poolSize);
        for (int i = 0; i < poolSize; i++) {
            pool.add(new Batch(fieldReaders, batchSize, pool.recycler()));
        }
    }

    /// Opens the split and positions the reader after its first `rowsToSkip` rows. The read skips
    /// rows by the part of `filters` the file allows ([FilterPredicates]); `rowsToSkip` counts
    /// the rows a read under the same filters returned.
    public static SplitReader open(FileSourceSplit split, RowType rowType, List<Filter> filters, int batchSize,
                                   boolean utcTimestamps, int poolSize, long rowsToSkip)
            throws IOException {
        HardwoodContext context = HardwoodContext.create(0);
        ParquetFileReader fileReader = null;
        ColumnReaders columnReaders = null;
        try {
            fileReader = ParquetFileReader.open(inputFile(split), context);
            FileSchema schema = fileReader.getFileSchema();
            List<String> fieldNames = rowType.getFieldNames();
            SchemaNode[] nodes = new SchemaNode[fieldNames.size()];
            List<String> projected = new ArrayList<>();
            for (int i = 0; i < nodes.length; i++) {
                nodes[i] = FieldReader.child(schema.getRootNode(), fieldNames.get(i));
                if (nodes[i] != null) {
                    projected.add(nodes[i].name());
                }
            }
            if (projected.isEmpty()) {
                // Rows without any column of the file still have to be counted: read the
                // first column for its record counts.
                projected.add(schema.getRootNode().children().get(0).name());
            }
            long start = split.offset();
            long end = split.length() > Long.MAX_VALUE - start ? Long.MAX_VALUE : start + split.length();
            ColumnReadersBuilder builder = fileReader.buildColumnReaders(ColumnProjection.columns(projected.toArray(new String[0])))
                    .filter(RowGroupPredicate.byteRange(start, end))
                    .batchSize(batchSize);
            FilterPredicate predicate = FilterPredicates.toPredicate(filters, schema.getRootNode(), rowType,
                    FilterPredicates.timestampOffset(utcTimestamps, ZoneId.systemDefault()));
            if (predicate != null) {
                builder.filter(predicate);
            }
            columnReaders = builder.build();
            FieldReader[] fieldReaders = new FieldReader[nodes.length];
            for (int i = 0; i < nodes.length; i++) {
                fieldReaders[i] = FieldReader.create(columnReaders, rowType.getTypeAt(i), nodes[i], utcTimestamps,
                        split.path().getName());
            }
            return new SplitReader(context, fileReader, columnReaders, fieldReaders, batchSize, poolSize, rowsToSkip);
        }
        catch (IOException | RuntimeException e) {
            closeAll(e, columnReaders, fileReader, context);
            throw e;
        }
    }

    /// The split's file: a local file as Hardwood maps it, any other through Flink's file system.
    private static InputFile inputFile(FileSourceSplit split) {
        URI uri = split.path().toUri();
        if (uri.getScheme() == null) {
            return InputFile.of(Path.of(uri.getPath()));
        }
        if ("file".equals(uri.getScheme())) {
            return InputFile.of(Path.of(uri));
        }
        return new FlinkInputFile(split.path(), split.fileSize(), split.fileModificationTime());
    }

    @Override
    public BulkFormat.RecordIterator<RowData> readBatch() throws IOException {
        Batch batch;
        try {
            batch = pool.pollEntry();
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new InterruptedIOException("Interrupted while waiting for a free batch");
        }
        int count = nextBatchToReturn();
        if (count < 0) {
            batch.recycle();
            return null;
        }
        batch.fill(fieldReaders, count);
        batch.iterator.set(count, position);
        position += count;
        for (; rowsToSkip > 0; rowsToSkip--) {
            batch.iterator.next();
        }
        return batch.iterator;
    }

    /// Advances to the next batch holding a row not to skip and returns its record count, or
    /// `-1` once the split is exhausted. Batches made only of rows to skip are not filled.
    private int nextBatchToReturn() throws IOException {
        while (columnReaders.nextBatch()) {
            int count = columnReaders.getRecordCount();
            if (count > batchSize) {
                throw new IllegalStateException("Batch of " + count + " records exceeds the batch size " + batchSize);
            }
            if (rowsToSkip < count) {
                return count;
            }
            rowsToSkip -= count;
            position += count;
        }
        return -1;
    }

    @Override
    public void close() throws IOException {
        closeAll(null, columnReaders, fileReader, context);
    }

    private static void closeAll(Throwable primary, ColumnReaders columnReaders, ParquetFileReader fileReader,
                                 HardwoodContext context)
            throws IOException {
        Throwable failure = primary;
        try {
            if (columnReaders != null) {
                columnReaders.close();
            }
        }
        catch (IOException | RuntimeException e) {
            failure = suppress(failure, e);
        }
        try {
            if (fileReader != null) {
                fileReader.close();
            }
        }
        catch (IOException | RuntimeException e) {
            failure = suppress(failure, e);
        }
        try {
            context.close();
        }
        catch (RuntimeException e) {
            failure = suppress(failure, e);
        }
        if (primary == null && failure instanceof IOException io) {
            throw io;
        }
        if (primary == null && failure instanceof RuntimeException runtime) {
            throw runtime;
        }
    }

    private static Throwable suppress(Throwable failure, Throwable e) {
        if (failure == null) {
            return e;
        }
        failure.addSuppressed(e);
        return failure;
    }

    /// The vectors of one Flink batch and the iterator over its rows.
    private static final class Batch {

        private final WritableColumnVector[] vectors;
        private final VectorizedColumnBatch columnBatch;
        private final ColumnarRowIterator iterator;

        private Batch(FieldReader[] fieldReaders, int batchSize, Pool.Recycler<Batch> recycler) {
            vectors = new WritableColumnVector[fieldReaders.length];
            for (int i = 0; i < vectors.length; i++) {
                vectors[i] = fieldReaders[i].createVector(batchSize);
            }
            columnBatch = new VectorizedColumnBatch(vectors);
            iterator = new ColumnarRowIterator(new ColumnarRowData(columnBatch), () -> recycler.recycle(this));
        }

        private void fill(FieldReader[] fieldReaders, int count) {
            for (int i = 0; i < vectors.length; i++) {
                vectors[i].reset();
                fieldReaders[i].fill(vectors[i], count);
            }
            columnBatch.setNumRows(count);
        }

        private void recycle() {
            iterator.releaseBatch();
        }
    }
}
