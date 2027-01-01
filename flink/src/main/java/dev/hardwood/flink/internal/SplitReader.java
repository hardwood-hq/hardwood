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
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.List;
import java.util.TimeZone;

import org.apache.flink.connector.file.src.FileSourceSplit;
import org.apache.flink.connector.file.src.reader.BulkFormat;
import org.apache.flink.connector.file.src.util.Pool;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.columnar.ColumnarRowData;
import org.apache.flink.table.data.columnar.vector.VectorizedColumnBatch;
import org.apache.flink.table.data.columnar.vector.writable.WritableColumnVector;
import org.apache.flink.table.types.logical.RowType;

import dev.hardwood.HardwoodContext;
import dev.hardwood.InputFile;
import dev.hardwood.internal.ExceptionContext;
import dev.hardwood.internal.predicate.FilterPredicateResolver;
import dev.hardwood.internal.predicate.ResolvedPredicate;
import dev.hardwood.internal.reader.plan.RowGroupSplits;
import dev.hardwood.metadata.RowGroup;
import dev.hardwood.reader.ColumnReaders;
import dev.hardwood.reader.FilterPredicate;
import dev.hardwood.reader.ParquetFileReader;
import dev.hardwood.reader.ParquetFileReader.ColumnReadersBuilder;
import dev.hardwood.reader.RowGroupPredicate;
import dev.hardwood.schema.ColumnProjection;
import dev.hardwood.schema.FileSchema;
import dev.hardwood.schema.SchemaNode;
import dev.hardwood.schema.SchemaNode.GroupNode;

/// Reads one [FileSourceSplit] into batches of [RowData].
///
/// A local file is read as Hardwood maps it, a file of any other scheme through Flink's file
/// system ([FlinkInputFile]). The split reads the row groups whose midpoint lies in its byte
/// range, so the splits of a file read each row group exactly once. Each Hardwood batch of at most `batchSize` records
/// fills one Flink batch. The read decodes on the thread calling [#readBatch()]: Flink runs
/// one reader per source subtask, and the job's parallelism spreads the decoding.
public final class SplitReader implements BulkFormat.Reader<RowData> {

    private final String file;
    private final HardwoodContext context;
    private final ParquetFileReader fileReader;
    private final SplitRows rows;
    private final FieldReader[] fieldReaders;
    private final int batchSize;
    private final Pool<Batch> pool;
    /// The position in the split of the next batch's first row, where the read returns every row.
    private long position;
    private final long rowsToSkip;

    private SplitReader(String file, HardwoodContext context, ParquetFileReader fileReader, SplitRows rows, FieldReader[] fieldReaders,
                        int batchSize, int poolSize, long rowsToSkip) {
        this.file = file;
        this.context = context;
        this.fileReader = fileReader;
        this.rows = rows;
        this.fieldReaders = fieldReaders;
        this.batchSize = batchSize;
        this.rowsToSkip = rowsToSkip;
        this.pool = new Pool<>(poolSize);
        for (int i = 0; i < poolSize; i++) {
            pool.add(new Batch(fieldReaders, batchSize, pool.recycler()));
        }
    }

    /// Opens the split and positions the reader after the first `rowsToSkip` rows of its row
    /// groups. The read skips rows by the part of `filters` the file allows ([FilterPredicates])
    /// and returns only the rows `filter` matches, unless it is `null`; `rowsToSkip` counts the rows so skipped too, whatever filters the read that counted had.
    public static SplitReader open(FileSourceSplit split, RowType rowType, List<Filter> filters, FilterPredicate filter,
                                   int batchSize, boolean utcTimestamps, int poolSize, long rowsToSkip)
            throws IOException {
        String file = split.path().toString();
        HardwoodContext context = HardwoodContext.create(0);
        ParquetFileReader fileReader = null;
        SplitRows rows = null;
        try {
            fileReader = ParquetFileReader.open(inputFile(split), context);
            GroupNode root = fileReader.getFileSchema().getRootNode();
            SchemaNode[] nodes = new SchemaNode[rowType.getFieldCount()];
            boolean anyColumn = false;
            for (int i = 0; i < nodes.length; i++) {
                nodes[i] = FieldReader.child(root, rowType.getFieldNames().get(i));
                anyColumn |= nodes[i] != null;
            }
            FilterPredicate predicate = and(filter,
                    FilterPredicates.toPredicate(filters, root, rowType, utcTimestamps, TimeZone.getDefault()));
            long start = split.offset();
            long end = split.length() > Long.MAX_VALUE - start ? Long.MAX_VALUE : start + split.length();
            RowGroupPredicate range = RowGroupPredicate.byteRange(start, end);
            ColumnReaders columns = null;
            if (!anyColumn && predicate == null) {
                rows = new SplitRows.Counted(rowGroups(fileReader, range, file), batchSize);
            }
            else {
                ColumnReadersBuilder builder = fileReader
                        .buildColumnReaders(anyColumn ? projection(rowType, nodes) : tested(predicate, fileReader.getFileSchema()))
                        .filter(range).batchSize(batchSize);
                if (predicate == null) {
                    columns = builder.build();
                    rows = new SplitRows.All(columns);
                }
                else {
                    columns = builder.filter(predicate).rowIndexes().build();
                    rows = new SplitRows.Filtered(columns, fileReader.getFileMetaData().rowGroups(), rowGroups(fileReader, range, file));
                }
            }
            FieldReader[] fieldReaders = new FieldReader[nodes.length];
            for (int i = 0; i < nodes.length; i++) {
                fieldReaders[i] = FieldReader.create(columns, rowType.getFieldNames().get(i), rowType.getTypeAt(i), nodes[i],
                        utcTimestamps);
            }
            return new SplitReader(file, context, fileReader, rows, fieldReaders, batchSize, poolSize, rowsToSkip);
        }
        catch (IOException e) {
            closeAll(e, rows, fileReader, context);
            throw e;
        }
        catch (RuntimeException e) {
            RuntimeException inFile = ExceptionContext.addFileContext(file, e);
            closeAll(inFile, rows, fileReader, context);
            throw inFile;
        }
    }

    private static List<RowGroup> rowGroups(ParquetFileReader fileReader, RowGroupPredicate range, String file) {
        List<RowGroup> all = fileReader.getFileMetaData().rowGroups();
        List<RowGroup> kept = new ArrayList<>(all.size());
        for (int i = 0; i < all.size(); i++) {
            if (RowGroupSplits.contains(range, all.get(i), i, file)) {
                kept.add(all.get(i));
            }
        }
        return kept;
    }

    /// Both predicates, either of which may be `null`.
    private static FilterPredicate and(FilterPredicate a, FilterPredicate b) {
        if (a == null || b == null) {
            return a == null ? b : a;
        }
        return FilterPredicate.and(a, b);
    }

    /// A column `predicate` tests, for a filtered read of no column of the row type: a read
    /// projects at least one, and this one is read for the filter anyway.
    private static ColumnProjection tested(FilterPredicate predicate, FileSchema schema) {
        BitSet columns = new BitSet(schema.getColumnCount());
        ResolvedPredicate.collectColumnIndices(FilterPredicateResolver.resolve(predicate, schema), columns);
        return ColumnProjection.columns(schema.getColumn(columns.nextSetBit(0)).fieldPath().toString());
    }

    /// The columns beneath `nodes` that `rowType` reads.
    private static ColumnProjection projection(RowType rowType, SchemaNode[] nodes) {
        List<String> projected = new ArrayList<>();
        for (int i = 0; i < nodes.length; i++) {
            if (nodes[i] != null) {
                projected.addAll(FieldReader.projection(rowType.getTypeAt(i), nodes[i]));
            }
        }
        return ColumnProjection.columns(projected.toArray(new String[0]));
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
        try {
            return fill(batch) ? batch.iterator : null;
        }
        catch (RuntimeException e) {
            throw ExceptionContext.addFileContext(file, e);
        }
    }

    /// Fills `batch` with the next rows after those to skip, or recycles it and returns `false` if
    /// there are none. Batches made only of rows to skip are not filled.
    private boolean fill(Batch batch) throws IOException {
        int count;
        while ((count = rows.nextBatch()) >= 0) {
            if (count > batchSize) {
                throw new IllegalStateException("Batch of " + count + " records exceeds the batch size " + batchSize);
            }
            long[] positions = rows.positions();
            long firstPosition = position;
            position += count;
            int first = firstAfterSkipped(count, firstPosition, positions);
            if (first < count) {
                batch.fill(fieldReaders, count);
                batch.iterator.set(count, first, firstPosition, positions);
                return true;
            }
        }
        batch.recycle();
        return false;
    }

    /// The index of the batch's first row at or after the position `rowsToSkip`, or `count` if there is none.
    private int firstAfterSkipped(int count, long firstPosition, long[] positions) {
        if (positions == null) {
            return (int) Math.clamp(rowsToSkip - firstPosition, 0L, (long) count);
        }
        int first = Arrays.binarySearch(positions, rowsToSkip);
        return first >= 0 ? first : -first - 1;
    }

    @Override
    public void close() throws IOException {
        closeAll(null, rows, fileReader, context);
    }

    private static void closeAll(Throwable primary, SplitRows rows, ParquetFileReader fileReader,
                                 HardwoodContext context)
            throws IOException {
        Throwable failure = primary;
        try {
            if (rows != null) {
                rows.close();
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
        private final RowIterator iterator;

        private Batch(FieldReader[] fieldReaders, int batchSize, Pool.Recycler<Batch> recycler) {
            vectors = new WritableColumnVector[fieldReaders.length];
            for (int i = 0; i < vectors.length; i++) {
                vectors[i] = fieldReaders[i].createVector(batchSize);
            }
            columnBatch = new VectorizedColumnBatch(vectors);
            iterator = new RowIterator(new ColumnarRowData(columnBatch), () -> recycler.recycle(this));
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
