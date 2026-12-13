/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.writer;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;

import dev.hardwood.OutputFile;
import dev.hardwood.internal.compression.Compressor;
import dev.hardwood.internal.encoding.ByteArrayBuilder;
import dev.hardwood.internal.thrift.PageLimit;
import dev.hardwood.metadata.ColumnChunk;
import dev.hardwood.metadata.ColumnIndex;
import dev.hardwood.metadata.CompressionCodec;
import dev.hardwood.metadata.OffsetIndex;
import dev.hardwood.metadata.RowGroup;
import dev.hardwood.schema.FileSchema;
import dev.hardwood.writer.ColumnEncoding;
import dev.hardwood.writer.DataPageVersion;

/// Buffers the column chunks of a single row group. A record range's shredded levels are
/// appended across all columns; at flush the column chunks are written contiguously in
/// schema order, each recording the file offset at which its first page lands.
public final class RowGroupBuffer {

    /// Leaf values a slice aims to hold across the schema's columns. A slice's columns are
    /// appended in parallel and waited for together ([ParallelAppend]), and the caller sizes the
    /// slice and reads what the row group holds between slices, so a slice carries enough values
    /// per column to make that fixed cost small: a narrow schema takes more records per slice
    /// than a wide one. A row writer stages a slice's worth of records per batch for the same
    /// reason ([#recordsPerSlice(int)]).
    private static final int VALUES_PER_SLICE = 1 << 18;

    /// The fewest records a slice is sized to, which a wide schema reaches.
    static final int MIN_SLICE_RECORDS = 4096;

    /// The most records a slice is sized to, which a narrow schema reaches. It bounds a row
    /// writer's staged arrays, which hold a batch's entries: at 32,768 entries an array of
    /// 8-byte values is 256 KiB, below half of G1's smallest region (1 MiB), so a staged array
    /// is not allocated as a humongous object. A staged array beneath a `LIST` or `MAP` holds an
    /// entry per element, and the row writer submits its batch early to hold it to the same
    /// bound ([RowPlan#perElementStagesFull()]).
    static final int MAX_SLICE_RECORDS = 32_768;

    /// Records appended between two readings of what the row group holds. It does not bound
    /// how far a row group overshoots its byte target: [#sliceThatFits] halves a slice down to
    /// one record as the room runs out, whatever the slice started at.
    private final int sliceRecords;

    private final FileSchema schema;
    private final ColumnChunkBuffer[] columns;
    private final long targetBytes;
    /// The configured row target, held down to what a chunk's buffers can index. One bound rather
    /// than two: a caller's row target above the structural ceiling is the ceiling.
    private final int targetRows;
    private int rowCount;
    /// Holds each row group to its declared sort order; `null` where none is declared.
    private final SortOrderCheck sortOrder;
    /// Reusable pools shared across row groups of this writer to eliminate per-page humongous
    /// buffer churn during multi-threaded page compression and buffered chunk encoding.
    private final PageCompression.BufferPool pageBuffers = new PageCompression.BufferPool();
    private final ChunkSink.SlabPool chunkSlabs;
    private long peakRetainedBytes;

    /// Writes out and resets the buffered row group, which [RowGroupBuffer#append] calls to cut
    /// it.
    @FunctionalInterface
    public interface Flush {

        /// Writes the buffered row group out and [resets][RowGroupBuffer#reset()] the buffer.
        void flush() throws IOException;
    }

    /// @param schema the file schema
    /// @param pageTargetBytes encoded bytes after which a data page is cut at flush
    /// @param pageTargetRows records after which a data page is cut at flush
    /// @param rowGroupBufferTargetBytes retained bytes at which the row group is cut
    /// @param rowGroupTargetRows records at which the row group is cut
    /// @param encodings each leaf column's resolved encoding policy, in schema order
    /// @param statisticsTruncationLength the maximum `BYTE_ARRAY` `min` / `max` bound length
    /// @param compressor compresses each page body before it is buffered
    /// @param codec the codec `compressor` applies, recorded in each chunk's metadata
    /// @param pageVersion the header and layout of every data page
    /// @param bloomFilterFpps each leaf column's Bloom filter false-positive probability, in schema
    ///        order, `0` for a column without one
    /// @param sortOrder holds each row group to its declared sort order, or `null` where none is
    ///        declared
    public RowGroupBuffer(FileSchema schema, int pageTargetBytes, int pageTargetRows, long rowGroupBufferTargetBytes,
                          long rowGroupTargetRows, ColumnEncoding[] encodings,
                          int statisticsTruncationLength, Compressor compressor, CompressionCodec codec,
                          DataPageVersion pageVersion, double[] bloomFilterFpps, SortOrderCheck sortOrder) {
        this(schema, pageTargetBytes, pageTargetRows, rowGroupBufferTargetBytes, rowGroupTargetRows, encodings,
                statisticsTruncationLength, compressor, codec, pageVersion, bloomFilterFpps, sortOrder,
                MAX_STORE_CAPACITY);
    }

    /// A buffer whose column chunks are capped at `storeCapacity` rather than at
    /// [#MAX_STORE_CAPACITY], and whose row groups at the row ceiling that capacity sets. The
    /// real cap is crossed by a column chunk of two billion entries or two gigabytes of values,
    /// out of a test's reach, so the tests of the cut it forces lower it instead.
    RowGroupBuffer(FileSchema schema, int pageTargetBytes, int pageTargetRows, long rowGroupBufferTargetBytes,
                   long rowGroupTargetRows, ColumnEncoding[] encodings, int statisticsTruncationLength,
                   Compressor compressor, CompressionCodec codec, DataPageVersion pageVersion, double[] bloomFilterFpps,
                   SortOrderCheck sortOrder, int storeCapacity) {
        this.schema = schema;
        this.sortOrder = sortOrder;
        this.columns = new ColumnChunkBuffer[schema.getColumnCount()];
        this.sliceRecords = recordsPerSlice(columns.length);
        this.targetBytes = rowGroupBufferTargetBytes;
        this.targetRows = (int) Math.min(rowGroupTargetRows, maxRows(storeCapacity));
        this.chunkSlabs = ChunkSink.SlabPool.forRowGroupTarget(rowGroupBufferTargetBytes);
        // An equal share each, so the whole schema's buffers start at one row group's worth
        // however many columns it has.
        long budgetBytesPerColumn = rowGroupBufferTargetBytes / columns.length;
        for (int c = 0; c < columns.length; c++) {
            columns[c] = new ColumnChunkBuffer(schema.getColumn(c), pageTargetBytes, pageTargetRows,
                    PageLimit.MAX_PAGE_VALUES, budgetBytesPerColumn, targetRows, encodings[c], statisticsTruncationLength,
                    compressor, codec, pageVersion, storeCapacity, bloomFilterFpps[c]);
        }
    }

    /// Records per slice for a schema of `columnCount` leaf columns: [#VALUES_PER_SLICE] values
    /// over the columns, rounded down to a power of two and held within [#MIN_SLICE_RECORDS] and
    /// [#MAX_SLICE_RECORDS]. A power of two is the capacity a row writer's staged arrays grow to
    /// by doubling, so a full staged batch is handed over without trimming.
    ///
    /// @param columnCount the schema's leaf columns, at least one
    /// @return the records a slice, and a row writer's staged batch, is sized to
    public static int recordsPerSlice(int columnCount) {
        if (columnCount < 1) {
            throw new IllegalArgumentException("A schema has at least one column: " + columnCount);
        }
        int records = Integer.highestOneBit(VALUES_PER_SLICE / columnCount);
        return Math.clamp(records, MIN_SLICE_RECORDS, MAX_SLICE_RECORDS);
    }

    /// Appends every record `shredder` is bound to, cutting the row group through `flush` as
    /// often as it fills. A record goes into one row group whole.
    ///
    /// A slice at a time. What a range actually costs is only known once it has been appended —
    /// a value interned against a live dictionary retains an index where it repeats and an index
    /// plus the value where it does not, which needs the hash — so a slice is sized by what it
    /// *could* cost, and the row group is then cut on what it turned out to hold. Sizing it by
    /// the bound is what keeps a batch whose records widen part way through from carrying a row
    /// group far past its target, which no measurement of the records already appended could
    /// anticipate.
    ///
    /// A slice is appended to every column before the next is sized, on the workers of `parallel`
    /// and the calling thread where it is given. Within a slice a column reads only its own source,
    /// the shredder and the projection published before the slice, and writes only its own chunk,
    /// so which thread appends it does not change what it holds. What reads every column (the
    /// slice's bound, what the row group retains, the cut and the projection) runs on the calling
    /// thread between slices.
    ///
    /// @param shredder bound to the current batch
    /// @param sources the current batch's value sources, one per column
    /// @param parallel appends each slice's columns in parallel, or `null` to append them on the
    ///        calling thread alone
    /// @param flush writes out and resets the row group each time it is cut
    /// @throws IllegalArgumentException if a record is more than an empty row group's stores can
    ///         take
    public void append(RecordShredder shredder, ColumnSource[] sources, ParallelAppend parallel, Flush flush)
            throws IOException {
        int rows = shredder.recordCount();
        int pos = 0;
        // Carried across iterations: what the row group holds after a slice is also the room the
        // next slice is sized against, so it is read once per slice rather than once for each.
        long retained = retainedBytes();
        while (pos < rows) {
            int slice = sliceThatFits(shredder, sources, pos,
                    Math.min(Math.min(rows - pos, sliceRecords), targetRows - rowCount),
                    targetBytes - retained);
            if (slice == 0) {
                // The next record would take a column chunk's store past what it can hold, a
                // structural cap that closes the group whatever the byte target says.
                retained = cut(flush);
                continue;
            }
            appendRecords(shredder, sources, parallel, pos, slice);
            pos += slice;
            retained = retainedBytes();
            peakRetainedBytes = Math.max(peakRetainedBytes, retained);
            // Either target closes the group, whichever is reached first.
            if (retained >= targetBytes || rowCount >= targetRows) {
                retained = cut(flush);
            }
            else {
                publishProjection(retained);
            }
        }
    }

    /// Publishes to every chunk one projection of the records the row group holds when it is cut,
    /// taken now that the slice is in every column: the records so far, scaled by how far what it
    /// retains is from the byte target, within the record target.
    private void publishProjection(long retained) {
        long projected = (long) Math.min(targetRows, (double) rowCount * targetBytes / Math.max(1, retained));
        for (ColumnChunkBuffer column : columns) {
            column.publishProjection(projected);
        }
    }

    /// Cuts the row group through `flush` and returns what the buffer retains after it.
    private long cut(Flush flush) throws IOException {
        flush.flush();
        if (rowCount != 0) {
            throw new IllegalStateException("A row group flush left " + rowCount + " records buffered");
        }
        return retainedBytes();
    }

    /// Checks a record range against the declared sort order, then shreds it into every column
    /// and advances the row count. The check runs first, so a range out of order is appended to
    /// no column.
    private void appendRecords(RecordShredder shredder, ColumnSource[] sources, ParallelAppend parallel, int from,
                               int count) {
        if (sortOrder != null) {
            sortOrder.check(shredder, sources, from, count, rowCount);
        }
        if (parallel == null) {
            for (int c = 0; c < columns.length; c++) {
                columns[c].append(shredder, sources[c], c, from, count);
            }
        }
        else {
            parallel.append(c -> columns[c].append(shredder, sources[c], c, from, count));
        }
        rowCount += count;
    }

    /// The largest slice of `[from, from + count)`, halving down from `count`, that this row group
    /// can take without passing `room` — or one record, which goes in whatever it costs, a record
    /// not being divisible across row groups. `0` where not even one more record can go in without
    /// overflowing one of a column chunk's stores, which closes the row group whatever `room`
    /// says.
    ///
    /// The bound is what a slice can cost rather than what it will, so this is a floor on how much
    /// could be appended rather than the most that would fit. That is all it has to be against
    /// `room`: the row group is cut on what it turns out to hold, so an over-cautious slice costs
    /// an extra reading of a number every buffer already tracks, never a row group cut short.
    ///
    /// Halving rather than searching for the largest fit keeps this to a dozen evaluations of the
    /// bound in the worst case, and to one wherever a whole slice fits — which is every slice of a
    /// row group but its last few.
    ///
    /// @throws IllegalArgumentException if the row group is empty and its stores still cannot
    ///         take the record at `from`, which no row group can then hold
    private int sliceThatFits(RecordShredder shredder, ColumnSource[] sources, int from, int count,
                              long room) {
        for (int slice = count; slice > 0; slice >>= 1) {
            long bound = maxRetainedBytesFor(shredder, sources, from, slice);
            if (bound != ColumnChunkBuffer.EXCEEDS_STORES && (bound <= room || slice == 1)) {
                return slice;
            }
        }
        if (rowCount == 0) {
            throw recordTooLarge(shredder, sources, from);
        }
        return 0;
    }

    /// The most appending `[from, from + count)` can add across every column, or
    /// [ColumnChunkBuffer#EXCEEDS_STORES] where some column's stores cannot take it.
    private long maxRetainedBytesFor(RecordShredder shredder, ColumnSource[] sources, int from,
                                     int count) {
        long bytes = 0;
        for (int c = 0; c < columns.length; c++) {
            long column = maxRetainedBytesFor(shredder, sources, c, from, count);
            if (column == ColumnChunkBuffer.EXCEEDS_STORES) {
                return ColumnChunkBuffer.EXCEEDS_STORES;
            }
            bytes += column;
        }
        return bytes;
    }

    private long maxRetainedBytesFor(RecordShredder shredder, ColumnSource[] sources, int column,
                                     int from, int count) {
        long leaves = shredder.leafRange(column, from, count);
        return columns[column].maxRetainedBytesFor(sources[column], count,
                (int) (leaves >>> Integer.SIZE), (int) leaves, shredder.phantomLayers(column));
    }

    /// Reports the record at `from` as one that no row group can hold, naming the first column
    /// whose stores cannot take it.
    private IllegalArgumentException recordTooLarge(RecordShredder shredder, ColumnSource[] sources,
                                                    int from) {
        for (int c = 0; c < columns.length; c++) {
            if (maxRetainedBytesFor(shredder, sources, c, from, 1) == ColumnChunkBuffer.EXCEEDS_STORES) {
                long leaves = shredder.leafRange(c, from, 1);
                return columns[c].recordTooLarge(schema.getColumn(c), sources[c],
                        (int) (leaves >>> Integer.SIZE), (int) leaves, shredder.phantomLayers(c));
            }
        }
        throw new IllegalStateException("No column's stores reject record " + from);
    }

    /// The most any of a column chunk's `int`-indexed stores may hold: entries in a level store,
    /// values or offsets in a value store, indices in the index store, bytes in a binary column's
    /// packed content, and bytes in a dictionary page body. Below the JVM's array-length ceiling.
    ///
    /// A structural cap on a row group, as [#MAX_ROWS] is: [#append] cuts the row group before
    /// the next record could take any chunk's store past it, whatever the byte target says, so a
    /// target larger than a chunk can hold yields more row groups rather than a failed write.
    public static final int MAX_STORE_CAPACITY = ByteArrayBuilder.MAX_CAPACITY;

    /// Records a row group may hold, whatever the configured targets say; see [#maxRows(int)].
    public static final int MAX_ROWS = maxRows(MAX_STORE_CAPACITY);

    /// Records a row group may hold under a store capacity of `storeCapacity`.
    ///
    /// A chunk holds its entries one below the capacity, a value store keeping one offset past
    /// its last value, and every record costs every column at least one entry. A flat column
    /// costs exactly one, so this is where its entry cap falls: the row ceiling is reached with
    /// it, and the entry cap cuts a row group before the row ceiling only where a column repeats.
    private static int maxRows(int storeCapacity) {
        return storeCapacity - 1;
    }

    /// The most this buffer has held for one row group so far, across every row group it has
    /// buffered.
    public long peakRetainedBytes() {
        return peakRetainedBytes;
    }

    /// The bytes this row group retains, summed across its column chunks. [#append] cuts the row
    /// group once this reaches the configured target.
    ///
    /// The sum is over columns rather than over values, so it costs the same whether the group
    /// holds a thousand records or a million, and it is read once per appended slice.
    public long retainedBytes() {
        long bytes = 0;
        for (ColumnChunkBuffer column : columns) {
            bytes += column.retainedBytes();
        }
        return bytes;
    }

    /// Whether no rows have been buffered.
    public boolean isEmpty() {
        return rowCount == 0;
    }

    /// Starts the next row group, keeping the buffers this one grew. A row group's worth of
    /// retained values is the writer's largest allocation, so rebuilding these per group would
    /// make the write path's garbage scale with the number of row groups rather than with one.
    public void reset() {
        for (ColumnChunkBuffer column : columns) {
            column.reset();
        }
        rowCount = 0;
        if (sortOrder != null) {
            sortOrder.startRowGroup();
        }
    }

    /// Encodes the buffered column chunks, on up to `workers` tasks of `executor` besides the
    /// calling thread, writes them to `out` in schema order, and returns the row group's metadata,
    /// with the page index and Bloom filter of each chunk, which the writer places after the last
    /// row group. The file is the same whatever `workers` and `handOffPages` are; see
    /// [RowGroupFlush].
    ///
    /// @param executor runs the worker tasks; unused where `workers` is `0`
    /// @param handOffPages whether a worker with no chunk left compresses the page bodies of the
    ///        chunks still being encoded
    public FlushedRowGroup flushTo(OutputFile out, ExecutorService executor, int workers, boolean handOffPages)
            throws IOException {
        List<ColumnChunkBuffer.Flushed> written = new RowGroupFlush(columns, schema, handOffPages,
                pageBuffers, chunkSlabs).writeTo(out, executor, workers);
        List<ColumnChunk> chunks = new ArrayList<>(columns.length);
        List<ColumnIndex> columnIndexes = new ArrayList<>(columns.length);
        List<OffsetIndex> offsetIndexes = new ArrayList<>(columns.length);
        List<byte[]> bloomFilters = new ArrayList<>(columns.length);
        long totalByteSize = 0;
        for (ColumnChunkBuffer.Flushed chunk : written) {
            chunks.add(new ColumnChunk(chunk.metaData(), null, null, null, null, ""));
            columnIndexes.add(chunk.columnIndex());
            offsetIndexes.add(chunk.offsetIndex());
            bloomFilters.add(chunk.bloomFilter());
            totalByteSize += chunk.metaData().totalUncompressedSize();
        }
        return new FlushedRowGroup(new RowGroup(chunks, totalByteSize, rowCount), columnIndexes, offsetIndexes,
                bloomFilters);
    }

    /// A row group as written, with its chunks' page index and Bloom filters in schema order.
    ///
    /// @param rowGroup the row group's metadata, its chunks not yet pointing at their page index
    ///        or Bloom filters
    /// @param columnIndexes each chunk's `ColumnIndex`, `null` for a chunk that has none
    /// @param offsetIndexes each chunk's `OffsetIndex`
    /// @param bloomFilters each chunk's Bloom filter bitset, `null` for a chunk that has none
    public record FlushedRowGroup(RowGroup rowGroup, List<ColumnIndex> columnIndexes,
                                  List<OffsetIndex> offsetIndexes, List<byte[]> bloomFilters) {
    }
}
