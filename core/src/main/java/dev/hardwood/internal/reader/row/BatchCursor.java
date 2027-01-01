/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.row;

import java.io.Closeable;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.List;

import dev.hardwood.internal.ExceptionContext;
import dev.hardwood.internal.Failures;
import dev.hardwood.internal.io.InputFileCloser;
import dev.hardwood.internal.predicate.ResolvedPredicate;
import dev.hardwood.internal.predicate.matcher.ColumnBatchMatcher;
import dev.hardwood.internal.predicate.matcher.CompiledBatchFilter;
import dev.hardwood.internal.reader.batch.BatchExchange;
import dev.hardwood.internal.reader.batch.BatchHolders;
import dev.hardwood.internal.reader.batch.BitmapWords;
import dev.hardwood.internal.reader.batch.ColumnCursor;
import dev.hardwood.internal.reader.batch.DecodedBatch;
import dev.hardwood.internal.reader.batch.NestedColumnBatch;
import dev.hardwood.internal.reader.batch.NestedLevelComputer;
import dev.hardwood.internal.reader.batch.RowIndexes;
import dev.hardwood.internal.reader.engine.PreparedRead;
import dev.hardwood.internal.reader.engine.ReadEngine;
import dev.hardwood.internal.schema.ProjectedSchema;
import dev.hardwood.internal.schema.ReadProjection;
import dev.hardwood.schema.ColumnSchema;
import dev.hardwood.schema.FileSchema;

/// One read as a reader consumes it, a batch at a time: the [ColumnCursor]s of every decoded
/// column, advanced together over one [ReadEngine], and the current batch's [ColumnBatches].
///
/// The cursors are in decoded order: the payload columns the reader exposes come first, then
/// any predicate columns outside the projection. For a filtered read, each [#advance()] asks
/// the [SelectionEngine] for the matching records of the batch. Where the filter compiles to
/// batch matchers, each predicate column runs its matcher on the job that completes its column
/// batch, and the engine only merges their bitmaps.
///
/// The cursor also trims the records it returns: after the filter, it drops its first `drop`
/// records and every record past `limit`, so that `skip` and `head` count the same records in
/// every reader. The dropped records are the rows before a physical skip that the read
/// publishes, or, under a filter, the matching rows its offset covers.
///
/// What a batch returns is its selection ([ColumnBatches]). A cursor for the column readers
/// compacts every payload column batch to the selection; by default the readers keep the column
/// batches, and with array reuse they return uncompacted flat ones before advancing. A cursor for a
/// row reader leaves the column batches as the read published them, for the reader to serve the
/// selection from, and hands the flat ones back to their holders at the next batch.
///
/// One party advances a cursor: a row reader, a [dev.hardwood.reader.ColumnReaders] group, or
/// the single [dev.hardwood.reader.ColumnReader] that is its only view. It takes up each batch
/// after the advance. A row reader can fail to, and reports that failure ([#fail]).
public final class BatchCursor implements Closeable {

    /// The exchange the read's batches are taken from.
    private final BatchExchange exchange;
    private final ColumnCursor[] cursors;
    private final int payloadCount;
    /// `null` for an unfiltered read.
    private final SelectionEngine engine;
    /// The read the cursors' columns run on, whose close stops them.
    private final Closeable read;
    /// The name of the file the current batch, or else the last one, was read from; the read's
    /// first file before the first batch. What a caller's mistake names.
    private String fileName;
    private int fileIndex;
    /// How the reader consumes and returns batches.
    private final Reader reader;
    /// The records after the filter still to drop, and still to return.
    private long dropLeft;
    private long limitLeft;
    /// The positions of the records a compacted batch keeps, ascending, reused across batches.
    private int[] kept = new int[0];
    /// Compacts the payload column batches, reusing its buffers across batches.
    private final BatchCompaction compaction = new BatchCompaction();
    /// Per-file record-filter counts for JFR. Every batch the cursor takes of a filtered read
    /// passes through the selection, so the counts cover those batches: all of the read's, but
    /// where a limit ends the cursor before the read's end.
    private final RecordFilterTally tally = new RecordFilterTally();
    /// Whether the reader reports row indexes; those of the current batch's decoded rows, reused
    /// across batches, and of a column read's records.
    private final boolean reportsIndexes;
    private long[] decodedIndexes = new long[0];
    private long[] rowIndexes;

    /// The current batch, served by one instance.
    private final ColumnBatches batch;
    private boolean hasBatch;
    /// The failure that ended the read, which every later advance raises again.
    private Throwable failure;
    /// Claimed by the thread that closes the cursor; a closer on another thread, such as the
    /// parent's, waits until that close has completed.
    private final CloseClaim closeClaim = new CloseClaim();

    /// A cursor over the batches a started read publishes into `exchange`, taken into `cursors`,
    /// the first `payloadCount` of which the
    /// reader exposes.
    ///
    /// @param engine the read's selection, `null` for an unfiltered read
    /// @param read the read the cursors' columns run on, which the cursor's close closes
    /// @param referenceFileName the name of the read's first file
    /// @param reader how the reader consumes and returns batches
    /// @param drop the records after the filter the cursor drops before the first it returns
    /// @param limit the records after the filter the cursor returns at most, `Long.MAX_VALUE` for
    ///        no limit
    /// @param reportsIndexes whether the reader reports the index of each row in its file
    BatchCursor(BatchExchange exchange, ColumnCursor[] cursors, int payloadCount, SelectionEngine engine,
                Closeable read, String referenceFileName, Reader reader, long drop, long limit,
                boolean reportsIndexes) {
        this.exchange = exchange;
        this.cursors = cursors;
        this.batch = new ColumnBatches(cursors);
        this.payloadCount = payloadCount;
        this.engine = engine;
        this.read = read;
        this.fileName = referenceFileName;
        this.reader = reader;
        this.dropLeft = drop;
        this.limitLeft = limit;
        this.reportsIndexes = reportsIndexes;
    }

    /// The reader a cursor is opened for, which decides how it takes the cursor's batches. A
    /// column read hands its caller column batches it keeps, so it compacts a batch's column batches
    /// to its selection and hands back only those no caller sees. With reuse enabled it also returns
    /// uncompacted flat batches on advance and still compacts the selection. A row read reads each
    /// batch in place and hands its flat column batches back as it moves past them. Both hold a
    /// `FLOAT16` column's values widened to floats
    /// ([dev.hardwood.internal.reader.batch.BatchValueForm]).
    public enum Reader {
        COLUMNS,
        REUSING_COLUMNS,
        ROWS
    }

    /// The flat columns of `decoded` that carry the validity of their `STRUCT` layers in a column
    /// read: every leaf whose definition levels tell more than its validity
    /// ([ColumnCursor#keepsDefinitionLevels]), since the reader exposes its layers. The task
    /// completing a batch derives the validity from the levels, by decoded index.
    public static boolean[] layersOfColumnRead(FileSchema schema, ProjectedSchema decoded) {
        boolean[] carriesLayers = new boolean[decoded.getProjectedColumnCount()];
        for (int c = 0; c < carriesLayers.length; c++) {
            carriesLayers[c] = ColumnCursor.keepsDefinitionLevels(schema.getColumn(decoded.toOriginalIndex(c)));
        }
        return carriesLayers;
    }

    /// A cursor over every decoded column of `projection` for `reader`, driven by the engine `read`
    /// starts. Each column is decoded as its own repetition asks ([ColumnCursor#repeats]). With
    /// a `filter`, the filter-only columns past the payload carry the predicate and are decoded to
    /// evaluate it; a column read compacts its payload columns to the matching records, a row read
    /// serves them in place. `layers` holds the layers of every column of `schema`, indexed by
    /// column index.
    ///
    /// The selection engine's predicate view rejects what the reader cannot assemble (a shredded
    /// Variant `typed_value` of a type the shredding spec does not allow), before the read starts,
    /// naming the file whose schema it was found in.
    ///
    /// @param heldFlat the payload columns of a row read whose arrays a held value reads
    ///        ([RowReaderImpl]), whose binary batches keep no chunks for their holder's next fill
    ///        since the reader takes their values off the holder; `null` for a column read
    /// @param drop the records after the filter the cursor drops before the first it returns
    /// @param limit the records after the filter the cursor returns at most, `Long.MAX_VALUE` for
    ///        no limit
    /// @throws IOException if the first file cannot be read as its row groups are listed
    public static BatchCursor open(PreparedRead read, Reader reader, boolean fixedListFastPathEnabled,
                                   FileSchema schema, NestedLevelComputer.Layers[] layers, ReadProjection projection,
                                   boolean[] carriesLayers, boolean[] heldFlat, ResolvedPredicate filter, int batchSize,
                                   long budgetRows, long drop, long limit)
            throws IOException {
        boolean rows = reader == Reader.ROWS;
        ProjectedSchema decoded = projection.decoded();
        int columnCount = decoded.getProjectedColumnCount();
        ColumnSchema[] columns = new ColumnSchema[columnCount];
        NestedLevelComputer.Layers[] columnLayers = new NestedLevelComputer.Layers[columnCount];
        List<NestedLevelComputer.Layers> nestedLayers = new ArrayList<>(columnCount);
        for (int i = 0; i < columnCount; i++) {
            columns[i] = schema.getColumn(decoded.toOriginalIndex(i));
            columnLayers[i] = NestedLevelComputer.layersOf(layers, columns[i], read.referenceFileName());
            nestedLayers.add(ColumnCursor.repeats(columns[i]) ? columnLayers[i] : null);
        }
        CompiledBatchFilter compiled = null;
        SelectionEngine selection = null;
        if (filter != null) {
            try {
                compiled = SelectionEngine.compile(schema, decoded, filter);
                selection = SelectionEngine.create(schema, layers, decoded, filter, compiled,
                        p -> nestedLayers.get(p) != null, batchSize);
            }
            catch (RuntimeException e) {
                throw ExceptionContext.addFileContext(read.referenceFileName(), e);
            }
        }
        ColumnBatchMatcher[] matchers = compiled == null ? null : compiled.columnMatchers();
        // the per-record matcher tests a group for null from its layer's validity
        BitSet groupNullTests = filter == null ? new BitSet() : ResolvedPredicate.groupNullTestColumns(filter);
        // A compacted copy shares its original's binary chunks. Only keep them for refill when
        // neither filtering nor trimming at the cursor can produce such a copy.
        boolean reuseChunks = reader == Reader.REUSING_COLUMNS && filter == null && drop == 0 && limit == Long.MAX_VALUE;
        List<BatchHolders> holders = new ArrayList<>(columnCount);
        for (int c = 0; c < columnCount; c++) {
            boolean matched = matchers != null && c < matchers.length && matchers[c] != null;
            boolean layered = carriesLayers[c] || groupNullTests.get(decoded.toOriginalIndex(c));
            int[] layerThresholds = layered ? columnLayers[c].defThresholds() : null;
            boolean keepChunks = reuseChunks || (rows && !(heldFlat != null && c < heldFlat.length && heldFlat[c]));
            holders.add(holders(columns[c], nestedLayers.get(c) != null, matched, layerThresholds, keepChunks,
                    batchSize));
        }
        ReadEngine engine = read.start(nestedLayers, fixedListFastPathEnabled, batchSize,
                budgetRows, holders, matchers);
        ColumnCursor[] cursors = new ColumnCursor[columnCount];
        for (int i = 0; i < cursors.length; i++) {
            cursors[i] = ColumnCursor.of(holders.get(i), nestedLayers.get(i) != null);
        }
        return new BatchCursor(engine.exchange(), cursors, projection.payloadColumnCount(), selection, engine,
                read.referenceFileName(), reader, drop, limit, read.rowIndexes());
    }

    /// The holders of the column batches of `column`. A flat batch carries a
    /// `matches` array where `matched`, and a binary one keeps its chunks for the next fill of its
    /// holder where `keepChunks`.
    ///
    /// @param layerThresholds the thresholds of every `STRUCT` layer of the column, whose validity
    ///        the batches carry in the layers' order, derived from the definition levels they
    ///        keep; `null` for none
    /// @throws IllegalStateException if a matcher is compiled for a column decoded through levels,
    ///         whose batches carry no `matches` array
    private static BatchHolders holders(ColumnSchema column, boolean nested, boolean matched,
                                        int[] layerThresholds, boolean keepChunks, int batchSize) {
        String name = column.name();
        if (nested) {
            if (matched) {
                throw new IllegalStateException("Column '" + name
                        + "' is decoded through levels and cannot carry a batch matcher");
            }
            return BatchHolders.nested(name);
        }
        return BatchHolders.flat(name, batchSize, matched, layerThresholds, keepChunks);
    }

    /// Closes the cursor after `failure` ended the build of its reader, adding a failure of the
    /// close to it as suppressed.
    public void closeAfter(Throwable failure) {
        try {
            close();
        }
        catch (IOException | RuntimeException | Error closeFailure) {
            Failures.addSuppressed(failure, closeFailure);
        }
    }

    /// @throws IllegalStateException if the cursor is closed
    private void requireOpen() {
        if (closeClaim.isClaimed()) {
            throw new IllegalStateException(ColumnCursor.CLOSED);
        }
    }

    /// The current batch, `null` before the first [#advance()] and after one that found none or
    /// failed. Valid until the next [#advance()].
    public ColumnBatches batch() {
        return hasBatch ? batch : null;
    }

    /// The name of the file the current batch was read from, or the last batch once the read is
    /// exhausted, and of the read's first file before the first batch: the file a caller's mistake
    /// names.
    public String fileName() {
        return fileName;
    }

    /// The index in the read of the file the current batch's records are in.
    public int fileIndex() {
        return fileIndex;
    }

    /// Advances to the next batch, which ends the current one: a reader drops what it holds of it
    /// before the call.
    ///
    /// Every advance after a failed one raises its failure again, so that no batch the failure left
    /// out is skipped; an interrupt as an [IllegalStateException], since the thread is no longer interrupted.
    ///
    /// @return `false` once the input is exhausted, and always where the reader exposes no column
    /// @throws IllegalStateException if the cursor is closed, an earlier advance was interrupted, or
    ///         the column batches of the batch differ in records
    public boolean advance() throws IOException {
        hasBatch = false;
        requireOpen();
        if (failure != null) {
            raiseFailure();
        }
        try {
            hasBatch = advanceToRecords();
            return hasBatch;
        }
        catch (IOException | RuntimeException | Error e) {
            fail(e);
            throw e;
        }
    }

    /// Ends the read with `e`, met in an advance or by the reader taking up the batch: there is no
    /// current batch, and every later advance raises `e` again rather than pass that batch over.
    void fail(Throwable e) {
        failure = e;
        hasBatch = false;
    }

    /// Raises the failure that ended the read.
    private void raiseFailure() throws IOException {
        switch (failure) {
            case InterruptedIOException e -> throw new IllegalStateException("The read failed earlier and cannot go on", e);
            case IOException e -> throw e;
            case RuntimeException e -> throw e;
            case Error e -> throw e;
            default -> throw new IllegalStateException("Unexpected failure", failure);
        }
    }

    /// Advances the column cursors to their next column batches
    /// ([ColumnCursor#advance(BatchExchange, ColumnCursor\[\])]), then selects the records the batch returns:
    /// those the filter matches, less those the cursor's drop and limit leave out ([#trim]).
    /// Both column modes compact the payload to the selection. [Reader#REUSING_COLUMNS] also
    /// returns the previous batch's uncompacted flat holders before advancing. [Reader#ROWS]
    /// returns flat holders on advance and serves the selection in place.
    /// A filter-only column holds no batch where statistics proved the selection.
    /// The cursor skips batches that return no records.
    ///
    /// @return `false` once the input is exhausted, and always where the reader exposes no column
    /// @throws IllegalStateException if the cursor was closed meanwhile
    private boolean advanceToRecords() throws IOException {
        // the selection engine reads the column batches before the batch has a selection
        batch.select(0, null, 0, 0);
        int recordCount = 0;
        while (recordCount == 0) {
            if (payloadCount == 0 || limitLeft == 0) {
                // A projection of groups without a column reads no rows, even where a filter's
                // columns are decoded. At the limit, the read's later batches are not taken, and
                // its close stops it.
                return false;
            }
            if (reader != Reader.COLUMNS) {
                for (ColumnCursor cursor : cursors) {
                    cursor.recycle();
                }
            }
            DecodedBatch decoded = ColumnCursor.advance(exchange, cursors);
            if (decoded == null) {
                return false;
            }
            int decodedCount = decoded.recordCount();
            fileIndex = decoded.fileIndex();
            int selected = engine == null ? -1 : select(decodedCount);
            // After the selection counted the batch: a close not claimed by now reports it, and one
            // claimed earlier may have reported without it, so the batch is not returned. Checked
            // for a batch without a match too, or the next file's would report this one's again.
            requireOpen();
            recordCount = trim(decodedCount, selected);
            if (reportsIndexes) {
                takeIndexes(decoded.rowIndexes(), decodedCount, recordCount);
            }
            if (reader != Reader.ROWS) {
                recycleUnseen(recordCount);
            }
        }
        fileName = batch.fileName();
        return true;
    }

    /// Takes the indexes in their file of the batch's `decodedCount` decoded rows, none where it
    /// returns no record. A row read reads them in place; a column read keeps those of the
    /// `recordCount` records [#trim] left the batch, whose places it left in [#kept] where it
    /// dropped any.
    ///
    /// @throws IllegalStateException if the plan gave the batch another number of rows
    private void takeIndexes(RowIndexes indexes, int decodedCount, int recordCount) {
        if (indexes.count() != decodedCount) {
            throw new IllegalStateException(ExceptionContext.filePrefix(batch.fileName()) + "The batch holds "
                    + decodedCount + " rows, the plan gives it " + indexes.count());
        }
        if (recordCount == 0) {
            return;
        }
        if (decodedIndexes.length < decodedCount) {
            decodedIndexes = new long[decodedCount];
        }
        indexes.write(decodedIndexes);
        if (reader == Reader.ROWS) {
            return;
        }
        if (recordCount == decodedCount) {
            rowIndexes = Arrays.copyOf(decodedIndexes, recordCount);
            return;
        }
        rowIndexes = new long[recordCount];
        for (int i = 0; i < recordCount; i++) {
            rowIndexes[i] = decodedIndexes[kept[i]];
        }
    }

    /// The indexes of the current batch's records in their file. For a column read, one per
    /// record the batch returns, in an array of the batch's own; for a row read, one per decoded
    /// record, at its place in the column batches, in an array valid until the next [#advance()].
    ///
    /// @throws IllegalStateException if the read was built without row indexes
    public long[] rowIndexes() {
        if (!reportsIndexes) {
            throw new IllegalStateException(ExceptionContext.filePrefix(fileName)
                    + "The reader was built without row indexes; request them with rowIndexes() on its builder");
        }
        return reader == Reader.ROWS ? decodedIndexes : rowIndexes;
    }

    /// Hands back the flat column batches of a column read's batch that no reader sees: those
    /// compacted into copies, the filter-only ones, and every one of a batch that returns no
    /// record. Runs once the batch is trimmed, since the selection can be a column batch's own
    /// `matches`.
    private void recycleUnseen(int recordCount) {
        for (int i = 0; i < cursors.length; i++) {
            ColumnCursor cursor = cursors[i];
            cursor.recycleOriginal();
            if ((i >= payloadCount || recordCount == 0) && cursor.flatBatch() != null) {
                cursor.recycle();
            }
        }
    }

    /// Computes the selection from the decoded (pre-compaction) column batches, before [#trim]
    /// compacts any payload column: a payload column that is also a predicate column must be read
    /// first.
    ///
    /// @return the number of matching records, whose bits are set in the engine's
    ///         [SelectionEngine#words], or `-1` when every decoded record matches
    private int select(int decodedCount) {
        int matchCount = engine.computeSelection(batch, decodedCount);
        tally.recordBatch(batch.fileName(), decodedCount, matchCount < 0 ? decodedCount : matchCount);
        return matchCount;
    }

    /// Trims the batch's selection to the records the cursor returns, and compacts the payload
    /// column batches to them unless the reader serves them in place: drops the first selected records
    /// the drop still covers, then every selected record past the limit. Each removes selected
    /// records from the start or the end of the selection, so what remains are the selected
    /// records of one range of the batch, `[from, to)`: from the first kept selected record
    /// (the batch's start where none is dropped) to the first selected record past the limit
    /// (the batch's end where none is).
    ///
    /// @param selected the number of matching records, whose bits are set in the engine's
    ///        [SelectionEngine#words], or `-1` when every decoded record is selected
    /// @return the number of records the batch returns
    private int trim(int decodedCount, int selected) {
        long[] words = selected < 0 ? null : engine.words();
        int count = selected < 0 ? decodedCount : selected;
        int drop = (int) Math.min(dropLeft, count);
        dropLeft -= drop;
        int keep = (int) Math.min(count - drop, limitLeft);
        limitLeft -= keep;
        batch.select(keep, null, 0, keep);
        if (keep == 0 || words == null && keep == decodedCount) {
            // nothing of the batch is returned, or every decoded record is, in order
            return keep;
        }
        int from = drop == 0 ? 0 : positionOf(words, drop, decodedCount);
        int to = drop + keep == count ? decodedCount : positionOf(words, drop + keep, decodedCount);
        if (reader == Reader.ROWS) {
            batch.select(keep, words, from, to);
            return keep;
        }
        int[] positions = positionsOf(words, from, to, decodedCount);
        for (int i = 0; i < payloadCount; i++) {
            compact(i, positions, keep, words);
        }
        return keep;
    }

    /// The position of the selected record with `rank` selected records before it, among the
    /// `decodedCount` records of the batch.
    private static int positionOf(long[] words, int rank, int decodedCount) {
        return words == null ? rank : BitmapWords.setBitOfRank(words, rank, decodedCount);
    }

    /// The positions of the selected records in `[from, to)`, ascending, at the start of the
    /// cursor's buffer: the set bits of `words`, or every position where `words` is `null`. Every
    /// payload column consumes them before the next batch overwrites them.
    private int[] positionsOf(long[] words, int from, int to, int decodedCount) {
        if (kept.length < decodedCount) {
            kept = new int[decodedCount];
        }
        if (words == null) {
            for (int i = from; i < to; i++) {
                kept[i - from] = i;
            }
        }
        else {
            BitmapWords.collectSetBits(words, from, to, kept);
        }
        return kept;
    }

    /// Compacts decoded column `column`'s column batch down to the `count` records whose
    /// ascending indices occupy `kept[0..count)`, the set bits of `words` between the first and
    /// the last of them (every index between them where `words` is `null`).
    private void compact(int column, int[] kept, int count, long[] words) {
        NestedColumnBatch nested = batch.nestedBatch(column);
        if (nested != null) {
            compaction.compact(nested, kept, count, words);
        }
        else {
            cursors[column].replace(compaction.compact(batch.flatBatch(column), kept, count, words));
        }
    }

    /// Closes the read, which stops every column cursor's column, even when closing the tally
    /// fails.
    /// Idempotent: a close on another thread while one runs, such as the parent's, waits until
    /// that close has completed.
    @Override
    public void close() throws IOException {
        if (!closeClaim.claim()) {
            return;
        }
        // Released even when the tally's close fails: this cursor will not run its close body
        // again, so skipping the release would leave the work list reachable for the parent
        // reader's whole lifetime.
        // Not try-with-resources: with the heap exhausted, both closes can throw the one
        // preallocated OutOfMemoryError, which that would suppress beneath itself.
        Throwable failure = null;
        try {
            try {
                tally.close();
            }
            catch (Throwable t) {
                failure = t;
            }
            try {
                read.close();
            }
            catch (Throwable t) {
                failure = Failures.combine(failure, t);
            }
            InputFileCloser.rethrow(failure);
        }
        finally {
            closeClaim.completed();
        }
    }
}
