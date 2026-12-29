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
import java.util.BitSet;
import java.util.List;

import dev.hardwood.internal.ExceptionContext;
import dev.hardwood.internal.Failures;
import dev.hardwood.internal.io.InputFileCloser;
import dev.hardwood.internal.predicate.ResolvedPredicate;
import dev.hardwood.internal.predicate.matcher.ColumnBatchMatcher;
import dev.hardwood.internal.predicate.matcher.CompiledBatchFilter;
import dev.hardwood.internal.reader.batch.BatchExchange;
import dev.hardwood.internal.reader.batch.BatchValueForm;
import dev.hardwood.internal.reader.batch.BinaryBatchValues;
import dev.hardwood.internal.reader.batch.BitmapWords;
import dev.hardwood.internal.reader.batch.ColumnCursor;
import dev.hardwood.internal.reader.batch.FlatColumnBatch;
import dev.hardwood.internal.reader.batch.NestedColumnBatch;
import dev.hardwood.internal.reader.batch.NestedLevelComputer;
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
/// compacts every payload column batch to the selection; the readers keep the column batches,
/// which their exchanges detach. A cursor for a row reader leaves the column batches as the read
/// published them, for the reader to serve the selection from, and hands them back to their
/// recycling exchanges at the next batch.
///
/// One party advances a cursor: a row reader, a [dev.hardwood.reader.ColumnReaders] group, or
/// the single [dev.hardwood.reader.ColumnReader] that is its only view. It takes up each batch
/// after the advance. A row reader can fail to, and reports that failure ([#fail]).
public final class BatchCursor implements Closeable {

    private final ColumnCursor[] cursors;
    private final int payloadCount;
    /// `null` for an unfiltered read.
    private final SelectionEngine engine;
    /// The read the cursors' columns run on, whose close stops them.
    private final Closeable read;
    /// The name of the file the current batch, or else the last one, was read from; the read's
    /// first file before the first batch. What a caller's mistake names.
    private String fileName;
    /// Whether the reader serves each batch's selection from the column batches as published,
    /// which go back to their exchanges at the next batch, rather than from column batches
    /// compacted to it.
    private final boolean inPlace;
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

    /// The current batch, served by one instance.
    private final ColumnBatches batch;
    private boolean hasBatch;
    /// The failure that ended the read, which every later advance raises again.
    private Throwable failure;
    /// Claimed by the thread that closes the cursor; a closer on another thread, such as the
    /// parent's, waits until that close has completed.
    private final CloseClaim closeClaim = new CloseClaim();

    /// A cursor over the `cursors` of a started read, the first `payloadCount` of which the
    /// reader exposes.
    ///
    /// @param engine the read's selection, `null` for an unfiltered read
    /// @param read the read the cursors' columns run on, which the cursor's close closes
    /// @param referenceFileName the name of the read's first file
    /// @param inPlace whether the reader serves each batch's selection from the column batches
    ///        as published, which recycling exchanges carry, rather than from column batches
    ///        compacted to it, which detaching exchanges carry
    /// @param drop the records after the filter the cursor drops before the first it returns
    /// @param limit the records after the filter the cursor returns at most, `Long.MAX_VALUE` for
    ///        no limit
    BatchCursor(ColumnCursor[] cursors, int payloadCount, SelectionEngine engine, Closeable read,
                String referenceFileName, boolean inPlace, long drop, long limit) {
        this.cursors = cursors;
        this.batch = new ColumnBatches(cursors);
        this.payloadCount = payloadCount;
        this.engine = engine;
        this.read = read;
        this.fileName = referenceFileName;
        this.inPlace = inPlace;
        this.dropLeft = drop;
        this.limitLeft = limit;
    }

    /// The reader a cursor is opened for, which decides how it takes the cursor's batches. A
    /// column read hands its caller column batches it keeps, so it takes them through detaching
    /// exchanges and compacts a batch's column batches to its selection. A row read reads each
    /// batch in place and hands its column batches back, through recycling exchanges. Both hold a
    /// `FLOAT16` column's values widened to floats
    /// ([dev.hardwood.internal.reader.batch.BatchValueForm]).
    public enum Reader {
        COLUMNS,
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
    /// @param drop the records after the filter the cursor drops before the first it returns
    /// @param limit the records after the filter the cursor returns at most, `Long.MAX_VALUE` for
    ///        no limit
    /// @throws IOException if the first file cannot be read as its row groups are listed
    public static BatchCursor open(PreparedRead read, Reader reader, boolean fixedListFastPathEnabled,
                                   FileSchema schema, NestedLevelComputer.Layers[] layers, ReadProjection projection,
                                   boolean[] carriesLayers, ResolvedPredicate filter, int batchSize, long budgetRows,
                                   long drop, long limit)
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
        List<BatchExchange> exchanges = new ArrayList<>(columnCount);
        for (int c = 0; c < columnCount; c++) {
            boolean matched = matchers != null && c < matchers.length && matchers[c] != null;
            boolean layered = carriesLayers[c] || groupNullTests.get(decoded.toOriginalIndex(c));
            int[] layerThresholds = layered ? columnLayers[c].defThresholds() : null;
            exchanges.add(exchange(reader, columns[c], nestedLayers.get(c) != null, matched, layerThresholds,
                    batchSize));
        }
        ReadEngine engine = read.start(nestedLayers, fixedListFastPathEnabled, batchSize,
                budgetRows, exchanges, matchers);
        ColumnCursor[] cursors = new ColumnCursor[columnCount];
        for (int i = 0; i < cursors.length; i++) {
            cursors[i] = ColumnCursor.of(engine.exchanges().get(i), nestedLayers.get(i) != null);
        }
        return new BatchCursor(cursors, projection.payloadColumnCount(), selection, engine,
                read.referenceFileName(), rows, drop, limit);
    }

    /// The exchange `reader` takes the column batches of `column` through: a detaching one for a column
    /// read, a recycling one for a row read, which keeps every holder of a flat column, its value
    /// arrays allocated once, and at most three of a nested one, whose arrays each fill allocates.
    /// A flat batch carries a `matches` array where `matched`.
    ///
    /// @param layerThresholds the thresholds of every `STRUCT` layer of the column, whose validity
    ///        the batches carry in the layers' order, derived from the definition levels they
    ///        keep; `null` for none
    /// @throws IllegalStateException if a matcher is compiled for a column decoded through levels,
    ///         whose batches carry no `matches` array
    private static BatchExchange exchange(Reader reader, ColumnSchema column, boolean nested, boolean matched,
                                          int[] layerThresholds, int batchSize) {
        String name = column.name();
        if (nested) {
            if (matched) {
                throw new IllegalStateException("Column '" + name
                        + "' is decoded through levels and cannot carry a batch matcher");
            }
            return reader == Reader.ROWS
                    ? BatchExchange.recycling(name, NestedColumnBatch::new)
                    : BatchExchange.detachingNested(name, batchSize);
        }
        if (reader == Reader.COLUMNS) {
            return BatchExchange.detachingFlat(name, batchSize, matched, layerThresholds);
        }
        int matchWords = (batchSize + 63) >>> 6;
        BatchValueForm form = BatchValueForm.ofRead(column);
        return BatchExchange.recyclingEveryHolder(name, () -> {
            FlatColumnBatch batch = new FlatColumnBatch();
            batch.values = form.allocate(batchSize);
            if (batch.values instanceof BinaryBatchValues binary) {
                binary.keepChunks();
            }
            batch.capacity = batchSize;
            if (matched) {
                batch.matches = new long[matchWords];
            }
            batch.keepsDefinitionLevels = layerThresholds != null;
            batch.layerThresholds = layerThresholds;
            return batch;
        });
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

    /// Advances to the next batch, which ends the current one: a reader drops what it holds of it
    /// before the call.
    ///
    /// A failed advance can leave the columns apart, so every later one raises its failure again; an
    /// interrupt as an [IllegalStateException], since the thread is no longer interrupted.
    ///
    /// @return `false` once the input is exhausted, and always where the reader exposes no column
    /// @throws IllegalStateException if the cursor is closed, an earlier advance was interrupted, or
    ///         the column cursors did not advance in lockstep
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
    /// ([ColumnCursor#advance(ColumnCursor\[\], int)]), then selects the records the batch returns:
    /// those the filter matches, less those the cursor's drop and limit leave out ([#trim]). A
    /// cursor that does not serve its selection in place compacts the payload column batches to
    /// it, and one that does first hands the previous batch's column batches back to their
    /// exchanges. A filter-only column is not advanced in a batch statistics proved; a nested
    /// one keeps an earlier batch's column batch in a column read, any other holds none. Nothing reads it: the selection answers
    /// the batch from the first column, a payload column. A batch that returns no record is
    /// passed over and the cursor advances again, so a batch the cursor holds always returns a
    /// record.
    ///
    /// @return `false` once the input is exhausted, and always where the reader exposes no column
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
            if (inPlace) {
                for (ColumnCursor cursor : cursors) {
                    cursor.recycle();
                }
            }
            int decodedCount = ColumnCursor.advance(cursors, payloadCount);
            if (decodedCount < 0) {
                return false;
            }
            recordCount = trim(decodedCount, engine == null ? -1 : select(decodedCount));
            if (!inPlace) {
                recycleUnseen(recordCount);
            }
        }
        fileName = batch.fileName();
        return true;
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
        tally.switchFile(batch.fileName());
        tally.recordBatch(decodedCount, matchCount < 0 ? decodedCount : matchCount);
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
        if (inPlace) {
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
