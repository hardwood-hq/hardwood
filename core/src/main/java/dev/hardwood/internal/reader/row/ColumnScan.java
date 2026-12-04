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
import java.util.ArrayList;
import java.util.BitSet;
import java.util.List;

import dev.hardwood.internal.ExceptionContext;
import dev.hardwood.internal.Failures;
import dev.hardwood.internal.io.InputFileCloser;
import dev.hardwood.internal.predicate.ColumnBatchMatcher;
import dev.hardwood.internal.predicate.CompiledBatchFilter;
import dev.hardwood.internal.predicate.ResolvedPredicate;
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

/// One read as a reader consumes it: the [ColumnCursor]s of every decoded column, advanced
/// together over one [ReadEngine], and the records of each step the reader returns.
///
/// The cursors are in decoded order: the payload columns the reader exposes come first, then
/// any predicate columns outside the projection. For a filtered read, each [#advance()] asks
/// the [SelectionEngine] for the matching records of the aligned batches. Where the filter
/// compiles to batch matchers, each predicate column runs its matcher on the job that
/// completes its batch, and the engine only merges their bitmaps.
///
/// A scan also trims the records it returns: after the filter, it drops its first `drop` records
/// and every record past `limit`, so that `skip` and `head` count the same records in every
/// reader. The dropped records are the rows before a physical skip that the read publishes, or,
/// under a filter, the matching rows its offset covers.
///
/// What a step returns is its **selection**: the records of a range of the batches,
/// [#selectionFrom()] to [#selectionTo()], whose bits are set in [#selectionWords()], or all of
/// them where it is `null`. A scan for the column readers compacts every payload cursor's batch
/// to its selection, which then is the compacted batch's records in full; the readers keep the
/// batches, which their exchanges detach. A scan for a row reader leaves the batches as the
/// read published them, for the reader to serve the selection from, and hands them back to their
/// recycling exchanges at the next step.
///
/// One party advances a scan: a row reader, a [dev.hardwood.reader.ColumnReaders] group, or the
/// single [dev.hardwood.reader.ColumnReader] that is its only view. The views take up each step
/// after it.
public final class ColumnScan implements Closeable {

    private final ColumnCursor[] cursors;
    private final int payloadCount;
    /// `null` for an unfiltered read.
    private final SelectionEngine engine;
    /// The read the cursors' columns run on, whose close stops them.
    private final Closeable read;
    /// Whether the reader serves each step's selection from the batches as published, which go
    /// back to their exchanges at the next step, rather than from batches compacted to it.
    private final boolean inPlace;
    /// The records after the filter still to drop, and still to return.
    private long dropLeft;
    private long limitLeft;
    /// The positions of the records a compacted step keeps, ascending, reused across steps.
    private int[] kept = new int[0];
    /// Compacts the nested payload batches, reusing its buffers across steps.
    private final BatchCompaction compaction = new BatchCompaction();
    /// Per-file record-filter counts for JFR. Every batch the scan takes of a filtered read
    /// passes through the selection, so the counts cover those batches: all of the read's, but
    /// where a limit ends the scan before the read's end.
    private final RecordFilterTally tally = new RecordFilterTally();

    private boolean hasBatch;
    private int recordCount;
    private long[] selectionWords;
    private int selectionFrom;
    private int selectionTo;
    /// Claimed by the thread that closes the scan; a closer on another thread, such as the
    /// parent's, waits until that close has completed.
    private final CloseClaim closeClaim = new CloseClaim();

    /// A scan over the `cursors` of a started read, the first `payloadCount` of which the reader
    /// exposes.
    ///
    /// @param engine the read's selection, `null` for an unfiltered read
    /// @param read the read the cursors' columns run on, which the scan's close closes
    /// @param inPlace whether the reader serves each step's selection from the batches as
    ///        published, which recycling exchanges carry, rather than from batches compacted to
    ///        it, which detaching exchanges carry
    /// @param drop the records after the filter the scan drops before the first it returns
    /// @param limit the records after the filter the scan returns at most, `Long.MAX_VALUE` for no
    ///        limit
    ColumnScan(ColumnCursor[] cursors, int payloadCount, SelectionEngine engine, Closeable read,
               boolean inPlace, long drop, long limit) {
        this.cursors = cursors;
        this.payloadCount = payloadCount;
        this.engine = engine;
        this.read = read;
        this.inPlace = inPlace;
        this.dropLeft = drop;
        this.limitLeft = limit;
    }

    /// The reader a scan is opened for, which decides how it takes the scan's batches. A column
    /// read hands its caller batches it keeps, so it takes them through detaching exchanges and
    /// compacts a step's batches to its selection. A row read reads each step in place and hands
    /// its batches back, through recycling exchanges, and holds a `FLOAT16` column's values widened
    /// to floats ([dev.hardwood.internal.reader.batch.BatchValueForm]).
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

    /// A scan over every decoded column of `projection` for `reader`, driven by the engine `read`
    /// starts. Each column is decoded as its own repetition asks ([ColumnCursor#isNested]). With
    /// a `filter`, the filter-only columns past the payload carry the predicate and are decoded to
    /// evaluate it; a column read compacts its payload columns to the matching records, a row read
    /// serves them in place. `layers` holds the layers of every column of `schema`, indexed by
    /// column index.
    ///
    /// The selection engine's predicate view rejects what the reader cannot assemble (a shredded
    /// Variant `typed_value` of a type the shredding spec does not allow), before the read starts,
    /// naming the file whose schema it was found in.
    ///
    /// @param drop the records after the filter the scan drops before the first it returns
    /// @param limit the records after the filter the scan returns at most, `Long.MAX_VALUE` for no
    ///        limit
    /// @throws IOException if the first file cannot be read as its row groups are listed
    public static ColumnScan open(PreparedRead read, Reader reader, boolean fixedListFastPathEnabled,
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
            nestedLayers.add(ColumnCursor.isNested(columns[i]) ? columnLayers[i] : null);
        }
        CompiledBatchFilter compiled = null;
        SelectionEngine selection = null;
        if (filter != null) {
            try {
                compiled = SelectionEngine.compile(schema, decoded, filter, rows);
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
        ReadEngine engine = read.start(decoded, nestedLayers, fixedListFastPathEnabled, rows, batchSize,
                budgetRows, exchanges, matchers);
        ColumnCursor[] cursors = new ColumnCursor[columnCount];
        for (int i = 0; i < cursors.length; i++) {
            cursors[i] = ColumnCursor.of(engine.exchanges().get(i), nestedLayers.get(i) != null);
        }
        return new ColumnScan(cursors, projection.payloadColumnCount(), selection, engine, rows, drop, limit);
    }

    /// The exchange `reader` takes the batches of `column` through: a detaching one for a column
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
        BatchValueForm form = BatchValueForm.of(column, true);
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

    /// Closes the scan after `failure` ended the build of its reader, adding a failure of the close
    /// to it as suppressed.
    public void closeAfter(Throwable failure) {
        try {
            close();
        }
        catch (IOException | RuntimeException | Error closeFailure) {
            Failures.addSuppressed(failure, closeFailure);
        }
    }

    /// The cursor of decoded column `index`.
    public ColumnCursor cursor(int index) {
        return cursors[index];
    }

    /// @throws IllegalStateException if the scan is closed
    private void requireOpen() {
        if (closeClaim.isClaimed()) {
            throw new IllegalStateException(ColumnCursor.CLOSED);
        }
    }

    public boolean hasBatch() {
        return hasBatch;
    }

    /// The records the current step returns.
    public int recordCount() {
        return recordCount;
    }

    /// The bitmap of the current step's selection, whose set bits from [#selectionFrom()] to
    /// [#selectionTo()] are the records it returns; `null` where it returns every record of that
    /// range. Valid until the next [#advance()]; it may hold stale bits outside the range.
    public long[] selectionWords() {
        return selectionWords;
    }

    /// The position in the current batches of the first record of the current step's selection.
    public int selectionFrom() {
        return selectionFrom;
    }

    /// The position in the current batches past the last record of the current step's selection.
    public int selectionTo() {
        return selectionTo;
    }

    /// Advances the cursors to their next step ([ColumnCursor#advance(ColumnCursor\[\], int)]) and
    /// selects the records the step returns: those the filter matches, less those the scan's
    /// drop and limit leave out ([#trim]). A scan that does not serve its selection in place
    /// compacts the payload cursors to it, and one that does first hands the previous step's
    /// batches back to their exchanges. A filter-only cursor is not advanced in a step
    /// statistics proved; it keeps an earlier step's batch, or none in place, which nothing
    /// reads: the selection answers the step from the first cursor, a payload column's. A step
    /// that returns no record is passed over and the cursors advance again, so a step the scan
    /// holds always returns a record.
    ///
    /// @return `false` once the input is exhausted
    /// @throws IllegalStateException if the scan is closed, or the cursors did not advance
    ///         in lockstep
    public boolean advance() throws IOException {
        requireOpen();
        hasBatch = false;
        recordCount = 0;
        while (recordCount == 0) {
            if (cursors.length == 0 || limitLeft == 0) {
                // at the limit, the read's later batches are not taken, and its close stops it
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
        }
        hasBatch = true;
        return true;
    }

    /// Computes the selection from the decoded (pre-compaction) batches, before [#trim] compacts
    /// any payload cursor: a payload column that is also a predicate column must be read first.
    ///
    /// @return the number of matching records, whose bits are set in the engine's
    ///         [SelectionEngine#words], or `-1` when every decoded record matches
    private int select(int decodedCount) {
        int matchCount = engine.computeSelection(cursors, decodedCount);
        tally.switchFile(cursors[0].batch().fileName);
        tally.recordBatch(decodedCount, matchCount < 0 ? decodedCount : matchCount);
        return matchCount;
    }

    /// Trims the step's selection to the records the scan returns, and compacts the payload
    /// cursors to them unless the reader serves them in place: drops the first selected records
    /// the drop still covers, then every selected record past the limit. Each removes selected
    /// records from the start or the end of the selection, so what remains are the selected
    /// records of one range of the batch, `[from, to)`: from the first kept selected record
    /// (the batch's start where none is dropped) to the first selected record past the limit
    /// (the batch's end where none is).
    ///
    /// @param selected the number of matching records, whose bits are set in the engine's
    ///        [SelectionEngine#words], or `-1` when every decoded record is selected
    /// @return the number of records the step returns
    private int trim(int decodedCount, int selected) {
        long[] words = selected < 0 ? null : engine.words();
        int count = selected < 0 ? decodedCount : selected;
        int drop = (int) Math.min(dropLeft, count);
        dropLeft -= drop;
        int keep = (int) Math.min(count - drop, limitLeft);
        limitLeft -= keep;
        selectionWords = null;
        selectionFrom = 0;
        selectionTo = keep;
        if (keep == 0 || words == null && keep == decodedCount) {
            // nothing of the step is returned, or every decoded record is, in order
            return keep;
        }
        int from = drop == 0 ? 0 : positionOf(words, drop, decodedCount);
        int to = drop + keep == count ? decodedCount : positionOf(words, drop + keep, decodedCount);
        if (inPlace) {
            selectionWords = words;
            selectionFrom = from;
            selectionTo = to;
            return keep;
        }
        int[] positions = positionsOf(words, from, to, decodedCount);
        for (int i = 0; i < payloadCount; i++) {
            compact(cursors[i], positions, keep);
        }
        return keep;
    }

    /// The position of the selected record with `rank` selected records before it, among the
    /// `decodedCount` records of the batch.
    private static int positionOf(long[] words, int rank, int decodedCount) {
        return words == null ? rank : BitmapWords.setBitOfRank(words, rank, decodedCount);
    }

    /// The positions of the selected records in `[from, to)`, ascending, at the start of the
    /// scan's buffer: the set bits of `words`, or every position where `words` is `null`. Every
    /// payload cursor consumes them before the next step overwrites them.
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

    /// Compacts `cursor`'s current batch down to the `count` records whose
    /// ascending indices occupy `kept[0..count)`.
    private void compact(ColumnCursor cursor, int[] kept, int count) {
        if (cursor.isNested()) {
            compaction.compact(cursor.nestedBatch(), kept, count);
        }
        else {
            compaction.compact(cursor.flatBatch(), kept, count);
        }
    }

    /// Closes the read, which stops every cursor's column, even when closing the tally fails.
    /// Idempotent: a close on another thread while one runs, such as the parent's, waits until
    /// that close has completed.
    @Override
    public void close() throws IOException {
        if (!closeClaim.claim()) {
            return;
        }
        // Released even when the tally's close fails: this scan will not run its close body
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
