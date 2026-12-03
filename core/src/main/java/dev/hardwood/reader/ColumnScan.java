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
import java.util.List;

import dev.hardwood.internal.ExceptionContext;
import dev.hardwood.internal.Failures;
import dev.hardwood.internal.io.InputFileCloser;
import dev.hardwood.internal.predicate.ColumnBatchMatcher;
import dev.hardwood.internal.predicate.CompiledBatchFilter;
import dev.hardwood.internal.predicate.ResolvedPredicate;
import dev.hardwood.internal.reader.batch.BatchExchange;
import dev.hardwood.internal.reader.batch.BinaryBatchValues;
import dev.hardwood.internal.reader.batch.BitmapWords;
import dev.hardwood.internal.reader.batch.ColumnCursor;
import dev.hardwood.internal.reader.batch.FlatBatch;
import dev.hardwood.internal.reader.batch.LeafCompaction;
import dev.hardwood.internal.reader.batch.NestedBatch;
import dev.hardwood.internal.reader.batch.NestedIndexMode;
import dev.hardwood.internal.reader.batch.NestedLevelComputer;
import dev.hardwood.internal.reader.engine.PreparedRead;
import dev.hardwood.internal.reader.engine.ReadEngine;
import dev.hardwood.internal.reader.row.CloseClaim;
import dev.hardwood.internal.reader.row.RecordFilterTally;
import dev.hardwood.internal.schema.ProjectedSchema;
import dev.hardwood.internal.schema.ReadProjection;
import dev.hardwood.schema.ColumnSchema;
import dev.hardwood.schema.FileSchema;

/// One column-reader read: the [ColumnCursor]s of every decoded column, advanced
/// together over one [ReadEngine].
///
/// The cursors are in decoded order: the payload columns the [ColumnReader] views
/// expose come first, then any predicate columns outside the projection. For a
/// filtered read, each [#advance()] asks the [SelectionEngine] for the matching
/// records of the aligned batches and compacts every payload cursor's batch down
/// to them. Where the filter compiles to batch matchers, each predicate column runs
/// its matcher on the job that completes its batch, as the flat row reader's
/// columns do, and the engine only merges their bitmaps.
///
/// A scan also trims the records it returns: after the filter, it drops its first `drop` records
/// and every record past `limit`, so that a column read takes `skip` and `head` as a row read
/// does. The dropped records are the rows before a physical skip that the read publishes, or,
/// under a filter, the matching rows its offset covers.
///
/// One party advances a scan: its [ColumnReaders] group, or the single
/// [ColumnReader] that is its only view. The views take up each step after it.
final class ColumnScan implements Closeable {

    private final ColumnCursor[] cursors;
    private final int payloadCount;
    /// `null` for an unfiltered read.
    private final SelectionEngine engine;
    /// The read the cursors' columns run on, whose close stops them.
    private final Closeable read;
    /// The records after the filter still to drop, and still to return.
    private long dropLeft;
    private long limitLeft;
    /// The positions of the records a compacted step keeps, ascending, reused across steps.
    private int[] kept = new int[0];
    /// Per-file record-filter counts for JFR. Every batch the scan takes of a filtered read
    /// passes through the selection, so the counts cover those batches: all of the read's, but
    /// where a limit ends the scan before the read's end.
    private final RecordFilterTally tally = new RecordFilterTally();

    private boolean hasBatch;
    private int recordCount;
    /// Claimed by the thread that closes the scan; a closer on another thread, such as the
    /// parent's, waits until that close has completed.
    private final CloseClaim closeClaim = new CloseClaim();

    private ColumnScan(ColumnCursor[] cursors, int payloadCount, SelectionEngine engine,
                       Closeable read, long drop, long limit) {
        this.cursors = cursors;
        this.payloadCount = payloadCount;
        this.engine = engine;
        this.read = read;
        this.dropLeft = drop;
        this.limitLeft = limit;
    }

    /// The engine's predicate view rejects what the reader cannot assemble (a shredded
    /// Variant `typed_value` of a type the shredding spec does not allow). The read's
    /// columns have started by then and no scan will own them, so a failure closes the read
    /// before it propagates, naming the file whose schema it was found in.
    private static SelectionEngine createSelectionEngine(FileSchema schema, ProjectedSchema decoded,
                                                         ResolvedPredicate filter, CompiledBatchFilter compiled,
                                                         ColumnCursor[] cursors, int batchSize,
                                                         PreparedRead read, ReadEngine engine) {
        try {
            return SelectionEngine.create(schema, decoded, filter, compiled, cursors, batchSize);
        }
        catch (RuntimeException e) {
            RuntimeException placed = ExceptionContext.addFileContext(read.referenceFileName(), e);
            engine.closeAfter(placed);
            throw placed;
        }
    }

    /// A scan over every decoded column of `projection`, driven by the engine `read` starts. With a `filter`, the
    /// filter-only columns past the payload carry the predicate and are decoded to evaluate it; the
    /// payload columns are compacted to the matching records. `layers` holds the layers of every
    /// column of `schema`, indexed by column index.
    ///
    /// @param drop the records after the filter the scan drops before the first it returns
    /// @param limit the records after the filter the scan returns at most, `Long.MAX_VALUE` for no
    ///        limit
    /// @throws IOException if the first file cannot be read as its row groups are listed
    static ColumnScan open(PreparedRead read, boolean fixedListFastPathEnabled, FileSchema schema,
                                 NestedLevelComputer.Layers[] layers, ReadProjection projection,
                                 ResolvedPredicate filter, int batchSize, long budgetRows, long drop, long limit)
            throws IOException {
        // a scan that compacts its batches keeps the raw levels a nested batch is compacted on
        boolean compacts = filter != null || drop > 0 || limit != Long.MAX_VALUE;
        NestedIndexMode indexMode = compacts
                ? NestedIndexMode.REAL_VIEW_KEEP_LEVELS
                : NestedIndexMode.REAL_VIEW;
        ProjectedSchema decoded = projection.decoded();
        List<NestedLevelComputer.Layers> nestedLayers = new ArrayList<>();
        for (int i = 0; i < decoded.getProjectedColumnCount(); i++) {
            ColumnSchema column = schema.getColumn(decoded.toOriginalIndex(i));
            NestedLevelComputer.Layers columnLayers = NestedLevelComputer.layersOf(layers, column, read.referenceFileName());
            nestedLayers.add(ColumnCursor.isNested(columnLayers, column) ? columnLayers : null);
        }
        CompiledBatchFilter compiled = filter == null ? null : SelectionEngine.compile(schema, decoded, filter);
        ReadEngine engine = compiled == null
                ? read.start(decoded, nestedLayers, indexMode, fixedListFastPathEnabled, false, batchSize, budgetRows)
                : read.start(decoded, nestedLayers, indexMode, fixedListFastPathEnabled, false, batchSize, budgetRows,
                        exchanges(schema, decoded, nestedLayers, compiled, batchSize), compiled.columnMatchers());
        List<BatchExchange> exchanges = engine.exchanges();
        ColumnCursor[] cursors = new ColumnCursor[exchanges.size()];
        for (int i = 0; i < cursors.length; i++) {
            cursors[i] = ColumnCursor.of(exchanges.get(i), nestedLayers.get(i) != null);
        }
        SelectionEngine selection = filter == null
                ? null
                : createSelectionEngine(schema, decoded, filter, compiled, cursors, batchSize, read, engine);
        return new ColumnScan(cursors, projection.payloadColumnCount(), selection, engine, drop, limit);
    }

    /// The detaching exchange of each decoded column, in decoded order, for a read whose filter
    /// compiled to batch matchers: a column with a matcher gets batches carrying a `matches`
    /// array, which its matcher fills as each batch's cell completes.
    ///
    /// @throws IllegalStateException if a matcher is compiled for a column decoded through
    ///         levels, whose batches carry no `matches` array
    private static List<BatchExchange> exchanges(FileSchema schema, ProjectedSchema decoded,
                                                    List<NestedLevelComputer.Layers> nestedLayers,
                                                    CompiledBatchFilter compiled, int batchSize) {
        ColumnBatchMatcher[] matchers = compiled.columnMatchers();
        List<BatchExchange> exchanges = new ArrayList<>(nestedLayers.size());
        for (int c = 0; c < nestedLayers.size(); c++) {
            String name = schema.getColumn(decoded.toOriginalIndex(c)).name();
            boolean matched = c < matchers.length && matchers[c] != null;
            if (nestedLayers.get(c) != null) {
                if (matched) {
                    throw new IllegalStateException("Column '" + name
                            + "' is decoded through levels and cannot carry a batch matcher");
                }
                exchanges.add(BatchExchange.detachingNested(name, batchSize));
            }
            else {
                exchanges.add(BatchExchange.detachingFlat(name, batchSize, matched));
            }
        }
        return exchanges;
    }

    /// The cursor of payload column `index`.
    ColumnCursor cursor(int index) {
        return cursors[index];
    }

    /// @throws IllegalStateException if the scan is closed
    private void requireOpen() {
        if (closeClaim.isClaimed()) {
            throw new IllegalStateException(ColumnCursor.CLOSED);
        }
    }

    boolean hasBatch() {
        return hasBatch;
    }

    int recordCount() {
        return recordCount;
    }

    /// Advances the cursors to their next step ([ColumnCursor#advance(ColumnCursor\[\], int)]) and
    /// compacts the payload cursors to the records the step returns: those the filter matches,
    /// less those the scan's drop and limit leave out ([#trim]). A filter-only cursor is not
    /// advanced in a step statistics proved; it keeps an earlier step's batch, which nothing
    /// reads: the selection answers the step from the first cursor, a payload column's. A step
    /// that returns no record is passed over and the cursors advance again, so a batch the scan
    /// holds is never empty.
    ///
    /// @return `false` once the input is exhausted
    /// @throws IllegalStateException if the scan is closed, or the cursors did not advance
    ///         in lockstep
    boolean advance() throws IOException {
        requireOpen();
        hasBatch = false;
        recordCount = 0;
        while (recordCount == 0) {
            if (cursors.length == 0 || limitLeft == 0) {
                // at the limit, the read's later batches are not taken, and its close stops it
                return false;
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
        int matchCount = engine.computeSelection(decodedCount);
        tally.switchFile(cursors[0].batch().fileName);
        tally.recordBatch(decodedCount, matchCount < 0 ? decodedCount : matchCount);
        return matchCount;
    }

    /// Trims the step's selection to the records the scan returns and compacts the payload
    /// cursors to them: drops the first selected records the drop still covers, then every
    /// selected record past the limit. Each removes selected records from the start or the
    /// end of the selection, so what remains are the selected records of one range of the
    /// batch, `[from, to)`: from the first kept selected record (the batch's start where none
    /// is dropped) to the first selected record past the limit (the batch's end where none
    /// is).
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
        if (keep == 0 || words == null && keep == decodedCount) {
            // nothing of the step is returned, or every decoded record is, in order
            return keep;
        }
        int from = drop == 0 ? 0 : positionOf(words, drop, decodedCount);
        int to = drop + keep == count ? decodedCount : positionOf(words, drop + keep, decodedCount);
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
    private static void compact(ColumnCursor cursor, int[] kept, int count) {
        if (cursor.isNested()) {
            cursor.replaceNestedBatch(compactNestedBatch(cursor.nestedBatch(), kept, count));
        }
        else {
            compactFlatBatchInPlace(cursor.flatBatch(), kept, count);
        }
    }

    /// Compacts a flat batch to the kept records. The fixed-width value array is
    /// gathered **in place** — `kept` is strictly ascending with `kept[j] >= j`,
    /// so `values[j] = values[kept[j]]` never overwrites a slot still to be
    /// read. The batch is detached (consumer-owned, never recycled) and not yet
    /// observed by a view, so mutating it is safe and avoids a fresh per-batch
    /// `values[]` allocation on the common path. Variable-length
    /// (`BinaryBatchValues`) leaves can't gather in place and get a compacted
    /// copy; validity is rebuilt only when a kept record is null.
    private static void compactFlatBatchInPlace(FlatBatch batch, int[] kept, int count) {
        Object values = batch.values;
        if (values instanceof BinaryBatchValues binary) {
            batch.values = binary.compact(kept, count);
        }
        else {
            compactPrimitiveInPlace(values, kept, count);
        }
        batch.validity = compactValidity(batch.validity, kept, count);
        batch.recordCount = count;
    }

    private static void compactPrimitiveInPlace(Object values, int[] kept, int count) {
        switch (values) {
            case int[] a -> { for (int j = 0; j < count; j++) a[j] = a[kept[j]]; }
            case long[] a -> { for (int j = 0; j < count; j++) a[j] = a[kept[j]]; }
            case float[] a -> { for (int j = 0; j < count; j++) a[j] = a[kept[j]]; }
            case double[] a -> { for (int j = 0; j < count; j++) a[j] = a[kept[j]]; }
            case boolean[] a -> { for (int j = 0; j < count; j++) a[j] = a[kept[j]]; }
            default -> throw new IllegalStateException("Unexpected leaf array type: " + values.getClass());
        }
    }

    /// Gathers the present/null bits at the kept record positions into a fresh
    /// bitmap. Mirrors the set-bit-=-present polarity of
    /// [FlatBatch#validity]; returns `null` when no kept record is
    /// null (the sparse "all present" representation).
    private static long[] compactValidity(long[] src, int[] kept, int count) {
        if (src == null) {
            return null;
        }
        long[] out = null;
        for (int j = 0; j < count; j++) {
            int idx = kept[j];
            boolean present = (src[idx >>> 6] & (1L << idx)) != 0L;
            if (present) {
                if (out != null) {
                    out[j >>> 6] |= 1L << j;
                }
            }
            else if (out == null) {
                // First null encountered: materialise the bitmap and mark every
                // earlier kept record present.
                out = new long[(count + 63) >>> 6];
                for (int b = 0; b < j; b++) {
                    out[b >>> 6] |= 1L << b;
                }
            }
        }
        return out;
    }

    /// Compacts a nested batch to the selected top-level records by slicing the
    /// raw `(definitionLevels, repetitionLevels, values)` triplet per record —
    /// each record is the contiguous level run `[recordOffsets[r], end)`. The
    /// compacted batch carries no real-items view; [ColumnReader] rebuilds it
    /// lazily from the sliced raw arrays, so no layer bookkeeping is rebuilt here.
    private static NestedBatch compactNestedBatch(NestedBatch src, int[] kept, int count) {
        int[] recordOffsets = src.recordOffsets;

        // Total kept leaf slots, to size the gather index up front.
        int total = 0;
        for (int j = 0; j < count; j++) {
            int r = kept[j];
            total += recordOffsets[r + 1] - recordOffsets[r];
        }

        int[] keptLeaves = new int[total];
        int[] newRecordOffsets = new int[count + 1];
        int pos = 0;
        for (int j = 0; j < count; j++) {
            int r = kept[j];
            newRecordOffsets[j] = pos;
            for (int k = recordOffsets[r]; k < recordOffsets[r + 1]; k++) {
                keptLeaves[pos++] = k;
            }
        }
        newRecordOffsets[count] = total;

        NestedBatch out = new NestedBatch();
        out.fileName = src.fileName;
        out.fixedListK = src.fixedListK;
        out.recordCount = count;
        out.valueCount = total;
        out.values = LeafCompaction.compact(src.values, keptLeaves);
        // A fixed-width batch carries no level arrays; selection keeps whole
        // k-element records, so it stays fixed-width and the real view is rebuilt
        // arithmetically from the new record count.
        out.definitionLevels = src.definitionLevels != null ? gather(src.definitionLevels, keptLeaves) : null;
        out.repetitionLevels = src.repetitionLevels != null ? gather(src.repetitionLevels, keptLeaves) : null;
        out.recordOffsets = newRecordOffsets;
        return out;
    }

    private static int[] gather(int[] src, int[] indices) {
        int[] out = new int[indices.length];
        for (int i = 0; i < indices.length; i++) {
            out[i] = src[indices[i]];
        }
        return out;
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
