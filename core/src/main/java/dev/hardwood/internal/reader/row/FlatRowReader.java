/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.row;

import java.io.IOException;
import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.UUID;

import dev.hardwood.internal.ExceptionContext;
import dev.hardwood.internal.Failures;
import dev.hardwood.internal.HardwoodContextImpl;
import dev.hardwood.internal.io.InputFileCloser;
import dev.hardwood.internal.predicate.BatchFilterCompiler;
import dev.hardwood.internal.predicate.ColumnBatchMatcher;
import dev.hardwood.internal.predicate.CompiledBatchFilter;
import dev.hardwood.internal.predicate.RecordFilterCompiler;
import dev.hardwood.internal.predicate.ResolvedPredicate;
import dev.hardwood.internal.predicate.RowMatcher;
import dev.hardwood.internal.reader.batch.BatchExchange;
import dev.hardwood.internal.reader.batch.BatchValueForm;
import dev.hardwood.internal.reader.batch.BinaryBatchValues;
import dev.hardwood.internal.reader.batch.FlatBatch;
import dev.hardwood.internal.reader.batch.NestedIndexMode;
import dev.hardwood.internal.reader.batch.NestedLevelComputer;
import dev.hardwood.internal.reader.engine.PreparedRead;
import dev.hardwood.internal.reader.engine.ReadEngine;
import dev.hardwood.internal.reader.plan.BatchSizing;
import dev.hardwood.internal.schema.AnnotationKind;
import dev.hardwood.internal.schema.ProjectedSchema;
import dev.hardwood.internal.schema.ReadProjection;
import dev.hardwood.internal.schema.TextColumns;
import dev.hardwood.internal.util.InternedNameMap;
import dev.hardwood.internal.util.StringToIntMap;
import dev.hardwood.metadata.LogicalType;
import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.reader.RowReader;
import dev.hardwood.row.PqFile;
import dev.hardwood.row.PqInterval;
import dev.hardwood.row.PqList;
import dev.hardwood.row.PqMap;
import dev.hardwood.row.PqStruct;
import dev.hardwood.row.PqVariant;
import dev.hardwood.schema.ColumnSchema;
import dev.hardwood.schema.FileSchema;
import dev.hardwood.schema.SchemaNode;

/// High-performance row reader for projections in which no column repeats.
///
/// This is a `final` class with all hot-path methods defined directly (not inherited),
/// giving the JIT a single concrete class with monomorphic call sites. Supports all
/// primitive types, logical type conversions (date, time, timestamp, decimal, UUID,
/// string), and both name-based and index-based access.
///
/// Accessors address the projection's top-level fields. A top-level primitive is read from
/// its column's batch arrays at the row index. A top-level struct is read through a
/// [PqStructImpl] over the batches of the leaves below it: every one of them holds one value
/// per row, so the row index addresses each leaf as well. A struct's own nullness is a bitmap
/// of its own in the same slot a primitive's validity takes, so [#isNull(int)] reads both the
/// same way.
public final class FlatRowReader implements FileAwareRowReader {

    /// Sentinel for "every leaf in the batch is present" — replaces the
    /// nullable validity reference on the hot path so the per-row check
    /// stays a single word load + mask. Sized for the largest batch
    /// [BatchSizing] will produce, so any in-range row index reads as
    /// present. Set-bit-= -present polarity, matching [FlatBatch#validity].
    static final long[] ALL_PRESENT = allOnes();

    /// The survivor bitmap of a batch statistics proved to match in full, sized like
    /// [#ALL_PRESENT] so that every in-range row reads as a match.
    private static final long[] ALL_MATCHING = allOnes();

    private static long[] allOnes() {
        long[] words = new long[(BatchSizing.MAX_BATCH + 63) >>> 6];
        Arrays.fill(words, ~0L);
        return words;
    }

    /// Sentinel for the `maxRows` / row-limit contract meaning "no limit".
    static final long UNLIMITED = 0L;

    private final BatchExchange<FlatBatch>[] exchanges;
    private final int columnCount;

    /// The field position of each column of the caller's projection (see
    /// [ReadProjection#payload()]) that is a top-level primitive, by decoded index; `-1` for a
    /// column below a struct. The payload's columns lead the decoded ones, and the accessor state
    /// below spans them alone, so no accessor reaches a column a predicate added.
    private final int[] fieldOfColumn;
    private final InternedNameMap nameToIndex;
    private final String[] fieldNames;
    /// The leaf of each top-level primitive field, `null` for a struct field.
    private final PhysicalType[] physicalTypes;
    private final ColumnSchema[] columnSchemas;
    /// Per-field decode strategy for [#getValue(int)], precomputed once from each
    /// column's fixed `(physicalType, logicalType)` so the hot path is a single
    /// table lookup instead of re-deriving the branch on every value. [LeafKind#GROUP]
    /// for a struct field.
    private final LeafKind[] kinds;
    /// Whether [#getString(int)] reads each field, precomputed on the same terms as
    /// [#kinds]: the answer is the column's alone, and [TextColumns] derives it from a
    /// switch too wide to run per value on the accessor the read path leans on most.
    private final boolean[] textColumns;

    // Hot fields — directly owned, no inheritance, indexed by field position.
    // `flatValidity[field]` is a packed bitmap (set bit = present); the
    // per-row check is `(flatValidity[field][row >>> 6] & (1L << row)) != 0L`.
    // When every value of the field in the current batch is present, the
    // slot points to [#ALL_PRESENT] so the per-row check needs no null guard.
    private final long[][] flatValidity;
    // Each primitive field's batch values sit in the slot of their own type, and the other slots
    // are `null`; a struct field leaves every slot `null`. The primitive accessors read through
    // these without a cast, and fail on the `null`; the rest reach them through [#valuesOf].
    private final int[][] intValues;
    private final long[][] longValues;
    private final float[][] floatValues;
    private final double[][] doubleValues;
    private final boolean[][] booleanValues;
    private final BinaryBatchValues[] binaryValues;
    private final FlatBatch[] previousBatches;

    /// The struct state, or `null` when every top-level field is a primitive.
    private final FlatStructs structs;
    /// Whether statistics proved every row of the batch being served matches the filter,
    /// so [#recordMatcher] need not be run over it.
    private boolean currentRowsAlwaysMatch;
    /// The matcher in force for the batch being served: [#recordMatcher], or `null` when
    /// statistics decided the batch and there is no cap to count matches against. A
    /// proven batch is then an unfiltered batch, served by the plain cursor with no
    /// per-row state to consult — which is the whole of what the proof is worth.
    private RowMatcher activeMatcher;

    /// Record-level predicate for filters the batch matchers cannot compile, or `null` when
    /// the read has no filter or is filtered by the batch matchers. Present or absent purely by
    /// whether the caller asked for a filter — never by what any file turned out to hold.
    private final RowMatcher recordMatcher;
    /// What [#recordMatcher] is tested against: the predicate columns of the current batch.
    /// Refreshed only for a batch the matcher evaluates, since a predicate column outside the
    /// projection is not decoded for a batch statistics proved. `null` exactly when
    /// [#recordMatcher] is.
    private final PredicateView predicateView;
    private int rowIndex = -1;
    private int batchSize = 0;
    /// The exclusive end of the rows the plain cursor serves: the row count of the current
    /// batch while it serves the whole batch, the end of the current run of matching rows
    /// while a batch-matcher filter serves the batch (between runs, the end of the last one,
    /// which the row index has reached), and `0` while a record matcher does or once the
    /// read is exhausted. [#hasNext] and [#next] compare against it and
    /// nothing else, so the row loop of an unfiltered read, of a batch statistics proved,
    /// or of a run of matches compiles to a bound check: every per-batch and per-run
    /// filtering decision stays out of line in [#hasNextSlow] and [#nextSlow], which run
    /// once per run rather than once per row.
    private int plainLimit;
    private boolean exhausted;
    /// Claimed by the thread that closes the reader; a closer on another thread, such as the
    /// parent's, waits until that close has completed.
    private final CloseClaim closeClaim = new CloseClaim();

    /// Owns the whole per-batch match merge — the plan, the evaluator and its
    /// scratch, the per-column bitmap slots and the combined buffer. Non-null is
    /// what makes this a batch-matcher read: [#hasNext] then iterates each batch it
    /// evaluates via [#nextSetBit] over [#combinedWords] instead of the plain
    /// `rowIndex++` cursor. `null` when the read has no batch-matcher filter.
    private final BatchMatchMerger matchMerger;
    /// The merger in force for the batch being served: [#matchMerger], or `null` when
    /// statistics decided the batch and there is no cap to count matches against. The
    /// batch-matcher counterpart of [#activeMatcher]: a proven batch is served by the plain
    /// cursor rather than walked bit by bit through an all-ones bitmap.
    private BatchMatchMerger activeMerger;
    /// The current batch's survivor bitmap, as [BatchMatchMerger#merge] returned
    /// it when the batch loaded. Cached in the reader so the per-row
    /// [#nextSetBit] and run walk read the array through one field rather than
    /// reaching through the merger. `null` when there is no batch-matcher filter.
    private long[] combinedWords;
    private int pendingRowIndex = -1;
    /// Cap on the number of *matching* rows yielded (SQL LIMIT over the filtered
    /// relation). [#UNLIMITED] means no cap. Enforced on both filtering
    /// paths; without a filter the batch plan already capped scanned == matched rows.
    private final long maxMatchedRows;
    /// Count of matching rows yielded so far, counting a run the plain cursor serves in
    /// whole as soon as [#nextSlow] hands it over.
    private long matchedRowsYielded;
    /// The exclusive end of the run of matching rows in [#combinedWords] that starts at
    /// [#pendingRowIndex]; [#nextSlow] hands the run to the plain cursor. Meaningful only
    /// while a batch-matcher filter has a row pending.
    private int pendingRunEnd;

    // File name from the current batch — used for exception enrichment
    private String currentFileName;

    /// Per-file record-filter counts for JFR, or `null` when the read has no
    /// filter and nothing evaluates records.
    private final RecordFilterTally tally;

    /// The read this reader consumes. No column reader owns it — they all draw from the one read —
    /// so this reader releases it, which is also what stops the owning
    /// [dev.hardwood.reader.ParquetFileReader] tracking it.
    private final ReadEngine engine;

    private FlatRowReader(BatchExchange<FlatBatch>[] exchanges,
                         FileSchema fileSchema, ProjectedSchema payload, FlatStructs structs,
                         BatchMatchMerger matchMerger, long maxMatchedRows,
                         RowMatcher recordMatcher, PredicateView predicateView, RecordFilterTally tally,
                         ReadEngine engine) {
        this.engine = engine;
        this.maxMatchedRows = maxMatchedRows;
        this.recordMatcher = recordMatcher;
        this.predicateView = predicateView;
        this.tally = tally;
        this.exchanges = exchanges;
        this.columnCount = exchanges.length;
        this.structs = structs;
        this.previousBatches = new FlatBatch[columnCount];
        this.matchMerger = matchMerger;

        // Cache each field's name and metadata, for the exposed fields only
        int[] fieldIndices = payload.getProjectedFieldIndices();
        List<SchemaNode> rootChildren = fileSchema.getRootNode().children();
        int fieldCount = fieldIndices.length;
        this.intValues = new int[fieldCount][];
        this.longValues = new long[fieldCount][];
        this.floatValues = new float[fieldCount][];
        this.doubleValues = new double[fieldCount][];
        this.booleanValues = new boolean[fieldCount][];
        this.binaryValues = new BinaryBatchValues[fieldCount];
        this.flatValidity = new long[fieldCount][];
        this.fieldOfColumn = new int[payload.getProjectedColumnCount()];
        Arrays.fill(fieldOfColumn, -1);
        this.fieldNames = new String[fieldCount];
        this.physicalTypes = new PhysicalType[fieldCount];
        this.columnSchemas = new ColumnSchema[fieldCount];
        this.kinds = new LeafKind[fieldCount];
        this.textColumns = new boolean[fieldCount];
        for (int field = 0; field < fieldCount; field++) {
            SchemaNode node = rootChildren.get(fieldIndices[field]);
            fieldNames[field] = node.name();
            if (node instanceof SchemaNode.PrimitiveNode primitive) {
                ColumnSchema col = fileSchema.getColumn(primitive.columnIndex());
                fieldOfColumn[payload.toProjectedIndex(primitive.columnIndex())] = field;
                physicalTypes[field] = col.type();
                columnSchemas[field] = col;
                kinds[field] = LeafKind.of(col.type(), col.logicalType());
                textColumns[field] = TextColumns.holdsText(col.type(), col.logicalType());
            }
            else {
                kinds[field] = LeafKind.GROUP;
                flatValidity[field] = ALL_PRESENT;
            }
        }
        this.nameToIndex = new InternedNameMap(fieldNames);
    }

    /// Eagerly loads the first batch. Must be called after construction.
    public void initialize() throws IOException {
        if (!loadNextBatch()) {
            exhausted = true;
        }
    }

    // ==================== Factory ====================

    /// Creates a [RowReader] over a read the [ReadEngine] drives: the read's flat columns publish
    /// into the reader's recycling exchanges and run its filter fragments, and the reader is
    /// initialized. A filter is installed on whichever path can carry it — per batch by the batch
    /// matchers, per record otherwise — which is decided by the predicate's shape alone, never by
    /// what a file holds.
    ///
    /// @param read the prepared read, which this starts
    /// @param schema the file schema
    /// @param projection the exposed and decoded columns
    /// @param context the hardwood context
    /// @param filter resolved predicate, or `null` for no filtering
    /// @param maxRows maximum rows (0 = unlimited). Without a filter this caps scanned
    ///                rows through the read's batch plan. With a filter it caps *matching*
    ///                rows (SQL LIMIT): the plan holds it over the row groups statistics
    ///                prove match in full, and the reader counts matches from the first
    ///                row group they do not.
    /// @param batchSize the read's batch capacity
    /// @param budgetRows the rows of the read's batch byte budget, which bound its read-ahead
    ///                   ([BatchSizing#readAheadBudgetRows])
    /// @return a [FlatRowReader]
    public static RowReader create(PreparedRead read,
                                   FileSchema schema,
                                   ReadProjection projection,
                                   HardwoodContextImpl context,
                                   ResolvedPredicate filter,
                                   long maxRows,
                                   int batchSize,
                                   long budgetRows) throws IOException {
        ProjectedSchema decoded = projection.decoded();
        int projectedColumnCount = decoded.getProjectedColumnCount();
        FlatStructs structs = FlatStructs.create(schema, projection.payload());

        // A row-level filter changes what `maxRows` counts: under SQL LIMIT semantics
        // the cap is on *matching* rows, not scanned rows. The batch plan still takes it —
        // it holds it only while statistics prove every row it reaches matches, and
        // drops it at the first row group that is not proven, from where the batch-matcher
        // reader counts matches instead.
        //
        // Nothing here asks a question about the read as a whole, so nothing here plans
        // beyond the first file: statistics reach both filtering paths per row group,
        // on FlatBatch.filterAlwaysMatches (see #1107).

        // Try the batch-matcher path first. tryCompile returns null for any non-eligible
        // predicate; null falls through to the record-matcher path below.
        CompiledBatchFilter compiledFilter = null;
        if (filter != null) {
            compiledFilter = BatchFilterCompiler.tryCompile(filter, schema, decoded::toProjectedIndex, true);
        }
        ColumnBatchMatcher[] columnBatchMatchers = compiledFilter != null ? compiledFilter.columnMatchers() : null;
        final boolean batchMatchers = compiledFilter != null;
        final int wordsLen = (batchSize + 63) >>> 6;

        // Whatever the batch matchers could not compile, the reader evaluates a record at a
        // time, against a view of the predicate columns rather than the reader itself,
        // whose accessors reach the projected columns alone.
        PredicateView predicateView = !batchMatchers && filter != null
                ? PredicateView.create(schema, decoded, filter, p -> false, false)
                : null;
        RowMatcher recordMatcher = predicateView != null
                ? RecordFilterCompiler.compile(filter, schema, predicateView::indexOf)
                : null;
        // Filtering happens in the reader on both paths, so the reader caps matched
        // rows. Without a filter the batch plan already capped scanned == matched rows.
        long readerMatchLimit = filter != null ? maxRows : UNLIMITED;
        // The tally spans both filtered paths: the batch matchers feed it whole batches,
        // the record matcher single records, and either way the reader marks the file
        // boundaries as it loads batches.
        RecordFilterTally tally = filter != null ? new RecordFilterTally() : null;

        // Every column closes its batches where the read's batch plan does, so the columns
        // stay row-aligned. Under a filter the cap counts matching rows: the plan holds it
        // only while statistics prove every row of the row groups it reaches matches.
        @SuppressWarnings("unchecked")
        BatchExchange<FlatBatch>[] buffers = new BatchExchange[projectedColumnCount];
        ColumnBatchMatcher[] columnFilters = new ColumnBatchMatcher[projectedColumnCount];

        for (int i = 0; i < projectedColumnCount; i++) {
            int originalIndex = decoded.toOriginalIndex(i);
            ColumnSchema columnSchema = schema.getColumn(originalIndex);

            // Allocate matches[] only when this column actually has a filter installed.
            // Other columns leave FlatBatch.matches null; the merger reads only the columns its plan references.
            final boolean allocateMatches =
                    batchMatchers && i < columnBatchMatchers.length && columnBatchMatchers[i] != null;
            // A leaf whose definition levels tell whether a struct above it is null keeps them.
            final boolean keepsLevels = structs != null && structs.keepsLevels(i);
            BatchExchange<FlatBatch> buffer = BatchExchange.recyclingEveryHolder(
                    columnSchema.name(), () -> {
                        FlatBatch b = new FlatBatch();
                        b.values = BatchValueForm.of(columnSchema).allocate(batchSize);
                        if (b.values instanceof BinaryBatchValues binary) {
                            binary.keepChunks();
                        }
                        b.capacity = batchSize;
                        if (allocateMatches) {
                            b.matches = new long[wordsLen];
                        }
                        if (keepsLevels) {
                            b.definitionLevels = new int[batchSize];
                        }
                        return b;
                    });
            columnFilters[i] = allocateMatches ? columnBatchMatchers[i] : null;
            buffers[i] = buffer;
        }
        List<NestedLevelComputer.Layers> flat = Collections.nCopies(buffers.length, null);
        ReadEngine engine = read.start(decoded, flat, NestedIndexMode.ALL_ITEMS, false, batchSize, budgetRows,
                new ArrayList<>(Arrays.asList(buffers)), columnFilters);
        // a build that fails once the read has started, its first batch's included, closes the read
        try {
            // The merger *is* the batch-matcher path in the reader: present exactly when the
            // predicate compiled to one, absent when the record matcher takes over.
            BatchMatchMerger matchMerger = batchMatchers
                    ? new BatchMatchMerger(compiledFilter.mergePlan(), projectedColumnCount, wordsLen)
                    : null;

            FlatRowReader reader = new FlatRowReader(buffers, schema, projection.payload(), structs,
                    matchMerger, readerMatchLimit, recordMatcher, predicateView, tally, engine);
            reader.initialize();
            return reader;
        }
        catch (IOException | RuntimeException | Error e) {
            engine.closeAfter(e);
            throw e;
        }
    }

    // ==================== Iteration ====================

    @Override
    public boolean hasNext() throws IOException {
        if (rowIndex + 1 < plainLimit) {
            return true;
        }
        return hasNextSlow();
    }

    /// Everything [#hasNext] does past the plain cursor: the end of a batch, and every
    /// batch a filter serves.
    private boolean hasNextSlow() throws IOException {
        if (exhausted) {
            return false;
        }
        if (activeMerger != null) {
            if (maxMatchedRows != UNLIMITED && matchedRowsYielded >= maxMatchedRows) {
                exhausted = true;
                return false;
            }
            if (pendingRowIndex >= 0) {
                return true;
            }
            while (true) {
                int next = nextSetBit(combinedWords, rowIndex + 1, batchSize);
                if (next >= 0) {
                    pendingRowIndex = next;
                    pendingRunEnd = scanRunEnd(combinedWords, next, batchSize);
                    return true;
                }
                if (!loadNextBatch()) {
                    return false;
                }
                if (activeMerger == null) {
                    return true;
                }
            }
        }
        if (activeMatcher != null) {
            return hasNextMatching();
        }
        if (rowIndex + 1 < batchSize) {
            return true;
        }
        return loadAndDecide();
    }

    /// Loads the next batch and says whether it yields a row. Kept out of [#hasNext] so
    /// that method stays loop-free and small enough to inline into a caller's row loop,
    /// which is worth more than the call this costs once per batch.
    private boolean loadAndDecide() throws IOException {
        if (!loadNextBatch()) {
            return false;
        }
        if (activeMerger != null) {
            return hasNext();
        }
        return activeMatcher == null || hasNextMatching();
    }

    /// Advances to the next record the matcher accepts, evaluating one at a time.
    /// Returns to [#hasNext]'s plain cursor as soon as a batch loads that statistics
    /// decided, so a proven batch never pays for the per-row protocol.
    private boolean hasNextMatching() throws IOException {
        if (maxMatchedRows != UNLIMITED && matchedRowsYielded >= maxMatchedRows) {
            exhausted = true;
            return false;
        }
        if (pendingRowIndex >= 0) {
            return true;
        }
        while (true) {
            if (rowIndex + 1 >= batchSize) {
                if (!loadNextBatch()) {
                    return false;
                }
                if (activeMatcher == null) {
                    return true;
                }
            }
            rowIndex++;
            // Statistics already decided this batch's row group in full — reachable only
            // under a cap, which needs every match counted as it goes. The view is not
            // positioned then: it was not refreshed for this batch.
            boolean matched = currentRowsAlwaysMatch || matchesAt(rowIndex);
            tally.record(matched);
            if (matched) {
                pendingRowIndex = rowIndex;
                return true;
            }
        }
    }

    private boolean matchesAt(int row) {
        predicateView.setRecord(row);
        return activeMatcher.test(predicateView);
    }

    @Override
    public void next() throws IOException {
        int next = rowIndex + 1;
        if (next < plainLimit) {
            rowIndex = next;
            return;
        }
        nextSlow();
    }

    private void nextSlow() throws IOException {
        // Both filtering modes park the row they picked in `pendingRowIndex`; this only
        // commits it. They differ in how `hasNext` finds the row, not in what `next` does.
        if (activeMerger != null || activeMatcher != null) {
            if (pendingRowIndex < 0) {
                throw new NoSuchElementException("No matching row available. Call hasNext() first.");
            }
            rowIndex = pendingRowIndex;
            pendingRowIndex = -1;
            if (activeMerger != null) {
                // The rest of the run matches too: hand it to the plain cursor, up to the
                // cap, and count it whole. A cap reached here ends the read at the run's
                // end, where the next hasNext() is out of line again.
                long run = pendingRunEnd - rowIndex;
                if (maxMatchedRows != UNLIMITED) {
                    run = Math.min(run, maxMatchedRows - matchedRowsYielded);
                }
                plainLimit = rowIndex + Math.toIntExact(run);
                matchedRowsYielded += run;
            }
            else {
                matchedRowsYielded++;
            }
        }
        else {
            // Fail early on an unguarded next() past the batch: without this bound
            // rowIndex would walk into the capacity tail, where an all-present
            // column's ALL_PRESENT sentinel lets the accessor return phantom/stale
            // leaf values instead of throwing. After any hasNext() == true this
            // check never trips (a freshly loaded batch resets rowIndex to -1).
            if (rowIndex + 1 >= batchSize) {
                throw new NoSuchElementException("No row available. Call hasNext() first.");
            }
            rowIndex++;
        }
    }

    /// Finds the **exclusive** end of the run of consecutive 1-bits in `words`
    /// starting at `from`, bounded above by `limit`. Returns the index of the
    /// first 0-bit at or after `from`, or `limit` if every bit in `[from, limit)`
    /// is set.
    ///
    /// Caller must have already established that bit `from` is set; [#hasNextSlow]
    /// uses it to find the run [#nextSlow] hands to the plain cursor.
    private static int scanRunEnd(long[] words, int from, int limit) {
        int wordIdx = from >>> 6;
        int endWord = (limit - 1) >>> 6;
        int bitInWord = from & 63;
        // Force the bits below `from` to 1 so they don't show up as the "next zero" — they're irrelevant.
        long lowMask = ~(~0L << bitInWord);
        long word = words[wordIdx] | lowMask;
        long zeros = ~word;

        if (zeros != 0L) {
            int bit = (wordIdx << 6) + Long.numberOfTrailingZeros(zeros);
            return Math.min(bit, limit);
        }

        while (++wordIdx <= endWord) {
            word = words[wordIdx];
            if (word != ~0L) {
                int bit = (wordIdx << 6) + Long.numberOfTrailingZeros(~word);
                return Math.min(bit, limit);
            }
        }
        return limit;
    }

    /// Finds the next set bit in `words` at or above `from`, bounded above by `limit` (exclusive).
    /// Returns `-1` if no such bit exists. Used by the batch-matcher iteration path so
    /// `hasNext()`/`next()` stay monomorphic without a wrapping reader.
    private static int nextSetBit(long[] words, int from, int limit) {
        if (from >= limit) return -1;

        // Word range that could contain bits in [from, limit)
        int startWord = from >>> 6;
        int endWord = (limit - 1) >>> 6;
        int wordIdx = startWord;

        // Mask first word to ignore bits before `from`
        long word = words[wordIdx] & (~0L << (from & 63));

        while (true) {
            if (word != 0L) {
                // Convert (word index + bit position) to get global bit index (row index)
                int bit = (wordIdx << 6) + Long.numberOfTrailingZeros(word);
                return bit < limit ? bit : -1;
            }

            if (++wordIdx > endWord) {
                return -1;
            }

            word = words[wordIdx];
        }
    }

    // ==================== Null Check ====================

    @Override
    public boolean isNull(int fieldIndex) {
        return (flatValidity[fieldIndex][rowIndex >>> 6] & (1L << rowIndex)) == 0L;
    }

    @Override
    public boolean isNull(String name) {
        return isNull(resolveIndex(name));
    }

    // ==================== Primitive Accessors by Index ====================

    @Override
    public int getInt(int fieldIndex) {
        int[] values = intValues[fieldIndex];
        if (values == null) {
            throw typeMismatch(fieldIndex, "an int");
        }
        if ((flatValidity[fieldIndex][rowIndex >>> 6] & (1L << rowIndex)) == 0L) {
            throwNull(fieldIndex);
        }
        return values[rowIndex];
    }

    @Override
    public long getLong(int fieldIndex) {
        long[] values = longValues[fieldIndex];
        if (values == null) {
            throw typeMismatch(fieldIndex, "a long");
        }
        if ((flatValidity[fieldIndex][rowIndex >>> 6] & (1L << rowIndex)) == 0L) {
            throwNull(fieldIndex);
        }
        return values[rowIndex];
    }

    @Override
    public float getFloat(int fieldIndex) {
        float[] values = floatValues[fieldIndex];
        if (values != null) {
            if ((flatValidity[fieldIndex][rowIndex >>> 6] & (1L << rowIndex)) == 0L) {
                throwNull(fieldIndex);
            }
            return values[rowIndex];
        }
        // FLOAT16 surfaces as FIXED_LEN_BYTE_ARRAY(2) annotated Float16Type; any other
        // column is one the caller has asked for a float it does not hold.
        ColumnSchema col = leaf(fieldIndex, "a float");
        LogicalAccessorKind.requireFloat16(currentFileName, col.name(), col.type(), col.logicalType());
        if (isNull(fieldIndex)) {
            throwNull(fieldIndex);
        }
        try {
            return binaryValues[fieldIndex].float16At(rowIndex);
        }
        catch (RuntimeException e) {
            throw ExceptionContext.addFileContext(currentFileName, e);
        }
    }

    @Override
    public double getDouble(int fieldIndex) {
        double[] values = doubleValues[fieldIndex];
        if (values == null) {
            throw typeMismatch(fieldIndex, "a double");
        }
        if ((flatValidity[fieldIndex][rowIndex >>> 6] & (1L << rowIndex)) == 0L) {
            throwNull(fieldIndex);
        }
        return values[rowIndex];
    }

    @Override
    public boolean getBoolean(int fieldIndex) {
        boolean[] values = booleanValues[fieldIndex];
        if (values == null) {
            throw typeMismatch(fieldIndex, "a boolean");
        }
        if ((flatValidity[fieldIndex][rowIndex >>> 6] & (1L << rowIndex)) == 0L) {
            throwNull(fieldIndex);
        }
        return values[rowIndex];
    }

    // ==================== Primitive Accessors by Name ====================

    @Override
    public int getInt(String name) {
        return getInt(resolveIndex(name));
    }

    @Override
    public long getLong(String name) {
        return getLong(resolveIndex(name));
    }

    @Override
    public float getFloat(String name) {
        return getFloat(resolveIndex(name));
    }

    @Override
    public double getDouble(String name) {
        return getDouble(resolveIndex(name));
    }

    @Override
    public boolean getBoolean(String name) {
        return getBoolean(resolveIndex(name));
    }

    // ==================== String / Binary ====================

    @Override
    public String getString(int fieldIndex) {
        if (isNull(fieldIndex)) {
            return null;
        }
        if (!textColumns[fieldIndex]) {
            ColumnSchema col = leaf(fieldIndex, "a string");
            throw LogicalAccessorKind.notText(currentFileName, col.name(), col.type(), col.logicalType());
        }
        return binaryValues[fieldIndex].stringAt(rowIndex);
    }

    @Override
    public String getString(String name) {
        return getString(resolveIndex(name));
    }

    @Override
    public byte[] getBinary(int fieldIndex) {
        if (isNull(fieldIndex)) {
            return null;
        }
        BinaryBatchValues values = binaryValues[fieldIndex];
        if (values == null) {
            throw typeMismatch(fieldIndex, "bytes");
        }
        return values.byteArrayAt(rowIndex);
    }

    @Override
    public byte[] getBinary(String name) {
        return getBinary(resolveIndex(name));
    }

    // ==================== Logical Type Accessors ====================

    @Override
    public LocalDate getDate(int fieldIndex) {
        if (isNull(fieldIndex)) {
            return null;
        }
        ColumnSchema col = leaf(fieldIndex, "a date");
        LogicalAccessorKind.requireDate(currentFileName, col.name(), col.type(), col.logicalType());
        return LeafDecoder.dateAt(intValues[fieldIndex], rowIndex);
    }

    @Override
    public LocalDate getDate(String name) {
        return getDate(resolveIndex(name));
    }

    @Override
    public LocalTime getTime(int fieldIndex) {
        if (isNull(fieldIndex)) {
            return null;
        }
        ColumnSchema col = leaf(fieldIndex, "a time");
        try {
            return LeafDecoder.timeAt(valuesOf(fieldIndex), rowIndex, col.type(), col.logicalType());
        }
        catch (RuntimeException e) {
            throw ExceptionContext.addFileContext(currentFileName, e);
        }
    }

    @Override
    public LocalTime getTime(String name) {
        return getTime(resolveIndex(name));
    }

    @Override
    public Instant getTimestamp(int fieldIndex) {
        if (isNull(fieldIndex)) {
            return null;
        }
        ColumnSchema col = leaf(fieldIndex, "a timestamp");
        try {
            TimestampAccessorKind.require(col.name(), col.type(), col.logicalType(), true);
            return LeafDecoder.timestampAt(valuesOf(fieldIndex), rowIndex, col.type(), col.logicalType());
        }
        catch (RuntimeException e) {
            throw ExceptionContext.addFileContext(currentFileName, e);
        }
    }

    @Override
    public Instant getTimestamp(String name) {
        return getTimestamp(resolveIndex(name));
    }

    @Override
    public LocalDateTime getLocalTimestamp(int fieldIndex) {
        if (isNull(fieldIndex)) {
            return null;
        }
        ColumnSchema col = leaf(fieldIndex, "a local timestamp");
        try {
            TimestampAccessorKind.require(col.name(), col.type(), col.logicalType(), false);
            return LeafDecoder.localTimestampAt(
                    valuesOf(fieldIndex), rowIndex, col.type(), col.logicalType());
        }
        catch (RuntimeException e) {
            throw ExceptionContext.addFileContext(currentFileName, e);
        }
    }

    @Override
    public LocalDateTime getLocalTimestamp(String name) {
        return getLocalTimestamp(resolveIndex(name));
    }

    @Override
    public BigDecimal getDecimal(int fieldIndex) {
        if (isNull(fieldIndex)) {
            return null;
        }
        ColumnSchema col = leaf(fieldIndex, "a decimal");
        try {
            return LeafDecoder.decimalAt(valuesOf(fieldIndex), rowIndex, col.type(), col.logicalType());
        }
        catch (RuntimeException e) {
            throw ExceptionContext.addFileContext(currentFileName, e);
        }
    }

    @Override
    public BigDecimal getDecimal(String name) {
        return getDecimal(resolveIndex(name));
    }

    @Override
    public UUID getUuid(int fieldIndex) {
        if (isNull(fieldIndex)) {
            return null;
        }
        ColumnSchema col = leaf(fieldIndex, "a UUID");
        LogicalAccessorKind.requireUuid(currentFileName, col.name(), col.type(), col.logicalType());
        try {
            return binaryValues[fieldIndex].uuidAt(rowIndex);
        }
        catch (RuntimeException e) {
            throw ExceptionContext.addFileContext(currentFileName, e);
        }
    }

    @Override
    public UUID getUuid(String name) {
        return getUuid(resolveIndex(name));
    }

    @Override
    public String currentFileName() {
        return currentFileName;
    }

    @Override
    public PqInterval getInterval(int fieldIndex) {
        if (isNull(fieldIndex)) {
            return null;
        }
        ColumnSchema col = leaf(fieldIndex, "an interval");
        LogicalAccessorKind.requireInterval(currentFileName, col.name(), col.type(), col.logicalType());
        try {
            return binaryValues[fieldIndex].intervalAt(rowIndex);
        }
        catch (RuntimeException e) {
            throw ExceptionContext.addFileContext(currentFileName, e);
        }
    }

    @Override
    public PqInterval getInterval(String name) {
        return getInterval(resolveIndex(name));
    }

    // ==================== Generic Value ====================

    @Override
    public Object getValue(int fieldIndex) {
        if (isNull(fieldIndex)) {
            return null;
        }
        return switch (kinds[fieldIndex]) {
            // Dictionary-encoded UTF8/ENUM/JSON: return the interned String (one per chunk).
            case STRING -> binaryValues[fieldIndex].stringAt(rowIndex);
            case INT96_TIMESTAMP -> binaryValues[fieldIndex].int96InstantAt(rowIndex);
            case RAW -> rawValueUnchecked(fieldIndex);
            case CONVERT -> convertedValue(fieldIndex);
            case GROUP -> structAt(fieldIndex);
        };
    }

    /// The decoded value of an annotated leaf. A stored value its annotation does not admit
    /// fails naming the file and the column it was read from.
    private Object convertedValue(int fieldIndex) {
        try {
            return binaryValues[fieldIndex] != null
                    ? LeafDecoder.convertAt(binaryValues[fieldIndex], rowIndex, physicalTypes[fieldIndex],
                            columnSchemas[fieldIndex].logicalType())
                    : LeafDecoder.decode(rawValueUnchecked(fieldIndex), LeafKind.CONVERT,
                            physicalTypes[fieldIndex], columnSchemas[fieldIndex].logicalType());
        }
        catch (RuntimeException e) {
            throw ExceptionContext.addReadContext(currentFileName, ExceptionContext.UNKNOWN_ROW_GROUP,
                    columnSchemas[fieldIndex].fieldPath().toString(), e);
        }
    }

    @Override
    public Object getValue(String name) {
        return getValue(resolveIndex(name));
    }

    @Override
    public Object getRawValue(int fieldIndex) {
        if (isNull(fieldIndex)) {
            return null;
        }
        return kinds[fieldIndex] == LeafKind.GROUP ? structAt(fieldIndex) : rawValueUnchecked(fieldIndex);
    }

    /// Reads the raw column value at the current row, assuming the caller has
    /// already established the value is present (`!isNull(fieldIndex)`); the
    /// returned value is never `null`.
    private Object rawValueUnchecked(int fieldIndex) {
        return switch (physicalTypes[fieldIndex]) {
            case INT32 -> intValues[fieldIndex][rowIndex];
            case INT64 -> longValues[fieldIndex][rowIndex];
            case FLOAT -> floatValues[fieldIndex][rowIndex];
            case DOUBLE -> doubleValues[fieldIndex][rowIndex];
            case BOOLEAN -> booleanValues[fieldIndex][rowIndex];
            case BYTE_ARRAY, FIXED_LEN_BYTE_ARRAY, INT96 -> binaryValues[fieldIndex].byteArrayAt(rowIndex);
        };
    }

    @Override
    public Object getRawValue(String name) {
        return getRawValue(resolveIndex(name));
    }

    // ==================== Nested ====================

    @Override
    public PqStruct getStruct(String name) {
        return getStruct(resolveIndex(name));
    }

    @Override
    public PqStruct getStruct(int fieldIndex) {
        if (kinds[checkedField(fieldIndex)] != LeafKind.GROUP) {
            throw notA(fieldIndex, "struct");
        }
        return isNull(fieldIndex) ? null : structAt(fieldIndex);
    }

    /// The flyweight over the struct field at `fieldIndex` in the current row, which the
    /// caller has established is present.
    private PqStruct structAt(int fieldIndex) {
        return structs.at(fieldIndex, rowIndex);
    }

    // No column of a flat read repeats, and a variant or a file is read on the nested path,
    // so every field is a primitive or a struct and none of these accessors applies.

    @Override public PqList getList(String name) { throw notA(resolveIndex(name), "list"); }
    @Override public PqList getList(int i) { throw notA(checkedField(i), "list"); }
    @Override public PqMap getMap(String name) { throw notA(resolveIndex(name), "map"); }
    @Override public PqMap getMap(int i) { throw notA(checkedField(i), "map"); }
    @Override public PqVariant getVariant(String name) { throw notA(resolveIndex(name), "variant"); }
    @Override public PqVariant getVariant(int i) { throw notA(checkedField(i), "variant"); }
    @Override public PqFile getFile(String name) { throw notFile(resolveIndex(name)); }
    @Override public PqFile getFile(int i) { throw notFile(checkedField(i)); }

    /// The failure of an accessor for a kind of field that `fieldIndex` is not, which fails as
    /// the accessor of another primitive type does.
    private IllegalArgumentException notA(int fieldIndex, String kind) {
        return new IllegalArgumentException(prefix() + "Field '" + fieldNames[fieldIndex] + "' is not a " + kind);
    }

    private IllegalArgumentException notFile(int fieldIndex) {
        return new IllegalArgumentException(prefix() + "Field '" + fieldNames[fieldIndex]
                + "' is not annotated as FILE");
    }

    /// The leaf column of the primitive field at `fieldIndex`, for an accessor about to decode
    /// its value as `wanted`.
    ///
    /// @throws IllegalArgumentException if the field is a struct
    private ColumnSchema leaf(int fieldIndex, String wanted) {
        ColumnSchema col = columnSchemas[fieldIndex];
        if (col == null) {
            throw structMismatch(fieldIndex, wanted);
        }
        return col;
    }

    /// The failure of an accessor that reads a primitive, called on the struct field at
    /// `fieldIndex`.
    private IllegalArgumentException structMismatch(int fieldIndex, String wanted) {
        return new IllegalArgumentException(prefix() + "Field '" + fieldNames[fieldIndex]
                + "' is a struct, which cannot be read as " + wanted + "; read it with getStruct");
    }

    // ==================== Metadata ====================

    @Override
    public int getFieldCount() {
        return fieldNames.length;
    }

    @Override
    public String getFieldName(int index) {
        return fieldNames[checkedField(index)];
    }

    /// Returns `index` once it is known to address a field of the projection.
    ///
    /// @throws IndexOutOfBoundsException if it does not
    private int checkedField(int index) {
        if (index < 0 || index >= fieldNames.length) {
            throw new IndexOutOfBoundsException(prefix() + "Field index " + index
                    + " is out of bounds for a projection of " + fieldNames.length + " fields");
        }
        return index;
    }

    // ==================== Batch Loading ====================

    private boolean loadNextBatch() throws IOException {
        plainLimit = 0;
        if (exhausted) {
            return false;
        }
        // A schema with no columns has no batch to take a record count from: the poll below
        // reads one from column 0, and there is no column 0, so it would fall through and
        // report a batch that does not exist — leaving `hasNext()` permanently true over a
        // `batchSize` of zero. Arrow writes such a file, so it reaches this reader; there is
        // nothing in it to yield, which makes the relation empty rather than endless.
        if (columnCount == 0) {
            return false;
        }
        recyclePreviousBatches();
        int payloadColumnCount = fieldOfColumn.length;
        if (!pollColumns(0, payloadColumnCount)) {
            return false;
        }
        currentFileName = previousBatches[0].fileName;
        if (structs != null) {
            structs.load(previousBatches, batchSize, currentFileName, flatValidity);
        }
        // Uniform across columns: the flag comes from the work item, and the batch plan
        // closes a batch on its transitions, so no batch mixes the two.
        currentRowsAlwaysMatch = previousBatches[0].filterAlwaysMatches;
        // A batch statistics decided, with no cap to count matches against, needs
        // nothing evaluated and nothing counted per row: hand it to the plain cursor
        // and tally it whole.
        boolean proven = currentRowsAlwaysMatch && maxMatchedRows == UNLIMITED;
        activeMatcher = proven ? null : recordMatcher;
        activeMerger = proven ? null : matchMerger;
        // A filter-only column is not read in a row group statistics proved, so its
        // exchange holds batches for the evaluated steps alone.
        if (!currentRowsAlwaysMatch && !pollColumns(payloadColumnCount, columnCount)) {
            return false;
        }
        if (predicateView != null && !currentRowsAlwaysMatch) {
            predicateView.refresh(previousBatches, null, currentFileName);
        }
        rowIndex = -1;
        plainLimit = activeMerger == null && activeMatcher == null ? batchSize : 0;
        // pendingRowIndex is already -1 here: hasNext() only calls loadNextBatch after
        // nextSetBit returns -1, which happens only when pendingRowIndex < 0; next() clears
        // it before any further hasNext(); initialize() runs with the field's default -1.
        if (activeMerger != null) {
            // A proven batch has no filter-only batch to merge, and every row matches.
            combinedWords = currentRowsAlwaysMatch
                    ? ALL_MATCHING
                    : matchMerger.merge(previousBatches, batchSize);
        }
        if (tally != null) {
            // Ahead of any record of this batch being counted, so the counts land
            // on the file the batch came from. Batches never straddle files.
            tally.switchFile(currentFileName);
            if (activeMerger != null) {
                // The whole batch was decided as its cells completed — count it here
                // rather than as rows are yielded, so an early exit does not leave
                // the batch reported as all-skipped.
                tally.recordBatch(batchSize, countMatches(combinedWords, batchSize));
            }
            else if (activeMatcher == null) {
                // Statistics decided this batch and there is no cap, so no row of it is
                // evaluated or counted individually: count it whole, for the same reason.
                // A read with a tally always has a filter, on one side or the other, so
                // both null here means the proof, never the absence of a filter.
                tally.recordBatch(batchSize, batchSize);
            }
        }
        return true;
    }

    /// Hands every batch of the previous step back to its exchange. A filter-only column's
    /// slot is empty after a step statistics proved, which did not take a batch of it.
    private void recyclePreviousBatches() {
        if (structs != null) {
            structs.detach(previousBatches);
        }
        for (int i = 0; i < columnCount; i++) {
            if (previousBatches[i] != null) {
                exchanges[i].recycle(previousBatches[i]);
                previousBatches[i] = null;
            }
        }
    }

    /// Takes the next batch of each column in `[from, to)` into [#previousBatches], and
    /// the payload columns' arrays into the accessor state.
    ///
    /// @return `false` at the end of the stream, or when interrupted
    /// @throws IllegalStateException if a column other than the first has no batch, or a
    ///         batch of another size than the first column's
    private boolean pollColumns(int from, int to) throws IOException {
        for (int i = from; i < to; i++) {
            FlatBatch batch;
            try {
                batch = exchanges[i].poll();
            }
            catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return false;
            }
            if (batch == null || batch.recordCount == 0) {
                // Check for pipeline errors before returning exhausted —
                // the pipeline may have errored after publishing partial results.
                for (int j = 0; j < columnCount; j++) {
                    exchanges[j].checkError();
                }
                // If earlier columns returned data but this one is empty,
                // the file is corrupt (column count mismatch).
                if (i > 0) {
                    throw new IllegalStateException(prefix()
                            + "Column count mismatch: column " + i + " produced no data"
                            + " while earlier columns had " + batchSize + " records");
                }
                exhausted = true;
                return false;
            }
            if (i == 0) {
                batchSize = batch.recordCount;
            }
            else if (batch.recordCount != batchSize) {
                throw new IllegalStateException(prefix()
                        + "Batch size mismatch: column " + i + " has " + batch.recordCount
                        + " records while column 0 has " + batchSize);
            }
            // The payload columns lead the decoded ones and are all the accessors reach: a
            // top-level primitive at the position the projection requested it in, a leaf below
            // a struct through the struct's flyweight.
            if (i < fieldOfColumn.length) {
                int field = fieldOfColumn[i];
                if (field >= 0) {
                    installValues(field, batch.values);
                    flatValidity[field] = batch.validity != null ? batch.validity : ALL_PRESENT;
                }
            }
            previousBatches[i] = batch;
        }
        return true;
    }

    /// Counts the set bits of `words` below `limit`. The words past `limit` hold
    /// stale bits from an earlier, longer batch (see [BatchMatchMerger#merge]), so the
    /// partial tail word is masked rather than counted whole.
    private static int countMatches(long[] words, int limit) {
        int fullWords = limit >>> 6;
        int count = 0;
        for (int i = 0; i < fullWords; i++) {
            count += Long.bitCount(words[i]);
        }
        int tailBits = limit & 63;
        if (tailBits != 0) {
            count += Long.bitCount(words[fullWords] & (~0L >>> (64 - tailBits)));
        }
        return count;
    }

    // ==================== Close ====================

    @Override
    public void close() throws IOException {
        if (!closeClaim.claim()) {
            return;
        }
        // The read is released even when closing the tally fails: this reader will not
        // run its close body again, so skipping the release would leave the work list
        // reachable for the parent reader's whole lifetime. A failure to release is
        // suppressed beneath the original.
        // Not try-with-resources: with the heap exhausted, both closes can throw the one
        // preallocated OutOfMemoryError, which that would suppress beneath itself.
        Throwable failure = null;
        try {
            try {
                if (tally != null) {
                    tally.close();
                }
                // Stops the read's columns and waits for its jobs before their holders are recycled
                engine.close();
                for (int i = 0; i < columnCount; i++) {
                    if (previousBatches[i] != null) {
                        exchanges[i].recycle(previousBatches[i]);
                        previousBatches[i] = null;
                    }
                    exchanges[i].drainReady();
                }
            }
            catch (Throwable t) {
                failure = t;
            }
            try {
                engine.close();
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

    // ==================== Internal ====================

    private String prefix() {
        return ExceptionContext.filePrefix(currentFileName);
    }

    /// Points the typed slot of the field's type at `values`, leaving the others `null`.
    private void installValues(int fieldIndex, Object values) {
        intValues[fieldIndex] = values instanceof int[] ints ? ints : null;
        longValues[fieldIndex] = values instanceof long[] longs ? longs : null;
        floatValues[fieldIndex] = values instanceof float[] floats ? floats : null;
        doubleValues[fieldIndex] = values instanceof double[] doubles ? doubles : null;
        booleanValues[fieldIndex] = values instanceof boolean[] booleans ? booleans : null;
        binaryValues[fieldIndex] = values instanceof BinaryBatchValues binary ? binary : null;
    }

    /// The primitive field's batch values, from the typed slot of its physical type, for the
    /// decodes in [LeafDecoder] that take the array of whichever type the column holds.
    private Object valuesOf(int fieldIndex) {
        return switch (physicalTypes[fieldIndex]) {
            case INT32 -> intValues[fieldIndex];
            case INT64 -> longValues[fieldIndex];
            case FLOAT -> floatValues[fieldIndex];
            case DOUBLE -> doubleValues[fieldIndex];
            case BOOLEAN -> booleanValues[fieldIndex];
            case BYTE_ARRAY, FIXED_LEN_BYTE_ARRAY, INT96 -> binaryValues[fieldIndex];
        };
    }

    /// The failure of a primitive accessor for a type the field at `fieldIndex` does not hold,
    /// worded as [LogicalAccessorKind] words its rejections, and naming the accessor that reads
    /// the field. Before the first batch every typed slot of a primitive is `null`, so a call made
    /// then is reported as one made with no current row instead.
    private RuntimeException typeMismatch(int fieldIndex, String wanted) {
        ColumnSchema col = columnSchemas[fieldIndex];
        if (col == null) {
            return structMismatch(fieldIndex, wanted);
        }
        if (flatValidity[fieldIndex] == null) {
            return new IllegalStateException(prefix() + "No current row; call next() before reading column '"
                    + col.name() + "'");
        }
        return new IllegalArgumentException(prefix() + "Column '" + col.name() + "' is " + col.type()
                + (col.logicalType() == null ? "" : " annotated " + col.logicalType())
                + ", which cannot be read as " + wanted + "; read it with " + fittingAccessor(fieldIndex));
    }

    /// The accessor that reads the primitive field at `fieldIndex` as what it holds: the one its
    /// annotation names, else the one its physical type names.
    private String fittingAccessor(int fieldIndex) {
        ColumnSchema col = columnSchemas[fieldIndex];
        LogicalType logicalType = col.logicalType();
        String annotated = logicalType == null ? null : AnnotationKind.of(logicalType).accessor(logicalType);
        if (annotated != null) {
            return annotated;
        }
        return switch (col.type()) {
            case BOOLEAN -> "getBoolean";
            case INT32 -> "getInt";
            case INT64 -> "getLong";
            case INT96 -> "getTimestamp";
            case FLOAT -> "getFloat";
            case DOUBLE -> "getDouble";
            case BYTE_ARRAY, FIXED_LEN_BYTE_ARRAY -> "getBinary";
        };
    }

    private int resolveIndex(String name) {
        int index = nameToIndex.get(name);
        if (index < 0) {
            throw new IllegalArgumentException(prefix() + (index == InternedNameMap.AMBIGUOUS
                    ? StringToIntMap.ambiguousFieldMessage(name)
                    : "Field '" + name + "' not in projection"));
        }
        return index;
    }

    private void throwNull(int fieldIndex) {
        String name = getFieldName(fieldIndex);
        throw new NullPointerException(prefix() + "Column '" + name + "' is null at row " + rowIndex);
    }

}
