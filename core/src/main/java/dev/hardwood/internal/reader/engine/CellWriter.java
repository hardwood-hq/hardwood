/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.engine;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.function.Supplier;

import dev.hardwood.internal.DecodeBuffers;
import dev.hardwood.internal.ExceptionContext;
import dev.hardwood.internal.compression.DecompressorFactory;
import dev.hardwood.internal.predicate.matcher.ColumnBatchMatcher;
import dev.hardwood.internal.reader.batch.BatchHolders;
import dev.hardwood.internal.reader.batch.BinaryBatchValues;
import dev.hardwood.internal.reader.batch.BitmapWords;
import dev.hardwood.internal.reader.batch.Dictionary;
import dev.hardwood.internal.reader.batch.FlatColumnBatch;
import dev.hardwood.internal.reader.decode.BinaryPageValues;
import dev.hardwood.internal.reader.decode.DataPage;
import dev.hardwood.internal.reader.decode.KeptRuns;
import dev.hardwood.internal.reader.decode.NumericPageValues;
import dev.hardwood.internal.reader.decode.PageDecoder;
import dev.hardwood.internal.reader.memory.WorkingSet;
import dev.hardwood.internal.reader.pipeline.BatchCell;
import dev.hardwood.internal.reader.pipeline.BinaryFill;
import dev.hardwood.internal.reader.pipeline.ColumnPlacer;
import dev.hardwood.internal.reader.pipeline.FlatCell;
import dev.hardwood.internal.reader.pipeline.FlatFill;
import dev.hardwood.internal.reader.pipeline.FlatSegment;
import dev.hardwood.internal.reader.pipeline.NestedCell;
import dev.hardwood.internal.reader.pipeline.NestedPageTask;
import dev.hardwood.internal.reader.pipeline.PageTask;
import dev.hardwood.internal.reader.pipeline.SegmentFillException;
import dev.hardwood.metadata.ColumnMetaData;
import dev.hardwood.metadata.Encoding;
import dev.hardwood.reader.ParquetReadException;

/// Writes each column's pages into the cells of a read's batch plan: places them, decodes and fills
/// them, and completes each cell into the column's batch it took from its holders. Pages are placed
/// through Hardwood's [ColumnPlacer], in page order: a column's chunks unit after unit, a chunk's pages as they are known
/// (planned, once their unit is batched, or found by a scan), each once it can be. A flat page can be placed at
/// once; its job then decodes it and fills its segments, and its cell completes at its last fill
/// or its seal, whichever comes last. A page decoded through levels can be placed once its job has
/// decoded it; a cell it is placed into is filled on a job once sealed.
///
/// At the read's end every column's last cell is sealed. At a failure, a column that has placed
/// every row before it stops ([#stopAt]). A chunk that fails, or of which a page is refused, does
/// not end: the column places nothing past it, and the read's failure ends the column.
/// Used under the read's lock, except [#decode] and [#nestedTask].
final class CellWriter {

    /// Scratch a column decoded through levels keeps for its next pages.
    private static final int SCRATCH_POOL = 4;

    /// The placement of one column chunk: its pages not yet placed, in page order as they are
    /// known, the last one placed, and whether the chunk has ended, which one that fails never
    /// does. A placed page is let go of, so that it lives until its decode, not until its chunk's
    /// last page is placed. The chunk of a unit the column is not read in has no pages, and is
    /// passed to the column's placer in its place in unit order.
    static final class ChunkPlacement {
        private final Unit.Batched unit;
        private final boolean skipped;
        private final ArrayDeque<TrackedPage> pages = new ArrayDeque<>();
        private PageDecoder decoder;
        /// the ordinal of the page placed last, [ExceptionContext#UNKNOWN_PAGE] before the first
        private int lastPlaced = ExceptionContext.UNKNOWN_PAGE;
        private boolean ended;

        ChunkPlacement(Unit.Batched unit, boolean skipped) {
            this.unit = unit;
            this.skipped = skipped;
            this.ended = skipped;
        }

        Unit.Batched unit() {
            return unit;
        }

        /// The chunk's decoder, `null` until its first data page is added.
        PageDecoder decoder() {
            return decoder;
        }

        void decoder(PageDecoder decoder) {
            this.decoder = decoder;
        }

        /// `page` follows its pages.
        void add(TrackedPage page) {
            pages.add(page);
        }

        /// Takes its next page, where that is ready to be placed; `null` otherwise.
        TrackedPage nextReady() {
            if (!pages.isEmpty() && pages.peekFirst().ready()) {
                TrackedPage next = pages.pollFirst();
                lastPlaced = next.page().pageIndex();
                return next;
            }
            return null;
        }

        /// Every page of the chunk is added.
        void allAdded() {
            ended = true;
        }

        /// Whether the chunk has ended and every page of it is placed.
        boolean done() {
            return ended && pages.isEmpty();
        }
    }

    private final JobScheduler scheduler;
    private final BatchPublisher publisher;
    private final ReadFailure readFailure;
    private final ColumnContext columns;
    private final List<BatchHolders> holders;
    /// whether the holders know how many batches take one
    private boolean batchesExpected;
    private final boolean fixedListFastPathEnabled;
    private final DecompressorFactory decompressors;
    private final List<ColumnPlacer<? extends BatchCell<?>>> placers = new ArrayList<>();
    private final List<ArrayDeque<ChunkPlacement>> placements = new ArrayList<>();
    private final List<ArrayBlockingQueue<PageDecoder.LevelScratch>> scratch = new ArrayList<>();
    private final BinaryBatchValues.ViewDemand[] views;
    /// per flat column, its filter fragment, which writes the matches of each of its batches as it completes;
    /// `null` for none
    private final ColumnBatchMatcher[] filters;
    /// the placers below it have stopped, which a placer never undoes
    private int stoppedBelow;
    /// the columns below it have stopped or have no chunk left to place, which once every unit is
    /// batched stays so
    private int endScanned;

    CellWriter(JobScheduler scheduler, BatchPublisher publisher, ReadFailure readFailure, ColumnContext columns,
               List<BatchHolders> holders, boolean fixedListFastPathEnabled, int batchCapacity,
               DecompressorFactory decompressors, ColumnBatchMatcher[] filters) {
        this.scheduler = scheduler;
        this.filters = filters;
        this.publisher = publisher;
        this.readFailure = readFailure;
        this.columns = columns;
        this.holders = holders;
        this.fixedListFastPathEnabled = fixedListFastPathEnabled;
        this.decompressors = decompressors;
        int n = columns.count();
        this.views = new BinaryBatchValues.ViewDemand[n];
        for (int c = 0; c < n; c++) {
            placers.add(columns.repeated(c) ? new ColumnPlacer<>(new NestedSink(c), batchCapacity)
                    : new ColumnPlacer<>(new Sink(c), batchCapacity));
            placements.add(new ArrayDeque<>());
            scratch.add(new ArrayBlockingQueue<>(SCRATCH_POOL));
            views[c] = new BinaryBatchValues.ViewDemand();
        }
    }

    /// The column's chunk of `u`, behind the chunks of the units before it.
    ///
    /// @param skipped whether the column is not read in `u`: the chunk has no pages, and has ended
    ChunkPlacement placement(int column, Unit.Batched u, boolean skipped) {
        ChunkPlacement placement = new ChunkPlacement(u, skipped);
        placements.get(column).addLast(placement);
        return placement;
    }

    /// Adds `tracked`, a data page of `column`'s `chunk`, behind the chunk's pages; a flat page can be
    /// placed at once.
    void add(int column, ChunkPlacement placement, TrackedPage tracked) {
        ColumnMetaData meta = placement.unit().listing().chunks()[column].metaData();
        if (placement.decoder() == null) {
            placement.decoder(new PageDecoder(meta, columns.schema(column), decompressors,
                    fixedListFastPathEnabled, columns.workingSet(column)));
        }
        tracked.decoder(placement.decoder());
        if (!columns.repeated(column)) {
            Unit.Batched u = placement.unit();
            tracked.ready(new PageTask(tracked.page(), tracked.placeholder(), u.listing().rowGroup(), u.parts(),
                    tracked.decoder()));
        }
        placement.add(tracked);
    }

    /// Whether `column`'s placement has ended: it has placed its last row, or met a failure.
    boolean placementEnded(int column) {
        return placers.get(column).stopped();
    }

    /// Whether every column's placement has ended, of a read of at least one: the read takes no
    /// further page.
    boolean allPlacementEnded() {
        while (stoppedBelow < placers.size() && placementEnded(stoppedBelow)) {
            stoppedBelow++;
        }
        return !placers.isEmpty() && stoppedBelow == placers.size();
    }

    /// The task of a page decoded through levels whose bytes are `page` (`null` for a null
    /// placeholder), on a job.
    NestedPageTask nestedTask(TrackedPage tracked, DataPage page) {
        PageDecoder.LevelScratch levels = scratch.get(tracked.column()).poll();
        Unit.Batched u = tracked.unit();
        WorkingSet.Column workingSet = columns.workingSet(tracked.column());
        long keptBytes = page == null
                ? workingSet.keptPage(tracked.placeholder(), 0, Encoding.PLAIN)
                : workingSet.keptPage(page.numValues(), page.header().uncompressedPageSize(), page.encoding());
        return new NestedPageTask(tracked.page(), tracked.placeholder(), u.listing().rowGroup(), u.parts(),
                tracked.decoder(), levels != null ? levels : new PageDecoder.LevelScratch(), keptBytes);
    }

    /// Places the column's pages that can be, in order, moving on to its next chunk once one has
    /// ended and is placed; returns the pages it took.
    List<TrackedPage> place(int column) {
        List<TrackedPage> placed = new ArrayList<>();
        ArrayDeque<ChunkPlacement> q = placements.get(column);
        while (!q.isEmpty()) {
            ChunkPlacement placement = q.peekFirst();
            for (TrackedPage tracked = placement.nextReady(); tracked != null; tracked = placement.nextReady()) {
                if (!placementEnded(column)) {
                    place(column, tracked);
                }
                placed.add(tracked);
            }
            if (!placement.done()) {
                break;
            }
            if (!placementEnded(column)) {
                endChunk(column, placement);
            }
            q.pollFirst();
        }
        return placed;
    }

    private void place(int column, TrackedPage tracked) {
        PageTask task = tracked.task();
        try {
            if (task instanceof NestedPageTask n) {
                placers.get(column).place(n, n.decoded());
            }
            else {
                placers.get(column).place(task);
            }
        }
        catch (RuntimeException e) {
            // at the open cell, which is abandoned: the segments placed before it still fill theirs
            BatchCell<?> open = placers.get(column).abandonOpenCell();
            readFailure.failAt(open != null ? publisher.of(column, open).sequence()
                    : Math.max(tracked.sequence(), placers.get(column).nextSequence()), column,
                    columns.withContext(column, e, task));
        }
        if (task instanceof NestedPageTask n && n.allSegmentsFilled()) {
            n.releaseScratch(scratch.get(column));
        }
    }

    /// Ends `column`'s chunk `chunk`, every page of which is placed, in the column's placer, or
    /// passes it there where the column is not read in its unit. A column holding fewer rows than
    /// the plan takes from the unit fails at the first row it lacks.
    private void endChunk(int column, ChunkPlacement chunk) {
        ColumnPlacer<? extends BatchCell<?>> placer = placers.get(column);
        Unit.Batched u = chunk.unit();
        if (chunk.skipped) {
            placer.pass(u.parts());
            return;
        }
        try {
            placer.endChunk(u.parts());
        }
        catch (ParquetReadException e) {
            placer.stop();
            readFailure.failAt(placer.nextSequence(), column, columns.withContext(column, e,
                    u.listing().file().name(), u.listing().rowGroup(), chunk.lastPlaced));
        }
    }

    /// Tells each column's holders how many batches take one. Called once every unit is batched, and
    /// again after that to no effect.
    void expectBatches() {
        if (batchesExpected) {
            return;
        }
        batchesExpected = true;
        for (int c = 0; c < columns.count(); c++) {
            holders.get(c).expect(publisher.batches(c));
        }
    }

    /// Ends every column's placement at the read's end, once each has placed every page it was
    /// given, in column order. Called once every unit is batched; each column is looked at once
    /// until every one has placed its pages.
    void end() {
        if (allPlacementEnded()) {
            return;
        }
        for (; endScanned < columns.count(); endScanned++) {
            if (!placementEnded(endScanned) && !placements.get(endScanned).isEmpty()) {
                return;
            }
        }
        for (int c = 0; c < columns.count(); c++) {
            placers.get(c).end();
        }
    }

    /// Stops every column that has placed every record up to the read's failure at sequence number
    /// `failedAt`, and none past it: the batch that ends there, as one open across two units does at
    /// a failure between them, is sealed to be published. `batchedToIt` is whether every unit before
    /// the failure is batched.
    void stopAt(long failedAt, boolean batchedToIt) {
        for (int c = 0; c < columns.count(); c++) {
            long next = placers.get(c).nextSequence();
            // a column below the failure with no page left before it stops there too: it has placed a
            // row group whose filter drops its last rows
            if (!placementEnded(c)
                    && (next == failedAt || next < failedAt && batchedToIt && nothingBefore(c, failedAt))) {
                placers.get(c).stop();
            }
        }
    }

    /// Whether `column` has no page left to place before the failure's sequence number `failedAt`:
    /// none given, or only those of units at or past it, whose pages no job past the failure
    /// decodes.
    private boolean nothingBefore(int column, long failedAt) {
        ChunkPlacement next = placements.get(column).peekFirst();
        return next == null
                || next.lastPlaced == ExceptionContext.UNKNOWN_PAGE && next.unit().listing().base() >= failedAt;
    }

    /// Decodes a placed flat page, `page` where it is read from its bytes, and fills its segments,
    /// on a job; returns the cells whose last fill it was, completed.
    List<FlatCell> decode(int column, PageTask task, Supplier<DataPage> page, Dictionary dictionary,
                          DecodeBuffers buffers) throws Exception {
        PageDecoder.LevelScratch levels = FlatFill.scratch(buffers);
        try {
            boolean binary = columns.form(column).isBinary();
            PageDecoder.DecodedPage decoded = task.decode(page, dictionary, levels, buffers, false);
            NumericPageValues fixed = decoded.numeric();
            BinaryPageValues bytes = decoded.binary();
            KeptRuns runs = decoded.runs();
            int maxDefinitionLevel = columns.schema(column).maxDefinitionLevel();
            List<FlatCell> completed = new ArrayList<>(1);
            for (FlatSegment segment : task.segments()) {
                FlatCell cell = segment.cell();
                FlatColumnBatch batch = cell.allocate(holders.get(column), columns.form(column));
                if (binary) {
                    BinaryFill.fill(segment, runs, bytes, (BinaryBatchValues) batch.values, maxDefinitionLevel);
                }
                else {
                    FlatFill.fill(segment, runs, fixed, batch.values, maxDefinitionLevel,
                            columns.form(column), buffers);
                }
                FlatFill.copyDefinitionLevels(segment, runs, binary ? bytes.definitionLevels() : fixed.definitionLevels(),
                        batch.definitionLevels, maxDefinitionLevel);
                if (cell.pending().decrementAndGet() == 0) {
                    complete(column, cell);
                    completed.add(cell);
                }
            }
            return completed;
        }
        catch (RuntimeException e) {
            throw columns.withContext(column, e, task);
        }
        finally {
            levels.trim();
        }
    }

    /// Writes the matches of the column's batch for the column's filter fragment `filter`: all ones when
    /// statistics proved every record matches, else the matcher's verdict, while the values are in
    /// this job's cache. Cells complete on several jobs at once, each calling `filter` without a
    /// lock: a matcher keeps no state between calls but in the batch and the dictionary.
    private static void testFilter(ColumnBatchMatcher filter, FlatColumnBatch batch, int records) {
        if (batch.filterAlwaysMatches) {
            BitmapWords.fillAllOnes(batch.matches, records);
            return;
        }
        filter.test(batch, batch.matches);
    }

    /// Completes the column's batch of a flat cell once its last fill and its seal are both done.
    private void complete(int column, FlatCell cell) {
        FlatColumnBatch batch = cell.allocate(holders.get(column), columns.form(column));
        int records = cell.records();
        batch.recordCount = records;
        FlatFill.backfillValidity(cell);
        long[] validity = cell.validity();
        int words = (records + 63) >>> 6;
        batch.validity = validity == null || validity.length == words ? validity : Arrays.copyOf(validity, words);
        batch.fileName = cell.fileName();
        batch.filterAlwaysMatches = cell.alwaysMatches();
        if (batch.layerThresholds != null) {
            batch.markLayers(records);
        }
        ColumnBatchMatcher filter = filters != null && column < filters.length ? filters[column] : null;
        if (batch.values instanceof BinaryBatchValues values) {
            BinaryFill.finish(cell, values, views[column]);
        }
        if (filter != null) {
            testFilter(filter, batch, records);
        }
    }

    /// Fills a sealed cell of a column decoded through levels, on a job at its batch's sequence
    /// number.
    private void fill(int column, NestedCell cell) {
        long sequence = publisher.of(column, cell).sequence();
        scheduler.add(new JobScheduler.Job<Void>(sequence, 0, JobScheduler.Kind.CPU, null, buffers -> {
            cell.fill(holders.get(column), columns.schema(column), columns.form(column),
                    columns.layers(column),
                    views[column], buffers, scratch.get(column));
            return null;
        }, filled -> publisher.completed(column, cell), t -> {
            PageTask page = t instanceof SegmentFillException s ? s.page() : cell.lastPage();
            Throwable failure = t instanceof SegmentFillException s ? s.failure() : t;
            readFailure.failAt(sequence, column, page != null && failure instanceof Exception e ? columns.withContext(column, e, page) : failure);
        }));
    }

    /// What the placer's decisions do to one flat column; under the read's lock.
    private final class Sink implements ColumnPlacer.Sink<FlatCell> {

        private final int column;

        Sink(int column) {
            this.column = column;
        }

        @Override
        public FlatCell open(String fileName, boolean alwaysMatches, int capacity, long firstRow) {
            FlatCell cell = new FlatCell(fileName, alwaysMatches, capacity, firstRow);
            publisher.open(column, cell);
            return cell;
        }

        @Override
        public void add(FlatCell cell, PageTask page, int recordStart, int recordEnd, int valueStart, int valueEnd) {
            page.segments().add(cell.add(recordStart, recordEnd));
        }

        @Override
        public void sealed(FlatCell cell) {
            if (cell.pending().decrementAndGet() == 0) {
                complete(column, cell);
                publisher.completed(column, cell);
            }
        }

    }

    /// What the placer's decisions do to one column decoded through levels; under the read's lock.
    private final class NestedSink implements ColumnPlacer.Sink<NestedCell> {

        private final int column;

        NestedSink(int column) {
            this.column = column;
        }

        @Override
        public NestedCell open(String fileName, boolean alwaysMatches, int capacity, long firstRow) {
            NestedCell cell = new NestedCell(fileName, alwaysMatches, firstRow);
            publisher.open(column, cell);
            return cell;
        }

        @Override
        public void add(NestedCell cell, PageTask page, int recordStart, int recordEnd, int valueStart,
                        int valueEnd) {
            WorkingSet.Column workingSet = columns.workingSet(column);
            NestedPageTask nested = (NestedPageTask) page;
            cell.add(nested, recordStart, recordEnd, valueStart, valueEnd, nested.keptBytes());
            // before the cell's fill allocates its batch: the column keeps every page it has values of
            workingSet.openBatch(cell.keptBytes(), cell.pages());
        }

        @Override
        public void sealed(NestedCell cell) {
            fill(column, cell);
        }

    }
}
