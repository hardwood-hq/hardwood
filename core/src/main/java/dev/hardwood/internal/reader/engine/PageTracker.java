/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.engine;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.List;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;

import dev.hardwood.internal.DecodeBuffers;
import dev.hardwood.internal.ExceptionContext;
import dev.hardwood.internal.HardwoodContextImpl;
import dev.hardwood.internal.reader.batch.BatchValueForm;
import dev.hardwood.internal.reader.batch.Dictionary;
import dev.hardwood.internal.reader.decode.DataPage;
import dev.hardwood.internal.reader.decode.DictionaryParser;
import dev.hardwood.internal.reader.decode.PageFormatProbe;
import dev.hardwood.internal.reader.decode.PageHold;
import dev.hardwood.internal.reader.fetch.FileRange;
import dev.hardwood.internal.reader.memory.InternalProperty;
import dev.hardwood.internal.reader.memory.ReadAheadBuffer;
import dev.hardwood.internal.reader.memory.WorkingSet;
import dev.hardwood.internal.reader.pipeline.FlatCell;
import dev.hardwood.internal.reader.pipeline.NestedPageTask;
import dev.hardwood.internal.reader.plan.DictionaryPlan;
import dev.hardwood.internal.reader.plan.NeededPage;
import dev.hardwood.jfr.RowGroupScannedEvent;
import dev.hardwood.metadata.Encoding;
import dev.hardwood.metadata.PageType;
import dev.hardwood.reader.ParquetReadException;
import dev.hardwood.schema.ColumnSchema;

/// Tracks each page of a batched unit until it can decode, and starts its decode then: once
/// every range holding its bytes has arrived, a data page of a chunk with a dictionary once the
/// dictionary's values have, and a flat page once it is placed. A decode job parses its page's
/// header and sizes its charge from it ([#decodeJob]). Takes a unit's ranges and planned
/// pages, and takes the pages a scan finds. A chunk's dictionary page decodes into its
/// [ChunkDictionary], which the chunk's data pages wait for as for their ranges; a flat page starts
/// waiting once it is placed. A page waits for the first of these it lacks and, woken, looks
/// again. A range or dictionary that fails fails the read at each page waiting for it, which is
/// then done with its ranges, and the lowest row wins. Used under the read's lock, except the
/// jobs' work.
final class PageTracker {

    /// The bytes of values the decodes of a column's consecutive small pages are collected up to, into one job;
    /// `0` gives each page a job of its own. Overrides [CellWriter#STEP_BYTES].
    static final String STEP_MIN_BYTES_PROPERTY = "hardwood.internal.decodeStepMinBytes";

    private final JobScheduler scheduler;
    private final RangeFetcher fetcher;
    private final BatchPublisher publisher;
    private final ReadFailure readFailure;
    private final CellWriter cells;
    private final ColumnContext columns;
    private final HardwoodContextImpl context;
    /// the rows of a unit whose planned pages are tracked at once: a batch byte budget's
    private final long sliceRows;
    private final long stepMinBytes;
    /// per column, its flat pages ready to decode and not yet in a job, `null` for none
    private final Run[] runs;
    /// the columns with a run
    private final BitSet openRuns = new BitSet();

    PageTracker(JobScheduler scheduler, RangeFetcher fetcher, BatchPublisher publisher, ReadFailure readFailure,
                CellWriter cells, ColumnContext columns, HardwoodContextImpl context, long sliceRows) {
        this.scheduler = scheduler;
        this.fetcher = fetcher;
        this.publisher = publisher;
        this.readFailure = readFailure;
        this.cells = cells;
        this.columns = columns;
        this.context = context;
        this.sliceRows = Math.max(1, sliceRows);
        this.stepMinBytes = InternalProperty.longValue(STEP_MIN_BYTES_PROPERTY, CellWriter.STEP_BYTES, 0,
                "a non-negative byte count");
        this.runs = new Run[columns.count()];
    }

    /// What the scans of a batched unit's chunks without an OffsetIndex read: its ranges and
    /// each column's chunk of the placement.
    record ScanInput(List<RangeFetch> ranges, CellWriter.ChunkPlacement[] placements) {
    }

    /// Starts tracking the pages of `u`, once it is batched: fetches each of its ranges that a
    /// planned page or a scan reads, decodes its dictionary pages, and tracks its planned pages a
    /// slice of rows at a time as the look-ahead reaches them ([#trackSlice]); returns the ranges
    /// and the placement's chunks, for the scans of its chunks without an OffsetIndex. A range is
    /// ordered at the sequence number of the first row its planned pages serve, or, read by a
    /// scan, at the row as far into the chunk as it lies; one that neither reads, such as one only
    /// refused pages lie in, is not fetched. Each planned page in a range is one of its readers
    /// from here, before the page is tracked. No page or scan of `u` is done with a range before
    /// every scan holds its own: its planned pages are tracked, and its scans walk, on jobs that run
    /// later, and the scans take their ranges together ([HeaderScanner#scan]). A column in
    /// `skipped` is not read in `u`: its chunk has no pages.
    ScanInput track(Unit.Batched u, BitSet skipped) {
        List<RangeFetch> ranges = new ArrayList<>();
        int n = u.plan().pages().length;
        CellWriter.ChunkPlacement[] placements = new CellWriter.ChunkPlacement[n];
        for (FileRange range : u.plan().ranges()) {
            ranges.add(RangeFetch.of(u.listing().file(), range));
        }
        // the first row each range serves among the pages planned in it
        long[] sequences = new long[ranges.size()];
        Arrays.fill(sequences, Long.MAX_VALUE);
        // the column of that row's page, the lowest where two serve it
        int[] sequenceColumns = new int[ranges.size()];
        Slices slices = new Slices(u, ranges, placements, new ChunkDictionary[n], new int[n], new int[n]);
        long first = Long.MAX_VALUE;
        for (int c = 0; c < n; c++) {
            List<NeededPage> needed = u.plan().pages()[c];
            CellWriter.ChunkPlacement placement = cells.placement(c, u, skipped.get(c));
            placements[c] = placement;
            if (needed == null) {
                continue;
            }
            if (needed.isEmpty()) {
                placement.allAdded();
                continue;
            }
            long firstSequence = u.sequence(needed.getFirst().location().firstRowIndex());
            first = Math.min(first, firstSequence);
            DictionaryPlan plan = u.plan().dictionaries()[c];
            if (plan instanceof DictionaryPlan.Preloaded preloaded) {
                // decoded by the unit's dictionary pruning
                slices.dictionaries()[c] = ChunkDictionary.preloaded(preloaded.values());
            }
            else if (plan instanceof DictionaryPlan.Read read) {
                NeededPage page = read.page();
                long start = page.location().offset();
                int length = page.location().compressedPageSize();
                ChunkDictionary dictionary = new ChunkDictionary();
                TrackedPage dictionaryPage = new TrackedPage(u, c, firstSequence, page,
                        RangeFetch.overlapping(ranges, start, start + length), dictionary);
                if (refused(dictionaryPage)) {
                    // its data pages cannot decode without it, so none of the chunk is read
                    slices.ends()[c] = 0;
                    continue;
                }
                slices.dictionaries()[c] = dictionary;
                lowerSequences(ranges, sequences, sequenceColumns, c, firstSequence, start, length);
                addDictionaryPage(dictionaryPage);
            }
            reportPagesLocated(u.listing().file().name(), u.listing().rowGroup(), columns.schema(c), needed.size(),
                    RowGroupScannedEvent.STRATEGY_OFFSET_INDEX);
            slices.ends()[c] = needed.size();
            for (int i = 0; i < needed.size(); i++) {
                NeededPage page = needed.get(i);
                long sequence = u.sequence(page.location().firstRowIndex());
                // refused before it lowers its ranges' sequence numbers, so that a range only it or the
                // chunk's later pages read is past the failure and never fetched; neither
                // is tracked
                Exception tooLarge = tooLarge(u, c, page);
                if (tooLarge != null) {
                    readFailure.failAt(sequence, c, tooLarge);
                    slices.ends()[c] = i;
                    break;
                }
                lowerSequences(ranges, sequences, sequenceColumns, c, sequence, page.location().offset(),
                        page.location().compressedPageSize());
            }
        }
        for (int i = 0; i < ranges.size(); i++) {
            long sequence = sequence(u, ranges.get(i), sequences[i]);
            if (sequence != Long.MAX_VALUE) {
                fetcher.fetch(u.listing().file(), ranges.get(i), sequence);
            }
        }
        if (first != Long.MAX_VALUE) {
            for (int i = 0; i < ranges.size(); i++) {
                if (sequences[i] != Long.MAX_VALUE) {
                    failOnFailure(ranges.get(i), sequences[i], sequenceColumns[i]);
                }
            }
            addSlice(slices, first);
        }
        for (int c = 0; c < n; c++) {
            place(c);
        }
        return new ScanInput(ranges, placements);
    }

    /// A range that fails fails the read at the first row its planned pages serve, in that page's
    /// column, as that page would once tracked: the read meets the failure however far ahead of the
    /// slices tracked it lies.
    private void failOnFailure(RangeFetch r, long sequence, int column) {
        r.output().whenEnded(() -> {
            if (r.output().failure() != null) {
                readFailure.failAt(sequence, column, r.output().failure());
            }
        });
    }

    /// A unit's planned pages, tracked a slice at a time: per column, its dictionary, the next
    /// page not tracked, and the page tracking ends before, short of the column's pages where one
    /// is refused for its size ([#tooLarge]).
    private record Slices(Unit.Batched unit, List<RangeFetch> ranges, CellWriter.ChunkPlacement[] placements,
                          ChunkDictionary[] dictionaries, int[] next, int[] ends) {
    }

    /// Tracks the slice of `slices` starting at sequence number `sequence` once the look-ahead
    /// reaches it: a job held back as a decode is, whose work is nothing.
    private void addSlice(Slices slices, long sequence) {
        scheduler.add(new JobScheduler.Job<Void>(sequence, 0, JobScheduler.Kind.DECODE, null, buffers -> null,
                done -> trackSlice(slices, sequence), t -> readFailure.failAt(sequence, t)));
    }

    /// Tracks each column's planned pages starting below `sequence` plus a slice's rows, places
    /// them, and adds the slice starting at the first page left; a column with none left has every
    /// page added.
    private void trackSlice(Slices slices, long sequence) {
        Unit.Batched u = slices.unit();
        long end = sequence + sliceRows;
        long next = Long.MAX_VALUE;
        for (int c = 0; c < slices.next().length; c++) {
            List<NeededPage> needed = u.plan().pages()[c];
            if (needed == null || slices.next()[c] >= slices.ends()[c]) {
                continue;
            }
            int i = slices.next()[c];
            int last = slices.ends()[c];
            List<TrackedPage> slice = new ArrayList<>();
            for (; i < last && u.sequence(needed.get(i).location().firstRowIndex()) < end; i++) {
                NeededPage page = needed.get(i);
                slice.add(new TrackedPage(u, c, u.sequence(page.location().firstRowIndex()), page,
                        RangeFetch.overlapping(slices.ranges(), page.location().offset(),
                                page.location().offset() + page.location().compressedPageSize()),
                        slices.dictionaries()[c]));
            }
            for (TrackedPage tracked : slice) {
                add(slices.placements()[c], tracked);
            }
            slices.next()[c] = i;
            if (i == needed.size()) {
                slices.placements()[c].allAdded();
            }
            else if (i < last) {
                next = Math.min(next, u.sequence(needed.get(i).location().firstRowIndex()));
            }
            place(c);
        }
        if (next != Long.MAX_VALUE) {
            addSlice(slices, next);
        }
    }

    /// The sequence number of the row `r` serves first: its first page's, `pageSequence`, or for a
    /// chunk a scan reads, the row as far into the chunk as the range lies; `Long.MAX_VALUE` where
    /// neither reads it. A scan reads a range where it overlaps the bytes the scan walks
    /// ([HeaderScanner#scanStart]), so that each range fetched for a scan is one it holds.
    private static long sequence(Unit.Batched u, RangeFetch r, long pageSequence) {
        long sequence = pageSequence;
        long rows = u.listing().metaData().numRows();
        for (int c = 0; c < u.plan().pages().length; c++) {
            long start = u.listing().chunks()[c].chunkStartOffset();
            long length = u.listing().chunks()[c].metaData().totalCompressedSize();
            long into = Math.max(0, r.range().start() - start);
            if (u.plan().pages()[c] == null && r.range().overlaps(HeaderScanner.scanStart(u, c), start + length)) {
                sequence = Math.min(sequence, u.sequence((long) (rows * (double) into / length)));
            }
        }
        return sequence;
    }

    /// Adds `tracked`, a dictionary page, which decodes once its bytes are there.
    void addDictionaryPage(TrackedPage tracked) {
        decodeWhenReady(tracked);
    }

    /// Adds `tracked`, a data page of `chunk`, to its column's placement. A page decoded through
    /// levels decodes before it is placed, a flat page once placed ([#place]).
    void add(CellWriter.ChunkPlacement placement, TrackedPage tracked) {
        cells.add(tracked.column(), placement, tracked);
        if (columns.repeated(tracked.column())) {
            decodeWhenReady(tracked);
        }
    }

    /// Whether `tracked`, a page a header scan found or a planned chunk's dictionary page, is
    /// refused for storing more bytes than the read's working-set limit ([#tooLarge]), checked
    /// before its ranges take its sequence number and it is added: the read fails at the page,
    /// which is never added and holds no range, and no later page of its chunk is read.
    boolean refused(TrackedPage tracked) {
        Exception tooLarge = tooLarge(tracked.unit(), tracked.column(), tracked.page());
        if (tooLarge == null) {
            return false;
        }
        readFailure.failAt(tracked.sequence(), tracked.column(), tooLarge);
        return true;
    }

    /// The failure of `page`, of `column` in `u`, where the bytes it stores alone exceed the read's
    /// working-set limit ([WorkingSet.Column#requireStorable]); `null` where they do not. A page of
    /// a planned chunk is checked before its ranges take its sequence number, and one a scan finds
    /// before the scan orders them ([#refused]).
    private Exception tooLarge(Unit.Batched u, int column, NeededPage page) {
        try {
            columns.workingSet(column).requireStorable(page.location().compressedPageSize(),
                    page.isDictionary() ? "Dictionary page" : "Data page");
            return null;
        }
        catch (ParquetReadException e) {
            return columns.withContext(column, e, u.listing().file().name(), u.listing().rowGroup(), page.pageIndex());
        }
    }

    /// Places the pages `column` can place; a flat page placed decodes once its bytes and dictionary
    /// are there, one that fills no cell is done and never decodes.
    void place(int column) {
        for (TrackedPage tracked : cells.place(column)) {
            if (columns.repeated(column)) {
                continue;
            }
            if (tracked.task().segments().isEmpty()) {
                done(tracked);
            }
            else {
                decodeWhenReady(tracked);
            }
        }
    }

    /// Each of `ranges` that holds part of `[offset, offset + length)`, a page of `column` serving
    /// sequence number `sequence`, has the page as one more reader until it is done; its entry in
    /// `sequences` is lowered to `sequence`, recording the column in `sequenceColumns`. Columns
    /// come in ascending order, so of two pages serving one row the lower column's stays.
    private static void lowerSequences(List<RangeFetch> ranges, long[] sequences, int[] sequenceColumns,
                                       int column, long sequence, long offset, int length) {
        for (int i = 0; i < ranges.size(); i++) {
            RangeFetch r = ranges.get(i);
            if (r.range().overlaps(offset, offset + length)) {
                r.addReader();
                if (sequence < sequences[i]) {
                    sequences[i] = sequence;
                    sequenceColumns[i] = column;
                }
            }
        }
    }

    /// Decodes `tracked` once its bytes and a data page's dictionary are there: it waits for the
    /// first it lacks and, woken, looks again. A range or dictionary that
    /// failed fails the read at the page, which then never decodes.
    private void decodeWhenReady(TrackedPage tracked) {
        RangeFetch missing = RangeFetch.firstMissing(tracked.ranges());
        if (missing != null) {
            awaitOrFail(tracked, missing.output());
        }
        else if (!dictionaryThere(tracked)) {
            awaitOrFail(tracked, tracked.dictionary().output());
        }
        else {
            addDecode(tracked);
        }
    }

    /// `tracked` lacks `output`: where that has failed, the read fails at the page, which is done;
    /// otherwise it waits for it.
    private void awaitOrFail(TrackedPage tracked, Output<?> output) {
        if (output.failure() != null) {
            failed(tracked, output.failure());
        }
        else {
            output.whenEnded(() -> decodeWhenReady(tracked));
        }
    }

    /// Whether `tracked` reads no dictionary, or its dictionary's values have arrived.
    private static boolean dictionaryThere(TrackedPage tracked) {
        return !tracked.data() || tracked.dictionary() == null || tracked.dictionary().output().hasValue();
    }

    private void addDecode(TrackedPage tracked) {
        if (!tracked.data()) {
            addDictionaryDecode(tracked);
            return;
        }
        if (columns.repeated(tracked.column())) {
            addNestedDecode(tracked);
            return;
        }
        if (pageBytes(tracked) < stepMinBytes) {
            collect(tracked);
        }
        else {
            addFlatDecode(tracked);
        }
    }

    /// The decode of one flat page, its first step where it is decoded in several.
    private void addFlatDecode(TrackedPage tracked) {
        // its values are the read's working set's, which the decode charges; R holds its task's
        // buffers beside the decode need forces
        scheduler.add(decodeJob(tracked, 0, page -> flatSize(tracked, page), (page, buffers) -> decode(tracked, page, buffers),
                (step, charge) -> stepped(tracked, step, charge), t -> failed(tracked, t)));
    }

    private CellWriter.Step decode(TrackedPage tracked, PageSource page, DecodeBuffers buffers) throws Exception {
        return cells.decode(tracked.column(), tracked.unit(), tracked.task(), page, dictionary(tracked), buffers);
    }

    private static Dictionary dictionary(TrackedPage tracked) {
        return tracked.dictionary() == null ? null : tracked.dictionary().output().value();
    }

    /// Takes up a step of `tracked`'s decode: publishes the cells it completed, and adds the next step at
    /// the batch it starts in, or, after the last, is done with the page.
    ///
    /// @param charge what R holds for the page's buffers, kept until its last step
    private void stepped(TrackedPage tracked, CellWriter.Step step, Charge charge) {
        int column = tracked.column();
        CellWriter.OpenPage open = step.open();
        if (open == null) {
            // its ranges are held by the batch of its last row until it is published,
            // as R holds the bytes fetched ahead of the consumer
            publisher.hold(column, tracked.task().segments().getLast().cell(), tracked.ranges());
            scheduler.release(charge);
        }
        for (FlatCell cell : step.completed()) {
            publisher.completed(column, cell);
        }
        if (open != null) {
            long sequence = publisher.of(column, open.nextCell()).sequence();
            Charge held = charge.move();
            // a failure of a later step is at its first row: the batches before it are complete
            scheduler.add(new JobScheduler.Job<>(sequence, 0, JobScheduler.Kind.DECODE, null,
                    buffers -> cells.resume(open, buffers), next -> stepped(tracked, next, held), t -> {
                        scheduler.release(held);
                        readFailure.failAt(sequence, column, t);
                        done(tracked);
                    }));
        }
    }

    /// The bytes the values of `tracked`, a flat page, would take in the read's batches if it kept every row: it
    /// decompresses and passes over the rows a mask drops too.
    private long pageBytes(TrackedPage tracked) {
        return tracked.page().rows() * cells.rowBytes(tracked.unit(), tracked.column());
    }

    /// Small flat pages of one column, in page order, to be decoded by one job.
    private static final class Run {
        private final List<TrackedPage> pages = new ArrayList<>();
        private long bytes;
    }

    /// What the job of a [Run] did: each page decoded, up to the first that failed with `failure`
    /// (`null` for none) or that needs a job of its own for the size of its buffers.
    private record RunResult(List<CellWriter.Step> steps, Throwable failure) {
    }

    /// Adds `tracked`, ready to decode, to its column's run, which becomes a job once it holds a
    /// step's bytes, or as the read is reconciled ([#flush]). Without a pool the caller runs the
    /// whole job before it can take a batch. Flush when the next page starts in another batch so
    /// the caller need not decode pages it may never consume.
    private void collect(TrackedPage tracked) {
        int column = tracked.column();
        Run run = runs[column];
        if (run != null && (run.pages.getLast().sequence() > tracked.sequence()
                || !context.hasPool() && firstCell(run.pages.getFirst()) != firstCell(tracked))) {
            flush(column);
            run = null;
        }
        if (run == null) {
            run = new Run();
            runs[column] = run;
            openRuns.set(column);
        }
        run.pages.add(tracked);
        run.bytes += pageBytes(tracked);
        if (run.bytes >= stepMinBytes) {
            flush(column);
        }
    }

    private static FlatCell firstCell(TrackedPage tracked) {
        return tracked.task().segments().getFirst().cell();
    }

    /// Makes a job of every column's run.
    void flush() {
        for (int c = openRuns.nextSetBit(0); c >= 0; c = openRuns.nextSetBit(c + 1)) {
            flush(c);
        }
    }

    private void flush(int column) {
        List<TrackedPage> pages = runs[column].pages;
        runs[column] = null;
        openRuns.clear(column);
        if (pages.size() == 1) {
            addFlatDecode(pages.getFirst());
            return;
        }
        scheduler.add(new JobScheduler.Job<>(pages.getFirst().sequence(), 0, JobScheduler.Kind.DECODE, null,
                buffers -> decodeRun(pages, buffers), result -> decoded(pages, result), t -> failed(pages.getFirst(), t)));
    }

    private RunResult decodeRun(List<TrackedPage> pages, DecodeBuffers buffers) {
        List<CellWriter.Step> steps = new ArrayList<>(pages.size());
        for (TrackedPage tracked : pages) {
            PageSource page = new PageSource(tracked);
            try {
                if (flatSize(tracked, page).bytes() > DecodeBuffers.RETAINED_BYTES) {
                    return new RunResult(steps, null);
                }
                steps.add(decode(tracked, page, buffers));
            }
            catch (Throwable t) {
                return new RunResult(steps, t);
            }
        }
        return new RunResult(steps, null);
    }

    private void decoded(List<TrackedPage> pages, RunResult result) {
        int n = result.steps().size();
        for (int i = 0; i < n; i++) {
            stepped(pages.get(i), result.steps().get(i), new Charge());
        }
        int rest = n;
        if (result.failure() != null) {
            failed(pages.get(rest++), result.failure());
        }
        for (; rest < pages.size(); rest++) {
            addFlatDecode(pages.get(rest));
        }
    }

    /// Decodes a page decoded through levels and counts its records, which can then be placed.
    private void addNestedDecode(TrackedPage tracked) {
        scheduler.add(decodeJob(tracked, 0, page -> taskSize(tracked, page), (page, buffers) -> {
            DataPage dataPage;
            try {
                dataPage = tracked.placeholder() > 0 ? null : page.get();
            }
            catch (RuntimeException e) {
                throw columns.withContext(tracked.column(), e, tracked.unit().listing().file().name(),
                        tracked.unit().listing().rowGroup(), tracked.page().pageIndex());
            }
            NestedPageTask task = cells.nestedTask(tracked, dataPage);
            try {
                task.decode(dataPage,
                        tracked.dictionary() == null ? null : tracked.dictionary().output().value(), buffers);
            }
            catch (RuntimeException e) {
                throw columns.withContext(tracked.column(), e, task);
            }
            return task;
        }, (task, charge) -> {
            tracked.ready(task);
            done(tracked);
            place(tracked.column());
        }, t -> failed(tracked, t)));
    }

    /// The work of a decode job: from its page, which it reads at most once ([TrackedPage#dataPage]),
    /// and the job's buffers.
    @FunctionalInterface
    private interface PageWork<T> {
        T run(PageSource page, DecodeBuffers buffers) throws Exception;
    }

    /// The buffers a page's decode holds, and whether it holds them past the job that opens it.
    private record TaskSize(long bytes, boolean staysOpen) {
    }

    /// What a decode job's work ended with: its value, or, where its task's buffers did not fit
    /// in R, the bytes they need and the header it parsed to size them.
    private record Attempt<T>(T value, long needs, PageFormatProbe.HeaderAt header) {
    }

    /// The job decoding `tracked`, its task's buffers charged against R where they exceed
    /// [DecodeBuffers#RETAINED_BYTES]: R holds them while it runs, so that a read decodes such
    /// pages beside the one its working set counts only within R. A smaller task is not charged,
    /// as a context keeps that much per thread anyway.
    ///
    /// The job sizes its task from the page's header, which it parses on its own thread, never
    /// under the read's lock: for a memory-mapped file the parse is the page's first touch. A job
    /// added with `charged` bytes was charged them by the scheduler as it started; one added with
    /// none charges R itself once it knows its size and returns the bytes as its work ends, on its
    /// own thread and outside the read's lock, whatever becomes of the read; where they do not
    /// fit it ends without decoding and is added again, charged the bytes it needs and keeping the
    /// header it parsed, so that the scheduler starts it as room is released, or uncharged where
    /// need forces it. So does one whose page stays open past the job: only a charge the scheduler
    /// took can be handed from step to step, and is returned with the read whatever becomes of it. A header
    /// that does not parse charges nothing, and the decode fails on it.
    private <T> JobScheduler.Job<Attempt<T>> decodeJob(TrackedPage tracked, long charged,
                                                       Function<PageSource, TaskSize> size, PageWork<T> work,
                                                       BiConsumer<T, Charge> onValue, Consumer<Throwable> onFailure) {
        ReadAheadBuffer readAhead = context.readAheadBuffer();
        Charge charge = new Charge();
        return new JobScheduler.Job<>(tracked.sequence(), charged, JobScheduler.Kind.DECODE, charge, buffers -> {
                    PageSource page = new PageSource(tracked);
                    TaskSize task = charged > 0 ? null : size.apply(page);
                    long own = task == null ? 0 : task.bytes();
                    if (own <= DecodeBuffers.RETAINED_BYTES) {
                        return new Attempt<>(work.run(page, buffers), 0, null);
                    }
                    if (task.staysOpen() || !readAhead.tryCharge(own)) {
                        return new Attempt<>(null, own, page.header());
                    }
                    try {
                        return new Attempt<>(work.run(page, buffers), 0, null);
                    }
                    finally {
                        readAhead.release(own);
                    }
                }, attempt -> {
                    if (attempt.needs() > 0) {
                        tracked.headerRead(attempt.header());
                        scheduler.add(decodeJob(tracked, attempt.needs(), size, work, onValue, onFailure));
                    }
                    else {
                        onValue.accept(attempt.value(), charge);
                    }
                }, onFailure);
    }

    /// A page's [DataPage] on its decode's job, read at most once: from the header the scan that
    /// found it parsed, or parsed here.
    private static final class PageSource implements Supplier<DataPage> {

        private final TrackedPage tracked;
        private DataPage page;
        private RuntimeException failure;

        PageSource(TrackedPage tracked) {
            this.tracked = tracked;
        }

        @Override
        public DataPage get() {
            if (failure != null) {
                throw failure;
            }
            if (page == null) {
                try {
                    page = tracked.dataPage();
                }
                catch (RuntimeException e) {
                    failure = e;
                    throw e;
                }
            }
            return page;
        }

        /// The header, `null` where it did not parse.
        PageFormatProbe.HeaderAt header() {
            return page == null ? null : new PageFormatProbe.HeaderAt(page.header(), page.headerSize());
        }
    }

    /// The buffers the task decoding `tracked` holds, from its header ([DataPage#taskBytes]), or a
    /// null placeholder's levels; `0` for a page whose header does not parse: its decode fails on it.
    private TaskSize taskSize(TrackedPage tracked, PageSource page) {
        ColumnSchema schema = columns.schema(tracked.column());
        BatchValueForm form = columns.form(tracked.column());
        if (tracked.placeholder() > 0) {
            return new TaskSize(WorkingSet.Column.pageBuffers(schema, form, tracked.placeholder(), 0, Encoding.PLAIN), false);
        }
        try {
            return new TaskSize(DataPage.taskBytes(page.get().header(), schema, form), false);
        }
        catch (RuntimeException e) {
            return new TaskSize(0, false);
        }
    }

    /// The buffers of `tracked`, a flat page: those its task holds ([#taskSize]), or those it holds from
    /// its opening to its last step where it is decoded in several.
    private TaskSize flatSize(TrackedPage tracked, PageSource page) {
        TaskSize task = taskSize(tracked, page);
        PageHold hold;
        try {
            hold = cells.hold(tracked.column(), tracked.unit(), tracked.task(), page);
        }
        catch (RuntimeException e) {
            return task;
        }
        if (hold.stepValues() == 0) {
            return task;
        }
        ColumnSchema schema = columns.schema(tracked.column());
        BatchValueForm form = columns.form(tracked.column());
        long open = tracked.placeholder() > 0
                ? WorkingSet.Column.openBuffers(schema, form, tracked.placeholder(), 0, Encoding.PLAIN, hold.windowsLevels())
                : DataPage.openBytes(page.get().header(), schema, form, hold.windowsLevels());
        return new TaskSize(open, true);
    }

    /// `tracked` failed with `t`, in its decode or in what it waited for: the read fails at the page,
    /// which is done.
    private void failed(TrackedPage tracked, Throwable t) {
        readFailure.failAt(tracked.sequence(), tracked.column(), t);
        done(tracked);
    }

    /// Parses a chunk's dictionary page, ending its dictionary's output, which the chunk's data
    /// pages wait on.
    private void addDictionaryDecode(TrackedPage tracked) {
        Output<Dictionary> output = tracked.dictionary().output();
        scheduler.add(decodeJob(tracked, 0, page -> taskSize(tracked, page), (page, buffers) -> {
            try {
                return parseDictionary(tracked, page.get(), buffers);
            }
            catch (Exception e) {
                throw columns.withContext(tracked.column(), e, tracked.unit().listing().file().name(),
                        tracked.unit().listing().rowGroup(), ExceptionContext.DICTIONARY_PAGE);
            }
        }, (values, charge) -> {
            done(tracked);
            output.arrived(values);
        }, t -> {
            failed(tracked, t);
            output.failed(t);
        }));
    }

    private Dictionary parseDictionary(TrackedPage tracked, DataPage page, DecodeBuffers buffers) {
        // a body past the region before the first data page failed the page's construction
        if (page.header().type() != PageType.DICTIONARY_PAGE) {
            return null;
        }
        return DictionaryParser.parsePage(page.header(), page.body(), columns.schema(tracked.column()),
                tracked.unit().listing().chunks()[tracked.column()].metaData(), context,
                columns.workingSet(tracked.column(), tracked.unit()), buffers);
    }

    /// A page is done with its ranges, once; the last reader of each returns it.
    private void done(TrackedPage tracked) {
        if (tracked.finish()) {
            fetcher.readersDone(tracked.ranges());
        }
    }

    /// Reports that the pages of `column` in row group `rowGroupIndex` of `file` are located:
    /// `pageCount` pages, by `strategy`.
    static void reportPagesLocated(String file, int rowGroupIndex, ColumnSchema column, int pageCount, String strategy) {
        RowGroupScannedEvent event = new RowGroupScannedEvent();
        event.file = file;
        event.rowGroupIndex = rowGroupIndex;
        event.column = column.name();
        event.pageCount = pageCount;
        event.scanStrategy = strategy;
        event.commit();
    }
}
