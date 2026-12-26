/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.engine;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import dev.hardwood.internal.metadata.PageHeader;
import dev.hardwood.internal.predicate.BoundsReadability;
import dev.hardwood.internal.predicate.LogContext;
import dev.hardwood.internal.predicate.PageDropPredicates;
import dev.hardwood.internal.predicate.ResolvedPredicate;
import dev.hardwood.internal.reader.decode.DataPage;
import dev.hardwood.internal.reader.decode.PageFormatProbe;
import dev.hardwood.internal.reader.fetch.CoalescingPolicy;
import dev.hardwood.internal.reader.fetch.FileRange;
import dev.hardwood.internal.reader.footer.FileColumnOrdinals;
import dev.hardwood.internal.reader.plan.DictionaryPlan;
import dev.hardwood.internal.reader.plan.NeededPage;
import dev.hardwood.internal.reader.plan.RowGroupPruning;
import dev.hardwood.internal.reader.select.PageRowMask;
import dev.hardwood.internal.reader.select.RowRanges;
import dev.hardwood.internal.reader.step.Parsed;
import dev.hardwood.jfr.RowGroupScannedEvent;
import dev.hardwood.metadata.ColumnChunk;
import dev.hardwood.metadata.PageLocation;
import dev.hardwood.metadata.PageType;
import dev.hardwood.reader.ParquetReadException;

/// Scans each column chunk without an OffsetIndex header by header as its bytes arrive, on a job,
/// the chain Parquet forces within such a chunk, and hands the pages it finds to their column's
/// placement in page order. A scan holds each range of its chunk until it has passed it, and its
/// dictionary until it ends; its failure is placed at the first row it has not passed. A page its
/// inline statistics prove holds no matching row is handed on as nulls, read from no bytes.
///
/// Where its unit's rows end before its own, a chunk's ranges are its first part only: a scan
/// that reaches their end fetches the rest a piece at a time, and a scan stops once its column
/// needs no further row (the pages of a column without repetition pass the last row its unit
/// reads, or its placement has placed its last row). Used under the read's lock, except the scan's work.
final class HeaderScanner {

    /// The scan of one chunk: where it stands, in bytes, values and pages.
    private static final class Scan {
        private final int column;
        private final CellWriter.ChunkPlacement placement;
        private final List<RangeFetch> ranges;
        private final long end;
        private final long values;
        private long position;
        private long valuesRead;
        private int pages;
        /// the masks of the pages the scan finds, from the rows its unit reads
        private final RowRanges.Walk walk;
        private ChunkDictionary dictionary;
        /// the AND-necessary leaves whose inline statistics drop a page, and their readability
        private List<ResolvedPredicate> leaves = List.of();
        private BoundsReadability readability = BoundsReadability.ALL;
        /// the first range the scan still holds, and how far the bytes its last job saw had arrived
        /// without a gap: a job walks as far as they reach, so the scan runs again only once more
        /// has arrived
        private int held;
        private long scannedTo = -1;
        private boolean running;
        private boolean ended;

        Scan(int column, CellWriter.ChunkPlacement placement, List<RangeFetch> ranges, long start, long end,
             ChunkDictionary dictionary) {
            Unit.Batched unit = placement.unit();
            this.column = column;
            this.placement = placement;
            this.ranges = ranges;
            this.end = end;
            this.position = start;
            this.values = unit.listing().chunks()[column].metaData().numValues();
            this.dictionary = dictionary;
            this.walk = unit.plan().rows().walk();
        }

        Unit.Batched unit() {
            return placement.unit();
        }

        int column() {
            return column;
        }

        CellWriter.ChunkPlacement placement() {
            return placement;
        }

        /// Every range of the chunk the scan has read or reads, in offset order.
        List<RangeFetch> ranges() {
            return ranges;
        }

        /// The ranges the scan still holds, from the first it has not passed.
        List<RangeFetch> held() {
            return ranges.subList(held, ranges.size());
        }

        /// The chunk's end.
        long end() {
            return end;
        }

        /// The values the chunk's metadata declares.
        long values() {
            return values;
        }

        /// The offset of the first header the scan has not read.
        long position() {
            return position;
        }

        /// The values of the data pages the scan has passed.
        long valuesRead() {
            return valuesRead;
        }

        /// The data pages the scan has passed.
        int pages() {
            return pages;
        }

        /// The chunk's dictionary, `null` until the scan finds it where dictionary pruning did not
        /// decode it.
        ChunkDictionary dictionary() {
            return dictionary;
        }

        List<ResolvedPredicate> leaves() {
            return leaves;
        }

        BoundsReadability readability() {
            return readability;
        }

        /// A page's inline statistics drop it where `leaves`, read by `readability`, prove it
        /// holds no matching row.
        void dropsBy(List<ResolvedPredicate> leaves, BoundsReadability readability) {
            this.leaves = leaves;
            this.readability = readability;
        }

        /// The scan found the chunk's dictionary.
        void found(ChunkDictionary dictionary) {
            this.dictionary = dictionary;
        }

        /// The scan passed a data page of `values` values.
        void passedDataPage(int values) {
            pages++;
            valuesRead += values;
        }

        /// How far the bytes its last job saw had arrived without a gap.
        long scannedTo() {
            return scannedTo;
        }

        /// Its next job walks the bytes that arrived without a gap up to `arrivedTo`.
        void start(long arrivedTo) {
            scannedTo = arrivedTo;
            running = true;
        }

        /// Whether a job of it is in flight.
        boolean running() {
            return running;
        }

        /// Its job ended.
        void idle() {
            running = false;
        }

        /// It read the headers up to `position`; returns the ranges it held and has now passed.
        List<RangeFetch> advanceTo(long position) {
            this.position = position;
            int from = held;
            while (held < ranges.size() && ranges.get(held).range().end() <= position) {
                held++;
            }
            return List.copyOf(ranges.subList(from, held));
        }

        /// It reads `range` too, the next piece of the chunk.
        void add(RangeFetch range) {
            ranges.add(range);
        }

        /// Whether it is done with its chunk.
        boolean ended() {
            return ended;
        }

        /// It is done with its chunk; returns the ranges it still held, which it holds no longer.
        List<RangeFetch> stop() {
            ended = true;
            List<RangeFetch> released = List.copyOf(held());
            held = ranges.size();
            return released;
        }
    }

    /// A page header found at `offset`, `length` bytes with its body.
    private record Found(PageFormatProbe.HeaderAt parsed, long offset, int length) {

        PageHeader header() {
            return parsed.header();
        }
    }

    /// How far a scan's job got, and the failure it stopped at, `null` for none.
    private record Step(List<Found> found, long position, Exception failure) {
    }

    private final JobScheduler scheduler;
    private final RangeFetcher fetcher;
    private final PageTracker tracker;
    private final CellWriter cells;
    private final ColumnContext columns;
    private final ReadFailure readFailure;
    /// per reference column, the leaves a page's inline statistics are decided by; empty without
    /// a filter or where metadata filtering is off
    private final Map<Integer, List<ResolvedPredicate>> dropLeaves;
    /// The chunk bytes a job of a unit's first walks holds at most, past which a further job starts.
    static final long WALK_GROUP_BYTES = 1 << 20;

    private final int maxSpan = CoalescingPolicy.maxSpanBytes();

    HeaderScanner(JobScheduler scheduler, RangeFetcher fetcher, PageTracker tracker, CellWriter cells, ColumnContext columns,
                  ReadFailure readFailure, Map<Integer, List<ResolvedPredicate>> dropLeaves) {
        this.scheduler = scheduler;
        this.fetcher = fetcher;
        this.tracker = tracker;
        this.cells = cells;
        this.columns = columns;
        this.readFailure = readFailure;
        this.dropLeaves = dropLeaves;
    }

    /// Scans each chunk of `u` it plans no page of, whose bytes lie in those of `input`'s ranges it
    /// overlaps, into its placement. Every scan holds its ranges before any starts, so that one
    /// ending as it starts, as one failing does, lets go of no range another scan still reads.
    /// The first walks of the scans whose bytes have arrived go on shared jobs, each holding chunks
    /// of at most [#WALK_GROUP_BYTES] together, a chunk of that size or more on a job of its own,
    /// so that a unit of small chunks is not a job per chunk; each walk is applied to its own scan.
    void scan(Unit.Batched u, PageTracker.ScanInput input) {
        List<Scan> scans = new ArrayList<>();
        for (int c = 0; c < u.plan().pages().length; c++) {
            if (u.plan().pages()[c] == null) {
                scans.add(open(u, c, input.placements()[c], input.ranges()));
            }
        }
        List<Pending> group = new ArrayList<>();
        long bytes = 0;
        for (int i = 0; i < scans.size(); i++) {
            Pending p = start(scans.get(i));
            if (p == null) {
                continue;
            }
            long size = p.end() - p.position();
            if (!group.isEmpty() && bytes + size > WALK_GROUP_BYTES) {
                scheduler.add(walkJob(group));
                group = new ArrayList<>();
                bytes = 0;
            }
            group.add(p);
            bytes += size;
        }
        if (!group.isEmpty()) {
            scheduler.add(walkJob(group));
        }
    }

    /// The scan of `column`'s chunk of `u` into `placement`, holding each of `ranges` it overlaps.
    private Scan open(Unit.Batched u, int column, CellWriter.ChunkPlacement placement, List<RangeFetch> ranges) {
        ColumnChunk meta = u.listing().chunks()[column];
        long start = scanStart(u, column);
        long end = meta.chunkStartOffset()
                + CoalescingPolicy.chunkLength(meta, u.listing().rowGroup(), u.listing().file().name(), columns.schema(column));
        ChunkDictionary dictionary = u.plan().dictionaries()[column] instanceof DictionaryPlan.Preloaded preloaded
                ? ChunkDictionary.preloaded(preloaded.values())
                : null;
        List<RangeFetch> overlapping = RangeFetch.overlapping(ranges, start, end);
        Scan s = new Scan(column, placement, overlapping, start, end, dictionary);
        // a dropped page is read as nulls for the row filter to reject, so a row group whose rows
        // are not filtered drops none. Inline page statistics are bounds like any other: a column
        // whose bounds this file records in an order this reader cannot read drops none either. The
        // leaves are in the reference file's ordinals, so the column's order travels with them
        FileColumnOrdinals ordinals = u.listing().columnOrdinals();
        int referenceOrdinal = columns.schema(column).columnIndex();
        int fileOrdinal = ordinals.fileOrdinal(referenceOrdinal);
        if (RowGroupPruning.undecided(u.listing()) && ordinals.boundsReadability().readable(fileOrdinal)) {
            s.dropsBy(dropLeaves.getOrDefault(referenceOrdinal, List.of()),
                    BoundsReadability.ofOneColumn(ordinals.boundsReadability().int96TimestampOrder(fileOrdinal)));
        }
        for (RangeFetch r : overlapping) {
            r.addReader();
        }
        return s;
    }

    /// Starts `s`, which fails at once where its chunk declares values past its row group;
    /// returns its first walk, `null` where it has none to run now.
    private Pending start(Scan s) {
        ParquetReadException surplus = valuesPastItsRowGroup(s);
        if (surplus != null) {
            failed(s, surplus);
            return null;
        }
        return prepare(s);
    }

    /// Where the scan of `column`'s chunk of `u` starts walking: at the chunk's first data page
    /// where the unit's dictionary pruning decoded its dictionary, otherwise at the chunk's start.
    static long scanStart(Unit.Batched u, int column) {
        return u.plan().dictionaries()[column] instanceof DictionaryPlan.Preloaded preloaded
                ? preloaded.pageEnd()
                : u.listing().chunks()[column].chunkStartOffset();
    }

    /// The failure of a scan of a column without repetition, its rows its values, whose chunk declares
    /// more values than its row group holds rows: rows the row group does not hold, a file's fault, which the
    /// walk would pass unchecked past the last row the read needs. `null` where it declares no more.
    private ParquetReadException valuesPastItsRowGroup(Scan s) {
        long rows = s.unit().listing().metaData().numRows();
        if (columns.repeated(s.column()) || s.values() <= rows) {
            return null;
        }
        return new ParquetReadException("Invalid column chunk: the column declares " + s.values()
                + " values for its row group's " + rows + " rows");
    }

    /// Scans on where the bytes at the scan's position have arrived; where no byte past those it
    /// walked has arrived, waits for the first range it lacks and, woken, looks again.
    private void next(Scan s) {
        Pending p = prepare(s);
        if (p != null) {
            scheduler.add(walkJob(List.of(p)));
        }
    }

    /// [#next] up to the job: returns the walk to run, `null` where the scan ended, failed or waits.
    private Pending prepare(Scan s) {
        if (s.running() || s.ended()) {
            return null;
        }
        Throwable error = error(s.held());
        if (error != null) {
            failed(s, error);
            return null;
        }
        if (s.position() >= s.end() || s.valuesRead() >= s.values()) {
            end(s);
            return null;
        }
        if (needsNoFurtherRow(s)) {
            finish(s);
            return null;
        }
        List<RangeFetch> arrived = new ArrayList<>();
        Throwable failure = null;
        for (RangeFetch r : s.held()) {
            if (!r.output().hasValue()) {
                failure = r.output().failure();
                break;
            }
            arrived.add(r);
        }
        long arrivedTo = arrived.isEmpty() ? -1 : arrived.getLast().range().end();
        if (arrivedTo <= s.scannedTo()) {
            if (failure != null) {
                // the scan has walked every byte before the range that failed
                failed(s, failure);
                return null;
            }
            // nothing new to walk: it waits for the first range it lacks, or fetches the rest
            if (arrived.size() < s.held().size()) {
                RangeFetch missing = s.held().get(arrived.size());
                // it was ordered by where it lies in the chunk; it serves the scan's row, which may
                // be lower
                fetcher.serves(missing, sequence(s));
                missing.output().whenEnded(() -> next(s));
            }
            else {
                fetchRest(s);
            }
            return null;
        }
        long position = s.position();
        long values = s.values() - s.valuesRead();
        long end = s.end();
        // a page is handed on only where the ranges held reach its end, or where it stores more
        // than the read can hold, to be refused before its body is fetched
        long held = s.ranges().getLast().range().end();
        long storable = columns.workingSet(s.column()).storableBytes();
        s.start(arrivedTo);
        return new Pending(s, arrived, position, end, held, storable, values);
    }

    /// The first `Error` a fetch of `ranges` failed with, `null` for none: it is the JVM's and no
    /// row's ([ReadFailure]), so the scan fails with it wherever its range lies, while any other
    /// failure waits until the scan reaches its range.
    private static Throwable error(List<RangeFetch> ranges) {
        for (RangeFetch r : ranges) {
            if (r.output().failure() instanceof Error e) {
                return e;
            }
        }
        return null;
    }

    /// A walk of `scan` to run on a job: [#walk]'s arguments.
    private record Pending(Scan scan, List<RangeFetch> arrived, long position, long end, long held, long storable,
                           long values) {

        Step walk() {
            return HeaderScanner.walk(arrived, position, end, held, storable, values);
        }
    }

    /// The job running the walks of `group`, ordered at the lowest of their scans' rows; each
    /// walk's step is applied to its own scan, and a failure of the job fails every scan of it.
    private JobScheduler.Job<List<Step>> walkJob(List<Pending> group) {
        long sequence = Long.MAX_VALUE;
        for (Pending p : group) {
            sequence = Math.min(sequence, sequence(p.scan()));
        }
        return new JobScheduler.Job<>(sequence, 0, JobScheduler.Kind.CPU, null, buffers -> {
            List<Step> steps = new ArrayList<>(group.size());
            for (Pending p : group) {
                steps.add(p.walk());
            }
            return steps;
        }, steps -> {
            for (int i = 0; i < group.size(); i++) {
                scanned(group.get(i).scan(), steps.get(i));
            }
        }, t -> {
            for (Pending p : group) {
                failed(p.scan(), t);
            }
        });
    }

    /// Walks the headers from `position` as far as `arrived` reaches, up to `end` or `values`
    /// values, stopping before a page that ends past `held`, where the ranges held end, unless it
    /// stores more than `storable` bytes, or at a header that does not parse, with the pages before
    /// it; on a job.
    private static Step walk(List<RangeFetch> arrived, long position, long end, long held, long storable,
            long values) {
        List<Found> found = new ArrayList<>();
        while (position < end && values > 0) {
            PageFormatProbe.HeaderAt parsed;
            int length;
            try {
                Parsed<PageFormatProbe.HeaderAt> read = PageFormatProbe.readHeader(
                        (offset, l) -> RangeFetch.read(arrived, offset, l), position, end - position,
                        PageFormatProbe.Extent.CHUNK, PageFormatProbe.INITIAL_PEEK_SIZE, "");
                if (read.needsBytes()) {
                    return new Step(found, position, null);
                }
                parsed = read.value();
                long pageEnd = PageFormatProbe.pageEnd(parsed, position, end);
                if (pageEnd > held && pageEnd - position <= storable) {
                    return new Step(found, position, null);
                }
                // a page whose header and body together pass an int fails the read
                length = Math.toIntExact(pageEnd - position);
            }
            catch (Exception e) {
                return new Step(found, position, e);
            }
            PageHeader header = parsed.header();
            found.add(new Found(parsed, position, length));
            position += length;
            values -= DataPage.valuesOf(header);
        }
        return new Step(found, position, null);
    }

    /// Hands the pages a step found to the chunk, lets go of the ranges it passed, and scans on, or
    /// fails at the page it stopped at.
    private void scanned(Scan s, Step step) {
        s.idle();
        for (Found f : step.found()) {
            PageType type = f.header().type();
            if (type == PageType.DICTIONARY_PAGE && s.pages() == 0 && s.dictionary() == null) {
                ChunkDictionary dictionary = new ChunkDictionary();
                s.found(dictionary);
                TrackedPage dictionaryPage = new TrackedPage(s.unit(), s.column(), sequence(s),
                        NeededPage.dictionary(f.offset(), f.length()), within(s, f), dictionary);
                dictionaryPage.headerRead(f.parsed());
                if (tracker.refused(dictionaryPage)) {
                    stop(s);
                    return;
                }
                fetcher.pageIn(dictionaryPage.ranges(), dictionaryPage.sequence());
                tracker.addDictionaryPage(dictionaryPage);
            }
            else if (type == PageType.DATA_PAGE || type == PageType.DATA_PAGE_V2) {
                int values = DataPage.valuesOf(f.header());
                // a page past the last row the column needs is passed, not placed, and its values
                // still count toward the chunk's
                if (!needsNoFurtherRow(s) && !placeScanned(s, f, values)) {
                    stop(s);
                    return;
                }
                s.passedDataPage(values);
            }
        }
        fetcher.readersDone(s.advanceTo(step.position()));
        // a page past the last row the column needs fails no read
        if (step.failure() != null && !needsNoFurtherRow(s)) {
            failed(s, step.failure());
            return;
        }
        next(s);
        tracker.place(s.column());
    }

    /// Hands on a data page the scan found, masked to the rows its unit reads, unless it reads
    /// none of its rows; returns whether the scan goes on, `false` where the page is refused.
    private boolean placeScanned(Scan s, Found f, int values) {
        // the rows of a page without repetition are its values: the unit's rows mask them, and drop
        // a page they keep no row of
        long row = row(s);
        PageRowMask mask = columns.repeated(s.column()) ? PageRowMask.ALL : s.walk.mask(row, row + values);
        if (mask == null) {
            return true;
        }
        boolean nulls = PageDropPredicates.canDropPage(s.leaves(), f.header(), columns.schema(s.column()),
                s.readability(), new LogContext(s.unit().listing().file().name(), s.unit().listing().rowGroup(),
                        columns.schema(s.column()).fieldPath(), s.pages()));
        // a page of nulls reads no bytes and no dictionary, and stands for the rows its mask
        // keeps, so its siblings agree on the rows
        NeededPage page = new NeededPage(new PageLocation(f.offset(), f.length(), row),
                nulls ? PageRowMask.ALL : mask, s.pages(), values);
        TrackedPage tracked = nulls
                ? new TrackedPage(s.unit(), s.column(), sequence(s), page, List.of(), null)
                : new TrackedPage(s.unit(), s.column(), sequence(s), page, within(s, f), s.dictionary());
        if (nulls) {
            tracked.standsForNulls(mask.isAll() ? values : mask.totalRecords());
        }
        else {
            tracked.headerRead(f.parsed());
        }
        // a page of nulls reads none of its bytes
        if (!nulls && tracker.refused(tracked)) {
            return false;
        }
        // the ranges were ordered by where they lie in the chunk; the page they hold serves its own
        // row, which may be lower
        fetcher.pageIn(tracked.ranges(), tracked.sequence());
        tracker.add(s.placement(), tracked);
        return true;
    }

    /// Whether the scan's column needs no further row of the chunk: the pages of a column without
    /// repetition pass the last row its unit reads, or the column's placement has placed its last
    /// row.
    private boolean needsNoFurtherRow(Scan s) {
        if (cells.placementEnded(s.column())) {
            return true;
        }
        if (columns.repeated(s.column())) {
            return false;
        }
        return row(s) >= s.unit().plan().rows().endRow();
    }

    /// The first row of the chunk the scan has not passed: the rows of a column without repetition
    /// are its values, while a column with repetition stays at its unit's first, whose rows a
    /// header does not give.
    private long row(Scan s) {
        return columns.repeated(s.column()) ? 0 : s.valuesRead();
    }

    /// The sequence number of the first row the scan has not passed.
    private long sequence(Scan s) {
        return s.unit().sequence(row(s));
    }

    /// The scan has passed every byte it holds and its chunk goes on: the next piece of it, at
    /// most S, is fetched at the scan's row, held by the scan alone. It starts where the scan is
    /// where that lies past the ranges held, as after a page too large to be
    /// held whose rows the read does not need.
    private void fetchRest(Scan s) {
        long from = s.ranges().isEmpty() ? s.position()
                : Math.max(s.position(), s.ranges().getLast().range().end());
        if (from >= s.end()) {
            return;
        }
        int length = Math.toIntExact(Math.min(maxSpan, s.end() - from));
        RangeFetch r = RangeFetch.of(s.unit().listing().file(), new FileRange(from, length,
                "rg=" + s.unit().listing().rowGroup() + " col=" + columns.schema(s.column()).name()));
        r.addReader();
        s.add(r);
        fetcher.fetch(s.unit().listing().file(), r, sequence(s));
        r.output().whenEnded(() -> next(s));
    }

    /// Those of the scan's ranges that hold part of the page `f`.
    private static List<RangeFetch> within(Scan s, Found f) {
        return RangeFetch.overlapping(s.ranges(), f.offset(), f.offset() + f.length());
    }

    /// The chunk has no page left: its value count must be the metadata's.
    private void end(Scan s) {
        if (s.valuesRead() != s.values()) {
            failed(s, new ParquetReadException("Value count mismatch: metadata declares " + s.values()
                    + " values but pages contain " + s.valuesRead()));
            return;
        }
        finish(s);
    }

    /// The scan is done with its chunk, at its end or where its column needs no further row.
    private void finish(Scan s) {
        PageTracker.reportPagesLocated(s.unit().listing().file().name(), s.unit().listing().rowGroup(), columns.schema(s.column()), s.pages(),
                RowGroupScannedEvent.STRATEGY_SEQUENTIAL);
        s.placement().allAdded();
        stop(s);
    }

    /// A scan failed: the failure is placed at the first row it has not passed, and at the page it
    /// was on. Its chunk does not end.
    private void failed(Scan s, Throwable t) {
        Throwable failure = t instanceof Exception e
                ? columns.withContext(s.column(), e, s.unit().listing().file().name(), s.unit().listing().rowGroup(), s.pages()) : t;
        readFailure.failAt(sequence(s), s.column(), failure);
        stop(s);
    }

    /// Stops the scan, letting go of the ranges it holds, and places the pages it found.
    private void stop(Scan s) {
        s.idle();
        fetcher.readersDone(s.stop());
        tracker.place(s.column());
    }
}
