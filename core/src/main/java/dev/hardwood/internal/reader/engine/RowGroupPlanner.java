/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.engine;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.Comparator;
import java.util.List;
import java.util.Optional;

import dev.hardwood.InputFile;
import dev.hardwood.internal.DecodeBuffers;
import dev.hardwood.internal.ExceptionContext;
import dev.hardwood.internal.io.HeldBytes;
import dev.hardwood.internal.reader.batch.Dictionary;
import dev.hardwood.internal.reader.batch.RowIndexes;
import dev.hardwood.internal.reader.fetch.FileRange;
import dev.hardwood.internal.reader.footer.FileColumnOrdinals;
import dev.hardwood.internal.reader.plan.BatchPlan;
import dev.hardwood.internal.reader.plan.DictionaryPlan;
import dev.hardwood.internal.reader.plan.IndexWindow;
import dev.hardwood.internal.reader.plan.RowGroupPruning;
import dev.hardwood.internal.reader.plan.RowOptions;
import dev.hardwood.internal.reader.plan.UnitListing;
import dev.hardwood.internal.reader.plan.UnitPlan;
import dev.hardwood.internal.reader.select.RowRanges;
import dev.hardwood.internal.reader.step.ByteSource;
import dev.hardwood.metadata.ColumnChunk;
import dev.hardwood.metadata.RowGroup;
import dev.hardwood.reader.ParquetReadException;
import dev.hardwood.schema.FileSchema;
import jdk.jfr.Event;

/// Plans a read's row groups, moving each through its states ([Unit]). Lists each file's row
/// groups that statistics and the read's skip and limit keep, as [Unit]s; prunes each unit by its
/// Bloom filters and dictionaries; reads its window's page index (sliced from the file's tail where
/// it holds it), from which [PagePlanner] plans its pages and ranges into a [UnitPlan]; and batches
/// the units in unit order, so batches stay in row order whichever plan finishes first. A unit
/// whose planning fails fails the read at its first row, between two units. Used under the read's
/// lock, except the jobs' work.
final class RowGroupPlanner {

    /// The fetch of an [IndexWindow] in the read: its first unit, at whose sequence number its
    /// requests are fetched, and its requests: its Bloom filters, read first, and its page index,
    /// read once a unit of it needs it; each held by every unit of it.
    static final class WindowFetch {
        private final UnitListing first;
        private final List<RangeFetch> bloomFilters;
        private final List<RangeFetch> index;
        private boolean indexRead;

        WindowFetch(UnitListing first, List<RangeFetch> bloomFilters, List<RangeFetch> index) {
            this.first = first;
            this.bloomFilters = bloomFilters;
            this.index = index;
        }

        /// Its first unit.
        UnitListing first() {
            return first;
        }

        /// Its Bloom-filter requests.
        List<RangeFetch> bloomFilters() {
            return bloomFilters;
        }

        /// Its page-index requests.
        List<RangeFetch> index() {
            return index;
        }

        /// A unit of it waits for its page index: returns whether that starts its read, which
        /// happens once.
        boolean readIndex() {
            boolean first = !indexRead;
            indexRead = true;
            return first;
        }
    }

    private final JobScheduler scheduler;
    private final BatchPublisher publisher;
    private final ReadFailure readFailure;
    private final RangeFetcher fetcher;
    private final PageTracker tracker;
    private final HeaderScanner scanner;
    private final ColumnContext columns;
    private final BatchPlan batchPlan;
    private final List<Unit> units = new ArrayList<>();
    /// the rows a unit not yet planned is taken to keep, for the look-ahead
    private final KeptRowsEstimate keptEstimate;
    private int nextBatched;
    private long endSequence;
    private boolean listed;
    /// what statistics reported of each listed file, committed once the consumer reaches the file,
    /// and the files and units whose reports are committed: a unit's are once the consumer reaches
    /// it and it is planned, so a read that stops before a file or unit reports nothing of it
    private final List<FileReport> fileReports = new ArrayList<>();
    private int reportedFiles;
    private int reportedUnits;
    /// the unit holding the consumer's first unpublished row, as far as [#fileAt] has moved it,
    /// and the unit [#fileAt] found last for a sequence number past it
    private int consumerUnit;
    private int reachUnit;
    /// the units let go of: the consumer has passed them, and they are batched and reported
    private int passedUnits;

    private final RowGroupPruning pruning;
    /// plans a unit's pages and ranges once its page index has arrived
    private final PagePlanner pages;
    /// the rows the read's row limit leaves to list. Under a filter the budget counts the rows of
    /// row groups statistics prove to match, every row of which is returned, and the first one
    /// they leave undecided lifts it, as the batch plan's cap
    private long budget;
    private final boolean filteredRead;
    /// where the read's skip lands: the units before it are not listed
    private final PreparedRead.SkipLanding landing;
    /// what the read does with the indexes of the rows in their file
    private final RowOptions rowOptions;

    RowGroupPlanner(JobScheduler scheduler, RangeFetcher fetcher, BatchPublisher publisher, ReadFailure readFailure,
                    PageTracker tracker, HeaderScanner scanner, ColumnContext columns, BatchPlan batchPlan, boolean[] filterOnly, RowGroupPruning pruning,
                    long budget, boolean filteredRead, PreparedRead.SkipLanding landing, RowOptions rowOptions) {
        this.budget = budget;
        this.keptEstimate = new KeptRowsEstimate(batchPlan.capacity());
        this.filteredRead = filteredRead;
        this.landing = landing;
        this.rowOptions = rowOptions;
        this.pages = new PagePlanner(columns, filterOnly, rowOptions.excluded());
        this.pruning = pruning;
        this.scheduler = scheduler;
        this.publisher = publisher;
        this.readFailure = readFailure;
        this.fetcher = fetcher;
        this.tracker = tracker;
        this.scanner = scanner;
        this.columns = columns;
        this.batchPlan = batchPlan;
    }

    /// Lists `filtered`, the row groups of a file, `file`, that its statistics keep, as units
    /// behind those listed, each column's chunk at its ordinal in the file, and starts reading
    /// their Bloom filters and page indexes, a window of units at a time ([IndexWindow]). What
    /// reads the file's length runs before anything is listed, so a file that fails lists nothing.
    ///
    /// @param rowGroups every row group of the file, in file order
    /// @throws IOException if the file's length cannot be read
    void addFile(int fileIndex, InputFile file, FileSchema fileSchema, List<RowGroup> rowGroups,
                 RowGroupPruning.FilteredRowGroups filtered, FileColumnOrdinals ordinals) throws IOException {
        if (listed) {
            throw new IllegalStateException("A file is listed after the read's listing ended");
        }
        int from = units.size();
        List<UnitListing> listings = new ArrayList<>();
        List<IndexWindow.Member> members = new ArrayList<>();
        long budget = this.budget;
        long sequence = endSequence;
        FirstRows firstRows = rowOptions.needsIndexes() ? new FirstRows(file.name(), rowGroups) : null;
        for (RowGroupPruning.FilteredRowGroup kept : filtered.rowGroups()) {
            RowGroup rg = kept.rowGroup();
            if (budget <= 0) {
                break;
            }
            if (filteredRead && !kept.alwaysMatches()) {
                budget = Long.MAX_VALUE;
            }
            int position = kept.fileRowGroupIndex();
            if (rg.numRows() == 0 || fileIndex < landing.file()
                    || fileIndex == landing.file() && position < landing.rowGroup()) {
                continue;
            }
            boolean landed = fileIndex == landing.file() && position == landing.rowGroup();
            long leading = landed ? landing.leading() : 0;
            // the leading rows of a skip the plan cannot mask are read, and the reader drops them
            long first = landed ? landing.maskedRows() : 0;
            long end = leading + Math.min(rg.numRows() - leading, budget);
            ColumnChunk[] chunks = new ColumnChunk[columns.count()];
            for (int c = 0; c < columns.count(); c++) {
                chunks[c] = rg.columns().get(ordinals.fileOrdinal(columns.schema(c).columnIndex()));
            }
            UnitListing u = new UnitListing(file, fileIndex, fileSchema, ordinals, rg, kept.fileRowGroupIndex(),
                    from + listings.size(), sequence, firstRows == null ? 0 : firstRows.of(rg), kept.alwaysMatches(), kept.leafDecisions(), kept.bloomFilterColumns(),
                    chunks, first == 0 && end == rg.numRows() ? RowRanges.ALL : RowRanges.range(first, end));
            budget -= end - leading;
            sequence += rg.numRows();
            listings.add(u);
            members.add(member(u, kept));
        }
        List<IndexWindow> windows = members.isEmpty() ? List.of()
                : IndexWindow.plan(IndexWindow.budgetBytes(), file, members);
        // dictionary pruning's pages, requested with the window's Bloom filters whatever those
        // decide, each on its own and held by its unit alone (FETCH_PLANNING.md, Pruning reads)
        List<List<FileRange>> dictionaries = new ArrayList<>(listings.size());
        for (UnitListing u : listings) {
            dictionaries.add(u.storedInThisFile() ? RowGroupPruning.dictionaryRanges(u) : List.of());
        }
        if (filtered.event() != null) {
            fileReports.add(new FileReport(filtered.event(), endSequence));
        }
        this.budget = budget;
        endSequence = sequence;
        startWindows(file, from, listings, members, windows, dictionaries);
    }

    /// What `u`'s plan reads of its window: the OffsetIndex of each decoded column but a
    /// filter-only one in a unit statistics prove to match in full, the ColumnIndex of each column
    /// page filtering reads, and its Bloom filters; nothing where a chunk lies in another file,
    /// which fails the unit before any of them is read.
    private IndexWindow.Member member(UnitListing u, RowGroupPruning.FilteredRowGroup kept) {
        RowGroup rg = kept.rowGroup();
        if (!u.storedInThisFile()) {
            return new IndexWindow.Member(rg, kept.fileRowGroupIndex(), new BitSet(), new BitSet(), new BitSet());
        }
        BitSet columnIndexes = RowGroupPruning.columnIndexColumns(u);
        BitSet offsetIndexes = (BitSet) columnIndexes.clone();
        for (int c = 0; c < columns.count(); c++) {
            if (!pages.filterOnly(c) || !kept.alwaysMatches()) {
                offsetIndexes.set(u.columnOrdinals().fileOrdinal(columns.schema(c).columnIndex()));
            }
        }
        for (int o = offsetIndexes.nextSetBit(0); o >= 0; o = offsetIndexes.nextSetBit(o + 1)) {
            if (rg.columns().get(o).offsetIndexOffset() == null) {
                offsetIndexes.clear(o);
            }
        }
        return new IndexWindow.Member(rg, kept.fileRowGroupIndex(), offsetIndexes, columnIndexes, u.bloomFilterColumns());
    }

    /// Adds the units of `listings`, the first at `from`, a window at a time: fetches the
    /// dictionary pages each one's pruning reads and the window's Bloom filters, and starts each.
    private void startWindows(InputFile file, int from, List<UnitListing> listings, List<IndexWindow.Member> members,
                              List<IndexWindow> windows, List<List<FileRange>> dictionaries) {
        int first = from;
        for (IndexWindow window : windows) {
            int count = window.memberCount();
            WindowFetch w = new WindowFetch(listings.get(first - from), ranges(file, window.bloomFilterRanges(), count),
                    ranges(file, window.indexRanges(), count));
            for (int i = first; i < first + count; i++) {
                UnitListing u = listings.get(i - from);
                IndexWindow.Member m = members.get(i - from);
                List<RangeFetch> pruningPages = ranges(file, dictionaries.get(i - from), 1);
                request(u, pruningPages);
                units.add(new Unit.Listed(u, m.offsetIndexColumns(), m.columnIndexColumns(), w, pruningPages));
                keptEstimate.listed(u.metaData().numRows());
            }
            request(w.first(), w.bloomFilters());
            for (int i = first; i < first + count; i++) {
                start((Unit.Listed) units.get(i));
            }
            first += count;
        }
    }

    /// Fetches of `requests` of `file` in file order, each held by `readers`, sliced where the file
    /// holds them.
    private static List<RangeFetch> ranges(InputFile file, List<FileRange> requests, int readers) {
        List<RangeFetch> ranges = new ArrayList<>(requests.size());
        for (FileRange range : requests.stream().sorted(Comparator.comparingLong(FileRange::start)).toList()) {
            RangeFetch r = RangeFetch.of(file, range);
            for (int i = 0; i < readers; i++) {
                r.addReader();
            }
            ranges.add(r);
        }
        return ranges;
    }

    /// Fetches `ranges` at `u`'s sequence number.
    private void request(UnitListing u, List<RangeFetch> ranges) {
        for (RangeFetch r : ranges) {
            fetcher.fetch(u.file(), r, u.base());
        }
    }

    /// Runs `then` once `ranges` have arrived: waits for the first it lacks and, woken, looks again.
    private void whenArrived(UnitListing u, List<RangeFetch> ranges, Runnable then) {
        RangeFetch missing = RangeFetch.firstMissing(ranges);
        if (missing == null) {
            then.run();
        }
        else if (missing.output().failure() != null) {
            fail(u, missing.output().failure() instanceof IOException e ? new IOException(
                    ExceptionContext.filePrefix(u.file().name()) + "Failed to fetch metadata for row group "
                            + u.rowGroup(), e) : missing.output().failure());
        }
        else {
            missing.output().whenEnded(() -> whenArrived(u, ranges, then));
        }
    }

    /// The pruning of `l`, whose Bloom filters and dictionaries have arrived: its read steps read
    /// the window's Bloom filters, then the dictionary bytes fetched for it, and record what they
    /// lack.
    private static Unit.BloomAndDictionaryPruning pruning(Unit.Listed l) {
        List<RangeFetch> fetched = new ArrayList<>(l.dictionaries());
        List<FileRange> missing = new ArrayList<>();
        String reason = "rg=" + l.listing().rowGroup() + " pruning";
        List<RangeFetch> bloomFilters = l.window().bloomFilters();
        ByteSource bytes = (offset, length) -> {
            ByteBuffer found = RangeFetch.read(bloomFilters, offset, length);
            if (found == null) {
                found = RangeFetch.read(fetched, offset, length);
            }
            if (found == null) {
                missing.add(new FileRange(offset, length, reason));
            }
            return found;
        };
        return new Unit.BloomAndDictionaryPruning(l, new RowGroupPruning.Inputs(), fetched, missing, bytes);
    }

    /// Starts a unit just listed: one its Bloom filters and dictionaries may drop is pruned once
    /// they have arrived; one they cannot drop waits for its page index at once.
    private void start(Unit.Listed l) {
        if (!RowGroupPruning.undecided(l.listing())) {
            awaitIndex(new Unit.AwaitingIndex(l, null, List.of()));
            return;
        }
        List<RangeFetch> reads = new ArrayList<>(l.window().bloomFilters());
        reads.addAll(l.dictionaries());
        whenArrived(l.listing(), reads, () -> prune(pruning(l)));
    }

    /// Reads `p`'s Bloom filters and the dictionary pages its evaluation may consult, on a job: what
    /// the window did not bring, a filter or page read header first, is fetched and it reads again,
    /// until it holds them all. Then evaluates them once: in the same job where no dictionary parse
    /// needs a charge, which is every parse within [DecodeBuffers#RETAINED_BYTES], and otherwise on
    /// a job charged for them ([#evaluate]).
    private void prune(Unit.BloomAndDictionaryPruning p) {
        set(p);
        UnitListing u = p.listing();
        p.missing().clear();
        scheduler.add(new JobScheduler.Job<>(u.base(), 0, planKind(u), null, buffers -> {
            // its chunks lie in the file before a dictionary of them is read
            pages.extents(u);
            pruning.read(u, p.bytes(), p.inputs());
            boolean uncharged = p.missing().isEmpty() && RowGroupPruning.parseBytes(u, p.inputs()) == 0;
            return Optional.ofNullable(uncharged ? pruning.evaluate(u, p.inputs()) : null);
        }, arrival -> {
            if (arrival.isPresent()) {
                pruned(p, arrival.get());
            }
            else if (p.missing().isEmpty()) {
                evaluate(p);
            }
            else {
                List<RangeFetch> more = ranges(u.file(), p.missing(), 1);
                p.fetched().addAll(more);
                p.fetched().sort(Comparator.comparingLong(r -> r.range().start()));
                request(u, more);
                whenArrived(u, more, () -> prune(p));
            }
        }, t -> fail(u, t)));
    }

    /// Evaluates `p`'s Bloom filters and dictionaries once, where a dictionary parse it may run
    /// exceeds [DecodeBuffers#RETAINED_BYTES], on a job charged those parses, from the headers
    /// [#prune] parsed: R holds them while it runs, unless need forces it, so that the dictionary
    /// pruning of several row groups parses such dictionaries at once only within R.
    private void evaluate(Unit.BloomAndDictionaryPruning p) {
        UnitListing u = p.listing();
        long cost = RowGroupPruning.parseBytes(u, p.inputs());
        scheduler.add(new JobScheduler.Job<>(u.base(), cost, planKind(u), cost > 0 ? new Charge() : null,
                buffers -> pruning.evaluate(u, p.inputs()), arrival -> pruned(p, arrival),
                t -> fail(u, t)));
    }

    /// `p`'s Bloom filters and dictionaries decided: a unit they dropped is planned with no row,
    /// one they kept waits for its page index.
    private void pruned(Unit.BloomAndDictionaryPruning p, RowGroupPruning.Arrival arrival) {
        List<Event> events = arrival.dropEvent() == null ? List.of() : List.of(arrival.dropEvent());
        if (arrival.dropped()) {
            set(new Unit.Planned(p.listing(), UnitPlan.empty(columns.count(), RowRanges.NONE), events));
            batchPlanned();
            return;
        }
        awaitIndex(new Unit.AwaitingIndex(p.listed(), p.inputs().decoded(), events));
    }

    /// `a` waits for its window's page index and is planned once it has arrived. The first unit of
    /// the window to wait requests it, at the window's first unit's sequence number, at or below
    /// every unit that may wait for it.
    private void awaitIndex(Unit.AwaitingIndex a) {
        set(a);
        WindowFetch w = a.listed().window();
        if (w.readIndex()) {
            request(w.first(), w.index());
        }
        whenArrived(a.listing(), w.index(), () -> plan(a));
    }

    /// Replaces the unit's state with `u`, returning the ranges its state held that `u` does not.
    private void set(Unit u) {
        List<RangeFetch> kept = u.holds();
        List<RangeFetch> done = new ArrayList<>();
        for (RangeFetch r : units.get(u.listing().index()).holds()) {
            if (!kept.contains(r)) {
                done.add(r);
            }
        }
        fetcher.readersDone(done);
        units.set(u.listing().index(), u);
        if (u instanceof Unit.Planned p) {
            keptEstimate.planned(p.listing().index(), p.keptRows(), p.listing().metaData().numRows());
        }
    }

    /// `u`'s pruning or plan failed with `t`: it returns what its state held, and the read fails
    /// at its first row, with the row group as the failure's context where it has none of its own.
    private void fail(UnitListing u, Throwable t) {
        set(new Unit.Failed(u));
        readFailure.failAt(u.base(), switch (t) {
            case PagePlanner.ExcludedRowsException e -> e.withContext(u);
            case Exception e -> columns.withContext(e, u.file().name(), u.rowGroup());
            default -> t;
        });
    }

    /// Whether the read's row limit leaves rows to list.
    boolean budgetLeft() {
        return budget > 0;
    }

    /// Every file is listed, or the listing failed: no unit follows those listed.
    void listed() {
        listed = true;
    }

    /// The sequence number below which every batch has been added.
    long batchedSequence() {
        return nextBatched < units.size() ? units.get(nextBatched).listing().base() : endSequence;
    }

    /// The sequence number `rows` kept rows past the batched units end at, the units not batched
    /// counted in unit order: a planned unit by the rows it reads, one not yet planned by the rows
    /// it is taken to keep ([KeptRowsEstimate]), and past the units listed every row.
    long sequencePastBatched(long rows) {
        return keptEstimate.sequencePast(nextBatched, i -> units.get(i).listing().base(), endSequence, rows);
    }

    /// The file of the unit holding `sequence`, `-1` where none is listed; `consumer` where
    /// `sequence` is the consumer's first unpublished row, which only moves on, else a sequence
    /// number at or past it, the read's reach, which mostly moves on. Each is found from the unit
    /// found last for it, so a call costs the units its sequence number has moved over.
    int fileAt(long sequence, boolean consumer) {
        int i = consumer ? consumerUnit : Math.max(reachUnit, consumerUnit);
        while (i < units.size() && endOf(i) <= sequence) {
            i++;
        }
        while (i > consumerUnit && endOf(i - 1) > sequence) {
            i--;
        }
        if (consumer) {
            consumerUnit = i;
        }
        else {
            reachUnit = i;
        }
        return i < units.size() ? units.get(i).listing().fileIndex() : -1;
    }

    /// The sequence number past unit `i`'s rows.
    private long endOf(int i) {
        UnitListing u = units.get(i).listing();
        return u.base() + u.metaData().numRows();
    }

    boolean allBatched() {
        return listed && nextBatched == units.size();
    }

    long endSequence() {
        return endSequence;
    }

    /// Plans `a` on a job, its page index arrived.
    private void plan(Unit.AwaitingIndex a) {
        UnitListing u = a.listing();
        List<RangeFetch> index = a.listed().window().index();
        // the page filtering events, filled by the job
        List<Event> events = new ArrayList<>();
        scheduler.add(new JobScheduler.Job<>(u.base(), 0, planKind(u), null, buffers -> pages.plan(a, index, events), plan -> {
            List<Event> all = new ArrayList<>(a.events());
            all.addAll(events);
            set(new Unit.Planned(u, plan, List.copyOf(all)));
            batchPlanned();
        }, t -> fail(u, t)));
    }

    /// The kind of `u`'s pruning and plan jobs: planning ahead leads to fetches, whose latency it
    /// hides; the plan of a unit whose file holds every byte leads to none, and is held to the
    /// look-ahead like the decodes it leads to, so that the read does not hold every unit's pages
    /// at once.
    private static JobScheduler.Kind planKind(UnitListing u) {
        return HeldBytes.inMemory(u.file()) ? JobScheduler.Kind.DECODE : JobScheduler.Kind.PLAN;
    }

    /// Commits what pruning reports of the files and units the consumer has reached, its first
    /// unpublished row at `sequence`, and lets go of the units the consumer has passed.
    void report(long sequence) {
        for (; reportedFiles < fileReports.size() && fileReports.get(reportedFiles).base() <= sequence; reportedFiles++) {
            fileReports.get(reportedFiles).event().commit();
        }
        for (; reportedUnits < units.size() && events(units.get(reportedUnits)) != null
                && units.get(reportedUnits).listing().base() <= sequence; reportedUnits++) {
            events(units.get(reportedUnits)).forEach(Event::commit);
        }
        // a unit is read by the cursors from the consumer's, the next to report and the next to
        // batch on: one before all three is let go of, its plan with it
        for (int last = Math.min(consumerUnit, Math.min(reportedUnits, nextBatched)); passedUnits < last; passedUnits++) {
            units.set(passedUnits, null);
        }
    }

    /// What `u`'s pruning reports, `null` before it is planned.
    private static List<Event> events(Unit u) {
        return switch (u) {
            case Unit.Planned p -> p.events();
            case Unit.Batched i -> i.events();
            default -> null;
        };
    }

    /// A file's statistics report, and the sequence number of its first row.
    private record FileReport(Event event, long base) {
    }

    /// Charges the dictionary `u`'s dictionary pruning decoded for `column` as the column takes it,
    /// against the batches `u` places; a charge over the read's limit fails the read at the unit.
    private void chargePreloaded(Unit.Batched u, int column, Dictionary dictionary) {
        try {
            columns.workingSet(column, u).dictionary(dictionary);
        }
        catch (RuntimeException e) {
            readFailure.failAt(u.listing().base(), column, columns.withContext(column, e, u.listing().file().name(),
                    u.listing().rowGroup(), ExceptionContext.UNKNOWN_PAGE));
        }
    }

    /// A unit is planned: batches the units planned in unit order, up to the read's failure.
    private void batchPlanned() {
        while (nextBatched < units.size() && units.get(nextBatched) instanceof Unit.Planned p
                && p.listing().base() < readFailure.sequence()) {
            nextBatched++;
            takeBatches(p);
        }
    }

    /// Takes the unit's parts from the batch plan and hands them to [BatchPublisher], which makes
    /// each batch they start as the read reaches it, the unit's first part continuing the batch the
    /// unit before left open where the plan says so; then hands its pages and ranges to
    /// [PageTracker].
    private void takeBatches(Unit.Planned planned) {
        UnitListing u = planned.listing();
        BatchPlan.RowGroupParts parts;
        try {
            parts = batchPlan.plan(u.index(), u.fileIndex(), u.file().name(), u.alwaysMatches(),
                    planned.keptRows(), u.base());
        }
        catch (ParquetReadException e) {
            // a row count the plan cannot take: the read fails at the unit's first row, and no unit
            // after it is batched
            readFailure.failAt(u.base(), columns.withContext(e, u.file().name(), u.rowGroup()));
            return;
        }
        // a unit with no parts (it keeps no row, or lies past the read's row limit) reads no page
        Unit.Batched p = new Unit.Batched(u, parts.partCount() == 0
                ? UnitPlan.empty(columns.count(), planned.plan().rows()) : planned.plan(), parts, planned.events());
        set(p);
        if (parts.endsRead()) {
            // the row cap ends the read in it: no further file is listed
            budget = 0;
        }
        BitSet skipped = new BitSet(columns.count());
        for (int c = 0; c < columns.count(); c++) {
            if (pages.skips(u, c)) {
                skipped.set(c);
            }
        }
        publisher.add(parts, skipped, rowOptions.reported()
                ? new RowIndexes.UnitRows(u.firstRow(), planned.plan().rows()) : null);
        for (int c = 0; c < columns.count(); c++) {
            if (p.plan().dictionaries()[c] instanceof DictionaryPlan.Preloaded preloaded) {
                chargePreloaded(p, c, preloaded.values());
            }
        }
        scanner.scan(p, tracker.track(p, skipped));
    }

    /// The index of the first row of each row group of a file, asked for in file order. A row
    /// group is found by its identity, since two of a file can be equal.
    static final class FirstRows {

        private final String fileName;
        private final List<RowGroup> rowGroups;
        private int index;
        private long firstRow;

        /// @param rowGroups every row group of the file, in file order
        FirstRows(String fileName, List<RowGroup> rowGroups) {
            this.fileName = fileName;
            this.rowGroups = rowGroups;
        }

        /// The index of the first row of `rowGroup`.
        ///
        /// @throws IllegalArgumentException if `rowGroup` is not one of the file's, or lies before
        ///         one asked for earlier
        /// @throws ParquetReadException if the row groups before it hold more rows than a `long` counts
        long of(RowGroup rowGroup) {
            while (index < rowGroups.size() && rowGroups.get(index) != rowGroup) {
                long rows = rowGroups.get(index).numRows();
                if (rows > Long.MAX_VALUE - firstRow) {
                    throw new ParquetReadException(ExceptionContext.filePrefix(fileName) + "Malformed Parquet metadata: "
                            + "the row counts of the file's row groups overflow a long at row group " + index);
                }
                firstRow += rows;
                index++;
            }
            if (index == rowGroups.size()) {
                throw new IllegalArgumentException("The row group is not one of the file's from the last asked for on");
            }
            return firstRow;
        }
    }
}
