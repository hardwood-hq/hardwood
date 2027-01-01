/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.engine;

import java.io.Closeable;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.BooleanSupplier;

import dev.hardwood.internal.ExceptionContext;
import dev.hardwood.internal.Failures;
import dev.hardwood.internal.HardwoodContextImpl;
import dev.hardwood.internal.predicate.PageDropPredicates;
import dev.hardwood.internal.predicate.ResolvedPredicate;
import dev.hardwood.internal.predicate.matcher.ColumnBatchMatcher;
import dev.hardwood.internal.predicate.matcher.DictionaryBinaryBatchMatcher;
import dev.hardwood.internal.reader.batch.BatchExchange;
import dev.hardwood.internal.reader.batch.BatchHolders;
import dev.hardwood.internal.reader.batch.BatchValueForm;
import dev.hardwood.internal.reader.batch.NestedLevelComputer;
import dev.hardwood.internal.reader.fetch.CoalescingPolicy;
import dev.hardwood.internal.reader.memory.InternalProperty;
import dev.hardwood.internal.reader.memory.WorkingSet;
import dev.hardwood.internal.reader.plan.BatchPlan;
import dev.hardwood.internal.reader.step.ReadQueue;
import dev.hardwood.internal.schema.ProjectedSchema;
import dev.hardwood.schema.ColumnSchema;
import dev.hardwood.schema.FileSchema;

/// Runs one read of a [dev.hardwood.reader.ParquetFileReader], for its column reads and its row
/// reads, started by its [PreparedRead] once the reader's columns exist: builds the read's parts, which plan, fetch and decode the row groups of its files and
/// publish them into its exchange, hands the consumer's polls to them, and closes them.
/// The parts each own their state:
///
/// - [FooterReader] reads the footers of the files after the first and lists them in order.
/// - [RowGroupPlanner] moves each row group's [Unit] through its states: lists it, prunes it by its
///   Bloom filters and dictionaries, plans its pages and ranges once its page index has arrived,
///   batches the units in order, and commits what pruning reports once the consumer reaches it.
/// - [RangeFetcher] fetches each range the read requests ([RangeFetch]) and releases it once its
///   last reader is done.
/// - [HeaderScanner] scans each column chunk without an OffsetIndex header by header.
/// - [PageTracker] tracks each page of a batched unit ([TrackedPage]) until its bytes and its dictionary
///   are there, a flat page from its placement on, and starts its decode then.
/// - [CellWriter] writes each column's pages into the cells of the batch plan: places them in page
///   order, decodes and fills them, and completes the cells into batches.
/// - [ColumnContext] gives every part each decoded column's schema, working set and failure context.
/// - [BatchPublisher] publishes the read's batches in row order, and its end or its failure.
/// - [JobScheduler] decides which job starts next, by one priority within three bounds.
/// - [ReadDriver] runs the jobs and applies their results under the read's one lock.
///
/// A failure, of a footer, a file's listing, a row group's planning or a page, is placed at its
/// row in the read's one [ReadFailure], an item the parts report to; `reconcile()` settles it, and
/// the read publishes every batch before it and then ends with it.
///
/// A read with a row limit lists row groups until the limit is covered and truncates the pages past
/// it; once every column has placed its last row, the read plans nothing more.
public final class ReadEngine implements Closeable {

    public static final String FETCH_AHEAD_BYTES_PROPERTY = "hardwood.internal.fetchAheadBytes";

    /// F without the override. It counts bytes fetched and not yet consumed, arrived ones included,
    /// so it is set independently of the largest request ([CoalescingPolicy#maxSpanBytes()]): it
    /// bounds how many requests are in flight while decoding lags behind the fetches.
    private static final long DEFAULT_FETCH_AHEAD_BYTES = 256L * 1024 * 1024;

    /// Batch byte budgets a read decodes at most ahead of its first unpublished row (READ_PIPELINE.md,
    /// the look-ahead).
    public static final int CAP_BUDGETS = 8;

    private final ReadDriver driver;
    private final BatchPublisher publisher;
    private final RowGroupPlanner planner;
    private final FooterReader footers;
    private final CellWriter cells;
    /// each decoded column's schema, working set and failure context
    private final ColumnContext columns;
    private final PageTracker tracker;
    private final ReadFailure readFailure = new ReadFailure();
    private final BatchExchange exchange;
    private final Runnable closeListener;
    /// the read's row the columns' held dictionaries were last dropped before; under the lock
    private long heldDictionariesDroppedBefore;

    /// Starts `read`'s decoded columns; see [PreparedRead#start]. Closes what it started where its
    /// first file's listing fails, before the failure propagates.
    ReadEngine(PreparedRead read, List<NestedLevelComputer.Layers> layers,
               boolean fixedListFastPathEnabled, int batchSize,
               long budgetRows,
               List<BatchHolders> holders, ColumnBatchMatcher[] filters, Runnable closeListener)
            throws IOException {
        this.closeListener = closeListener;
        HardwoodContextImpl context = read.context();
        FileSchema schema = read.schema();
        ResolvedPredicate filter = read.filter();
        ProjectedSchema decoded = read.projection().decoded();
        long limit = read.limit();
        // a context of zero threads runs the read's CPU jobs on a queue of its own
        ReadQueue readQueue = context.hasPool() ? null : new ReadQueue(context);
        int n = decoded.getProjectedColumnCount();
        ColumnSchema[] schemas = new ColumnSchema[n];
        BatchValueForm[] forms = new BatchValueForm[n];
        boolean[] filterOnly = new boolean[n];
        List<BatchHolders> started = new ArrayList<>(n);
        for (int c = 0; c < n; c++) {
            schemas[c] = schema.getColumn(decoded.toOriginalIndex(c));
            forms[c] = BatchValueForm.ofRead(schemas[c]);
            filterOnly[c] = read.projection().isFilterOnly(c);
            String name = schemas[c].name();
            started.add(holders != null ? holders.get(c) : layers.get(c) != null
                    ? BatchHolders.nested(name) : BatchHolders.flat(name, batchSize));
        }
        driver = new ReadDriver(context, readQueue, fetchAheadBytes(),
                this::reconcile, t -> readFailure.failAt(0, t), this::abandon);
        exchange = new BatchExchange(new Published(), driver.tasks(), readQueue);
        JobScheduler scheduler = driver.scheduler();
        RangeFetcher fetcher = new RangeFetcher(scheduler);
        publisher = new BatchPublisher(fetcher, readFailure, exchange, n, batchSize, CAP_BUDGETS * budgetRows);
        columns = new ColumnContext(schemas, forms, layers, new WorkingSet(outcomeTables(filters, n)),
                read.files().footersSupplied());
        cells = new CellWriter(scheduler, publisher, readFailure, columns, started, fixedListFastPathEnabled,
                batchSize, context.decompressorFactory(), context.openPageScratch(), filters);
        tracker = new PageTracker(scheduler, fetcher, publisher, readFailure, cells, columns, context,
                budgetRows);
        HeaderScanner scanner = new HeaderScanner(scheduler, fetcher, tracker, cells, columns, readFailure,
                read.pruning().prunesByMetadata() ? PageDropPredicates.byColumn(filter) : Map.of());
        planner = new RowGroupPlanner(scheduler, fetcher, publisher, readFailure, tracker, scanner, columns,
                new BatchPlan(batchSize, BatchPlan.endsBatchesAtRowGroupBoundaries(forms),
                        filter != null, BatchPlan.raiseCap(limit, read.leadingRows())), filterOnly,
                read.pruning(), limit > 0 ? limit : Long.MAX_VALUE, filter != null, read.landing(),
                read.rowOptions());
        footers = new FooterReader(read.files(), scheduler, planner, readFailure, read.compatibility(), filter,
                read.pruning(), limit > 0, driver::submitOrAbandon);
        try {
            driver.runLocked(() -> {
                try {
                    footers.start(read.file(), schema, read.firstKept(), read.firstOrdinals());
                }
                catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
            });
        }
        catch (UncheckedIOException e) {
            IOException failure = ExceptionContext.unwrap(e);
            closeAfter(failure);
            throw failure;
        }
        catch (RuntimeException | Error e) {
            closeAfter(e);
            throw e;
        }
    }

    /// F: [#DEFAULT_FETCH_AHEAD_BYTES] unless overridden through [#FETCH_AHEAD_BYTES_PROPERTY]. A
    /// value that is not a non-negative byte count is rejected rather than replaced by the default.
    static long fetchAheadBytes() {
        return InternalProperty.longValue(FETCH_AHEAD_BYTES_PROPERTY, DEFAULT_FETCH_AHEAD_BYTES, 0,
                "a non-negative byte count");
    }

    /// Fails the read's stream with `t` without allocating ([BatchExchange#abandon]).
    private void abandon(Throwable t) {
        exchange.abandon(t);
    }

    /// The exchange the consumer takes the read's batches from.
    public BatchExchange exchange() {
        return exchange;
    }

    /// What the exchange asks of the read as the consumer takes and waits for its batches.
    private final class Published implements BatchExchange.Read {

        @Override
        public void roomMade() {
            driver.submitOrAbandon(ReadDriver.POLL_AGAIN);
        }

        @Override
        public void checkProgress(BooleanSupplier waiting) {
            driver.checkProgress(this::awaited, waiting);
        }

        @Override
        public String awaitedColumn() {
            return driver.underLock(this::awaited);
        }

        private String awaited() {
            return columns.schema(publisher.awaitedColumn()).name();
        }
    }

    /// Ends or seals the columns' placement where the read has reached its end or a failure
    /// between units, publishes what can be, and says where the consumer stands; under the lock.
    private JobScheduler.Position reconcile() {
        // first, so that the pages made ready count among the pending work below
        tracker.flush();
        long batchedTo = planner.batchedSequence();
        if (planner.allBatched() && !readFailure.failed()) {
            cells.end();
        }
        if (readFailure.failed() || cells.allPlacementEnded()) {
            footers.end();
        }
        if (planner.allBatched()) {
            cells.expectBatches();
        }
        settleFailure(batchedTo);
        publisher.publish(batchedTo, planner.allBatched());
        JobScheduler.Position at = publisher.position(batchedTo, planner::sequencePastBatched);
        if (cells.allPlacementEnded()) {
            // no column takes a further page: nothing of a unit not batched starts, neither its
            // pruning, plan and index fetches nor a footer past it
            at = at.endingAt(batchedTo - 1);
        }
        // footers start ahead of the file the read's data has reached, which F bounds, or of the
        // consumer's need where that is further: the data never waits for a footer F would let
        // it fetch
        footers.advance(publisher.firstUnpublished(batchedTo), Math.max(at.need(), driver.scheduler().fetchedTo() + 1));
        if (readFailure.sequence() < at.end()) {
            // a file whose footer was loaded already was listed as it started, and failed the read:
            // with no job in flight, nothing else would settle that failure
            return reconcile();
        }
        planner.report(publisher.firstUnpublished(batchedTo));
        // a dictionary not charged yet lies in a batch not published yet; that row
        // moves once per batch, and the drop visits every column
        long firstUnpublishedReadRow = publisher.firstUnpublishedReadRow();
        if (firstUnpublishedReadRow > heldDictionariesDroppedBefore) {
            columns.dropHeldDictionariesBefore(firstUnpublishedReadRow);
            heldDictionariesDroppedBefore = firstUnpublishedReadRow;
        }
        return footers.awaitsNext() ? at.awaitingFooter() : at;
    }

    /// Settles the read's failure once no work at or before its row is left. The columns that reached
    /// it first stop and seal the batches that end there, which can add fills of earlier rows that
    /// can fail in turn and are waited for.
    private void settleFailure(long batchedTo) {
        long failedAt = readFailure.sequence();
        if (!readFailure.failed() || readFailure.settled() || driver.scheduler().pendingThrough(failedAt)) {
            return;
        }
        cells.stopAt(failedAt, batchedTo >= failedAt);
        if (!driver.scheduler().pendingThrough(failedAt)) {
            readFailure.settle();
        }
    }

    /// The sequence number below which every unit is batched. Visible for testing.
    long batchedSequence() {
        long[] sequence = new long[1];
        driver.runLocked(() -> sequence[0] = planner.batchedSequence());
        return sequence[0];
    }

    /// Stops the read and waits until no job of it is in flight, then releases what it holds.
    /// Interrupts nothing. Idempotent.
    @Override
    public void close() {
        driver.close(exchange::stop);
        // under the lock, beside another read's load ending, which then starts nothing
        driver.runLocked(footers::close);
        closeListener.run();
    }

    /// Closes the read after `failure` ended its start or the build of its reader, adding a failure
    /// of the close to `failure` as suppressed.
    public void closeAfter(Throwable failure) {
        try {
            close();
        }
        catch (RuntimeException | Error closeFailure) {
            Failures.addSuppressed(failure, closeFailure);
        }
    }

    /// Waits until no job of the read is in flight, running the read's queue meanwhile on a context
    /// of zero threads, for tests.
    public void awaitQuiescent() {
        driver.awaitIdle();
    }

    /// Per decoded column, the outcome tables its filter fragment keeps beside each dictionary.
    private static int[] outcomeTables(ColumnBatchMatcher[] filters, int columns) {
        int[] tables = new int[columns];
        for (int c = 0; filters != null && c < Math.min(columns, filters.length); c++) {
            tables[c] = DictionaryBinaryBatchMatcher.tables(filters[c]);
        }
        return tables;
    }
}
