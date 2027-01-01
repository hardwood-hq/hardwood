/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.engine;

import java.util.ArrayList;
import java.util.BitSet;
import java.util.List;
import java.util.function.LongUnaryOperator;

import dev.hardwood.internal.reader.batch.BatchExchange;
import dev.hardwood.internal.reader.batch.RowIndexes;
import dev.hardwood.internal.reader.pipeline.BatchCell;
import dev.hardwood.internal.reader.plan.BatchPlan;

/// Keeps a read's batches in plan order and publishes them: it records where each column's
/// placement opens its next cell, publishes each batch every column has completed into the
/// read's exchange in row order, holds the ranges a batch's pages were decoded from until it is
/// published, and ends the read with its failure ([ReadFailure]) once settled, at the first
/// batch whose rows reach the failure's row. Used under the read's lock.
///
/// A batch is made as the read reaches it, not as its unit is batched: by a placement opening a
/// cell in it, or by a column that reads its unit publishing up to it; the consumer's position
/// reads the sequence number of a batch not yet made from its unit's parts. Each unit's batches are
/// placed by arithmetic on its parts, so none needs the batches before it made, and the batches a
/// read holds follow the rows its pages deliver, at most one batch ahead of them, rather than the
/// rows a footer declares, which no page has confirmed yet. A column that skips a unit passes its
/// batches without making them until the read's failure has settled; it then makes them up to the
/// first one reaching the failure's row, which the failure bounds by the rows delivered.
final class BatchPublisher {

    /// A batched unit, and the batches made of those it starts.
    private static final class Span {
        private final BatchPlan.RowGroupParts parts;
        private final BitSet skipped;
        /// the rows of the unit its parts cut; `null` in a read that reports no row indexes
        private final RowIndexes.UnitRows rows;
        /// the index of the first batch it starts
        private final long firstIndex;
        /// the part its first batch starts at: `1` where its first part continues the batch
        /// the unit before left open, which that part extends
        private final int firstPart;
        /// the batches it starts made so far, in order from its first; `null` once
        /// published
        private final List<Batch> made = new ArrayList<>();
        /// the batches of `made` published, from its first
        private int dropped;
        /// whether its first part has extended the batch it continues
        private boolean continued;

        Span(BatchPlan.RowGroupParts parts, BitSet skipped, RowIndexes.UnitRows rows, long firstIndex) {
            this.parts = parts;
            this.skipped = skipped;
            this.rows = rows;
            this.firstIndex = firstIndex;
            this.firstPart = parts.continuedRows() != 0 ? 1 : 0;
        }

        /// The number of batches it starts.
        int count() {
            return parts.partCount() - firstPart;
        }

        /// The index past its last batch.
        long end() {
            return firstIndex + count();
        }

        boolean continues() {
            return firstPart == 1;
        }

        boolean madeAll() {
            return made.size() == count();
        }

        /// The sequence number its part `part` starts at.
        long sequence(int part) {
            return parts.sequence(parts.rowsBefore(part));
        }

        /// Makes its next batch, of `columns` columns.
        Batch makeNext(int columns) {
            int part = firstPart + made.size();
            Batch b = new Batch(parts.fileIndex(), sequence(part), parts.readRow(parts.rowsBefore(part)), columns);
            take(b, part);
            made.add(b);
            return b;
        }

        /// Takes its part `part` into `b`: extends it to the part's end and marks the
        /// columns that skip it.
        void take(Batch b, int part) {
            b.extendTo(sequence(part) + parts.partRows(part));
            if (rows != null) {
                b.takeRows(rows, parts.rowsBefore(part), parts.partRows(part));
            }
            for (int c = skipped.nextSetBit(0); c >= 0; c = skipped.nextSetBit(c + 1)) {
                b.completed(c);
            }
        }

        /// Whether every batch it starts is made and published, and it has
        /// extended the batch it continues.
        boolean done() {
            return madeAll() && dropped == made.size() && (!continues() || continued);
        }
    }

    private final RangeFetcher fetcher;
    private final BatchExchange exchange;
    private final int batchRows;
    /// the rows a decode may start past the first row not published
    private final long capRows;
    private final int columns;
    /// the batched units, in unit order, from the first not done at index `firstSpan`
    private final List<Span> spans = new ArrayList<>();
    private int firstSpan;
    /// the position [#spanOf] found last: the read asks for the span of the head and of the
    /// consumer's next batch on each reconcile, which mostly lie in one span or the next
    private int lastSpan;
    /// the last unit batched that starts a batch, whose last batch a unit batched after it may
    /// continue; `null` before any
    private Span lastStarting;
    /// the index past the last batch of every unit batched
    private long planned;
    /// per column, the batches of the units batched that skip it, which it opens no cell in
    private final long[] skippedBatches;
    /// the rows every unit batched keeps, from the read's first
    private long keptBatched;
    /// per column, the next batch its placement opens a cell in
    private final long[] opened;
    /// the next batch to publish, the one the consumer takes next
    private long head;
    private final ReadFailure readFailure;

    BatchPublisher(RangeFetcher fetcher, ReadFailure readFailure, BatchExchange exchange, int columns,
                   int batchRows, long capRows) {
        this.fetcher = fetcher;
        this.readFailure = readFailure;
        this.exchange = exchange;
        this.batchRows = batchRows;
        this.capRows = capRows;
        this.columns = columns;
        this.opened = new long[columns];
        this.skippedBatches = new long[columns];
    }

    /// A unit is batched: its parts are `parts`, its first row at sequence number `parts.base()`,
    /// and the columns in `skipped` are not read in it. A first part that continues the batch the
    /// unit before left open extends it as soon as that batch is made.
    ///
    /// @param rows the unit's rows as indexes in the file; `null` in a read that reports none
    void add(BatchPlan.RowGroupParts parts, BitSet skipped, RowIndexes.UnitRows rows) {
        if (parts.partCount() == 0) {
            return;
        }
        Span span = new Span(parts, skipped, rows, planned);
        keptBatched = parts.readRow(parts.plannedRows());
        if (span.continues()) {
            if (lastStarting == null) {
                throw new IllegalStateException("A row group continues a batch that is not open");
            }
            if (lastStarting.madeAll()) {
                continueBatch(lastStarting, span);
            }
        }
        spans.add(span);
        if (span.count() > 0) {
            lastStarting = span;
        }
        planned = span.end();
        for (int c = skipped.nextSetBit(0); c >= 0; c = skipped.nextSetBit(c + 1)) {
            skippedBatches[c] += span.count();
        }
    }

    /// The batches the column opens a cell in at most, over the units batched.
    long batches(int column) {
        return planned - skippedBatches[column];
    }

    /// Extends `owner`'s last batch by `span`'s first part.
    private void continueBatch(Span owner, Span span) {
        Batch last = owner.made.getLast();
        if (last == null) {
            throw new IllegalStateException("A row group continues a published batch");
        }
        span.take(last, 0);
        span.continued = true;
    }

    /// The position in `spans` of the span holding batch `i`, which a unit batched holds: the one
    /// found last or the next where either holds it, else found by a search.
    private int spanOf(long i) {
        if (holds(lastSpan, i)) {
            return lastSpan;
        }
        if (holds(lastSpan + 1, i)) {
            return ++lastSpan;
        }
        lastSpan = searchSpan(i);
        return lastSpan;
    }

    /// Whether the span at position `p` is the last that starts at or before batch `i`.
    private boolean holds(int p, long i) {
        return p >= firstSpan && p < spans.size() && spans.get(p).firstIndex <= i
                && (p + 1 == spans.size() || spans.get(p + 1).firstIndex > i);
    }

    /// The position in `spans` of the span holding batch `i`, found by a search.
    private int searchSpan(long i) {
        // the last span that starts at or before i; spans that start no batch share their index
        // with the span after them
        int low = firstSpan;
        int high = spans.size() - 1;
        while (low < high) {
            int mid = (low + high + 1) >>> 1;
            if (spans.get(mid).firstIndex <= i) {
                low = mid;
            }
            else {
                high = mid - 1;
            }
        }
        return low;
    }

    /// The batch at index `i`, making the batches of its unit up to it; `null` where every
    /// column has published it.
    private Batch batch(long i) {
        int p = spanOf(i);
        Span span = spans.get(p);
        int k = Math.toIntExact(i - span.firstIndex);
        while (span.made.size() <= k) {
            span.makeNext(columns);
            if (span.madeAll()) {
                continueLast(p);
            }
        }
        return span.made.get(k);
    }

    /// The span at position `p` has made its last batch: the units after it that continue that
    /// batch extend it, in order.
    private void continueLast(int p) {
        Span owner = spans.get(p);
        for (int q = p + 1; q < spans.size() && spans.get(q).continues(); q++) {
            continueBatch(owner, spans.get(q));
            if (spans.get(q).count() > 0) {
                return;
            }
        }
    }

    /// Whether batch `i` is made.
    private boolean made(long i) {
        Span span = spans.get(spanOf(i));
        return i - span.firstIndex < span.made.size();
    }

    /// Batch `i`, at or past the head, where it is made; `null` where it is not or it is
    /// published.
    private Batch madeBatch(long i) {
        Span span = spans.get(spanOf(i));
        int k = Math.toIntExact(i - span.firstIndex);
        return k < span.made.size() ? span.made.get(k) : null;
    }

    /// The column's placement opened `cell` at its next batch it is read in. The units it skips
    /// are passed over without making their batches, as are the batches
    /// published, which a column that skipped them may not have passed in its placement.
    void open(int column, BatchCell<?> cell) {
        long i = Math.max(opened[column], head);
        while (i < planned) {
            Span span = spans.get(spanOf(i));
            if (!span.skipped.get(column)) {
                break;
            }
            i = span.end();
        }
        Batch b = i < planned ? batch(i) : null;
        if (b == null) {
            throw new IllegalStateException("Column " + column + " opens a batch at row " + cell.firstRow()
                    + " past the batches planned");
        }
        if (b.readRow() != cell.firstRow()) {
            throw new IllegalStateException("Column " + column + " opens a batch at row " + cell.firstRow()
                    + ", the plan at " + b.readRow());
        }
        opened[column] = i + 1;
        cell.batchIndex(i);
        b.open(column, cell);
    }

    /// The batch holding the column's `cell`.
    Batch of(int column, BatchCell<?> cell) {
        Batch b = find(column, cell);
        if (b == null) {
            throw new IllegalStateException("Column " + column + " holds no open batch with cell at row "
                    + cell.firstRow());
        }
        return b;
    }

    /// The batch holding the column's `cell` holds `ranges` until it is published;
    /// they are returned at once where it is.
    void hold(int column, BatchCell<?> cell, List<RangeFetch> ranges) {
        Batch b = find(column, cell);
        if (b != null) {
            b.hold(ranges);
        }
        else {
            fetcher.readersDone(ranges);
        }
    }

    /// The batch holding the column's `cell`, at the index the cell was opened at; `null` where it
    /// is published.
    private Batch find(int column, BatchCell<?> cell) {
        long i = cell.batchIndex();
        Batch b = i < head ? null : madeBatch(i);
        return b != null && b.cell(column) == cell ? b : null;
    }

    /// The column's `cell` is complete.
    void completed(int column, BatchCell<?> cell) {
        of(column, cell).completed(column);
    }

    /// Publishes the completed batches in order as far as the exchange takes them, then the read's
    /// failure once it reaches it, or its end once `allBatched` and every batch is published.
    /// `batchedTo` is the sequence number below which every batch has been added.
    void publish(long batchedTo, boolean allBatched) {
        while (!exchange.isFinished() && publishNext(batchedTo, allBatched)) {
            advanceHead();
        }
    }

    /// Publishes the batch at the head, or the end or the failure in its place; returns whether it
    /// published a batch.
    private boolean publishNext(long batchedTo, boolean allBatched) {
        if (head < planned && !made(head) && !readFailure.settled()) {
            // no column has reached it
            return false;
        }
        Batch b = head < planned ? batch(head) : null;
        boolean failed = b == null ? batchedTo >= readFailure.sequence()
                : b.endSequence() > readFailure.sequence();
        if (failed) {
            if (readFailure.settled()) {
                exchange.signalError(readFailure.cause());
            }
            return false;
        }
        if (b == null) {
            if (allBatched) {
                exchange.finish();
            }
            return false;
        }
        if (!b.complete() || !exchange.hasRoom()) {
            return false;
        }
        exchange.publish(b.take());
        fetcher.readersDone(b.held());
        return true;
    }

    /// The first column whose column batch the consumer's next batch waits for, `0` where none is
    /// known.
    int awaitedColumn() {
        Batch b = !exchange.isFinished() && head < planned ? madeBatch(head) : null;
        for (int c = 0; b != null && c < columns; c++) {
            if (!b.complete(c)) {
                return c;
            }
        }
        return 0;
    }

    /// Moves the head past the batch published, and drops the units done.
    private void advanceHead() {
        Span span = spans.get(spanOf(head));
        span.made.set(Math.toIntExact(head - span.firstIndex), null);
        span.dropped++;
        head++;
        while (firstSpan < spans.size() - 1 && spans.get(firstSpan).done() && spans.get(firstSpan).end() <= head) {
            firstSpan++;
        }
        // the units done leave the front once they are half the list
        if (firstSpan > spans.size() / 2) {
            spans.subList(0, firstSpan).clear();
            lastSpan -= firstSpan;
            firstSpan = 0;
        }
    }

    /// Where the consumer stands: its need, the work [JobScheduler] guarantees progress to ([#need]),
    /// and whether its next batch still lacks work of the read ([#nextIncomplete]).
    /// Decodes reach the cap's kept rows past the first row not published. Nothing past the
    /// failure starts.
    JobScheduler.Position position(long batchedTo, LongUnaryOperator pastBatched) {
        return new JobScheduler.Position(need(batchedTo), reach(pastBatched), readFailure.sequence(),
                nextIncomplete(), false);
    }

    /// Whether the consumer's next batch, or the end or the failure in its place, still takes work of
    /// the read: not where every column has filled it, which then waits only for room in the
    /// exchange, nor where the read has ended. A batch that reaches past the failure is not
    /// published until the failure has settled, however full it is.
    private boolean nextIncomplete() {
        if (exchange.isFinished()) {
            return false;
        }
        Batch b = head < planned ? madeBatch(head) : null;
        return b == null || !b.complete() || b.endSequence() > readFailure.sequence();
    }

    /// The sequence number past the first row of the batch after the consumer's next one. A column
    /// may seal a batch only as it places the row after it: one with repetition at the record after
    /// its last, any column at the unit after it where the plan closes the batch there. The rows a
    /// filter drops may put that row any distance past the batch's end, so it is read from the plan.
    /// Where the plan has added no batch after the consumer's next, the units not yet batched may go
    /// on with that one or start it, so the need reaches the next of them. It never ends less than a
    /// batch's rows past the batch's start: the footers of files in memory open as far as it reaches.
    private long need(long batchedTo) {
        long start = head < planned ? sequenceOf(head) : batchedTo;
        long after = head + 1 < planned ? sequenceOf(head + 1) : batchedTo;
        return Math.max(start + batchRows, after) + 1;
    }

    /// The sequence number the cap's kept rows past the first row not published end
    /// at. A unit's base lies past every row of the units before it, so the rows a unit's filter
    /// drops lie between the sequence number of its last kept row and the next unit's base, and
    /// take none of the cap. Each batched unit's plan holds the rows the units batched before it
    /// keep (`readRowsBefore`), so the cap's end among them is found by a search over those counts,
    /// not a walk; past the batched units, `pastBatched` gives the sequence number the rows left
    /// end at.
    private long reach(LongUnaryOperator pastBatched) {
        if (head == planned) {
            return pastBatched.applyAsLong(capRows);
        }
        long end = firstUnpublishedReadRow() + capRows;
        if (end >= keptBatched) {
            return pastBatched.applyAsLong(end - keptBatched);
        }
        Span span = spans.get(spanKeeping(end));
        return span.parts.sequence(end - span.parts.readRowsBefore());
    }

    /// The position in `spans` of the span holding kept row `kept`, counted from the read's first:
    /// the last whose units before it keep no more.
    private int spanKeeping(long kept) {
        int low = firstSpan;
        int high = spans.size() - 1;
        while (low < high) {
            int mid = (low + high + 1) >>> 1;
            if (spans.get(mid).parts.readRowsBefore() <= kept) {
                low = mid;
            }
            else {
                high = mid - 1;
            }
        }
        return low;
    }

    /// The read's row the first batch not published starts at; past every batched
    /// row where every batch made is published.
    long firstUnpublishedReadRow() {
        if (head == planned) {
            return keptBatched;
        }
        Span first = spans.get(spanOf(head));
        return first.parts.readRow(sequenceOf(head) - first.parts.base());
    }

    /// The sequence number of the first row not published.
    long firstUnpublished(long batchedTo) {
        return head == planned ? batchedTo : sequenceOf(head);
    }

    /// The sequence number batch `i` starts at, made or not.
    private long sequenceOf(long i) {
        Span span = spans.get(spanOf(i));
        return span.sequence(span.firstPart + Math.toIntExact(i - span.firstIndex));
    }
}
