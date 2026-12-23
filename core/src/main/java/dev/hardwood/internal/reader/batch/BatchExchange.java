/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.batch;

import java.io.IOException;
import java.io.InterruptedIOException;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;
import java.util.function.ToIntFunction;

import dev.hardwood.internal.Failures;
import dev.hardwood.internal.reader.step.ReadQueue;
import dev.hardwood.internal.reader.step.ReadTasks;
import dev.hardwood.jfr.BatchWaitEvent;

/// Exchange buffer between a decoded column's jobs and the consumer. The column publishes without
/// waiting ([#tryPublish]); a batch that finds no room waits in the column until the consumer's
/// next take ([#setRoomListener]).
///
/// Two modes are available:
///
/// - **Recycling** (`BatchExchange.recycling()`): batch holders cycle between producer and consumer
///   via `freeQueue` and `readyQueue`; a cell takes a free holder when there is one and a new one
///   from the factory otherwise ([#newBatch]). Used by
///   [dev.hardwood.internal.reader.row.RowReaderImpl], which returns batches after reading. A flat cell refills a returned holder's arrays; a nested cell gives the holder new
///   arrays for every batch ([dev.hardwood.internal.reader.pipeline.NestedFill]), so the values a
///   row reader's flyweights refer to are never overwritten.
///
/// - **Detaching** (`BatchExchange.detaching()`): a cell takes a new batch from the
///   `batchFactory`, or for a flat column one the consumer returned. The consumer keeps ownership
///   of each batch; only a flat batch it returns ([#recycle]) is filled again. Back-pressure comes
///   from a limit on the rows the ready queue holds. Used by [ColumnReader], where by default the
///   caller retains the arrays between batches and only unseen batches are returned, or with
///   `reuseArrays()` every flat batch is returned on advance.
///
/// The detaching limit counts rows rather than batches because a batch can be cut short, at a
/// row group or a file, and a read over small row groups publishes many short batches: counted in
/// rows, the queue holds what two full batches hold however the batches are cut. A batch counts
/// the rows its arrays were allocated for, not the rows it holds, so that the limit bounds memory.
public class BatchExchange {

    /// Where the stream stands. Its column ends it, finished or failed, and a finished stream can
    /// still fail; the read's close stops an open one ([#stop]); a read that cannot report its
    /// failure abandons it from any state ([#abandon]).
    private enum State {
        /// batches are published
        OPEN,
        /// every batch is published
        FINISHED,
        /// the read was closed before every batch was published
        STOPPED,
        /// the batches before the failure are published, and it is raised after them
        FAILED,
        /// the failure is raised ahead of every batch
        ABANDONED
    }

    static final int READY_QUEUE_CAPACITY = 2;

    /// Handed to the consumer by [#finish()] so that a poll already waiting on the queue learns
    /// of the end of the stream from the queue itself. See [#finish()] for why offering it can be
    /// left to succeed or not. A batch of no column, which never leaves the exchange: every take
    /// tells it apart by identity and hands out the end in its place.
    private static final DecodedColumnBatch END_OF_STREAM = new FlatColumnBatch();

    private final BlockingQueue<DecodedColumnBatch> readyQueue;
    private final BlockingQueue<DecodedColumnBatch> freeQueue;
    private final Supplier<? extends DecodedColumnBatch> batchFactory;
    private final String columnName;

    /// Column reads: the rows a batch's arrays were allocated for, and the rows the ready
    /// queue may hold. `null` and zero for row reads, where the bounded ready queue is the
    /// limit.
    private final ToIntFunction<DecodedColumnBatch> batchRows;
    private final long readyRowLimit;
    private final AtomicLong readyRows = new AtomicLong();

    /// moved by the transitions below, each synchronized on the exchange; read without a lock
    private volatile State state = State.OPEN;
    /// the failure [State#FAILED] or [State#ABANDONED] raises, written before the state: the first
    /// failure signalled, or the one the read was abandoned with, which replaces it
    private volatile Throwable cause;
    /// Run on the consumer's thread after it takes a batch, for a column whose [#tryPublish]
    /// found no room; `null` for none.
    private volatile Runnable roomListener;
    /// The read's queue on a context without a pool, which [#poll()] runs; `null` where the
    /// context's pool runs the read.
    private ReadQueue queue;
    /// Asked by a poll that waits without a batch whether the read can still progress
    /// ([#setProgressCheck]); a no-op until the read sets it.
    private ProgressCheck progressCheck = waiting -> {
    };
    /// Whether the consumer still waits: no batch is ready and the stream is open.
    private final BooleanSupplier waiting = this::waiting;

    /// Asks the read whether it can still progress, and fails it where it cannot.
    @FunctionalInterface
    public interface ProgressCheck {

        /// Fails the read where it can no longer publish the batch the consumer waits for, by
        /// abandoning its streams ([#abandon]).
        ///
        /// @param waiting whether the consumer still waits on the column, asked where the column
        ///        publishes
        void check(BooleanSupplier waiting);
    }

    private BatchExchange(String columnName, BlockingQueue<DecodedColumnBatch> readyQueue,
                          BlockingQueue<DecodedColumnBatch> freeQueue,
                          Supplier<? extends DecodedColumnBatch> batchFactory,
                          ToIntFunction<DecodedColumnBatch> batchRows, int batchCapacity) {
        this.columnName = columnName;
        this.readyQueue = readyQueue;
        this.freeQueue = freeQueue;
        this.batchFactory = batchFactory;
        this.batchRows = batchRows;
        this.readyRowLimit = (long) READY_QUEUE_CAPACITY * batchCapacity;
    }

    /// Creates a recycling exchange that pre-allocates batch holders.
    ///
    /// Three batches are pre-allocated (`READY_QUEUE_CAPACITY + 1`): one filling
    /// plus up to two queued. The consumer must return consumed batches to `freeQueue()`.
    /// A decoded column fills holders past those three while it decodes ahead
    /// ([#newBatch]); the free queue keeps at most three of the holders returned, for holders
    /// whose arrays are allocated per batch anyway.
    ///
    /// @param columnName column name for error messages
    /// @param batchFactory creates the initial batch holders, and those a decoded column
    ///        needs beyond them
    /// @return a recycling [BatchExchange]
    public static BatchExchange recycling(String columnName, Supplier<? extends DecodedColumnBatch> batchFactory) {
        return recycling(columnName, batchFactory, new ArrayBlockingQueue<>(READY_QUEUE_CAPACITY + 1));
    }

    /// Creates a recycling exchange whose free queue keeps every holder returned, the ones a
    /// decoded column filled past the three pre-allocated while it decoded ahead included, so
    /// that a read reuses the arrays of every holder its read-ahead filled rather than allocating
    /// new ones. The holders kept are at most those the read-ahead filled at once.
    ///
    /// @param columnName column name for error messages
    /// @param batchFactory creates the initial batch holders, and those a decoded column
    ///        needs beyond them
    /// @return a recycling [BatchExchange]
    public static BatchExchange recyclingEveryHolder(String columnName,
                                                     Supplier<? extends DecodedColumnBatch> batchFactory) {
        return recycling(columnName, batchFactory, new LinkedBlockingQueue<>());
    }

    private static BatchExchange recycling(String columnName, Supplier<? extends DecodedColumnBatch> batchFactory,
                                           BlockingQueue<DecodedColumnBatch> freeQueue) {
        ArrayBlockingQueue<DecodedColumnBatch> readyQueue = new ArrayBlockingQueue<>(READY_QUEUE_CAPACITY);

        for (int i = 0; i < READY_QUEUE_CAPACITY + 1; i++) {
            freeQueue.add(batchFactory.get());
        }

        return new BatchExchange(columnName, readyQueue, freeQueue, batchFactory, null, 0);
    }

    /// Creates a detaching exchange that allocates a fresh batch each time.
    ///
    /// Every batch comes from `batchFactory.get()`. The consumer owns each batch after reading —
    /// arrays are not recycled. Back-pressure comes from the rows the ready queue holds: a
    /// publish finds no room when its batch would take the queue past `READY_QUEUE_CAPACITY`
    /// full batches' worth.
    ///
    /// @param columnName column name for error messages
    /// @param batchFactory creates a fresh batch on each call
    /// @param batchRows the rows a batch's arrays were allocated for, at most
    ///        `batchCapacity`; a batch counts as at least one row
    /// @param batchCapacity the most rows a batch holds
    /// @return a detaching [BatchExchange]
    public static BatchExchange detaching(String columnName, Supplier<? extends DecodedColumnBatch> batchFactory,
                                          ToIntFunction<DecodedColumnBatch> batchRows, int batchCapacity) {
        return detaching(columnName, null, batchFactory, batchRows, batchCapacity);
    }

    private static BatchExchange detaching(String columnName, BlockingQueue<DecodedColumnBatch> freeQueue,
                                           Supplier<? extends DecodedColumnBatch> batchFactory,
                                           ToIntFunction<DecodedColumnBatch> batchRows, int batchCapacity) {
        if (batchCapacity <= 0) {
            throw new IllegalArgumentException("Batch capacity must be positive: " + batchCapacity);
        }
        return new BatchExchange(columnName, new LinkedBlockingQueue<>(), freeQueue, batchFactory,
                batchRows, batchCapacity);
    }

    /// Creates a detaching exchange for flat batches. A flat batch counts the rows its value
    /// array was allocated for ([FlatColumnBatch#capacity]), since a batch ended early keeps full-size
    /// arrays.
    ///
    /// The consumer may return a batch it hands to nobody ([#recycle]), such as a filter-only
    /// column's or one it compacted into arrays of their own, or any flat batch on advance when
    /// array reuse is enabled; a later cell fills its arrays again.
    ///
    /// @param columnName column name for error messages
    /// @param batchCapacity the most rows a batch holds
    /// @return a detaching [BatchExchange] of [FlatColumnBatch]es
    public static BatchExchange detachingFlat(String columnName, int batchCapacity) {
        return detachingFlat(columnName, batchCapacity, false, null);
    }

    /// Creates a detaching exchange for flat batches, as [#detachingFlat(String, int)] does,
    /// whose batches carry a [FlatColumnBatch#matches] array for the column's filter fragment when
    /// `matches` is set, and the column's definition levels and its layers' validity derived from
    /// them where `layerThresholds` are given.
    ///
    /// @param columnName column name for error messages
    /// @param batchCapacity the most rows a batch holds
    /// @param matches whether each batch carries a [FlatColumnBatch#matches] array of `batchCapacity` bits
    /// @param layerThresholds the [FlatColumnBatch#layerThresholds] each batch derives its layers'
    ///        validity at, `null` for none
    /// @return a detaching [BatchExchange] of [FlatColumnBatch]es
    public static BatchExchange detachingFlat(String columnName, int batchCapacity, boolean matches,
                                              int[] layerThresholds) {
        int matchWords = (batchCapacity + 63) >>> 6;
        boolean definitionLevels = layerThresholds != null;
        Supplier<FlatColumnBatch> factory = matches || definitionLevels ? () -> {
            FlatColumnBatch batch = new FlatColumnBatch();
            if (matches) {
                batch.matches = new long[matchWords];
            }
            // the fill allocates the levels, as it does the values
            batch.keepsDefinitionLevels = definitionLevels;
            batch.layerThresholds = layerThresholds;
            return batch;
        } : FlatColumnBatch::new;
        // A burst of short batches can queue many holders. Each can grow to full capacity
        // on its next fill, so keep only enough for one fill and two full queued batches.
        return detaching(columnName, new ArrayBlockingQueue<>(READY_QUEUE_CAPACITY + 1), factory,
                batch -> ((FlatColumnBatch) batch).capacity, batchCapacity);
    }

    /// Creates a detaching exchange for nested batches. A nested batch counts its records, since
    /// its arrays are allocated at the size its records hold.
    ///
    /// @param columnName column name for error messages
    /// @param batchCapacity the most records a batch holds
    /// @return a detaching [BatchExchange] of [NestedColumnBatch]es
    public static BatchExchange detachingNested(String columnName, int batchCapacity) {
        return detaching(columnName, NestedColumnBatch::new, batch -> batch.recordCount, batchCapacity);
    }

    // ==================== Column Side ====================

    /// Queues the batch without waiting, if the ready queue has room: for column reads, if it
    /// keeps the queue within `readyRowLimit` rows, an empty queue taking any batch; for row
    /// reads, if the bounded queue has a free slot. For one publisher at a time: the consumer only
    /// ever takes batches out, so the room this checks is still there when it queues.
    ///
    /// @return whether the batch was queued; if not, the [#setRoomListener] listener runs once
    ///         the consumer has taken a batch
    public boolean tryPublish(DecodedColumnBatch batch) {
        boolean published;
        if (batchRows == null) {
            published = readyQueue.offer(batch);
        }
        else {
            long rows = rowsOf(batch);
            long queued = readyRows.get();
            if (queued > 0 && queued + rows > readyRowLimit) {
                return false;
            }
            published = queue(batch, rows);
        }
        if (published) {
            signalQueue();
        }
        return published;
    }

    /// A batch for the column to fill and publish ([#tryPublish]): a returned holder when one is
    /// free, a new one otherwise. Its arrays are the
    /// returned holder's, or none.
    public DecodedColumnBatch newBatch() {
        DecodedColumnBatch free = freeQueue != null ? freeQueue.poll() : null;
        return free != null ? free : batchFactory.get();
    }

    /// Sets what runs on the consumer's thread each time it takes a batch: for a column whose
    /// [#tryPublish] found no room, and which publishes there instead of waiting.
    public void setRoomListener(Runnable listener) {
        this.roomListener = listener;
    }

    private boolean waiting() {
        return readyQueue.isEmpty() && state == State.OPEN;
    }

    /// Sets what a poll asks whenever it has waited without a batch: on a pool after each bounded
    /// wait, on a context of zero threads each time no job of the read is queued or in flight.
    /// Called before the read starts.
    public void setProgressCheck(ProgressCheck check) {
        this.progressCheck = check;
    }

    /// Makes [#poll()] run the read's queue whenever it finds no batch, rather than wait for one,
    /// and the column's publishes signal the queue. Called before the read starts.
    public void setQueue(ReadQueue queue) {
        this.queue = queue;
    }

    private boolean queue(DecodedColumnBatch batch, long rows) {
        readyRows.addAndGet(rows);
        readyQueue.offer(batch);
        return true;
    }

    /// Wakes the threads parked on the read's queue, after the ready queue changed.
    private void signalQueue() {
        if (queue != null) {
            queue.tasks().signal();
        }
    }

    /// Accounts for a batch the consumer has taken, and runs the room listener. The sentinel and
    /// an empty poll are passed through.
    private DecodedColumnBatch taken(DecodedColumnBatch batch) {
        if (batch == null || batch == END_OF_STREAM) {
            return batch;
        }
        if (batchRows != null) {
            readyRows.addAndGet(-rowsOf(batch));
        }
        Runnable listener = roomListener;
        if (listener != null) {
            listener.run();
        }
        return batch;
    }

    /// A batch of no rows counts as one, so that the row limit also bounds the batches queued.
    private long rowsOf(DecodedColumnBatch batch) {
        return Math.max(1, batchRows.applyAsInt(batch));
    }

    /// Marks the stream ended, and hands a waiting consumer the sentinel that says so.
    ///
    /// The state alone is not enough. A consumer inside [#poll()]'s wait is waiting on the queue,
    /// not on the state, and reads the state only when the queue hands it something.
    ///
    /// The offer is deliberately non-blocking and its result deliberately ignored. A consumer is
    /// only ever left waiting when it found the queue empty, and in that state the offer has room
    /// and succeeds. It fails only when the queue is full, which only a row read's bounded
    /// queue can be, and a consumer with batches still to take is not waiting for anything: by the
    /// time it has taken them, the stream has ended and [#poll()] returns without waiting at all.
    ///
    /// That makes the sentinel or a batch the element that releases every waiting consumer: the
    /// state is set before the offer, a consumer waits only after reading it open, so a consumer
    /// waiting when the offer fails is waiting on a full queue, and takes a batch.
    public void finish() {
        toFinished();
        readyQueue.offer(END_OF_STREAM);
        signalQueue();
    }

    /// Whether the stream has ended: finished, stopped, failed or abandoned.
    public boolean isFinished() {
        return state != State.OPEN;
    }

    /// Ends an open stream as the read closes, handing a waiting consumer the sentinel as
    /// [#finish()] does; the consumer tells the two ends apart by [#isStopped()].
    public void stop() {
        toStopped();
        readyQueue.offer(END_OF_STREAM);
        signalQueue();
    }

    /// Whether the read's close ended the stream before every batch was published.
    public boolean isStopped() {
        return state == State.STOPPED;
    }

    /// Fails the stream with `t` where the read cannot report it through [#signalError], as when
    /// reporting it threw with the heap exhausted: a transition of the stream's state, which
    /// allocates nothing, raised by [#poll()] and [#checkError()] ahead of every batch, in place of
    /// a failure signalled before. The wake-up of a waiting poll is best effort, as it allocates; a
    /// waiting poll looks at the state at least every [ReadTasks#ABANDONED_CHECK_MILLIS].
    public void abandon(Throwable t) {
        toAbandoned(t);
        try {
            readyQueue.offer(END_OF_STREAM);
        }
        catch (Throwable ignored) {
            // the state fails the stream; the offer only wakes a waiting poll sooner
        }
    }

    /// Ends the stream with a failure. Goes through [#finish()] so that a waiting consumer is
    /// released as promptly as a clean end releases it, and raises the error on its way out
    /// rather than after the next poll expires.
    ///
    /// The first error signalled is the one raised, since it is the failure that ended the stream,
    /// unless the read is abandoned, whose failure is raised in its place. Each later error is
    /// attached to the failure raised as a suppressed exception rather than dropped, so a failure
    /// that follows the first, such as an `OutOfMemoryError` in another decode task, still reaches
    /// the caller.
    public void signalError(Throwable t) {
        Throwable first = toFailed(t);
        if (first != null) {
            Failures.addSuppressed(first, t);
        }
        finish();
    }

    /// An open stream is finished.
    private synchronized void toFinished() {
        if (state == State.OPEN) {
            state = State.FINISHED;
        }
    }

    /// An open stream is stopped.
    private synchronized void toStopped() {
        if (state == State.OPEN) {
            state = State.STOPPED;
        }
    }

    /// An open or finished stream fails with `t`; returns the failure a failed or abandoned one
    /// already raises, `null` where it fails now.
    private synchronized Throwable toFailed(Throwable t) {
        if (state == State.OPEN || state == State.FINISHED) {
            cause = t;
            state = State.FAILED;
            return null;
        }
        return cause;
    }

    /// The stream is abandoned with `t`, which replaces a failure signalled before: an `Error`
    /// abandons a read, and it is the JVM's. Allocates nothing, as it runs where an allocation has
    /// just failed.
    private synchronized void toAbandoned(Throwable t) {
        if (state != State.ABANDONED) {
            cause = t;
            state = State.ABANDONED;
        }
    }

    // ==================== Consumer Side ====================

    /// The failure of a consumer interrupted while it waited in [#poll()], `e`, with the thread's
    /// interrupt status restored: the read is not at its end, and the consumer must not report
    /// that it is.
    public InterruptedIOException interrupted(InterruptedException e) {
        Thread.currentThread().interrupt();
        InterruptedIOException interrupted = new InterruptedIOException(
                "Interrupted while waiting for the next batch of column '" + columnName + "'");
        interrupted.initCause(e);
        return interrupted;
    }

    /// Polls for the next batch. Returns the batch if available, or `null` if
    /// the pipeline has finished and the queue is drained.
    ///
    /// This method handles the ordering between `readyQueue` and the stream's state
    /// correctly: a non-blocking poll is attempted first, and if the queue is
    /// empty the method falls through to a waiting take. The state
    /// is only checked **after** a poll returns null, guaranteeing that any
    /// batch published before `finish()` is visible.
    ///
    /// The end of the stream arrives twice over, and the ordering above is why that is safe. It
    /// arrives as [#END_OF_STREAM] through the queue, which is what releases a poll already
    /// waiting, and it arrives as the state, which is what a poll entering later reads before it
    /// waits at all. Both are behind every batch: the sentinel by queue order, the state because
    /// it is only read once a poll has come back empty.
    public DecodedColumnBatch poll() throws InterruptedException, IOException {
        throwIfAbandoned();
        DecodedColumnBatch batch = taken(readyQueue.poll());
        if (batch == END_OF_STREAM) {
            checkError();
            return null;
        }
        if (batch != null) {
            return batch;
        }
        if (state != State.OPEN) {
            return afterEnd();
        }
        if (queue != null) {
            return drive();
        }
        // Past this point the consumer is stalled on the pipeline: the ready
        // queue is empty and the column has not finished. The event's duration
        // is the stall, so it spans every exit from the wait.
        BatchWaitEvent event = new BatchWaitEvent();
        event.begin();
        try {
            DecodedColumnBatch item;
            while ((item = readyQueue.poll(ReadTasks.ABANDONED_CHECK_MILLIS, TimeUnit.MILLISECONDS)) == null) {
                throwIfAbandoned();
                progressCheck.check(waiting);
            }
            batch = taken(item);
            if (batch == END_OF_STREAM) {
                checkError();
                return null;
            }
            return batch;
        }
        finally {
            event.column = columnName;
            event.commit();
        }
    }

    /// Runs the read's queue on the consumer's thread until a batch is published or the stream
    /// ends, parking while nothing is queued; [BatchWaitEvent] spans the parks, which wait for
    /// reads in flight. An interrupt ends the wait before the next item runs, as it ends a pooled
    /// read's wait: an item may read a file, whose channel an interrupted thread would close.
    /// While no job of the read is queued or in flight, only another read can wake it: the poll
    /// asks the read's [ProgressCheck] each time, which fails the read where nothing can, and
    /// otherwise parks for at most the bounded wait before it asks again.
    private DecodedColumnBatch drive() throws InterruptedException, IOException {
        while (true) {
            throwIfAbandoned();
            long seen = queue.tasks().signals();
            DecodedColumnBatch batch = taken(readyQueue.poll());
            if (batch == END_OF_STREAM) {
                checkError();
                return null;
            }
            if (batch != null) {
                return batch;
            }
            if (state != State.OPEN) {
                return afterEnd();
            }
            if (Thread.interrupted()) {
                throw new InterruptedException();
            }
            if (queue.runOne()) {
                continue;
            }
            boolean idle = queue.tasks().idle();
            if (idle) {
                progressCheck.check(waiting);
                if (!waiting.getAsBoolean()) {
                    continue;
                }
            }
            BatchWaitEvent event = new BatchWaitEvent();
            event.begin();
            // one event for the whole stall: a park that returns after its bound parks again, unless
            // the read is idle, whose progress is checked again after each bound
            do {
                queue.tasks().park(seen);
            }
            while (!idle && queue.tasks().signals() == seen && state != State.ABANDONED
                    && !Thread.currentThread().isInterrupted());
            event.column = columnName;
            event.commit();
            if (Thread.interrupted()) {
                throw new InterruptedException();
            }
        }
    }

    /// What a poll takes once the stream has ended: a batch still queued, or, where none is, the
    /// end, or the failure of a stream abandoned meanwhile.
    private DecodedColumnBatch afterEnd() throws IOException {
        DecodedColumnBatch batch = drop(taken(readyQueue.poll()));
        if (batch == null) {
            throwIfAbandoned();
        }
        return batch;
    }

    /// The sentinel read as nothing, so that a queue holding only it reads as an empty one.
    private static DecodedColumnBatch drop(DecodedColumnBatch element) {
        return element == END_OF_STREAM ? null : element;
    }

    /// The name of the column this exchange publishes, as its messages give it.
    public String columnName() {
        return columnName;
    }

    /// Returns a consumed batch to the free pool so a later cell can reuse it.
    /// Not valid on a detaching exchange of nested batches. The caller must no longer read the
    /// batch and no caller may retain its arrays. On a detaching exchange, whose binary batches
    /// keep no chunks for their next fill, the batch lets go of its chunks and its dictionary here
    /// rather than when a later cell takes it, which may be never.
    public void recycle(DecodedColumnBatch batch) {
        if (freeQueue == null) {
            throw new IllegalStateException(
                    "recycle() is not valid for column '" + columnName + "'");
        }
        if (batchRows != null && ((FlatColumnBatch) batch).values instanceof BinaryBatchValues binary) {
            binary.prepareForFill();
        }
        // A full pool drops the surplus holder without blocking the consumer.
        freeQueue.offer(batch);
    }

    /// Raises the failure the read was abandoned with, if it was.
    private void throwIfAbandoned() throws IOException {
        if (state == State.ABANDONED) {
            throw raised(cause);
        }
    }

    /// Checks if the pipeline encountered an error and throws if so.
    /// Call this after detecting a finished/null batch to surface pipeline errors.
    public void checkError() throws IOException {
        State s = state;
        if (s == State.FAILED || s == State.ABANDONED) {
            throw raised(cause);
        }
    }

    /// `t` as the stream raises it, whether it failed or was abandoned: an [IOException], a
    /// `RuntimeException` and an [Error] are thrown as they stand, anything else is returned
    /// wrapped. The read has already said what a failure means by the time it reaches here (a
    /// decode failure is a `ParquetReadException`, a fetch failure the `IOException` it was), and an
    /// `Error` is neither the file's fault nor something a caller retries. Relabelling any of them
    /// would undo that one frame below the reader, and an `OutOfMemoryError` reported as a
    /// `RuntimeException` is catchable by handlers that must never see it.
    private RuntimeException raised(Throwable t) throws IOException {
        if (t instanceof IOException io) {
            throw io;
        }
        if (t instanceof RuntimeException re) {
            throw re;
        }
        if (t instanceof Error e) {
            throw e;
        }
        return new IllegalStateException("The read of column '" + columnName + "' failed", t);
    }
}
