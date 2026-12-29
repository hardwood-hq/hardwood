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
import java.util.concurrent.BlockingDeque;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingDeque;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;

import dev.hardwood.internal.Failures;
import dev.hardwood.internal.reader.step.ReadQueue;
import dev.hardwood.internal.reader.step.ReadTasks;
import dev.hardwood.jfr.BatchWaitEvent;

/// Exchange buffer between a decoded column's jobs and the consumer. The column publishes without
/// waiting ([#tryPublish]); a batch that finds no room waits in the column until the consumer's
/// next take ([#setRoomListener]).
///
/// Row reads and column reads take their batches through the same exchange; they differ only in
/// what the consumer hands back ([#recycle]). A row reader returns every flat batch as it moves
/// past it; a column reader returns only the flat batches whose arrays it handed to nobody. A cell
/// takes the holder returned last when there is one, and a new one from the factory otherwise
/// ([#newBatch]). A flat cell refills a returned holder's arrays where they are large enough; a
/// nested cell allocates its arrays for every batch ([dev.hardwood.internal.reader.pipeline.NestedFill]),
/// so nested holders are not returned at all.
///
/// Back-pressure comes from a limit on the batches the ready queue holds, two, read from the queue's
/// own size: a hand-off updates no other state that the column and the consumer share.
///
/// The free queue keeps every holder returned and hands out the one returned last, so that what a
/// read holds never exceeds what it once had in flight. A burst of short batches leaves many small
/// holders in it; only the holders in steady use are refilled, and grown where a later batch needs
/// more room, while the others keep the size they had.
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

    /// The batches the ready queue holds.
    private static final int READY_BATCHES = 2;

    /// Offered to the ready queue by every end of the stream ([#offerEnd]), so that a poll already
    /// waiting on the queue learns of the end at once rather than after its bounded wait. A batch of
    /// no column, which never leaves the exchange: every take tells it apart by identity and hands
    /// out the end in its place.
    private static final DecodedColumnBatch END_OF_STREAM = new FlatColumnBatch();

    private final BlockingQueue<DecodedColumnBatch> readyQueue = new LinkedBlockingQueue<>();
    /// The holders the consumer returned, the last returned first; `null` for nested batches,
    /// which are not returned.
    private final BlockingDeque<DecodedColumnBatch> freeQueue;
    private final Supplier<? extends DecodedColumnBatch> batchFactory;
    private final String columnName;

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

    private BatchExchange(String columnName, BlockingDeque<DecodedColumnBatch> freeQueue,
                          Supplier<? extends DecodedColumnBatch> batchFactory) {
        this.columnName = columnName;
        this.freeQueue = freeQueue;
        this.batchFactory = batchFactory;
    }

    /// Creates an exchange whose batches are never returned: every batch comes from
    /// `batchFactory`.
    ///
    /// @param columnName column name for error messages
    /// @param batchFactory creates a fresh batch on each call
    /// @return an exchange that takes back no batch
    public static BatchExchange unpooled(String columnName, Supplier<? extends DecodedColumnBatch> batchFactory) {
        return new BatchExchange(columnName, null, batchFactory);
    }

    /// Creates an exchange for flat batches, as a column read takes them.
    ///
    /// @param columnName column name for error messages
    /// @param batchCapacity the most rows a batch holds
    /// @return an exchange of [FlatColumnBatch]es
    public static BatchExchange flat(String columnName, int batchCapacity) {
        return flat(columnName, batchCapacity, false, null, false);
    }

    /// Creates an exchange for flat batches, as [#flat(String, int)] does, whose batches carry a
    /// [FlatColumnBatch#matches] array for the column's filter fragment when `matches` is set, and
    /// the column's definition levels and its layers' validity derived from them where
    /// `layerThresholds` are given.
    ///
    /// @param columnName column name for error messages
    /// @param batchCapacity the most rows a batch holds
    /// @param matches whether each batch carries a [FlatColumnBatch#matches] array of `batchCapacity` bits
    /// @param layerThresholds the [FlatColumnBatch#layerThresholds] each batch derives its layers'
    ///        validity at, `null` for none
    /// @param keepChunks whether a binary batch keeps the full chunks of its fill for its next
    ///        one ([FlatColumnBatch#keepsChunks]), as a row read's do
    /// @return an exchange of [FlatColumnBatch]es
    public static BatchExchange flat(String columnName, int batchCapacity, boolean matches,
                                     int[] layerThresholds, boolean keepChunks) {
        if (batchCapacity <= 0) {
            throw new IllegalArgumentException("Batch capacity must be positive: " + batchCapacity);
        }
        int matchWords = (batchCapacity + 63) >>> 6;
        boolean definitionLevels = layerThresholds != null;
        Supplier<FlatColumnBatch> factory = matches || definitionLevels || keepChunks ? () -> {
            FlatColumnBatch batch = new FlatColumnBatch();
            if (matches) {
                batch.matches = new long[matchWords];
            }
            // the fill allocates the levels, as it does the values
            batch.keepsDefinitionLevels = definitionLevels;
            batch.layerThresholds = layerThresholds;
            batch.keepsChunks = keepChunks;
            return batch;
        } : FlatColumnBatch::new;
        return new BatchExchange(columnName, new LinkedBlockingDeque<>(), factory);
    }

    /// Creates an exchange for nested batches, which takes none back.
    ///
    /// @param columnName column name for error messages
    /// @return an exchange of [NestedColumnBatch]es
    public static BatchExchange nested(String columnName) {
        return unpooled(columnName, NestedColumnBatch::new);
    }

    // ==================== Column Side ====================

    /// Queues the batch without waiting, if the ready queue holds fewer than [#READY_BATCHES]. For
    /// one publisher at a time: the consumer only ever takes batches out, so the room this checks is
    /// still there when it queues.
    ///
    /// @return whether the batch was queued; if not, the [#setRoomListener] listener runs once
    ///         the consumer has taken a batch
    public boolean tryPublish(DecodedColumnBatch batch) {
        if (readyQueue.size() >= READY_BATCHES) {
            return false;
        }
        readyQueue.offer(batch);
        signalQueue();
        return true;
    }

    /// A batch for the column to fill and publish ([#tryPublish]): the holder returned last when one
    /// is free, a new one otherwise. Its arrays are the returned holder's, or none.
    public DecodedColumnBatch newBatch() {
        DecodedColumnBatch free = freeQueue != null ? freeQueue.pollFirst() : null;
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

    /// Wakes the threads parked on the read's queue, after the ready queue changed.
    private void signalQueue() {
        if (queue != null) {
            queue.tasks().signal();
        }
    }

    /// Runs the room listener after the consumer has taken a batch. The sentinel and
    /// an empty poll are passed through.
    private DecodedColumnBatch taken(DecodedColumnBatch batch) {
        if (batch == null || batch == END_OF_STREAM) {
            return batch;
        }
        Runnable listener = roomListener;
        if (listener != null) {
            listener.run();
        }
        return batch;
    }

    /// Marks the stream ended, and hands a waiting consumer the sentinel that says so
    /// ([#offerEnd]).
    public void finish() {
        toFinished();
        offerEnd();
        signalQueue();
    }

    /// Offers the end-of-stream sentinel, once the state says the stream has ended, to wake a
    /// consumer waiting in [#poll()] at once. Best effort, and never thrown out of: a consumer that
    /// no sentinel reaches reads the end from the state after its bounded wait. The ready queue is
    /// unbounded, its limit being the batches [#tryPublish] admits, so the offer has room, but it
    /// allocates, and fails where the heap has none.
    private void offerEnd() {
        try {
            readyQueue.offer(END_OF_STREAM);
        }
        catch (Throwable ignored) {
            // the state ends the stream; the sentinel only wakes a waiting poll sooner
        }
    }

    /// Whether the stream has ended: finished, stopped, failed or abandoned.
    public boolean isFinished() {
        return state != State.OPEN;
    }

    /// Ends an open stream as the read closes, handing a waiting consumer the sentinel as
    /// [#finish()] does; the consumer tells the two ends apart by [#isStopped()].
    public void stop() {
        toStopped();
        offerEnd();
        signalQueue();
    }

    /// Whether the read's close ended the stream before every batch was published.
    public boolean isStopped() {
        return state == State.STOPPED;
    }

    /// Fails the stream with `t` where the read cannot report it through [#signalError], as when
    /// reporting it threw with the heap exhausted: a transition of the stream's state, which
    /// allocates nothing, raised by [#poll()] and [#checkError()] ahead of every batch, in place of
    /// a failure signalled before. The wake-up of a waiting poll is best effort ([#offerEnd]); a
    /// waiting poll looks at the state at least every [ReadTasks#ABANDONED_CHECK_MILLIS].
    public void abandon(Throwable t) {
        toAbandoned(t);
        offerEnd();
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
    /// empty the method falls through to bounded waits. The state
    /// is only checked **after** a poll returns null, guaranteeing that any
    /// batch published before `finish()` is visible.
    ///
    /// The end of the stream arrives twice over, and the ordering above is why that is safe. It
    /// arrives as [#END_OF_STREAM] through the queue, which releases a poll already waiting at
    /// once, and it arrives as the state, which a poll reads after every poll of the queue that
    /// comes back empty, a bounded wait's included. Both are behind every batch: the sentinel by
    /// queue order, the state because it is only read once a poll has come back empty. The state
    /// alone ends the stream: a sentinel whose offer found no room on the heap is never queued.
    public DecodedColumnBatch poll() throws InterruptedException, IOException {
        // The event spans the stall: from the first wait on an empty queue of an open stream to
        // every exit from it.
        BatchWaitEvent event = null;
        try {
            while (true) {
                throwIfAbandoned();
                DecodedColumnBatch batch = taken(event == null ? readyQueue.poll()
                        : readyQueue.poll(ReadTasks.ABANDONED_CHECK_MILLIS, TimeUnit.MILLISECONDS));
                if (batch == END_OF_STREAM) {
                    checkError();
                    return null;
                }
                if (batch != null) {
                    return batch;
                }
                // read on every pass, so that a consumer whose sentinel was never queued, its
                // offer having found no room on the heap, still learns of the end
                if (state != State.OPEN) {
                    return afterEnd();
                }
                if (event != null) {
                    progressCheck.check(waiting);
                }
                else if (queue != null) {
                    return drive();
                }
                else {
                    event = new BatchWaitEvent();
                    event.begin();
                }
            }
        }
        finally {
            if (event != null) {
                event.column = columnName;
                event.commit();
            }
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

    /// Returns a consumed batch to the free pool so a later cell can reuse it: the next cell takes
    /// it first. Not valid on an exchange of nested batches. The caller must no longer read the
    /// batch, nor have handed out any of its arrays. A binary batch that keeps no chunks for its next
    /// fill ([FlatColumnBatch#keepsChunks]) lets go of its chunks and its dictionary here rather than
    /// when a later cell takes it, which may be never; one that keeps them holds them for that cell.
    public void recycle(DecodedColumnBatch batch) {
        if (freeQueue == null) {
            throw new IllegalStateException(
                    "recycle() is not valid for column '" + columnName + "'");
        }
        FlatColumnBatch flat = (FlatColumnBatch) batch;
        if (!flat.keepsChunks && flat.values instanceof BinaryBatchValues binary) {
            binary.prepareForFill();
        }
        freeQueue.offerFirst(batch);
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
