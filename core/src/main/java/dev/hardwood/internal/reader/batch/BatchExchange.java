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
import java.util.function.BooleanSupplier;

import dev.hardwood.internal.Failures;
import dev.hardwood.internal.reader.step.ReadQueue;
import dev.hardwood.internal.reader.step.ReadTasks;
import dev.hardwood.jfr.BatchWaitEvent;

/// The hand-off of a read's batches to its consumer, and how the read ended. A batch is handed off
/// whole, as the column batch of every decoded column in decoded order, once every column has
/// completed it; a column the batch publishes none of, a filter-only one of a batch statistics
/// proved, has `null` in its place.
///
/// The read publishes without waiting ([#publish]) while the exchange has room ([#hasRoom]): it
/// holds at most two batches. The consumer's take tells the read that there is room again
/// ([Read#roomMade]).
public final class BatchExchange {

    /// Where the stream stands. The read ends it, finished or failed, and a finished stream can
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

    /// What the exchange asks of the read that publishes into it, on the consumer's thread.
    public interface Read {

        /// The consumer took a batch: the read publishes the one that found no room, if any.
        void roomMade();

        /// Fails the read where it can no longer publish the batch the consumer waits for, by
        /// abandoning the stream ([#abandon]). Asked whenever the consumer finds no batch and no job
        /// of the read queued or in flight.
        ///
        /// @param waiting whether the consumer still waits, asked where the read publishes
        void checkProgress(BooleanSupplier waiting);

        /// The name of the column the next batch waits for, for messages and events: the first
        /// whose column batch is not complete.
        String awaitedColumn();
    }

    /// The batches the exchange holds.
    private static final int READY_BATCHES = 2;

    private final ArrayBlockingQueue<DecodedColumnBatch[]> ready = new ArrayBlockingQueue<>(READY_BATCHES);
    private final Read read;
    /// The read's jobs in flight, on whose signal the consumer waits.
    private final ReadTasks tasks;
    /// The read's queue on a context without a pool, which [#poll()] runs; `null` where the
    /// context's pool runs the read.
    private final ReadQueue queue;
    /// moved by the transitions below, each synchronized on the exchange; read without a lock
    private volatile State state = State.OPEN;
    /// the failure [State#FAILED] or [State#ABANDONED] raises, written before the state: the first
    /// failure signalled, or the one the read was abandoned with, which replaces it
    private volatile Throwable cause;
    /// Whether the consumer still waits: no batch is ready and the stream is open.
    private final BooleanSupplier waiting = () -> ready.isEmpty() && state == State.OPEN;

    /// @param tasks the jobs of `read`, which signal the waiting consumer
    /// @param queue the read's queue on a context of zero threads, `null` on one with a pool
    public BatchExchange(Read read, ReadTasks tasks, ReadQueue queue) {
        this.read = read;
        this.tasks = tasks;
        this.queue = queue;
    }

    // ==================== Read Side ====================

    /// Whether the exchange takes a batch. For one publisher at a time: the consumer only ever takes
    /// batches out, so the room is still there when it publishes.
    public boolean hasRoom() {
        return ready.remainingCapacity() > 0;
    }

    /// Hands `batch` to the consumer, without waiting.
    ///
    /// @throws IllegalStateException if the exchange has no room ([#hasRoom])
    public void publish(DecodedColumnBatch[] batch) {
        if (!ready.offer(batch)) {
            throw new IllegalStateException("A batch is published to an exchange without room");
        }
        tasks.signal();
    }

    /// Ends an open stream: every batch is published.
    public void finish() {
        toFinished();
        tasks.signal();
    }

    /// Whether the stream has ended: finished, stopped, failed or abandoned.
    public boolean isFinished() {
        return state != State.OPEN;
    }

    /// Ends an open stream as the read closes; the consumer tells it from a finished one by
    /// [#isStopped()].
    public void stop() {
        toStopped();
        tasks.signal();
    }

    /// Whether the read's close ended the stream before every batch was published.
    public boolean isStopped() {
        return state == State.STOPPED;
    }

    /// Fails the stream with `t` where the read cannot report it through [#signalError], as when
    /// reporting it threw with the heap exhausted: a transition of the stream's state, which
    /// allocates nothing, raised by [#poll()] and [#checkError()] ahead of every batch, in place of
    /// a failure signalled before. The wake-up of a waiting poll is best effort ([ReadTasks#signal]); a
    /// waiting poll looks at the state at least every [ReadTasks#ABANDONED_CHECK_MILLIS].
    public void abandon(Throwable t) {
        toAbandoned(t);
        tasks.signal();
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
        // before the read is asked, whose answer may throw where the heap is exhausted
        Thread.currentThread().interrupt();
        InterruptedIOException interrupted = new InterruptedIOException(
                "Interrupted while waiting for the next batch of column '" + read.awaitedColumn() + "'");
        interrupted.initCause(e);
        return interrupted;
    }

    /// Takes the next batch, waiting for it; `null` once the read has ended and every batch is
    /// taken. A failed read raises its failure after the batches before it, an abandoned one ahead
    /// of every batch.
    ///
    /// The state is read before the queue, so that a stream seen ended with the queue empty has no
    /// batch left: every batch is published before the end. A consumer that finds neither runs the
    /// read's queue on a context without a pool, and otherwise parks until the read signals; the
    /// count of signals is read first, so that no signal is lost between the look and the park. An
    /// interrupt ends the wait before the next item runs: an item may read a file, whose channel an
    /// interrupted thread would close.
    public DecodedColumnBatch[] poll() throws InterruptedException, IOException {
        while (true) {
            long seen = tasks.signals();
            State at = state;
            if (at == State.ABANDONED) {
                throw raised(cause);
            }
            DecodedColumnBatch[] batch = ready.poll();
            if (batch != null) {
                read.roomMade();
                return batch;
            }
            if (at != State.OPEN) {
                checkError();
                return null;
            }
            if (Thread.interrupted()) {
                throw new InterruptedException();
            }
            if (queue == null || !queue.runOne()) {
                await(seen);
            }
        }
    }

    /// Waits until the read signals after `seen`, or ends. While no job of the read is queued or in
    /// flight, only another read can wake it: its progress is checked before each park, which fails it
    /// where nothing can.
    ///
    /// One event and one registration span the whole stall. While a job of the read is in flight, a
    /// park that returns after its bound parks again without allocating, so that a consumer already
    /// waiting as the heap is exhausted waits on for the end or the failure of its read.
    private void await(long seen) {
        if (!canProgress()) {
            return;
        }
        BatchWaitEvent event = new BatchWaitEvent();
        if (event.isEnabled()) {
            event.column = read.awaitedColumn();
        }
        event.begin();
        tasks.enter();
        try {
            do {
                tasks.parkEntered(seen);
            }
            while (tasks.signals() == seen && state == State.OPEN && !Thread.currentThread().isInterrupted()
                    && canProgress());
        }
        finally {
            tasks.leave();
        }
        event.commit();
    }

    /// Whether the consumer has something to wait for: a job of the read queued or in flight, or, where
    /// there is none, a read whose check finds that it can progress.
    private boolean canProgress() {
        if (!tasks.idle()) {
            return true;
        }
        read.checkProgress(waiting);
        return waiting.getAsBoolean();
    }

    /// Raises the failure the read ended with, if it failed.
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
    private static RuntimeException raised(Throwable t) throws IOException {
        if (t instanceof IOException io) {
            throw io;
        }
        if (t instanceof RuntimeException re) {
            throw re;
        }
        if (t instanceof Error e) {
            throw e;
        }
        return new IllegalStateException("The read failed", t);
    }
}
