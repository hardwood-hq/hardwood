/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.writer;

import java.io.IOException;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;

/// Appends one slice of records to every column chunk of a row group, on worker threads and the
/// caller's alike, and returns once every column has taken it.
///
/// Within a slice the columns are independent: each reads its own source and the shredder bound
/// to the batch, and writes only its own chunk. A slice is a [TaskRun] of its columns, which states
/// how they are claimed, waited for and fail; this class keeps the workers between slices.
///
/// A slice is a few microseconds of work per column, about what it takes to wake a parked pool
/// thread, so a worker does not end with its slice: it waits for the next one, and the caller
/// waits for the columns workers hold, each spinning for as long as waking a parked thread has
/// been taking ([WakeCost]) and then parked. Spinning for the cost of a wake-up keeps a wait within
/// twice the cheaper of spinning throughout and parking at once, whatever wake-ups cost where the
/// writer runs: little on bare metal, much more on a virtual machine. The wait is bounded, so a
/// worker never holds a pool thread for longer: one that sees no slice in that time leaves the
/// pool thread, and the caller starts workers again at the next slice. Since no worker waits
/// indefinitely, a caller whose next batch comes from a reader on the same pool cannot deadlock
/// against its own workers. A worker that has served slices for a millisecond goes to the back of
/// the pool's queue, so tasks other users of a shared pool queued meanwhile run before it.
/// [#retire()] sends waiting workers away at once, before a flush needs the pool.
///
/// A worker that cannot be started fails the slice, once the columns already claimed have ended:
/// workers from the previous slice may be appending. Where a column failed too, its failure is the
/// one raised.
public final class ParallelAppend {

    /// How long a worker waits for the next slice before leaving its pool thread, spinning then
    /// parked. Bounds how long a pool thread is held for a writer that stopped writing.
    private static final long LINGER_NANOS = 1_000_000;

    /// How long a worker serves slices before making way for other tasks queued on the pool.
    private static final long TENURE_NANOS = 1_000_000;

    private final int columns;
    private final ExecutorService executor;
    private final int workers;
    /// Workers started and not yet left, including those still queued on the pool.
    private final AtomicInteger running = new AtomicInteger();
    /// The slice workers claim from; `null` once retired.
    private volatile TaskRun slice;
    /// When [#slice] was published, so a worker it woke can tell what waking took.
    private volatile long publishedAt;
    /// Workers parked waiting for the next slice, which publishing one wakes.
    private final ConcurrentLinkedQueue<Thread> parked = new ConcurrentLinkedQueue<>();

    /// @param columns the column chunks a slice is appended to
    /// @param executor runs the worker tasks
    /// @param workers the most workers to keep beside the caller
    public ParallelAppend(int columns, ExecutorService executor, int workers) {
        this.columns = columns;
        this.executor = executor;
        this.workers = workers;
    }

    /// Runs `task` for every column, on the workers and the calling thread, and returns once
    /// every column has run.
    ///
    /// @throws IOException or a `RuntimeException` or [Error], the first failure in schema order, as
    ///         raised
    public void append(TaskRun.Task task) throws IOException {
        TaskRun current = new TaskRun(columns, task, true);
        publish(current);
        try {
            startWorkers();
        }
        catch (Throwable t) {
            current.cancel();
            raiseBefore(t, current);
            throw t;
        }
        current.finish();
    }

    /// Raises the first failure of a column of `ended`, if there is one, with `startFailure`
    /// suppressed.
    private static void raiseBefore(Throwable startFailure, TaskRun ended) throws IOException {
        try {
            ended.finish();
        }
        catch (Throwable columnFailure) {
            columnFailure.addSuppressed(startFailure);
            throw columnFailure;
        }
    }

    /// Starts workers until [#workers] are running.
    private void startWorkers() {
        for (int started = running.get(); started < workers; started = running.get()) {
            if (running.compareAndSet(started, started + 1)) {
                startWorker();
            }
        }
    }

    /// Sends waiting workers away: each releases its pool thread at once.
    public void retire() {
        publish(null);
    }

    /// Hands workers `next`, waking those parked for it.
    private void publish(TaskRun next) {
        publishedAt = System.nanoTime();
        slice = next;
        for (Thread worker = parked.poll(); worker != null; worker = parked.poll()) {
            LockSupport.unpark(worker);
        }
    }

    private void startWorker() {
        try {
            executor.execute(this::work);
        }
        catch (Throwable t) {
            running.decrementAndGet();
            throw t;
        }
    }

    /// A worker task: claims columns from each slice it sees, until it is retired or no slice
    /// follows the last one within [#LINGER_NANOS]. One that has served [#TENURE_NANOS] goes to
    /// the back of the pool's queue at the end of a slice, still counted as running, so that tasks
    /// queued by other users of the pool run before it.
    private void work() {
        boolean requeued = false;
        try {
            long start = System.nanoTime();
            TaskRun taken = null;
            for (TaskRun next = slice; next != null; next = awaitNext(taken)) {
                next.work();
                taken = next;
                if (System.nanoTime() - start >= TENURE_NANOS) {
                    requeued = requeue();
                    return;
                }
            }
        }
        finally {
            if (!requeued) {
                running.decrementAndGet();
            }
        }
    }

    /// Queues this worker again; `false` where the pool takes no more tasks.
    private boolean requeue() {
        try {
            executor.execute(this::work);
            return true;
        }
        catch (RejectedExecutionException e) {
            return false;
        }
    }

    /// The slice after `taken`, or `null` where none comes within [#LINGER_NANOS] or the workers
    /// are retired: spinning for the [WakeCost], then parked until a slice is published or the
    /// wait runs out.
    ///
    /// A worker leaving just as a slice is published is still counted by the caller starting
    /// workers for it, so that slice may run with one worker fewer; the next one starts it again.
    private TaskRun awaitNext(TaskRun taken) {
        long start = System.nanoTime();
        long spin = WakeCost.spin(LINGER_NANOS);
        TaskRun next = slice;
        while (next == taken && System.nanoTime() - start < spin) {
            Thread.onSpinWait();
            next = slice;
        }
        if (next != taken) {
            return next;
        }
        Thread self = Thread.currentThread();
        parked.add(self);
        try {
            boolean parked = false;
            // Read after registering, so a slice published before it is seen here and one
            // published after it wakes this thread.
            for (next = slice; next == taken; next = slice) {
                long left = LINGER_NANOS - (System.nanoTime() - start);
                if (left <= 0) {
                    return null;
                }
                LockSupport.parkNanos(this, left);
                parked = true;
            }
            if (parked && next != null) {
                WakeCost.sample(publishedAt);
            }
            return next;
        }
        finally {
            parked.remove(self);
        }
    }
}
