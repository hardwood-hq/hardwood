/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.writer;

import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;
import java.util.function.IntSupplier;

/// The workers of one flush, tasks of the pool that encode chunks and then compress page bodies
/// the chunks still being encoded hand off, so that a chunk's compression spreads across threads.
///
/// **Handing off.** A worker past its last chunk takes bodies, and has at most one queued on
/// average, so that it finds the next where it ends one. A chunk hands a body off only while fewer
/// are queued than there are such workers and workers the pool has yet to start, and compresses it
/// itself otherwise, which bounds the arrays they take. A flush that has failed hands none off.
///
/// **Making way.** A worker without a chunk keeps its pool thread only while no other task is
/// queued on the pool. It looks after each body, and at least every [#CHECK_NANOS] while it waits,
/// and ends where it finds one. The next page no worker has room for has one queued in its
/// place, behind the tasks it made way for, and waits for it: a worker that found no body would make
/// way again at once, so on a busy pool the chunk would be left to compress every page. Workers of this flush still queued do not count as
/// other tasks: a worker ending for one of them would leave the flush with one fewer.
///
/// A body still queued when its chunk ends is taken back by the chunk ([DataPageWriter]), so no
/// chunk waits for a worker to start one. A worker the pool still holds once the flush has ended
/// ends at once and references nothing of the row group ([TaskRun]).
final class PageHandOff {

    /// How long a waiting worker parks before it looks for other tasks on the pool.
    private static final long CHECK_NANOS = 1_000_000;

    private final Executor executor;
    private final IntSupplier poolQueueSize;
    private final int limit;
    private final TaskRun chunks;
    /// Workers queued on the pool or running.
    private final AtomicInteger workers = new AtomicInteger();
    /// Workers queued on the pool and not started.
    private final AtomicInteger unstarted = new AtomicInteger();
    /// Workers past their last chunk, waiting for a body or compressing one.
    private final AtomicInteger takingBodies = new AtomicInteger();
    /// Bodies reserved or queued, and not yet taken by a worker.
    private final AtomicInteger queued = new AtomicInteger();
    private final ConcurrentLinkedQueue<TaskRun> bodies = new ConcurrentLinkedQueue<>();
    private final ConcurrentLinkedQueue<Thread> parked = new ConcurrentLinkedQueue<>();
    private volatile boolean ended;

    /// @param executor the pool the workers run on
    /// @param poolQueueSize the number of tasks queued on the pool, whoever queued them
    /// @param limit the most workers to have at once
    /// @param chunks the chunks of the flush
    PageHandOff(Executor executor, IntSupplier poolQueueSize, int limit, TaskRun chunks) {
        this.executor = executor;
        this.poolQueueSize = poolQueueSize;
        this.limit = limit;
        this.chunks = chunks;
    }

    /// Queues the workers on the pool.
    ///
    /// @throws RejectedExecutionException if the pool is shut down
    void start() {
        while (addWorker()) {
        }
    }

    /// Reserves a place in the queue for the next body; `false` where the chunk should compress it
    /// itself.
    boolean tryReserve() {
        if (!chunks.allClaimed()) {
            return false;
        }
        return reservePlace() || replaceWorker() && reservePlace();
    }

    private boolean reservePlace() {
        for (int count = queued.get(); count < takingBodies.get() + unstarted.get(); count = queued.get()) {
            if (queued.compareAndSet(count, count + 1)) {
                return true;
            }
        }
        return false;
    }

    /// Queues `page` in the place [#tryReserve()] reserved.
    void submit(TaskRun page) {
        bodies.add(page);
        LockSupport.unpark(parked.poll());
    }

    /// Sends the waiting workers away: the flush has no page left to hand off.
    void end() {
        ended = true;
        for (Thread worker = parked.poll(); worker != null; worker = parked.poll()) {
            LockSupport.unpark(worker);
        }
    }

    /// Queues a worker where one has made way; `false` where none has. A pool that takes no more
    /// tasks leaves the pages to their chunks.
    private boolean replaceWorker() {
        try {
            return addWorker();
        }
        catch (RejectedExecutionException e) {
            return false;
        }
    }

    /// Queues a worker on the pool; `false` where there are [#limit] already.
    private boolean addWorker() {
        for (int count = workers.get(); count < limit; count = workers.get()) {
            if (workers.compareAndSet(count, count + 1)) {
                queueWorker();
                return true;
            }
        }
        return false;
    }

    private void queueWorker() {
        // Counted before it is queued, so that no worker takes it for another's task
        unstarted.incrementAndGet();
        try {
            executor.execute(this::work);
        }
        catch (Throwable t) {
            unstarted.decrementAndGet();
            workers.decrementAndGet();
            throw t;
        }
    }

    private void work() {
        unstarted.decrementAndGet();
        try {
            chunks.work();
            compressBodies();
        }
        finally {
            workers.decrementAndGet();
        }
    }

    /// Compresses bodies as they are handed off, until the flush ends or another task needs the
    /// thread.
    private void compressBodies() {
        takingBodies.incrementAndGet();
        try {
            while (!ended) {
                TaskRun page = bodies.poll();
                if (page != null) {
                    queued.decrementAndGet();
                    // Does nothing where the chunk has taken the page back
                    page.work();
                }
                if (poolQueueSize.getAsInt() > unstarted.get()) {
                    return;
                }
                if (page == null) {
                    park();
                }
            }
        }
        finally {
            takingBodies.decrementAndGet();
        }
    }

    /// Waits for a body, for at most [#CHECK_NANOS].
    private void park() {
        Thread self = Thread.currentThread();
        parked.add(self);
        // Read after registering, so a body queued before it is seen here and one queued after it
        // wakes this thread.
        if (bodies.isEmpty() && !ended) {
            LockSupport.parkNanos(this, CHECK_NANOS);
        }
        parked.remove(self);
    }
}
