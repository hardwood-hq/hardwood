/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.writer;

import java.io.IOException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;

/// A fixed number of indexed tasks, run by whichever threads call [#work()], the thread that
/// waits for them among them: the columns of a slice ([ParallelAppend]), the chunks of a row group
/// ([RowGroupFlush]), or the one page body a chunk hands off ([DataPageWriter]).
///
/// **Claiming.** Each task is claimed exactly once, in index order. The waiting thread claims too,
/// so it never waits for a pool to start a task, only for tasks other threads have claimed. A task
/// queued on a pool that starts after every index is claimed does nothing.
///
/// **Failure.** A task that throws stops the claiming. Every task claimed until then runs to its
/// end before a wait returns, so no thread still works on what the tasks share once the failure
/// leaves. Since tasks are claimed in order, every task before a failing one has been claimed, and
/// the first failure in index order is the one a single thread running them would raise.
///
/// **Settling.** Every task settles exactly once: by ending, or, where none has claimed it, by the
/// claiming being stopped. Settling allocates nothing: it happens where a task may just have failed
/// to allocate, and a task never settled would leave its waiter waiting.
///
/// **Waiting.** One thread waits: where the tasks are about as short as a wake-up, it first spins
/// for the [WakeCost]. It then parks until the task it waits for wakes it, and looks again after
/// [#WAIT_NANOS] should a wake-up not come, as where a `StackOverflowError` strikes between settling
/// a task and the `unpark`. A wait allocates nothing either, so it cannot fail while tasks still
/// run.
///
/// **Retention.** Once every task has settled, the run lets go of what the tasks work on: a pool
/// busy with other work can keep a task queued long after, which has nothing left to claim.
public final class TaskRun {

    /// Runs the task at one index.
    @FunctionalInterface
    public interface Task {

        void run(int index) throws IOException;
    }

    /// What [#claim()] returns once no task is left to claim.
    static final int NONE = -1;

    /// How long a waiting thread parks before it looks again.
    private static final long WAIT_NANOS = 1_000_000;

    static {
        // Links what a first wait runs, which allocates: the first may be for tasks still running
        // after one has exhausted the heap. The permit makes the park return at once.
        WakeCost.spin(WAIT_NANOS);
        LockSupport.unpark(Thread.currentThread());
        LockSupport.parkNanos(TaskRun.class, 1);
    }

    private final int count;
    /// Let go of once every task has settled, after which no thread reads it.
    private Task task;
    /// The next index to claim; any value from [#count] up means none is left.
    private final AtomicInteger next = new AtomicInteger();
    /// Set before a stop of the claiming moves [#next].
    private volatile boolean stopped;
    private final Outcome[] outcomes;
    private final boolean spins;
    private volatile Thread waiter;
    /// The task [#waiter] waits for.
    private volatile int awaited = NONE;
    /// When the `unpark` of the waiter was issued, `0` before; tells it what waking took.
    private volatile long wokenAt;

    /// How one task settled. A field of an object made with the run rather than an element of an
    /// `AtomicIntegerArray`, whose first use links a `VarHandle`, which allocates.
    private static final class Outcome {
        /// What the task threw, written before it settles.
        private Throwable failure;
        private volatile boolean settled;
    }

    /// @param count the number of tasks
    /// @param task runs each of them
    /// @param spins whether a wait spins before it parks, and what waking it took counts towards the
    ///        [WakeCost]. Only for the tasks of an append: a longer wait in between, as for a chunk,
    ///        would lower the estimate append workers spin for, and the caller would have to wake
    ///        them for each slice.
    TaskRun(int count, Task task, boolean spins) {
        this.count = count;
        this.task = task;
        this.spins = spins;
        this.outcomes = new Outcome[count];
        for (int i = 0; i < count; i++) {
            outcomes[i] = new Outcome();
        }
    }

    /// Claims and runs tasks until none is left.
    void work() {
        for (int i = claim(); i != NONE; i = claim()) {
            run(i);
        }
    }

    /// Claims the next task for the calling thread, which has to [#run] it, or returns [#NONE].
    int claim() {
        int index = next.getAndIncrement();
        return index < count ? index : NONE;
    }

    /// Whether every task has been claimed; `false` where claiming was stopped.
    boolean allClaimed() {
        return next.get() >= count && !stopped;
    }

    /// Runs the task at `index`, which the calling thread claimed, and settles it, its failure
    /// recorded for the thread that waits.
    void run(int index) {
        boolean failed = false;
        try {
            task.run(index);
        }
        catch (Throwable t) {
            failed = true;
            outcomes[index].failure = t;
            stop();
        }
        finally {
            outcomes[index].settled = true;
            // Woken for a failure too: the task waited for may be one no thread will claim now.
            if (awaited == index || failed) {
                wokenAt = System.nanoTime();
                LockSupport.unpark(waiter);
            }
        }
    }

    /// Whether the task at `index` has settled.
    boolean isDone(int index) {
        return outcomes[index].settled;
    }

    /// Waits for the task at `index`, which some thread has claimed, and raises its failure as it
    /// was thrown.
    void await(int index) throws IOException {
        awaitSettled(index);
        rethrow(outcomes[index].failure);
    }

    /// Runs the tasks left to claim, waits for those other threads have claimed, and raises the
    /// first failure in index order as it was thrown.
    void finish() throws IOException {
        work();
        awaitAll();
        for (Outcome outcome : outcomes) {
            rethrow(outcome.failure);
        }
    }

    /// Stops the claiming and waits for every task already claimed, whatever its outcome.
    void cancel() {
        stop();
        awaitAll();
    }

    /// Stops the claiming and settles the tasks not claimed. A claim either precedes the
    /// `getAndSet` and returns an index below what it returns, or follows it and returns [#NONE],
    /// so the tasks from it on are exactly those not claimed; a second stop finds none.
    private void stop() {
        stopped = true;
        for (int i = next.getAndSet(count); i < count; i++) {
            outcomes[i].settled = true;
        }
    }

    /// Waits for every task to settle, the last first: it tends to end last, so that one wait
    /// covers the others.
    private void awaitAll() {
        for (int i = count - 1; i >= 0; i--) {
            awaitSettled(i);
        }
        task = null;
    }

    /// Waits until the task at `index` has settled.
    private void awaitSettled(int index) {
        if (isDone(index)) {
            return;
        }
        long start = System.nanoTime();
        long spin = spins ? WakeCost.spin(WAIT_NANOS) : 0;
        while (System.nanoTime() - start < spin) {
            Thread.onSpinWait();
            if (isDone(index)) {
                return;
            }
        }
        wokenAt = 0;
        waiter = Thread.currentThread();
        // Registered before the task is looked at again, and a task settles before it looks for a
        // waiter, so one of the two sees the other.
        awaited = index;
        boolean parked = false;
        while (!isDone(index)) {
            LockSupport.parkNanos(this, WAIT_NANOS);
            parked = true;
        }
        awaited = NONE;
        if (parked && spins) {
            WakeCost.sample(wokenAt);
        }
    }

    private static void rethrow(Throwable failure) throws IOException {
        if (failure != null) {
            TaskRun.<IOException> throwAs(failure);
        }
    }

    /// Throws `failure` as it is. A [Task] declares `IOException` alone, so what it threw is an `E`
    /// or unchecked.
    @SuppressWarnings("unchecked")
    private static <E extends Throwable> void throwAs(Throwable failure) throws E {
        throw (E) failure;
    }
}
