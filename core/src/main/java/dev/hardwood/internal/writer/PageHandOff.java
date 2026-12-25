/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.writer;

import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicInteger;

/// Runs page bodies the chunks of one flush hand off as tasks of the pool, one task per body, so
/// that a chunk's compression spreads across threads and no thread of the pool waits for a body.
///
/// A chunk hands bodies off only once every chunk of the flush is claimed: until then the pool's
/// threads have chunks to encode, and a page is compressed where it is built. A flush that has
/// failed hands none off. At most `limit`
/// tasks are queued or running at once, which bounds the bodies copied for them. A task counts
/// until it has run, also where its chunk has taken the body back, so a pool busy with other work
/// collects no more than that many of them per flush. What stays queued after the flush holds no
/// body ([TaskRun]).
final class PageHandOff {

    private final Executor executor;
    private final int limit;
    private final TaskRun chunks;
    /// Tasks reserved, queued or running.
    private final AtomicInteger outstanding = new AtomicInteger();

    /// @param chunks the chunks of the flush
    PageHandOff(Executor executor, int limit, TaskRun chunks) {
        this.executor = executor;
        this.limit = limit;
        this.chunks = chunks;
    }

    /// Reserves a task for the next body; `false` where the chunk should compress it itself.
    boolean tryReserve() {
        if (!chunks.allClaimed()) {
            return false;
        }
        for (int tasks = outstanding.get(); tasks < limit; tasks = outstanding.get()) {
            if (outstanding.compareAndSet(tasks, tasks + 1)) {
                return true;
            }
        }
        return false;
    }

    /// Queues `page` on the pool as the task [#tryReserve()] reserved. A pool that takes no more
    /// tasks leaves it to its chunk.
    void submit(TaskRun page) {
        try {
            executor.execute(() -> {
                try {
                    page.work();
                }
                finally {
                    outstanding.decrementAndGet();
                }
            });
        }
        catch (RejectedExecutionException e) {
            outstanding.decrementAndGet();
        }
    }
}
