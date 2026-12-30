/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.batch;

import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Supplier;

import dev.hardwood.internal.reader.step.ReadQueue;
import dev.hardwood.internal.reader.step.ReadTasks;

/// Stands for the read behind a [BatchExchange] a test publishes to itself: it has no job in
/// flight, can always progress and does nothing on a take, unless told otherwise.
public final class StubRead implements BatchExchange.Read {

    private Runnable onRoom = () -> {
    };
    private Consumer<BooleanSupplier> check = waiting -> {
    };
    private Supplier<String> awaitedColumn = () -> "price";

    /// An exchange of this read on a context with a pool.
    public BatchExchange exchange() {
        return new BatchExchange(this, new ReadTasks(), null);
    }

    /// An exchange of this read on a context of zero threads, whose polls run `queue`.
    public BatchExchange exchange(ReadQueue queue) {
        return new BatchExchange(this, queue.tasks(), queue);
    }

    /// Sets what runs once the consumer took a batch.
    public void onRoom(Runnable action) {
        onRoom = action;
    }

    /// Sets what checks the read's progress.
    public void check(Consumer<BooleanSupplier> check) {
        this.check = check;
    }

    /// Sets what names the column the next batch waits for.
    public void onAwaitedColumn(Supplier<String> awaitedColumn) {
        this.awaitedColumn = awaitedColumn;
    }

    @Override
    public void roomMade() {
        onRoom.run();
    }

    @Override
    public void checkProgress(BooleanSupplier waiting) {
        check.accept(waiting);
    }

    @Override
    public String awaitedColumn() {
        return awaitedColumn.get();
    }
}
