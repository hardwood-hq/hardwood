/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.http;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

/// Runs the checks of an [IdleBoundSubscriber] after a delay.
@FunctionalInterface
public interface IdleTimer {

    /// Waits on the scheduler [CompletableFuture] shares across the JVM, and starts a virtual
    /// thread for each check that comes due: a check can block, and the scheduler's one thread
    /// serves every other timeout of the application. A cancelled check leaves the scheduler's
    /// queue. A delay of more nanoseconds than a `long` holds, about 292 years, is cut to that.
    IdleTimer DELAYED = (check, delay) -> {
        CompletableFuture<Void> timer = new CompletableFuture<>();
        timer.thenRunAsync(check, task -> Thread.ofVirtual().name("hardwood-http-timeout").start(task));
        return timer.completeOnTimeout(null, TimeUnit.NANOSECONDS.convert(delay), TimeUnit.NANOSECONDS);
    };

    /// Runs `check` once, after `delay`, unless the returned future is cancelled before.
    Future<?> schedule(Runnable check, Duration delay);
}
