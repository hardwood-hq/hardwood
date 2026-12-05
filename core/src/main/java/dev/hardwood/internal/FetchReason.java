/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal;

import com.google.errorprone.annotations.MustBeClosed;

/// Per-thread purpose tag attached to `InputFile.readRange` calls so that
/// fetch logs can attribute each network request to the caller (footer
/// body, row-group index region, column data fetch, prefetch, etc.).
///
/// Usage:
///
/// ```java
/// try (FetchReason.Scope ignored = FetchReason.set("rg=1 col=name")) {
///     buf = inputFile.readRange(offset, length);
/// }
/// ```
///
/// `S3InputFile.readRange` reads [#current()] when emitting its fetch log
/// line. Nesting is supported: the inner scope shadows the outer one and
/// restores it on close.
public final class FetchReason {

    // A tag set and restored around a block on the thread running it, which leaves nothing
    // behind: every scope is opened in a try-with-resources (MustBeClosedChecker). It is read
    // deep in an InputFile that no parameter reaches.
    @SuppressWarnings("NoThreadLocal")
    private static final ThreadLocal<String> CURRENT = new ThreadLocal<>();

    private FetchReason() {
    }

    /// Returns the active reason for the current thread, or `"unattributed"`
    /// if no scope is on the stack.
    public static String current() {
        String value = CURRENT.get();
        return value != null ? value : "unattributed";
    }

    /// Sets the reason for the current thread until [Scope#close] is called.
    /// Pass the returned [Scope] to a try-with-resources statement.
    @MustBeClosed
    public static Scope set(String reason) {
        String previous = CURRENT.get();
        CURRENT.set(reason);
        return new Scope(previous);
    }

    public static final class Scope implements AutoCloseable {

        private final String previous;

        private Scope(String previous) {
            this.previous = previous;
        }

        @Override
        public void close() {
            if (previous == null) {
                CURRENT.remove();
            }
            else {
                CURRENT.set(previous);
            }
        }
    }
}
