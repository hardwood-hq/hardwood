/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.batch;

import org.junit.jupiter.api.extension.ExtensionContext;
import org.junit.jupiter.api.extension.LifecycleMethodExecutionExceptionHandler;
import org.junit.jupiter.api.extension.TestExecutionExceptionHandler;

/// Adds the batch capacity of a small-batch suite to each failure in it, as a suppressed exception:
/// a failure names the test class, which also runs outside the suite. The suites register it through
/// JUnit's extension auto-detection, which no other run enables.
public final class BatchSizeInFailures implements TestExecutionExceptionHandler,
        LifecycleMethodExecutionExceptionHandler {

    @Override
    public void handleTestExecutionException(ExtensionContext context, Throwable failure) throws Throwable {
        throw withBatchSize(failure);
    }

    @Override
    public void handleBeforeAllMethodExecutionException(ExtensionContext context, Throwable failure)
            throws Throwable {
        throw withBatchSize(failure);
    }

    @Override
    public void handleBeforeEachMethodExecutionException(ExtensionContext context, Throwable failure)
            throws Throwable {
        throw withBatchSize(failure);
    }

    @Override
    public void handleAfterEachMethodExecutionException(ExtensionContext context, Throwable failure)
            throws Throwable {
        throw withBatchSize(failure);
    }

    @Override
    public void handleAfterAllMethodExecutionException(ExtensionContext context, Throwable failure)
            throws Throwable {
        throw withBatchSize(failure);
    }

    private static Throwable withBatchSize(Throwable failure) {
        failure.addSuppressed(new RunAtBatchSize(System.getProperty(BatchSizeOverride.PROPERTY)));
        return failure;
    }

    /// Names the batch capacity a failed test ran at.
    private static final class RunAtBatchSize extends Exception {

        RunAtBatchSize(String batchSize) {
            super("The test ran with " + BatchSizeOverride.PROPERTY + "=" + batchSize, null, false, false);
        }
    }
}
