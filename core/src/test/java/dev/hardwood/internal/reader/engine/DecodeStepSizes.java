/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.engine;

/// Sets the sizes of the decode steps of the reads started until it is closed, which restores those the
/// JVM was started with.
public final class DecodeStepSizes implements AutoCloseable {

    private final String max = System.getProperty(CellWriter.STEP_MAX_BYTES_PROPERTY);
    private final String min = System.getProperty(PageTracker.STEP_MIN_BYTES_PROPERTY);

    /// @param maxBytes the bytes a step fills before it stops at the next batch, `0` to decode pages whole
    /// @param minBytes the bytes small pages are collected up to, `0` to decode each on its own
    public DecodeStepSizes(long maxBytes, long minBytes) {
        System.setProperty(CellWriter.STEP_MAX_BYTES_PROPERTY, Long.toString(maxBytes));
        System.setProperty(PageTracker.STEP_MIN_BYTES_PROPERTY, Long.toString(minBytes));
    }

    /// Every page decoded whole, in a job of its own.
    public static DecodeStepSizes wholePages() {
        return new DecodeStepSizes(0, 0);
    }

    @Override
    public void close() {
        restore(CellWriter.STEP_MAX_BYTES_PROPERTY, max);
        restore(PageTracker.STEP_MIN_BYTES_PROPERTY, min);
    }

    private static void restore(String property, String value) {
        if (value == null) {
            System.clearProperty(property);
        }
        else {
            System.setProperty(property, value);
        }
    }
}
