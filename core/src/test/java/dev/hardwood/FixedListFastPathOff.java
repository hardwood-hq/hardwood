/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood;

import java.util.concurrent.Callable;

/// Runs a read with the fixed-size-list fast path turned off through the internal system
/// property `hardwood.internal.fixedListFastPath`, so a test can compare the fast path with the
/// regular reconstruction path on the same file. The property is read when a reader opens, so
/// `read` must open its own reader.
final class FixedListFastPathOff {

    private static final String PROPERTY = "hardwood.internal.fixedListFastPath";

    private FixedListFastPathOff() {
    }

    /// A read that returns nothing.
    interface Read {
        void run() throws Exception;
    }

    static void run(Read read) throws Exception {
        read(() -> {
            read.run();
            return null;
        });
    }

    static <T> T read(Callable<T> read) throws Exception {
        String previous = System.setProperty(PROPERTY, "false");
        try {
            return read.call();
        }
        finally {
            if (previous == null) {
                System.clearProperty(PROPERTY);
            }
            else {
                System.setProperty(PROPERTY, previous);
            }
        }
    }
}
