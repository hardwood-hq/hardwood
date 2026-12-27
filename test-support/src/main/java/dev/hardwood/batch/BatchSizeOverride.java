/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.batch;

/// Sets the internal system property `hardwood.internal.batchSize`, which replaces the auto batch
/// size of every read, and restores what it held before.
final class BatchSizeOverride {

    static final String PROPERTY = "hardwood.internal.batchSize";

    private String previous;

    void set(int batchSize) {
        previous = System.setProperty(PROPERTY, Integer.toString(batchSize));
    }

    void restore() {
        if (previous == null) {
            System.clearProperty(PROPERTY);
        }
        else {
            System.setProperty(PROPERTY, previous);
        }
    }
}
