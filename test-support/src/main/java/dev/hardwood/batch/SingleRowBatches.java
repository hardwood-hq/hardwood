/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.batch;

import org.junit.platform.suite.api.AfterSuite;
import org.junit.platform.suite.api.BeforeSuite;
import org.junit.platform.suite.api.ConfigurationParameter;

/// Base of the suites whose classes read at a batch capacity of 1, where every record start is a
/// batch edge.
///
/// A suite sets `failIfNoTests = false`, since a selection by tag can leave it without tests.
@ConfigurationParameter(key = "junit.jupiter.extensions.autodetection.enabled", value = "true")
public abstract class SingleRowBatches {

    private static final BatchSizeOverride OVERRIDE = new BatchSizeOverride();

    @BeforeSuite
    static void setBatchSize() {
        OVERRIDE.set(1);
    }

    @AfterSuite
    static void restoreBatchSize() {
        OVERRIDE.restore();
    }
}
