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

/// Base of the suites whose classes read at a batch capacity of 7. It is coprime with the fixtures'
/// page periods, so pages span many batches and batches many pages.
///
/// A suite sets `failIfNoTests = false`, since a selection by tag can leave it without tests.
@ConfigurationParameter(key = "junit.jupiter.extensions.autodetection.enabled", value = "true")
public abstract class SevenRowBatches {

    private static final BatchSizeOverride OVERRIDE = new BatchSizeOverride();

    @BeforeSuite
    static void setBatchSize() {
        OVERRIDE.set(7);
    }

    @AfterSuite
    static void restoreBatchSize() {
        OVERRIDE.restore();
    }
}
