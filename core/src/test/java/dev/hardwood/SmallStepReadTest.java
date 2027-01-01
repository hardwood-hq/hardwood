/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood;

import org.junit.platform.suite.api.AfterSuite;
import org.junit.platform.suite.api.BeforeSuite;
import org.junit.platform.suite.api.ExcludeTags;
import org.junit.platform.suite.api.SelectClasses;
import org.junit.platform.suite.api.Suite;

import dev.hardwood.batch.SevenRowBatches;
import dev.hardwood.internal.reader.engine.DecodeStepSizes;

/// The differential, encoding, dictionary and filter read tests with flat pages decoded in steps of
/// one batch of 7 rows, and pages smaller than 100 bytes of values collected into one job.
@Suite(failIfNoTests = false)
@ExcludeTags("auto-batch-size")
@SelectClasses({
        DifferentialReadTest.class,
        DifferentialNullTest.class,
        DifferentialValueTest.class,
        DifferentialColumnReadTest.class,
        EncodingRoundTripTest.class,
        DictionaryEndToEndTest.class,
        DictionaryFallbackNullsTest.class,
        MisalignedPageBoundariesTest.class,
        PredicatePushDownTest.class,
        ColumnReaderExactFilterTest.class,
        InlineNullPageDropTest.class,
        ExcludeRowsTest.class,
        MultiFileRowReaderTest.class,
        LaterFileFailureTest.class
})
class SmallStepReadTest extends SevenRowBatches {

    private static DecodeStepSizes steps;

    @BeforeSuite
    static void setStepSizes() {
        steps = new DecodeStepSizes(1, 100);
    }

    @AfterSuite
    static void restoreStepSizes() {
        steps.close();
    }
}
