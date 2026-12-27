/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood;

import org.junit.platform.suite.api.SelectClasses;
import org.junit.platform.suite.api.Suite;

import dev.hardwood.batch.SingleRowBatches;

/// The nested and `V1` page layout read tests at a batch capacity of 1.
@Suite(failIfNoTests = false)
@SelectClasses({
        ColumnReaderRowSelectionTest.class,
        MisalignedPageBoundariesTest.class,
        NestedV1NoIndexFallbackTest.class,
        NestedV1MidRecordPagesTest.class,
        NestedV2NoIndexMaskingTest.class,
        FixedSizeListFastPathReadTest.class,
        EncodingRoundTripTest.class
})
class SingleRowBatchLayoutTest extends SingleRowBatches {
}
