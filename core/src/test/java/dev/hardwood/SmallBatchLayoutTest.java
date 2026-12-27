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

import dev.hardwood.batch.SevenRowBatches;

/// The page layout, nesting, dictionary and encoding read tests at a batch capacity of 7.
@Suite(failIfNoTests = false)
@SelectClasses({
        ColumnReaderRowSelectionTest.class,
        MisalignedPageBoundariesTest.class,
        NestedV1NoIndexFallbackTest.class,
        NestedV1MidRecordPagesTest.class,
        NestedV2NoIndexMaskingTest.class,
        FixedSizeListFastPathReadTest.class,
        ColumnReaderLayerModelTest.class,
        DictionaryEndToEndTest.class,
        DictionaryFallbackNullsTest.class,
        EncodingRoundTripTest.class
})
class SmallBatchLayoutTest extends SevenRowBatches {
}
