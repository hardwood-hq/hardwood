/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood;

import org.junit.platform.suite.api.ExcludeTags;
import org.junit.platform.suite.api.SelectClasses;
import org.junit.platform.suite.api.Suite;

import dev.hardwood.batch.SevenRowBatches;

/// The filter and multi-file read tests at a batch capacity of 7.
@Suite(failIfNoTests = false)
@ExcludeTags("auto-batch-size")
@SelectClasses({
        FilterOnlyColumnSkipTest.class,
        AlwaysMatchingRowGroupTest.class,
        PredicatePushDownTest.class,
        ColumnReaderExactFilterTest.class,
        MultiFileRowReaderTest.class,
        LaterFileFailureTest.class,
        InlineNullPageDropTest.class,
        RowIndexesReadTest.class
})
class SmallBatchFilterTest extends SevenRowBatches {
}
