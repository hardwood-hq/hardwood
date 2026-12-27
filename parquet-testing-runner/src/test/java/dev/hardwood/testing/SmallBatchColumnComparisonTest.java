/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.testing;

import org.junit.platform.suite.api.SelectClasses;
import org.junit.platform.suite.api.Suite;

import dev.hardwood.batch.SevenRowBatches;

/// The column reader comparison against parquet-java at a batch capacity of 7.
@Suite(failIfNoTests = false)
@SelectClasses({
        ParquetColumnComparisonTest.class
})
class SmallBatchColumnComparisonTest extends SevenRowBatches {
}
