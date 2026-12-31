/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.batch;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/// Holders keep a returned holder only while a batch is left to take it.
class BatchHoldersTest {

    private final BatchHolders holders = BatchHolders.flat("v", 8);

    @Test
    void everyReturnedHolderIsKeptUntilTheBatchesAreKnown() {
        DecodedColumnBatch first = holders.newBatch();
        DecodedColumnBatch second = holders.newBatch();
        holders.recycle(first);
        holders.recycle(second);

        assertThat(holders.free()).isEqualTo(2);
        assertThat(holders.newBatch()).isSameAs(second);
        assertThat(holders.newBatch()).isSameAs(first);
    }

    @Test
    void theHoldersReturnedFirstAreLetGoOfOnceTheBatchesAreKnown() {
        DecodedColumnBatch first = holders.newBatch();
        DecodedColumnBatch second = holders.newBatch();
        DecodedColumnBatch third = holders.newBatch();
        holders.recycle(first);
        holders.recycle(second);
        holders.recycle(third);

        holders.expect(4);

        assertThat(holders.free()).isEqualTo(1);
        assertThat(holders.newBatch()).isSameAs(third);
        assertThat(holders.free()).isZero();
    }

    @Test
    void aHolderIsKeptOnlyWhileABatchIsLeftToTakeIt() {
        DecodedColumnBatch first = holders.newBatch();
        DecodedColumnBatch second = holders.newBatch();
        holders.expect(3);

        holders.recycle(first);
        holders.recycle(second);

        assertThat(holders.free()).isEqualTo(1);
        DecodedColumnBatch last = holders.newBatch();
        assertThat(last).isSameAs(first);
        holders.recycle(last);
        assertThat(holders.free()).isZero();
    }

    @Test
    void noHolderIsKeptWhereEveryBatchHasTakenOneBeforeTheBatchesAreKnown() {
        DecodedColumnBatch only = holders.newBatch();
        holders.expect(1);

        holders.recycle(only);

        assertThat(holders.free()).isZero();
    }

    @Test
    void nestedHoldersAreNeverKept() {
        BatchHolders nested = BatchHolders.nested("v");
        nested.newBatch();
        nested.expect(2);

        assertThat(nested.free()).isZero();
    }
}
