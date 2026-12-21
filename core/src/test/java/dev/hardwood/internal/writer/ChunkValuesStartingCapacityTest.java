/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.writer;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/// The starting capacity of a column's stores follows both the byte target's share and the row
/// target, so a large byte target with a small row target does not allocate a full byte-sized
/// window before the first record.
class ChunkValuesStartingCapacityTest {

    @Test
    void capsTheStartingCapacityAtTheRowTarget() {
        assertThat(ChunkValues.startingCapacity(Long.MAX_VALUE, 21, 10_000)).isEqualTo(10_000);
    }

    @Test
    void keepsTheFloorForATargetLargeEnoughToFillIt() {
        assertThat(ChunkValues.startingCapacity(1_000, 21, 10_000)).isEqualTo(512);
    }

    @Test
    void letsTheRowTargetCapBelowTheFloor() {
        assertThat(ChunkValues.startingCapacity(Long.MAX_VALUE, 21, 100)).isEqualTo(100);
    }

    @Test
    void keepsTheCeilingWhenBothTargetsAllowIt() {
        assertThat(ChunkValues.startingCapacity(Long.MAX_VALUE, 21, 200_000)).isEqualTo(65_536);
    }
}
