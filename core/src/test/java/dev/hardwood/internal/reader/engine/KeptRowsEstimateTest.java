/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.engine;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class KeptRowsEstimateTest {

    private final KeptRowsEstimate estimate = new KeptRowsEstimate(100);
    private int listed;

    /// Lists a unit of `rows` rows and plans it keeping `kept`.
    private void plan(long kept, long rows) {
        estimate.listed(rows);
        estimate.planned(listed++, kept, rows);
    }

    @Test
    void countsEveryRowBeforeAnyUnitIsPlanned() {
        assertThat(estimate.of(1_000_000)).isEqualTo(1_000_000);
    }

    /// The floor's rows count in full, the 499,900 past it at 0.8 %.
    @Test
    void takesTheFractionTheUnitPlannedLastKeptPastTheFloor() {
        plan(8_000, 1_000_000);

        assertThat(estimate.of(500_000)).isEqualTo(100 + 3_999);
    }

    /// A unit that keeps no row would let every unit after it be planned at once.
    @Test
    void takesAtLeastTheFloorWhereTheLastUnitKeptNoRow() {
        plan(0, 1_000_000);

        assertThat(estimate.of(1_000_000)).isEqualTo(100);
    }

    @Test
    void takesNoMoreThanTheUnitsRows() {
        plan(0, 1_000_000);

        assertThat(estimate.of(40)).isEqualTo(40);
    }

    /// Selectivity changing from high to low: the next estimate follows the unit planned last.
    @Test
    void followsAChangeFromFewKeptRowsToMany() {
        plan(8_000, 1_000_000);
        plan(1_000_000, 1_000_000);

        assertThat(estimate.of(1_000_000)).isEqualTo(1_000_000);
    }

    /// Selectivity changing from low to high.
    @Test
    void followsAChangeFromManyKeptRowsToFew() {
        plan(1_000_000, 1_000_000);
        plan(8_000, 1_000_000);

        assertThat(estimate.of(1_000_000)).isEqualTo(100 + 7_999);
    }

    /// Planned units count the rows they keep, so the look-ahead skips the rows their filters
    /// drop: two units of 1,000 rows keeping 20 each, 30 rows from the first end 10 into the second.
    @Test
    void sequencePastCountsThePlannedUnitsByTheRowsTheyKeep() {
        plan(20, 1000);
        plan(20, 1000);

        long sequence = estimate.sequencePast(0, i -> i * 1000L, 2000, 30);

        assertThat(sequence).isEqualTo(1010);
    }

    /// Units not yet planned count the rows they are taken to keep: after a unit planned keeping 20
    /// of 1,000 rows, two such units count 118 each (the floor's 100 and 2 % of the other 900), so
    /// 150 rows end 32 into the second, not 150 into the first.
    @Test
    void sequencePastCountsTheUnitsNotYetPlannedByTheirEstimate() {
        plan(20, 1000);
        estimate.listed(1000);
        estimate.listed(1000);

        long sequence = estimate.sequencePast(1, i -> i * 1000L, 3000, 150);

        assertThat(sequence).isEqualTo(2032);
    }

    /// Past the units listed, every row counts from the end of the rows listed.
    @Test
    void sequencePastCountsEveryRowPastTheUnitsListed() {
        plan(20, 1000);

        long sequence = estimate.sequencePast(0, i -> 0, 1000, 50);

        assertThat(sequence).isEqualTo(1030);
    }

    @Test
    void sequencePastOfNoRowsIsTheFirstUnitsBase() {
        plan(20, 1000);
        estimate.listed(1000);

        assertThat(estimate.sequencePast(1, i -> i * 1000L, 2000, 0)).isEqualTo(1000);
    }

    @Test
    void rejectsAUnitPlannedBeforeItIsListed() {
        assertThatThrownBy(() -> estimate.planned(0, 20, 1000))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Unit 0 is planned while not listed");
    }

    /// The search over the units finds what a walk over them finds, unit by unit, as units of
    /// varied sizes are listed and planned out of order and the first unit not batched moves on.
    @Test
    void sequencePastMatchesAWalkOverTheUnits() {
        Random random = new Random(1976);
        List<long[]> units = new ArrayList<>(); // {base, rows, kept or -1}
        long end = 0;
        int from = 0;
        for (int step = 0; step < 3_000; step++) {
            int action = random.nextInt(4);
            if (action == 0 || units.isEmpty()) {
                long rows = 1 + random.nextInt(random.nextBoolean() ? 150 : 5_000);
                units.add(new long[]{ end, rows, -1 });
                estimate.listed(rows);
                end += rows;
            }
            else if (action == 1 && from < units.size()) {
                int i = from + random.nextInt(units.size() - from);
                if (units.get(i)[2] < 0) {
                    long kept = random.nextInt(4) == 0 ? 0 : random.nextLong(units.get(i)[1] + 1);
                    units.get(i)[2] = kept;
                    estimate.planned(i, kept, units.get(i)[1]);
                }
            }
            else if (action == 2 && from < units.size() && units.get(from)[2] >= 0) {
                from++;
            }
            long rows = random.nextInt(20_000);
            assertThat(estimate.sequencePast(from, i -> units.get(i)[0], end, rows))
                    .as("step %d", step)
                    .isEqualTo(walk(units, from, end, rows));
        }
    }

    /// The sequence number `rows` kept rows end at, walking the units from `from`.
    private long walk(List<long[]> units, int from, long end, long rows) {
        long full = 0;
        long scaled = 0;
        for (int i = from; i < units.size(); i++) {
            long[] u = units.get(i);
            long before = count(full, scaled);
            if (u[2] >= 0) {
                full += u[2];
            }
            else {
                full += Math.min(u[1], 100);
                scaled += Math.max(0, u[1] - 100);
            }
            if (count(full, scaled) >= rows) {
                return u[0] + rows - before;
            }
        }
        return end + rows - count(full, scaled);
    }

    /// The estimate's count of `full` and `scaled` rows, through a unit of each kind.
    private long count(long full, long scaled) {
        return full + estimate.of(100 + scaled) - 100;
    }
}
