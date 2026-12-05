/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.internal.reader.engine;

import java.util.Arrays;
import java.util.function.IntToLongFunction;

/// The rows a unit not yet planned is taken to keep, for the look-ahead: its first batch's rows in
/// full and the rest at the fraction of its rows the unit planned last kept, every row before any
/// unit is planned; and the sequence number the look-ahead's kept rows end at over the units not
/// yet batched ([#sequencePast]). The floor, a batch's rows, bounds how many units a read plans
/// ahead of its look-ahead's kept rows where units keep no row. Used under the read's lock.
///
/// Each unit's count is the sum of a part counted in full (a planned unit's kept rows, or an
/// unplanned one's rows up to the floor) and a part scaled by the fraction (an unplanned unit's
/// rows past the floor). Both parts are kept in a Fenwick tree over the units in unit order, so
/// the count of any run of units is two prefix sums whatever the fraction, and where the
/// look-ahead ends is a search over them, not a walk over the units it spans.
final class KeptRowsEstimate {

    private final long floor;
    /// the rows the unit planned last kept, `-1` before any is planned, and its rows
    private long lastKept = -1;
    private long lastRows;
    /// Fenwick trees over the units, from index 1: the rows counted in full and the rows counted
    /// at the fraction
    private long[] full = new long[16];
    private long[] scaled = new long[16];
    private int units;

    KeptRowsEstimate(long floor) {
        this.floor = floor;
    }

    /// A unit of `rows` rows is listed, behind those listed.
    void listed(long rows) {
        int j = ++units;
        if (j == full.length) {
            full = Arrays.copyOf(full, j * 2);
            scaled = Arrays.copyOf(scaled, j * 2);
        }
        full[j] = Math.min(rows, floor);
        scaled[j] = Math.max(0, rows - floor);
        for (int k = 1; k < Integer.lowestOneBit(j); k <<= 1) {
            full[j] += full[j - k];
            scaled[j] += scaled[j - k];
        }
    }

    /// Unit `unit`, of `rows` rows, is planned, keeping `kept` of them.
    void planned(int unit, long kept, long rows) {
        if (unit >= units) {
            throw new IllegalStateException("Unit " + unit + " is planned while not listed");
        }
        for (int j = unit + 1; j <= units; j += Integer.lowestOneBit(j)) {
            full[j] += kept - Math.min(rows, floor);
            scaled[j] -= Math.max(0, rows - floor);
        }
        lastKept = kept;
        lastRows = rows;
    }

    /// The sequence number `rows` kept rows end at over the units from `from` on in unit order,
    /// unit `i` numbered from `base(i)`: a planned unit counted by the rows it keeps, any other by
    /// the rows it is taken to keep ([#of]), and past the last every row from `endSequence`.
    long sequencePast(int from, IntToLongFunction base, long endSequence, long rows) {
        long fromFull = 0;
        long fromScaled = 0;
        for (int j = from; j > 0; j -= Integer.lowestOneBit(j)) {
            fromFull += full[j];
            fromScaled += scaled[j];
        }
        // the most units from the first whose count past unit `from` stays below `rows`
        int at = 0;
        long atFull = 0;
        long atScaled = 0;
        for (int step = Integer.highestOneBit(Math.max(units, 1)); step > 0; step >>= 1) {
            int j = at + step;
            if (j <= units && count(atFull + full[j] - fromFull, atScaled + scaled[j] - fromScaled) < rows) {
                at = j;
                atFull += full[j];
                atScaled += scaled[j];
            }
        }
        if (at <= from) {
            // rows is zero, or within unit `from`
            return from < units ? base.applyAsLong(from) + rows : endSequence + rows;
        }
        long left = rows - count(atFull - fromFull, atScaled - fromScaled);
        return at < units ? base.applyAsLong(at) + left : endSequence + left;
    }

    /// The rows a unit of `rows` rows not yet planned is taken to keep.
    long of(long rows) {
        return count(Math.min(rows, floor), Math.max(0, rows - floor));
    }

    /// The rows counted of `full` rows counted in full and `scaled` rows counted at the fraction
    /// the unit planned last kept.
    private long count(long full, long scaled) {
        if (lastKept < 0 || lastRows == 0) {
            return full + scaled;
        }
        return full + (long) ((double) scaled * lastKept / lastRows);
    }
}
