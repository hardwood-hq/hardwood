/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.tornadovm.internal;

import java.util.List;

import dev.hardwood.metadata.PhysicalType;
import dev.hardwood.tornadovm.Aggregate;

/// The running values of a query's aggregates, merged a row group's partials at a time from the
/// device or the host. A minimum or maximum is held as an order key: the value itself for an
/// integer column, [QueryKernels#floatKey] or [QueryKernels#doubleKey] for a floating-point one.
public final class Accumulator {

    private final List<QueryPlan.AggregateSpec> specs;
    private final long[] longs;
    private final double[] doubles;
    private final long[] counts;

    public Accumulator(List<QueryPlan.AggregateSpec> specs) {
        this.specs = specs;
        int n = specs.size();
        this.longs = new long[n];
        this.doubles = new double[n];
        this.counts = new long[n];
        for (int i = 0; i < n; i++) {
            Aggregate.Kind kind = specs.get(i).kind();
            if (kind == Aggregate.Kind.MIN) {
                longs[i] = Long.MAX_VALUE;
            }
            else if (kind == Aggregate.Kind.MAX) {
                longs[i] = Long.MIN_VALUE;
            }
        }
    }

    /// Merges a partial of aggregate `index`: a count, an integer sum or an order key in `bits`, a
    /// floating-point sum in `value`, over `count` values (rows, for a count).
    public void merge(int index, long bits, double value, long count) {
        QueryPlan.AggregateSpec spec = specs.get(index);
        switch (spec.kind()) {
            case COUNT -> longs[index] += count;
            case SUM, SUM_OF_PRODUCTS -> {
                if (spec.floating()) {
                    doubles[index] += value;
                }
                else {
                    longs[index] += bits;
                }
            }
            case MIN -> longs[index] = count == 0 ? longs[index] : Math.min(longs[index], bits);
            case MAX -> longs[index] = count == 0 ? longs[index] : Math.max(longs[index], bits);
        }
        counts[index] += count;
    }

    /// The count of values aggregate `index` saw.
    public long count(int index) {
        return counts[index];
    }

    /// The `long` value of aggregate `index`.
    public long longValue(int index) {
        return longs[index];
    }

    /// The `double` value of aggregate `index`.
    public double doubleValue(int index) {
        QueryPlan.AggregateSpec spec = specs.get(index);
        if (spec.kind() == Aggregate.Kind.MIN || spec.kind() == Aggregate.Kind.MAX) {
            long key = longs[index];
            if (spec.type() == PhysicalType.FLOAT) {
                int bits = (int) key;
                return Float.intBitsToFloat(bits ^ ((bits >> 31) & 0x7fffffff));
            }
            return Double.longBitsToDouble(key ^ ((key >> 63) & 0x7fffffffffffffffL));
        }
        return doubles[index];
    }
}
