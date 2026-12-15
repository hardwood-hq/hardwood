/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.tornadovm;

import java.util.List;

/// The values of a [GpuAggregation]'s aggregates, in the order they were asked for, and how its
/// row groups were computed.
public final class AggregateResult {

    private final List<Aggregate> aggregates;
    private final long[] longs;
    private final double[] doubles;
    private final boolean[] floating;
    private final long[] counts;
    private final int deviceRowGroups;
    private final int hostRowGroups;
    private final GpuScanOptions.Decoder decoder;

    AggregateResult(List<Aggregate> aggregates, long[] longs, double[] doubles, boolean[] floating, long[] counts,
                    int deviceRowGroups, int hostRowGroups, GpuScanOptions.Decoder decoder) {
        this.aggregates = List.copyOf(aggregates);
        this.longs = longs;
        this.doubles = doubles;
        this.floating = floating;
        this.counts = counts;
        this.deviceRowGroups = deviceRowGroups;
        this.hostRowGroups = hostRowGroups;
        this.decoder = decoder;
    }

    /// How the row groups on the device were read: [GpuScanOptions.Decoder#CUDF],
    /// [GpuScanOptions.Decoder#KERNELS], or [GpuScanOptions.Decoder#HOST] when none were.
    public GpuScanOptions.Decoder decoder() {
        return decoder;
    }

    /// The aggregates, in the order they were asked for.
    public List<Aggregate> aggregates() {
        return aggregates;
    }

    /// Whether aggregate `index` saw no value: a sum, minimum or maximum over no rows.
    public boolean isNull(int index) {
        return aggregates.get(index).kind() != Aggregate.Kind.COUNT && counts[index] == 0;
    }

    /// The value of aggregate `index`, one whose value is a `long`.
    ///
    /// @throws IllegalStateException if its value is a `double`, or it is null
    public long getLong(int index) {
        if (floating[index]) {
            throw new IllegalStateException("Aggregate " + index + " (" + aggregates.get(index) + ") is a double");
        }
        requireNotNull(index);
        return longs[index];
    }

    /// The value of aggregate `index`, one whose value is a `double`.
    ///
    /// @throws IllegalStateException if its value is a `long`, or it is null
    public double getDouble(int index) {
        if (!floating[index]) {
            throw new IllegalStateException("Aggregate " + index + " (" + aggregates.get(index) + ") is a long");
        }
        requireNotNull(index);
        return doubles[index];
    }

    /// The row groups computed on the device.
    public int deviceRowGroups() {
        return deviceRowGroups;
    }

    /// The row groups computed on the host, whose columns the device could not decode.
    public int hostRowGroups() {
        return hostRowGroups;
    }

    private void requireNotNull(int index) {
        if (isNull(index)) {
            throw new IllegalStateException("Aggregate " + index + " (" + aggregates.get(index) + ") saw no value");
        }
    }
}
