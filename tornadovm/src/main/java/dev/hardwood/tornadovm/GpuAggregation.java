/*
 *  SPDX-License-Identifier: Apache-2.0
 *
 *  Copyright The original authors
 *
 *  Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package dev.hardwood.tornadovm;

import java.io.IOException;
import java.util.List;

import dev.hardwood.HardwoodContext;
import dev.hardwood.InputFile;
import dev.hardwood.reader.FilterPredicate;
import dev.hardwood.tornadovm.internal.Accumulator;
import dev.hardwood.tornadovm.internal.HostAggregates;
import dev.hardwood.tornadovm.internal.QueryPlan;

/// Computes aggregates over the rows of Parquet files that a filter selects, on a TornadoVM device:
/// each row group is decoded, filtered and aggregated where it lies, and only a partial value per
/// block of rows goes back to the host. The filter also drops the row groups whose statistics rule
/// it out. A row group whose columns the device does not decode is computed on the host, with the
/// same comparisons.
///
/// The filter selects rows as Hardwood's readers do: a null never matches a comparison, and
/// floating-point values compare in the order of `Double.compare`. The columns the filter and the
/// aggregates name are flat `INT32`, `INT64`, `FLOAT` or `DOUBLE` columns.
///
/// ```java
/// // TPC-H Q6: revenue of the 1994 discounts between 5 and 7 percent on fewer than 24 items
/// AggregateResult revenue = GpuAggregation.run(context, files,
///         FilterPredicate.and(
///                 FilterPredicate.gtEq("l_shipdate", LocalDate.of(1994, 1, 1)),
///                 FilterPredicate.lt("l_shipdate", LocalDate.of(1995, 1, 1)),
///                 FilterPredicate.gtEq("l_discount", 5L), FilterPredicate.ltEq("l_discount", 7L),
///                 FilterPredicate.lt("l_quantity", 2400L)),
///         List.of(Aggregate.sumOfProducts("l_extendedprice", "l_discount")),
///         GpuScanOptions.defaults());
/// ```
public final class GpuAggregation {

    private GpuAggregation() {
    }

    /// Computes `aggregates` over the rows of `files` that `filter` selects, and closes the files.
    ///
    /// @param filter the rows to aggregate, `null` for every row
    /// @throws IllegalArgumentException if a column is not a flat `INT32`, `INT64`, `FLOAT` or
    ///         `DOUBLE` one, or the filter tests what the device does not
    public static AggregateResult run(HardwoodContext context, List<? extends InputFile> files, FilterPredicate filter,
                                      List<Aggregate> aggregates, GpuScanOptions options) throws IOException {
        List<Aggregate> asked = List.copyOf(aggregates);
        GpuScan.Query query = GpuScan.openQuery(context, files, filter,
                schema -> QueryPlan.compile(schema, filter, asked), options);
        int device = 0;
        int host = 0;
        try (GpuScan scan = query.scan()) {
            while (scan.next()) {
                DeviceTable table = scan.table();
                if (table.columns().get(0).decodedOnDevice()) {
                    device++;
                }
                else {
                    HostAggregates.aggregate(query.plan(), table.columns(), table.rows(), query.accumulator());
                    host++;
                }
            }
        }
        return result(asked, query.plan(), query.accumulator(), device, host);
    }

    private static AggregateResult result(List<Aggregate> aggregates, QueryPlan plan, Accumulator accumulator,
                                          int device, int host) {
        int n = aggregates.size();
        long[] longs = new long[n];
        double[] doubles = new double[n];
        boolean[] floating = new boolean[n];
        long[] counts = new long[n];
        for (int i = 0; i < n; i++) {
            floating[i] = plan.aggregates().get(i).floating();
            counts[i] = accumulator.count(i);
            if (floating[i]) {
                doubles[i] = accumulator.doubleValue(i);
            }
            else {
                longs[i] = accumulator.longValue(i);
            }
        }
        return new AggregateResult(aggregates, longs, doubles, floating, counts, device, host);
    }
}
