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
import java.util.Objects;

import dev.hardwood.Experimental;
import dev.hardwood.HardwoodContext;
import dev.hardwood.InputFile;
import dev.hardwood.reader.FilterPredicate;
import dev.hardwood.schema.FileSchema;

/// Computes aggregates over the rows of Parquet files that a filter selects, on a TornadoVM device:
/// each row group is decoded, filtered and aggregated where it lies, and only a partial value per
/// block of rows goes back to the host. The filter also drops the row groups whose statistics rule
/// it out. The row groups it keeps are read by cuDF on the device, or staged by Hardwood and decoded
/// by TornadoVM kernels ([GpuScanOptions.Decoder]); a row group whose columns neither decodes is
/// computed on the host, with the same comparisons.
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
///                 FilterPredicate.gtEq("l_discount", new BigDecimal("0.05")),
///                 FilterPredicate.ltEq("l_discount", new BigDecimal("0.07")),
///                 FilterPredicate.lt("l_quantity", new BigDecimal("24"))),
///         List.of(Aggregate.sumOfProducts("l_extendedprice", "l_discount")),
///         GpuScanOptions.defaults());
/// ```
///
/// **This API is [Experimental]:** the shape may change in future releases.
@Experimental
public final class GpuAggregation {

    private GpuAggregation() {
    }

    /// Computes `aggregates` over the rows of `files` that `filter` selects, and closes the files.
    /// The query is compiled for the first file's schema; to run one query over many sets of files,
    /// [#prepare] it once.
    ///
    /// @param filter the rows to aggregate, `null` for every row
    /// @throws IllegalArgumentException if a column is not a flat `INT32`, `INT64`, `FLOAT` or
    ///         `DOUBLE` one, the filter tests what the device does not, or [GpuScanOptions.Decoder#CUDF]
    ///         is asked for files cuDF does not read
    public static AggregateResult run(HardwoodContext context, List<? extends InputFile> files, FilterPredicate filter,
                                      List<Aggregate> aggregates, GpuScanOptions options) throws IOException {
        try (PreparedAggregation prepared = new PreparedAggregation(context, null, filter, aggregates, options)) {
            return prepared.run(files);
        }
    }

    /// Compiles `aggregates` over the rows `filter` selects for files of `schema`, to run over any
    /// such files ([PreparedAggregation#run]).
    ///
    /// @param filter the rows to aggregate, `null` for every row
    /// @throws IllegalArgumentException if a column is not a flat `INT32`, `INT64`, `FLOAT` or
    ///         `DOUBLE` one, or the filter tests what the device does not
    public static PreparedAggregation prepare(HardwoodContext context, FileSchema schema, FilterPredicate filter,
                                              List<Aggregate> aggregates, GpuScanOptions options) {
        return new PreparedAggregation(context, Objects.requireNonNull(schema, "schema"), filter, aggregates, options);
    }
}
